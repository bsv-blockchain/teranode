package blockvalidation

import (
	"context"
	"encoding/binary"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/work"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/testhelpers"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/test/fault"
	"github.com/bsv-blockchain/teranode/util/testutil/deletesafety"
	"github.com/jarcoal/httpmock"
	"github.com/ordishs/gocore"
	"github.com/stretchr/testify/require"
)

// setMinedFixture is a block stored the way legacy stores it: its subtree and subtree data files
// are on disk, the block is stored with subtrees_set true and mined_set false, and the UTXO store
// holds a record for each of its transactions; the record of txs[i] takes position i+1 in lane
// setMinedFixtureLane.
type setMinedFixture struct {
	bv               *BlockValidation
	blockchainClient blockchain.ClientI
	chainStore       blockchain_store.Store
	utxoStore        *sql.Store
	subtreeStore     blob.Store
	block            *model.Block
	subtree          *subtreepkg.Subtree
	txs              []*bt.Tx
}

// setMinedFixtureCheckpoint is the checkpoint height the fixture's chain parameters carry, so its
// block at height 1 is below the checkpoint and quick validation would skip the UTXO lock.
const setMinedFixtureCheckpoint = 1000

var setMinedFixtureCount atomic.Uint64

// setMinedFixtureLane is the lane the fixture's records take their positions in.
const setMinedFixtureLane = uint8(7)

// setMinedFixtureOption changes how newSetMinedFixture stores its block.
type setMinedFixtureOption func(*setMinedFixtureOptions)

type setMinedFixtureOptions struct {
	// storedTxCount, when set, is the transaction count the block is stored with instead of its own.
	storedTxCount *uint64
}

// withStoredTxCount stores the block with txCount as its transaction count, which nothing binds to
// the header, as a peer that declared a wrong count leaves it.
func withStoredTxCount(txCount uint64) setMinedFixtureOption {
	return func(o *setMinedFixtureOptions) { o.storedTxCount = &txCount }
}

func newSetMinedFixture(tb testing.TB, txs int, opts ...setMinedFixtureOption) *setMinedFixture {
	tb.Helper()

	var fixtureOpts setMinedFixtureOptions
	for _, opt := range opts {
		opt(&fixtureOpts)
	}

	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.TestLogger{}

	tSettings := test.CreateBaseTestSettings(tb)
	tSettings.BlockValidation.QuickValidateSkipUtxoLock = true

	params := *tSettings.ChainCfgParams
	params.Checkpoints = []chaincfg.Checkpoint{{Height: setMinedFixtureCheckpoint, Hash: &chainhash.Hash{0x01}}}
	tSettings.ChainCfgParams = &params

	// Each fixture gets its own databases: the transactions are built from fixed parents, so a
	// shared in-memory database would already hold them.
	fixtureID := setMinedFixtureCount.Add(1)

	blockChainStore, err := blockchain_store.NewStore(logger, &url.URL{Scheme: "sqlitememory", Path: fmt.Sprintf("/setmined_chain_%d", fixtureID)}, tSettings)
	require.NoError(tb, err)

	blockchainClient, err := blockchain.NewLocalClient(logger, tSettings, blockChainStore, nil, nil)
	require.NoError(tb, err)

	utxoStoreURL, err := url.Parse(fmt.Sprintf("sqlitememory:///setmined_utxo_%d", fixtureID))
	require.NoError(tb, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(tb, err)
	tb.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

	subtreeStore := blobmemory.New()

	privateKey, err := bec.NewPrivateKey()
	require.NoError(tb, err)
	address, err := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	require.NoError(tb, err)

	const blockHeight = uint32(1)

	// Each transaction spends a stored parent, so a pass that applies the block again, such as the
	// heal of a block whose records name an unstored block, finds the outputs it spends.
	newTx := func(i int) *bt.Tx {
		const parentScript = "76a914000000000000000000000000000000000000000088ac"

		grandparent := chainhash.HashH([]byte{byte(i), byte(i >> 8), byte(i >> 16), 0x5e})

		parent := bt.NewTx()
		require.NoError(tb, parent.From(grandparent.String(), 0, parentScript, 2000))
		parent.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x51})
		lockingScript, scriptErr := bscript.NewFromHexString(parentScript)
		require.NoError(tb, scriptErr)
		parent.Outputs = append(parent.Outputs, &bt.Output{Satoshis: 1000, LockingScript: lockingScript})

		_, err = utxoStore.Create(ctx, parent, 0)
		require.NoError(tb, err)

		tx := bt.NewTx()
		require.NoError(tb, tx.From(parent.TxIDChainHash().String(), 0, parentScript, 1000))
		tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x51})

		require.NoError(tb, tx.AddP2PKHOutputFromAddress(address.AddressString, 900))

		return tx
	}

	f := &setMinedFixture{blockchainClient: blockchainClient, chainStore: blockChainStore, utxoStore: utxoStore, subtreeStore: subtreeStore}

	for i := 0; i < txs; i++ {
		tx := newTx(i)
		_, err = utxoStore.Create(ctx, tx, blockHeight, utxo.WithLanePosition(lane.Pack(setMinedFixtureLane, uint64(i+1)))) //nolint:gosec // i is small
		require.NoError(tb, err)

		f.txs = append(f.txs, tx)
	}

	ordered := f.txs

	leaves := 2
	for leaves < len(ordered)+1 {
		leaves *= 2
	}

	subtree, err := subtreepkg.NewTreeByLeafCount(leaves)
	require.NoError(tb, err)
	require.NoError(tb, subtree.AddCoinbaseNode())

	for _, tx := range ordered {
		require.NoError(tb, subtree.AddNode(*tx.TxIDChainHash(), uint64(tx.Size()), 0)) //nolint:gosec
	}

	subtreeData := subtreepkg.NewSubtreeData(subtree)
	for i, tx := range ordered {
		require.NoError(tb, subtreeData.AddTx(tx, i+1))
	}

	subtreeBytes, err := subtree.Serialize()
	require.NoError(tb, err)
	require.NoError(tb, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeDataBytes, err := subtreeData.Serialize()
	require.NoError(tb, err)
	require.NoError(tb, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtreeData, subtreeDataBytes))

	scriptSig := util.EncodeCoinbaseHeightPush(blockHeight)
	scriptSig = append(scriptSig, "/Test"...)

	coinbaseTx := bt.NewTx()
	require.NoError(tb, coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes(scriptSig)
	require.NoError(tb, coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000))

	replicated := subtree.Duplicate()
	replicated.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(tb, err)

	hdr := &model.BlockHeader{
		Version:        4,
		HashPrevBlock:  tSettings.ChainCfgParams.GenesisHash,
		HashMerkleRoot: replicated.RootHash(),
		Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
		Bits:           *nBits,
	}

	for ok, _, _ := hdr.HasMetTargetDifficulty(); !ok; ok, _, _ = hdr.HasMetTargetDifficulty() {
		hdr.Nonce++
	}

	txCount := uint64(subtree.Length()) //nolint:gosec
	if fixtureOpts.storedTxCount != nil {
		txCount = *fixtureOpts.storedTxCount
	}

	block, err := model.NewBlock(hdr, coinbaseTx, []*chainhash.Hash{subtree.RootHash()},
		txCount, uint64(coinbaseTx.Size()), blockHeight, 0) //nolint:gosec
	require.NoError(tb, err)

	require.NoError(tb, blockchainClient.SetBlockMinedSet(ctx, tSettings.ChainCfgParams.GenesisHash, 0))
	require.NoError(tb, blockchainClient.AddBlock(ctx, block, "legacy"))
	require.NoError(tb, blockchainClient.SetBlockSubtreesSet(ctx, block.Hash()))

	f.block = block
	f.subtree = subtree

	// A bare BlockValidation, with no background setMined worker, so the only setTxMinedStatus
	// calls are the ones a test makes.
	f.bv = &BlockValidation{
		logger:                        logger,
		settings:                      tSettings,
		blockchainClient:              blockchainClient,
		subtreeStore:                  subtreeStore,
		txStore:                       blobmemory.New(),
		utxoStore:                     utxoStore,
		subtreeBlockHeightRetention:   tSettings.GetSubtreeValidationBlockHeightRetention(),
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
		subtreeExistsCache:            expiringmap.New[chainhash.Hash, bool](10 * time.Minute),
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
		setMinedChan:                  make(chan *chainhash.Hash, 1),
		revalidateBlockChan:           make(chan revalidateBlockData, 1),
		stats:                         gocore.NewStat("blockvalidation"),
	}
	tb.Cleanup(f.bv.StopCaches)

	return f
}

// twoSubtrees is the body of a two-subtree block as peers serve it: subtree 0 holds the coinbase
// placeholder and three spends, subtree 1 two more spends. nodes is what /subtree serves and data
// what /subtree_data serves.
type twoSubtrees struct {
	firstHash, secondHash   *chainhash.Hash
	firstNodes, secondNodes []byte
	firstData, secondData   []byte
}

func newTwoSubtrees(t *testing.T) twoSubtrees {
	t.Helper()

	// CreateTestTransactionChainWithCount returns count-1 transactions: a coinbase and five spends.
	txs := transactions.CreateTestTransactionChainWithCount(t, 7)

	first, err := subtreepkg.NewIncompleteTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, first.AddCoinbaseNode())

	firstNodes := append([]byte{}, subtreepkg.CoinbasePlaceholderHashValue[:]...)
	firstData := subtreepkg.NewSubtreeData(first)
	require.NoError(t, firstData.AddTx(txs[0], 0))

	for i := 1; i <= 3; i++ {
		require.NoError(t, first.AddNode(*txs[i].TxIDChainHash(), uint64(i), uint64(10+i)))
		firstNodes = append(firstNodes, txs[i].TxIDChainHash()[:]...)
		require.NoError(t, firstData.AddTx(txs[i], i))
	}

	second, err := subtreepkg.NewIncompleteTreeByLeafCount(2)
	require.NoError(t, err)

	var secondNodes []byte

	for i := 4; i <= 5; i++ {
		require.NoError(t, second.AddNode(*txs[i].TxIDChainHash(), uint64(i), uint64(10+i)))
		secondNodes = append(secondNodes, txs[i].TxIDChainHash()[:]...)
	}

	secondData := subtreepkg.NewSubtreeData(second)
	for i := 4; i <= 5; i++ {
		require.NoError(t, secondData.AddTx(txs[i], i-4))
	}

	firstDataBytes, err := firstData.Serialize()
	require.NoError(t, err)
	secondDataBytes, err := secondData.Serialize()
	require.NoError(t, err)
	require.False(t, first.RootHash().IsEqual(second.RootHash()))

	return twoSubtrees{
		firstHash: first.RootHash(), secondHash: second.RootHash(),
		firstNodes: firstNodes, secondNodes: secondNodes,
		firstData: firstDataBytes, secondData: secondDataBytes,
	}
}

// deleteSafetyRetention is the subtree retention the delete-safety rows run with, and
// deleteSafetyWindow the pruner's safety window, as on a lagging mainnet node.
const (
	deleteSafetyRetention = uint32(10)
	deleteSafetyWindow    = uint32(10)
)

// deleteSafetySubtreeFileTypes are the subtree files written with a delete-at height that a
// block's validation and its mined marking can read, and the lane positions file.
var deleteSafetySubtreeFileTypes = []fileformat.FileType{
	fileformat.FileTypeSubtree,
	fileformat.FileTypeSubtreeMeta,
	fileformat.FileTypeSubtreeToCheck,
	fileformat.FileTypeSubtreeData,
	fileformat.FileTypeSubtreeLaneBitmaps,
	fileformat.FileTypeSubtreeLanePositions,
	fileformat.FileTypeSubtreeConflicting,
}

// deleteSafetyRow is one path that sets a subtree file's delete-at height. setup runs it on the
// harness's store and returns the height the pruner then reaches, and what to run after the
// check, or nil.
type deleteSafetyRow func(t *testing.T, h *deletesafety.Harness) (pruneAt uint32, after func())

// queueAboveLaggingTip queues a block 20 blocks above the node's tip, whose subtree files were
// stored when they arrived with the tip's delete-at height, and prunes at the tip just below the
// block. With rewrite, the meta and conflicting files are written again at the arrival height after
// the block was queued, as another service's write of an existing file does.
func queueAboveLaggingTip(rewrite bool) deleteSafetyRow {
	return func(t *testing.T, h *deletesafety.Harness) (uint32, func()) {
		const (
			tip   = uint32(396)
			ahead = 20
		)

		ctx := t.Context()
		arrivalDAH := tip + deleteSafetyRetention

		s, blockchainStore, block := newProcessBlockFoundHarness(ctx, t)
		s.settings.GlobalBlockHeightRetention = deleteSafetyRetention
		s.settings.SubtreeValidation.BlockHeightRetentionAdjustment = 0
		s.subtreeStore = h.Store

		start := uint32(time.Now().Add(-48 * time.Hour).Unix()) //nolint:gosec // a 2026 timestamp fits
		tipHeader := &model.BlockHeader{Version: 1, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}, Timestamp: start, Bits: block.Header.Bits}
		blockWork := work.CalcBlockWork(binary.LittleEndian.Uint32(block.Header.Bits.CloneBytes()))

		s.blockchainClient = headerTrunkClient{
			ClientI: s.blockchainClient,
			headers: map[chainhash.Hash]*model.BlockHeader{*tipHeader.Hash(): tipHeader},
			metas: map[chainhash.Hash]*model.BlockHeaderMeta{
				*tipHeader.Hash(): {Height: tip, ChainWork: new(big.Int).Mul(blockWork, big.NewInt(1000)).FillBytes(make([]byte, chainhash.HashSize))},
			},
			best: *tipHeader.Hash(),
		}
		blockchainStore.BlockExists[*tipHeader.Hash()] = true

		// The blocks ahead hold only their coinbase and are queued, so checked, first.
		parent := tipHeader

		for range ahead {
			parent = mineQueuedHeader(parent, parent.Bits, parent.Timestamp+600)

			aheadBlock, err := model.NewBlock(parent, block.CoinbaseTx, nil, 1, block.SizeInBytes, 0, 0)
			require.NoError(t, err)

			s.queueFetchedBlock(ctx, processBlockFound{hash: parent.Hash(), baseURL: waitTestPeer}, aheadBlock)
		}

		subtree, err := subtreepkg.NewTreeByLeafCount(2)
		require.NoError(t, err)
		require.NoError(t, subtree.AddCoinbaseNode())
		require.NoError(t, subtree.AddNode(chainhash.HashH([]byte("queued block transaction")), 1, 100))

		subtreeHash := *subtree.RootHash()
		boundRoot, err := subtree.RootHashWithReplaceRootNode(block.CoinbaseTx.TxIDChainHash(), 0, uint64(block.CoinbaseTx.Size())) //nolint:gosec // a small coinbase
		require.NoError(t, err)
		subtreeBytes, err := subtree.Serialize()
		require.NoError(t, err)

		header := &model.BlockHeader{Version: 1, HashPrevBlock: parent.Hash(), HashMerkleRoot: boundRoot, Timestamp: parent.Timestamp + 600, Bits: parent.Bits}
		for met, _, _ := header.HasMetTargetDifficulty(); !met; met, _, _ = header.HasMetTargetDifficulty() {
			header.Nonce++
		}

		queued, err := model.NewBlock(header, block.CoinbaseTx, []*chainhash.Hash{&subtreeHash}, block.TransactionCount, block.SizeInBytes, tip+ahead+1, 0)
		require.NoError(t, err)

		for _, fileType := range deleteSafetySubtreeFileTypes {
			contents := []byte("subtree file")
			if fileType == fileformat.FileTypeSubtree {
				contents = subtreeBytes
			}

			require.NoError(t, h.Store.Set(ctx, subtreeHash[:], fileType, contents, options.WithDeleteAt(arrivalDAH)))
		}

		s.queueFetchedBlock(ctx, processBlockFound{hash: queued.Hash(), baseURL: waitTestPeer}, queued)
		require.True(t, s.blockPriorityQueue.Contains(*queued.Hash()), "setup: the block must be queued")

		if rewrite {
			for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtreeMeta, fileformat.FileTypeSubtreeConflicting} {
				err := h.Store.Set(ctx, subtreeHash[:], fileType, []byte("written again"), options.WithDeleteAt(arrivalDAH))
				require.ErrorIs(t, err, errors.ErrBlobAlreadyExists)
			}
		}

		h.Need(subtreeHash[:], deleteSafetySubtreeFileTypes...)

		return queued.Height - 1 - deleteSafetyWindow, nil
	}
}

// failSetMinedOnce marks a block's transactions mined with the UTXO store failing, then prunes at the
// best height, which is past the subtree files' arrival delete-at height, and retries the marking
// after the check. With rewrite, the subtree data file is written again at its arrival height after
// the failed attempt, as a fetch of the same subtree does. With permanent, the data file was made
// permanent before the attempt, as the block persister makes it.
func failSetMinedOnce(rewrite, permanent bool) deleteSafetyRow {
	return func(t *testing.T, h *deletesafety.Harness) (uint32, func()) {
		const bestHeight = uint32(500)

		ctx := t.Context()
		f := newSetMinedFixture(t, 4)
		f.bv.settings.GlobalBlockHeightRetention = deleteSafetyRetention
		f.bv.settings.SubtreeValidation.BlockHeightRetentionAdjustment = 0
		f.bv.blockchainClient = bestHeightClient{ClientI: f.bv.blockchainClient, height: bestHeight}
		f.bv.subtreeStore = h.Store

		subtreeHash := f.subtree.RootHash()
		arrivalDAH := f.block.Height + 1
		files := []fileformat.FileType{fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeData}

		contents := map[fileformat.FileType][]byte{}

		for _, fileType := range files {
			data, err := f.subtreeStore.Get(ctx, subtreeHash[:], fileType)
			require.NoError(t, err)
			require.NoError(t, h.Store.Set(ctx, subtreeHash[:], fileType, data, options.WithDeleteAt(arrivalDAH)))

			contents[fileType] = data
		}

		// The files a reorg undoes the block from, which setMined does not read.
		reorgTypes := []fileformat.FileType{fileformat.FileTypeSubtreeMeta, fileformat.FileTypeSubtreeLanePositions}
		for _, fileType := range reorgTypes {
			require.NoError(t, h.Store.Set(ctx, subtreeHash[:], fileType, []byte("reorg file"), options.WithDeleteAt(arrivalDAH)))
		}

		if permanent {
			require.NoError(t, h.Store.SetDAH(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData, 0))
			h.Permanent(subtreeHash[:], fileformat.FileTypeSubtreeData)
		}

		plan := fault.NewPlan()
		plan.On("SetMinedMulti").Fail(errors.NewStorageError("utxo store unavailable"))
		f.bv.utxoStore = fault.NewUTXOStore(f.utxoStore, plan)

		require.Error(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))
		require.Positive(t, plan.Count("SetMinedMulti"), "setup: the attempt reached the UTXO store")

		if rewrite {
			err := h.Store.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData, contents[fileformat.FileTypeSubtreeData], options.WithDeleteAt(arrivalDAH))
			require.ErrorIs(t, err, errors.ErrBlobAlreadyExists)
		}

		pruneAt := bestHeight

		if permanent {
			// Past the failed attempt's extension, which a permanent file must not have taken.
			pruneAt = bestHeight + deleteSafetyRetention + 1
			h.Need(subtreeHash[:], fileformat.FileTypeSubtreeData)
		} else {
			h.Need(subtreeHash[:], files...)
			h.Need(subtreeHash[:], reorgTypes...)
		}

		return pruneAt, func() {
			if permanent {
				return
			}

			f.bv.utxoStore = f.utxoStore
			require.NoError(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()), "the retry finds the block's subtree files")
		}
	}
}

// deletionsClient answers ExtendBlobDeletion from the store the subtree files' deletions are in, as
// the one blockchain service does for both.
type deletionsClient struct {
	blockchain.ClientI
	deletions *blockchainsql.SQL
}

func (c deletionsClient) ExtendBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType, dah uint32) (bool, error) {
	return c.deletions.ExtendBlobDeletion(ctx, key, fileType, int32(storeType), dah)
}

// minedStepKeepsReorgFiles runs the lanes mined step on a block whose meta and lane positions files
// are due just after its height, as for a subtree stored long before it, and prunes past that.
func minedStepKeepsReorgFiles(t *testing.T, h *deletesafety.Harness) (uint32, func()) {
	ctx := t.Context()
	f := reorgFilesBlock{quickLaneCommitFixture: newQuickLaneCommitFixture(t, "DELETE_SAFETY_REORG_FILES"), deletions: h.Deletions}
	withSubtreeFiles(t, f.quickLaneCommitFixture)

	early := f.block.Height + 1
	memory := f.bv.subtreeStore
	f.bv.subtreeStore = h.Store

	for _, hash := range f.block.Subtrees {
		for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeData} {
			data, err := memory.Get(ctx, hash[:], fileType)
			require.NoError(t, err)
			require.NoError(t, h.Store.Set(ctx, hash[:], fileType, data, options.WithDeleteAt(early+1000)))
		}
	}

	storeWithBitmaps(t, f.quickLaneCommitFixture)
	f.bv.blockchainClient = deletionsClient{ClientI: f.bv.blockchainClient, deletions: h.Deletions}

	f.write(t, fileformat.FileTypeSubtreeMeta, early)
	f.write(t, fileformat.FileTypeSubtreeLanePositions, early)
	f.retentions(5, 5, 0)
	f.atLanes(t)

	require.NoError(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))

	for _, hash := range f.block.Subtrees {
		h.Need(hash[:], fileformat.FileTypeSubtreeMeta, fileformat.FileTypeSubtreeLanePositions)
	}

	return early + 1, nil
}

// catchupWritesStoredBlockBody has catch-up's block worker fetch the subtree data body of a block
// that another path stores during the fetch, with every attempt the pruner gives a missing file
// used by passes that run while the body is written, as passes seconds apart do during a sync.
func catchupWritesStoredBlockBody(t *testing.T, h *deletesafety.Harness) (uint32, func()) {
	const (
		// pruneAt is past the body's delete-at height and short of the subtree file's.
		pruneAt    = uint32(100_000)
		subtreeDAH = uint32(1_000_000)
	)

	ctx := t.Context()

	server, _, _, cleanup := setupTestCatchupServer(t)
	t.Cleanup(cleanup)

	server.subtreeStore = h.Store
	server.fetchSubtreeDataForBlockFn = nil

	chainSettings := test.CreateBaseTestSettings(t)
	chainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, chainSettings)
	require.NoError(t, err)
	t.Cleanup(func() { _ = chainStore.Close(context.Background()) })

	client, err := blockchain.NewLocalClient(ulogger.TestLogger{}, chainSettings, chainStore, nil, nil)
	require.NoError(t, err)

	server.blockchainClient = client
	server.blockValidation.blockchainClient = client

	subtree, _, body := newStreamingSubtreeDataFixture(t)
	subtreeHash := subtree.RootHash()

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, h.Store.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtree, subtreeBytes, options.WithDeleteAt(subtreeDAH)))

	block := testhelpers.CreateTestBlocksWithPrev(t, 1, chainSettings.ChainCfgParams.GenesisHash)[0]
	block.Subtrees = []*chainhash.Hash{subtreeHash}

	httpmock.ActivateNonDefault(util.HTTPClient())
	t.Cleanup(httpmock.DeactivateAndReset)

	// Legacy sync stores the block while catch-up downloads its body.
	baseURL := "http://peer:8080"
	httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", baseURL, subtreeHash.String()),
		func(*http.Request) (*http.Response, error) {
			if _, _, err := chainStore.StoreBlock(context.Background(), block, "legacy"); err != nil {
				return nil, err
			}

			return httpmock.NewBytesResponse(http.StatusOK, body), nil
		})

	h.PruneDuringNextWrite(fileformat.FileTypeSubtreeData, h.MaxRetries, pruneAt)

	workQueue := make(chan workItem, 1)
	resultQueue := make(chan resultItem, 1)
	workQueue <- workItem{block: block, index: 0}
	close(workQueue)

	require.NoError(t, server.blockWorker(ctx, 0, workQueue, resultQueue, "peer", baseURL, block))
	require.NoError(t, (<-resultQueue).err)
	require.Equal(t, 1, httpmock.GetTotalCallCount(), "setup: catch-up fetched the body")

	h.Need(subtreeHash[:], fileformat.FileTypeSubtree)

	return pruneAt, nil
}
