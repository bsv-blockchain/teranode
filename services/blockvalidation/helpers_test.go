package blockvalidation

import (
	"context"
	"fmt"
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
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/ordishs/gocore"
	"github.com/stretchr/testify/require"
)

// setMinedFixture is a block stored the way legacy stores it: its subtree and subtree data files
// are on disk, the block is stored with subtrees_set true and mined_set false, and the UTXO store
// holds a record for each spendable transaction but none for the unspendable ones, as quick
// validation leaves them when it skips their create below the checkpoint.
type setMinedFixture struct {
	bv               *BlockValidation
	blockchainClient blockchain.ClientI
	utxoStore        *sql.Store
	subtreeStore     blob.Store
	block            *model.Block
	subtree          *subtreepkg.Subtree
	spendable        []*bt.Tx
	unspendable      []*bt.Tx
}

// setMinedFixtureCheckpoint is the checkpoint height the fixture's chain parameters carry, so its
// block at height 1 is below the checkpoint and quick validation would skip the UTXO lock.
const setMinedFixtureCheckpoint = 1000

var setMinedFixtureCount atomic.Uint64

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

func newSetMinedFixture(tb testing.TB, spendable, unspendable int, opts ...setMinedFixtureOption) *setMinedFixture {
	tb.Helper()

	var fixtureOpts setMinedFixtureOptions
	for _, opt := range opts {
		opt(&fixtureOpts)
	}

	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.TestLogger{}

	tSettings := test.CreateBaseTestSettings(tb)
	tSettings.BlockValidation.SkipUnspendableTxStorageDuringCatchup = true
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
	newTx := func(i int, spendableOutput bool) *bt.Tx {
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

		if spendableOutput {
			require.NoError(tb, tx.AddP2PKHOutputFromAddress(address.AddressString, 900))
		} else {
			require.NoError(tb, tx.AddOpReturnOutput([]byte("skipped by quick validation")))
		}

		return tx
	}

	f := &setMinedFixture{blockchainClient: blockchainClient, utxoStore: utxoStore, subtreeStore: subtreeStore}

	for i := 0; i < spendable; i++ {
		tx := newTx(i, true)
		_, err = utxoStore.Create(ctx, tx, blockHeight)
		require.NoError(tb, err)

		f.spendable = append(f.spendable, tx)
	}

	for i := 0; i < unspendable; i++ {
		f.unspendable = append(f.unspendable, newTx(spendable+i, false))
	}

	// The unspendable transactions sit between the spendable ones, so a batch holds both kinds.
	ordered := make([]*bt.Tx, 0, spendable+unspendable)
	ordered = append(ordered, f.spendable[:spendable/2]...)
	ordered = append(ordered, f.unspendable...)
	ordered = append(ordered, f.spendable[spendable/2:]...)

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

// storeLongerBranch stores two coinbase-only blocks on genesis, so the fixture's block is no longer
// on the current chain.
func (f *setMinedFixture) storeLongerBranch(tb testing.TB) {
	tb.Helper()

	ctx := context.Background()
	prev := f.bv.settings.ChainCfgParams.GenesisHash

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(tb, err)

	for height := uint32(1); height <= 2; height++ {
		scriptSig := util.EncodeCoinbaseHeightPush(height)
		scriptSig = append(scriptSig, "/other branch"...)

		coinbaseTx := bt.NewTx()
		require.NoError(tb, coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))
		coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes(scriptSig)
		coinbaseTx.AddOutput(&bt.Output{Satoshis: 50 * 100000000, LockingScript: bscript.NewFromBytes([]byte{0x51})})

		hdr := &model.BlockHeader{
			Version:        4,
			HashPrevBlock:  prev,
			HashMerkleRoot: coinbaseTx.TxIDChainHash(),
			Timestamp:      uint32(time.Now().Unix()) + height, //nolint:gosec
			Bits:           *nBits,
		}

		for ok, _, _ := hdr.HasMetTargetDifficulty(); !ok; ok, _, _ = hdr.HasMetTargetDifficulty() {
			hdr.Nonce++
		}

		block, err := model.NewBlock(hdr, coinbaseTx, []*chainhash.Hash{}, 1, uint64(coinbaseTx.Size()), height, 0) //nolint:gosec
		require.NoError(tb, err)
		require.NoError(tb, f.blockchainClient.AddBlock(ctx, block, "other-branch"))

		prev = block.Hash()
	}
}
