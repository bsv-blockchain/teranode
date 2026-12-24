package blockvalidation

import (
	"context"
	"io"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-bt/v2/unlocker"
	"github.com/bsv-blockchain/go-chaincfg"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/blockvalidation_api"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/settings"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jellydator/ttlcache/v3"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// laneReaderAnswer is teranode_lane_reader_answers_total for one reader and kind, over every via.
func laneReaderAnswer(t *testing.T, reader, kind string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, f := range families {
		if f.GetName() != "teranode_lane_reader_answers_total" {
			continue
		}

		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["reader"] == reader && labels["kind"] == kind {
				sum += m.GetCounter().GetValue()
			}
		}
	}

	return sum
}

// At off there is no lane index: the parent check's context is unchanged and setMined's verdict
// passes through with nothing compared.
func TestLaneReadersDoNothingAtOff(t *testing.T) {
	lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)

	ctx := context.Background()
	blk := &model.Block{Header: &model.BlockHeader{HashPrevBlock: &chainhash.Hash{1}}}
	bv := &BlockValidation{settings: test.CreateBaseTestSettings(t)}

	require.Equal(t, ctx, bv.laneParentsContext(ctx, blk))
	require.Equal(t, ctx, bv.laneParentsContext(ctx, &model.Block{}), "a block without a header")
	require.Equal(t, ctx, bv.laneParentsContext(ctx, nil))

	verdict := errors.NewBlockInvalidError("duplicate")
	require.Equal(t, verdict, shadowLaneDuplicates(ctx, blk, 1, nil, verdict))
	require.NoError(t, shadowLaneDuplicates(ctx, blk, 1, nil, nil))
}

// At shadow the duplicate check's verdict is compared with the lane index in the background, and
// returned unchanged; an unset and a verdict that is neither a pass nor a duplicate are not
// compared.
func TestShadowLaneDuplicatesComparesSetMinedsVerdict(t *testing.T) {
	u, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	store, err := blockchainsql.New(ulogger.TestLogger{}, u, tSettings)
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close(context.Background()) })

	genesis, _, err := store.GetBestBlockHeader(context.Background())
	require.NoError(t, err)

	coinbase, err := bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff17030100002f6d312d65752f29c267ffea1adb87f33b398fffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac00000000")
	require.NoError(t, err)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	blk := &model.Block{
		Header: &model.BlockHeader{
			Version: 1, Timestamp: 1729259800, Nonce: 77, HashPrevBlock: genesis.Hash(),
			HashMerkleRoot: &chainhash.Hash{}, Bits: *bits,
		},
		Height:           1,
		CoinbaseTx:       coinbase,
		TransactionCount: 2,
	}

	rows, err := lane.BuildMapRows(3, lanePositions(5))
	require.NoError(t, err)

	id, _, err := store.StoreBlock(context.Background(), blk, "")
	require.NoError(t, err)
	require.NoError(t, store.InsertLaneMapRows(context.Background(), uint32(id), rows)) //nolint:gosec // a test block ID

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
	})

	r := lanereader.Start(ctx, ulogger.TestLogger{}, tSettings, store)
	require.Eventually(t, func() bool { return r.Snapshot() != nil }, 10*time.Second, 10*time.Millisecond)

	agree := laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindAgree)
	notLoaded := laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindNotLoaded)

	require.NoError(t, shadowLaneDuplicates(ctx, blk, uint32(id), nil, nil)) //nolint:gosec // a test block ID
	require.Eventually(t, func() bool {
		return laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindAgree) == agree+1
	}, 10*time.Second, 10*time.Millisecond)

	verdict := errors.NewBlockInvalidError("contains a transaction already on our chain")
	require.Equal(t, verdict, shadowLaneDuplicates(ctx, blk, uint32(id), nil, verdict)) //nolint:gosec // a test block ID
	require.Eventually(t, func() bool {
		return laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindNotLoaded) == notLoaded+1
	}, 10*time.Second, 10*time.Millisecond)

	// Neither an unset nor a processing error is compared.
	other := errors.NewProcessingError("store down")
	require.Equal(t, other, shadowLaneDuplicates(ctx, blk, uint32(id), nil, other))   //nolint:gosec // a test block ID
	require.NoError(t, shadowLaneDuplicates(ctx, blk, uint32(id), []bool{true}, nil)) //nolint:gosec // a test block ID

	time.Sleep(100 * time.Millisecond)
	require.Equal(t, agree+1, laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindAgree))
	require.Equal(t, notLoaded+1, laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindNotLoaded))

	// The parent check's context carries the shadow at shadow, but not for a block it cannot name
	// a parent of.
	bv := &BlockValidation{settings: tSettings}
	require.NotEqual(t, ctx, bv.laneParentsContext(ctx, blk))
	require.Equal(t, ctx, bv.laneParentsContext(ctx, &model.Block{}))
	require.Equal(t, ctx, bv.laneParentsContext(ctx, &model.Block{Header: &model.BlockHeader{}}))
}

// startLaneReaderOn starts the process's lane reader at shadow on store and waits for its first
// snapshot; stop ends its follower.
func startLaneReaderOn(t *testing.T, tSettings *settings.Settings, store lanereader.Source) (r *lanereader.Reader, stop func()) {
	t.Helper()

	shadow := *tSettings
	shadow.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	ctx, cancel := context.WithCancel(context.Background())

	r = lanereader.Start(ctx, ulogger.TestLogger{}, &shadow, store)
	require.Eventually(t, func() bool { return r.Snapshot() != nil }, 10*time.Second, 10*time.Millisecond)

	return r, cancel
}

// withLaneReader starts the process's lane reader on f's blockchain store, as the daemon does at
// shadow and later steps, so the mined step at lanes can judge the block's chain.
func withLaneReader(t *testing.T, f quickLaneCommitFixture) {
	t.Helper()

	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	_, stop := startLaneReaderOn(t, f.bv.settings, f.blockChainStore)
	t.Cleanup(stop)
}

// The real hooks count block validation's two checks: ValidateBlock's parent check under
// block_parent, and setTxMinedStatus's duplicate check, on the block's own rows, under
// block_duplicate.
func TestBlockValidationCountsItsLaneShadowsThroughTheRealHooks(t *testing.T) {
	for _, optimistic := range []bool{false, true} {
		name := "full validation"
		if optimistic {
			name = "optimistic mining, validated in the background"
		}

		t.Run(name, func(t *testing.T) { countsLaneShadowsThroughTheRealHooks(t, optimistic) })
	}
}

func countsLaneShadowsThroughTheRealHooks(t *testing.T, optimistic bool) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.OptimisticMining = optimistic
	tSettings.BlockValidation.OptimisticMiningPeerBlocks = optimistic

	blockChainStore, err := blockchain_store.NewStore(logger, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	blockchainClient, err := blockchain.NewLocalClient(logger, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	utxoStoreURL, err := url.Parse("sqlitememory:///laneshadow" + map[bool]string{false: "full", true: "optimistic"}[optimistic])
	require.NoError(t, err)

	realUtxoStore, err := utxosql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	subtreeStore := blobmemory.New()

	subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
	subtreeValidationClient.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	privateKey, err := bec.NewPrivateKey()
	require.NoError(t, err)
	address, err := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	require.NoError(t, err)

	// The block's one transaction spends two parents outside the block: fundingTx, an ordinary
	// transaction, and maturedCoinbase.
	fundingTx := bt.NewTx()
	require.NoError(t, fundingTx.From("1111111111111111111111111111111111111111111111111111111111111111", 0,
		"76a914000000000000000000000000000000000000000088ac", 51*100000000))
	fundingTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'F', 'u', 'n', 'd'})
	require.NoError(t, fundingTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000))

	maturedCoinbase := bt.NewTx()
	require.NoError(t, maturedCoinbase.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))
	maturedCoinbase.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'C', 'o', 'i', 'n'})
	require.NoError(t, maturedCoinbase.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000))
	require.True(t, maturedCoinbase.IsCoinbase())

	txT := bt.NewTx()

	for _, parent := range []*bt.Tx{fundingTx, maturedCoinbase} {
		require.NoError(t, txT.FromUTXOs(&bt.UTXO{
			TxIDHash:      parent.TxIDChainHash(),
			Vout:          0,
			LockingScript: parent.Outputs[0].LockingScript,
			Satoshis:      parent.Outputs[0].Satoshis,
		}))

		_, _, err = realUtxoStore.SpendAndCreate(ctx, parent, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 0, BlockHeight: 0}), utxostore.WithCreateOnly())
		require.NoError(t, err)
	}

	require.NoError(t, txT.AddP2PKHOutputFromAddress(address.AddressString, 99*100000000))
	require.NoError(t, txT.FillAllInputs(ctx, &unlocker.Getter{PrivateKey: privateKey}))

	_, _, err = realUtxoStore.SpendAndCreate(ctx, txT, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*txT.TxIDChainHash(), uint64(txT.Size()), 0)) //nolint:gosec

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(txT))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	coinbaseTx := coinbaseAtHeight(t, 1)

	replicated := subtree.Duplicate()
	replicated.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec

	hdr := minedBIP34Header(t, 4, tSettings.ChainCfgParams.GenesisHash, replicated.RootHash())

	block, err := model.NewBlock(hdr, coinbaseTx, []*chainhash.Hash{subtree.RootHash()},
		uint64(subtree.Length()), uint64(coinbaseTx.Size()+txT.Size()), 1, 0) //nolint:gosec
	require.NoError(t, err)

	require.NoError(t, blockchainClient.SetBlockMinedSet(ctx, tSettings.ChainCfgParams.GenesisHash, 0))

	bv := &BlockValidation{
		logger:                        logger,
		settings:                      tSettings,
		blockchainClient:              blockchainClient,
		subtreeStore:                  subtreeStore,
		txStore:                       blobmemory.New(),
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
	defer bv.StopCaches()

	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	// The parent check: both parents are outside the block, so ValidateBlock's parent read tells
	// each to the shadow, which counts it under block_parent.
	_, stop := startLaneReaderOn(t, tSettings, blockChainStore)

	// fundingTx's record has no lane position (the UTXO store here runs at off), so the answer is
	// no_position; a shadow judged on the wrong chain, one that never loads, would be not_ready.
	// maturedCoinbase counts coinbase, whatever the chain.
	noPosition := laneReaderAnswer(t, lanereader.ReaderBlockParent, lanereader.KindNoPosition)
	coinbases := laneReaderAnswer(t, lanereader.ReaderBlockParent, lanereader.KindCoinbase)
	parentsCounted := func(n float64) func() bool {
		return func() bool {
			return laneReaderAnswer(t, lanereader.ReaderBlockParent, lanereader.KindNoPosition) == noPosition+n &&
				laneReaderAnswer(t, lanereader.ReaderBlockParent, lanereader.KindCoinbase) == coinbases+n
		}
	}

	require.NoError(t, bv.ValidateBlock(ctx, block, "test"))
	require.Eventually(t, parentsCounted(1), 10*time.Second, 10*time.Millisecond)

	// Revalidating the stored block runs the parent check, and its shadow, again.
	_ = bv.reValidateBlock(ctx, revalidateBlockData{block: block, baseURL: "test"})
	require.Eventually(t, parentsCounted(2), 10*time.Second, 10*time.Millisecond, "reValidateBlock's parent check is shadowed too")

	// So is the gRPC entry point's.
	server := &Server{logger: logger, settings: tSettings, blockValidation: bv, blockchainClient: blockchainClient,
		subtreeStore: subtreeStore, utxoStore: realUtxoStore, stats: gocore.NewStat("test")}

	blockBytes, err := block.Bytes()
	require.NoError(t, err)

	_, err = server.ValidateBlock(ctx, &blockvalidation_api.ValidateBlockRequest{Block: blockBytes, Height: 1})
	require.NoError(t, err)
	require.Eventually(t, parentsCounted(3), 10*time.Second, 10*time.Millisecond, "Server.ValidateBlock's parent check is shadowed too")

	stop()

	// The duplicate check: give the stored block rows, then start a fresh index that loads them,
	// so the comparison on the block's own ID finds rows and agrees, where any other block's ID
	// (the parent, genesis) would count no_rows.
	_, blockMeta, err := blockchainClient.GetBlockHeader(ctx, block.Hash())
	require.NoError(t, err)

	rows, err := lane.BuildMapRows(3, lanePositions(1))
	require.NoError(t, err)
	require.NoError(t, blockChainStore.InsertLaneMapRows(ctx, blockMeta.ID, rows))

	r, stop := startLaneReaderOn(t, tSettings, blockChainStore)
	defer stop()

	require.Eventually(t, func() bool { return r.Snapshot().TipHeight() == 1 }, 10*time.Second, 10*time.Millisecond)

	agree := laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindAgree)

	require.NoError(t, bv.setTxMinedStatus(ctx, block.Hash()))
	require.Eventually(t, func() bool {
		return laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindAgree) == agree+1
	}, 10*time.Second, 10*time.Millisecond, "the comparison runs on the block's own rows")
}

// laneReaderAnswerAll is teranode_lane_reader_answers_total for one reader, over every kind.
func laneReaderAnswerAll(t *testing.T, reader string) float64 {
	t.Helper()

	var sum float64

	for _, kind := range []string{lanereader.KindAgree, lanereader.KindLanesOnly, lanereader.KindTodayOnly, lanereader.KindDifferentBlock,
		lanereader.KindNoPosition, lanereader.KindNoRows, lanereader.KindNotLoaded, lanereader.KindNotReady, lanereader.KindOffChain, lanereader.KindCoinbase} {
		sum += laneReaderAnswer(t, reader, kind)
	}

	return sum
}

// laneReaderAnswersEverywhere is teranode_lane_reader_answers_total over every reader, kind and via.
func laneReaderAnswersEverywhere(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, f := range families {
		if f.GetName() != "teranode_lane_reader_answers_total" {
			continue
		}

		for _, m := range f.GetMetric() {
			sum += m.GetCounter().GetValue()
		}
	}

	return sum
}

// gatedHeaderSource holds every header read until release is closed.
type gatedHeaderSource struct {
	lanereader.Source
	release chan struct{}
}

func (g *gatedHeaderSource) GetBlockHeaders(ctx context.Context, h *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	select {
	case <-g.release:
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	}

	return g.Source.GetBlockHeaders(ctx, h, n)
}

// The duplicate shadow returns setMined's verdict at once, whatever its ancestry load is doing,
// and compares once the load finishes.
func TestShadowLaneDuplicatesDoesNotWaitForItsLoad(t *testing.T) {
	u, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	store, err := blockchainsql.New(ulogger.TestLogger{}, u, tSettings)
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close(context.Background()) })

	genesis, _, err := store.GetBestBlockHeader(context.Background())
	require.NoError(t, err)

	coinbase, err := bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff17030100002f6d312d65752f29c267ffea1adb87f33b398fffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac00000000")
	require.NoError(t, err)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	source := &gatedHeaderSource{Source: store, release: make(chan struct{})}
	close(source.release)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
	})

	r := lanereader.Start(ctx, ulogger.TestLogger{}, tSettings, source)
	require.Eventually(t, func() bool { return r.Snapshot() != nil }, 10*time.Second, 10*time.Millisecond)

	cancel() // stop the follower, so only the shadow loads the new block

	blk := &model.Block{
		Header: &model.BlockHeader{Version: 1, Timestamp: 1729259900, Nonce: 91, HashPrevBlock: genesis.Hash(),
			HashMerkleRoot: &chainhash.Hash{}, Bits: *bits},
		Height:           1,
		CoinbaseTx:       coinbase,
		TransactionCount: 2,
	}

	rows, err := lane.BuildMapRows(3, lanePositions(5))
	require.NoError(t, err)

	id, _, err := store.StoreBlock(context.Background(), blk, "")
	require.NoError(t, err)
	require.NoError(t, store.InsertLaneMapRows(context.Background(), uint32(id), rows)) //nolint:gosec // a test block ID

	source.release = make(chan struct{})
	agree := laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindAgree)

	returned := make(chan error, 1)

	go func() { returned <- shadowLaneDuplicates(context.Background(), blk, uint32(id), nil, nil) }() //nolint:gosec // a test block ID

	select {
	case err := <-returned:
		require.NoError(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("shadowLaneDuplicates waited for its ancestry load")
	}

	require.Equal(t, agree, laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindAgree), "not compared before the load")

	close(source.release)

	require.Eventually(t, func() bool {
		return laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindAgree) == agree+1
	}, 10*time.Second, 10*time.Millisecond)
}

// The duplicate shadow gives up on its own deadline when its load never finishes, and counts
// not_ready.
func TestShadowLaneDuplicatesGivesUpOnItsOwnDeadline(t *testing.T) {
	u, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	store, err := blockchainsql.New(ulogger.TestLogger{}, u, tSettings)
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close(context.Background()) })

	genesis, _, err := store.GetBestBlockHeader(context.Background())
	require.NoError(t, err)

	source := &gatedHeaderSource{Source: store, release: make(chan struct{})}
	close(source.release)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
	})

	r := lanereader.Start(ctx, ulogger.TestLogger{}, tSettings, source)
	require.Eventually(t, func() bool { return r.Snapshot() != nil }, 10*time.Second, 10*time.Millisecond)
	cancel()

	old := duplicatesTimeout
	duplicatesTimeout = 100 * time.Millisecond

	t.Cleanup(func() { duplicatesTimeout = old })

	blk := &model.Block{Header: &model.BlockHeader{Version: 1, Timestamp: 1729259950, Nonce: 92, HashPrevBlock: genesis.Hash(),
		HashMerkleRoot: &chainhash.Hash{}, Bits: model.NBit{0xff, 0xff, 0x7f, 0x20}}, Height: 1}

	source.release = make(chan struct{}) // never released

	notReady := laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindNotReady)

	require.NoError(t, shadowLaneDuplicates(context.Background(), blk, 99, nil, nil))
	require.Eventually(t, func() bool {
		return laneReaderAnswer(t, lanereader.ReaderBlockDuplicate, lanereader.KindNotReady) == notReady+1
	}, 3*time.Second, 10*time.Millisecond)
}

// At lanes the parent check places each outside parent by the position in the subtree's positions
// file on the lane rows of the block's chain, reading no record: a parent on no block is refused as
// today, and one that cannot be judged is retried, never passed.
func TestBlockValidationJudgesParentsFromTheLaneRowsAtLanes(t *testing.T) {
	t.Parallel()

	lanes := settings.LaneMigrationLanes

	for _, c := range []parentsAtLanesCase{
		{name: "a parent an earlier block took", migration: lanes, parentPos: lane.Pack(3, 1)},
		{name: "a parent no block took", migration: lanes, parentPos: lane.Pack(3, 2), wantErr: errors.ErrBlockIncomplete, invalid: true},
		{name: "a parent only a fork block took", migration: lanes, parentPos: lane.Pack(5, 1), forkTook: true, wantErr: errors.ErrBlockInvalid, invalid: true},
		{name: "off, an unmined parent, the control", migration: settings.LaneMigrationOff, parentPos: lane.Pack(3, 1), wantErr: errors.ErrBlockIncomplete, invalid: true},
		{name: "no lane index", migration: lanes, parentPos: lane.Pack(3, 1), noReader: true, wantErr: errors.ErrServiceError},
		// The parent's block reached the index before its mined step stored its rows: the check
		// reads them again and judges, or, while they are missing, waits.
		{name: "the parent's block loaded before its rows", migration: lanes, parentPos: lane.Pack(3, 1), rowsAfterLoad: true},
		{name: "the parent's block has no rows", migration: lanes, parentPos: lane.Pack(3, 2), noRows: true, wantErr: errors.ErrServiceError},
		// Under optimistic mining the block is stored before its check: one not judged stays stored,
		// not invalid and not mined, and is queued to be validated again.
		{name: "optimistic, no lane index", migration: lanes, parentPos: lane.Pack(3, 1), noReader: true, optimistic: true, addedFirst: true},
		{name: "a parent seeded into the genesis block's rows", migration: lanes, parentPos: lane.Pack(7, 1)},
		{name: "a coinbase-lane parent an earlier block took", migration: lanes, parentPos: lane.Pack(lane.CoinbaseLane, 1)},
		{name: "the conversion's stand-in position", migration: lanes, parentPos: lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel), wantErr: errors.ErrServiceError},
		{name: "no positions file", migration: lanes, parentPos: lane.Pack(3, 1), noFile: true, wantErr: errors.ErrServiceError},
		{name: "cancelled while reading the positions file", migration: lanes, parentPos: lane.Pack(3, 1), cancelRead: true, wantErr: errors.ErrContextCanceled},
		// the file store codes a damaged blob header this way, and a corrupt blob is not retried
		{name: "a positions file with a damaged header", migration: lanes, parentPos: lane.Pack(3, 1), readErr: errors.NewStorageError("bad header", errors.NewBlobCorruptError("magic does not match")), wantErr: errors.ErrServiceError},
		// A block quick validation stored has no positions files.
		{name: "a stored block below the checkpoint, no positions files", migration: lanes, parentPos: lane.Pack(3, 2), noFile: true, belowCheckpoint: true},
		// Under optimistic mining a block with no positions file is not added first.
		{name: "optimistic, no positions file", migration: lanes, parentPos: lane.Pack(3, 1), optimistic: true, noFile: true, wantErr: errors.ErrServiceError},
		{name: "optimistic, the positions file check fails", migration: lanes, parentPos: lane.Pack(3, 2), optimistic: true, existsErr: errors.NewStorageError("store down"), wantErr: errors.ErrBlockIncomplete, invalid: true},
		// added first, and the background check cannot read the file: validated again, not invalid
		{name: "optimistic, the positions file cannot be read", migration: lanes, parentPos: lane.Pack(3, 1), optimistic: true, readErr: errors.NewStorageError("read timed out"), addedFirst: true},
		{name: "optimistic, a parent no block took", migration: lanes, parentPos: lane.Pack(3, 2), optimistic: true, addedFirst: true, invalid: true},
		// Through the RPC: a validation that did not finish says nothing about the block. Some paths
		// report a cancel as a processing error.
		{name: "rpc, cancelled while reading the subtree meta", migration: lanes, parentPos: lane.Pack(3, 1), rpc: true, cancelMetaRead: true, wantErr: context.Canceled},
		{name: "rpc, off, cancelled during the old block ID check", migration: settings.LaneMigrationOff, parentPos: lane.Pack(5, 1), forkTook: true, rpc: true, parentMinedOnFork: true, cancelOldIDCheck: true, wantErr: context.Canceled},
		{name: "rpc, off, the old block ID check cannot be made", migration: settings.LaneMigrationOff, parentPos: lane.Pack(5, 1), forkTook: true, rpc: true, parentMinedOnFork: true, oldIDCheckErr: errors.NewStorageError("store down"), wantErr: errors.ErrStorageError},
		// as the blockchain client returns it: no code of ours says the service was down
		{name: "rpc, off, the blockchain service is down for the old block ID check", migration: settings.LaneMigrationOff, parentPos: lane.Pack(5, 1), forkTook: true, rpc: true, parentMinedOnFork: true, oldIDCheckErr: errors.UnwrapGRPC(status.Error(codes.Unavailable, "connection refused")), wantErr: errors.ErrProcessing},
		{name: "rpc, off, a parent mined off the chain", migration: settings.LaneMigrationOff, parentPos: lane.Pack(5, 1), forkTook: true, rpc: true, parentMinedOnFork: true, wantErr: errors.ErrBlockInvalid, invalid: true},
	} {
		t.Run(c.name, func(t *testing.T) { judgesParentsAtLanes(t, c) })
	}
}

type parentsAtLanesCase struct {
	name      string
	migration settings.LaneMigration
	parentPos uint64
	noReader  bool
	// rowsAfterLoad stores the parent block's rows after the index loaded it; noRows stores none.
	rowsAfterLoad, noRows bool
	// forkTook stores a sibling of the parent's block that took the parent's position.
	forkTook   bool
	optimistic bool
	// noFile stores no positions file; readErr and existsErr fail the read and the existence check of
	// it.
	noFile             bool
	readErr, existsErr error
	// cancelRead cancels the validation's context at the read of it.
	cancelRead bool
	// rpc validates through Server.ValidateBlock only.
	rpc bool
	// cancelMetaRead cancels the validation's context at the read of the subtree meta.
	cancelMetaRead bool
	// parentMinedOnFork stores the parent's record as mined in the fork's block.
	parentMinedOnFork bool
	// cancelOldIDCheck cancels the validation's context at the check of a parent's old block IDs;
	// oldIDCheckErr fails that check.
	cancelOldIDCheck bool
	oldIDCheckErr    error
	// belowCheckpoint validates a stored block again, with a checkpoint at its height.
	belowCheckpoint bool
	// addedFirst is a block optimistic mining stores before its check.
	addedFirst bool
	wantErr    error
	// invalid is whether the verdict reads as an invalid block, as today's does for a parent with
	// no mined block (the off row).
	invalid bool
}

func judgesParentsAtLanes(t *testing.T, c parentsAtLanesCase) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.OptimisticMining = c.optimistic
	tSettings.BlockValidation.OptimisticMiningPeerBlocks = c.optimistic

	blockChainStore, err := blockchain_store.NewStore(logger, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	blockchainClient, err := blockchain.NewLocalClient(logger, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// The UTXO store writes the parent's lane position as a store at shadow does.
	shadow := *tSettings
	shadow.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	utxoStoreURL, err := url.Parse("sqlitememory:///lanesparents" + strings.ReplaceAll(t.Name(), "/", "_"))
	require.NoError(t, err)

	realUtxoStore, err := utxosql.New(ctx, logger, &shadow, utxoStoreURL)
	require.NoError(t, err)

	// The parent's block, block 1, took lane 3's position 1 and is mined.
	parentBlock := &model.Block{
		Header:           minedBIP34Header(t, 4, tSettings.ChainCfgParams.GenesisHash, &chainhash.Hash{1}),
		Height:           1,
		CoinbaseTx:       coinbaseAtHeight(t, 1),
		TransactionCount: 2,
	}

	parentID, _, err := blockChainStore.StoreBlock(ctx, parentBlock, "")
	require.NoError(t, err)

	rows, err := lane.BuildMapRows(3, lanePositions(1))
	require.NoError(t, err)

	coinbaseRows, err := lane.BuildMapRows(lane.CoinbaseLane, lanePositions(1))
	require.NoError(t, err)

	rows = append(rows, coinbaseRows...)

	// The genesis block's rows hold what the seeder placed.
	seededRows, err := lane.BuildMapRows(7, lanePositions(1))
	require.NoError(t, err)
	require.NoError(t, blockChainStore.InsertLaneMapRows(ctx, model.GenesisBlockID, seededRows))

	// finishParentsMinedStep stores the parent block's rows, unless it has none, and sets its mined_set.
	finishParentsMinedStep := func() {
		if !c.noRows {
			require.NoError(t, blockChainStore.InsertLaneMapRows(ctx, uint32(parentID), rows)) //nolint:gosec // a test block ID
		}

		require.NoError(t, blockchainClient.SetBlockMinedSet(ctx, parentBlock.Hash(), 0))
	}

	require.NoError(t, blockchainClient.SetBlockMinedSet(ctx, tSettings.ChainCfgParams.GenesisHash, 0))

	if !c.rowsAfterLoad {
		finishParentsMinedStep()
	}

	var (
		forkBlock *model.Block
		forkID    uint64
	)

	if c.forkTook {
		forkBlock = &model.Block{
			Header:           minedBIP34Header(t, 4, tSettings.ChainCfgParams.GenesisHash, &chainhash.Hash{2}),
			Height:           1,
			CoinbaseTx:       coinbaseAtHeight(t, 1),
			TransactionCount: 2,
		}

		forkID, _, err = blockChainStore.StoreBlock(ctx, forkBlock, "")
		require.NoError(t, err)

		forkRows, err := lane.BuildMapRows(5, lanePositions(1))
		require.NoError(t, err)
		require.NoError(t, blockChainStore.InsertLaneMapRows(ctx, uint32(forkID), forkRows)) //nolint:gosec // a test block ID
		require.NoError(t, blockchainClient.SetBlockMinedSet(ctx, forkBlock.Hash(), 0))
	}

	privateKey, err := bec.NewPrivateKey()
	require.NoError(t, err)
	address, err := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	require.NoError(t, err)

	// The parent's record is created as at lanes, with no block. It carries a position no block took,
	// so a check that read the record would answer for that position instead of the file's.
	parentTx := bt.NewTx()
	require.NoError(t, parentTx.From("1111111111111111111111111111111111111111111111111111111111111111", 0,
		"76a914000000000000000000000000000000000000000088ac", 51*100000000))
	parentTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'P'})
	require.NoError(t, parentTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000))

	_, _, err = realUtxoStore.SpendAndCreate(ctx, parentTx, 1, utxostore.WithLanePosition(lane.Pack(3, 9)), utxostore.WithCreateOnly())
	require.NoError(t, err)

	if c.parentMinedOnFork {
		_, err = realUtxoStore.SetMinedMulti(ctx, []*chainhash.Hash{parentTx.TxIDChainHash()},
			utxostore.MinedBlockInfo{BlockID: uint32(forkID), BlockHeight: 1}) //nolint:gosec // a test block ID
		require.NoError(t, err)
	}

	txT := bt.NewTx()
	require.NoError(t, txT.FromUTXOs(&bt.UTXO{TxIDHash: parentTx.TxIDChainHash(), Vout: 0,
		LockingScript: parentTx.Outputs[0].LockingScript, Satoshis: parentTx.Outputs[0].Satoshis}))
	require.NoError(t, txT.AddP2PKHOutputFromAddress(address.AddressString, 49*100000000))
	require.NoError(t, txT.FillAllInputs(ctx, &unlocker.Getter{PrivateKey: privateKey}))

	_, _, err = realUtxoStore.SpendAndCreate(ctx, txT, 1, utxostore.WithCreateOnly())
	require.NoError(t, err)

	subtreeStore := blobmemory.New()

	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*txT.TxIDChainHash(), uint64(txT.Size()), 0)) //nolint:gosec

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(txT))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	// The writers store the file at lanes only.
	if c.migration == settings.LaneMigrationLanes && !c.noFile {
		parentCounts := func(node int) int { return node } // the coinbase has no parent, the transaction one
		file, err := lane.EncodeSubtreeLanes(subtree, []uint64{lane.None, lane.Pack(4, 1)}, []uint64{c.parentPos}, parentCounts)
		require.NoError(t, err)
		require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtreeLanePositions, file))
	}

	coinbaseTx := coinbaseAtHeight(t, 2)

	replicated := subtree.Duplicate()
	replicated.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec

	block, err := model.NewBlock(minedBIP34Header(t, 4, parentBlock.Hash(), replicated.RootHash()), coinbaseTx, []*chainhash.Hash{subtree.RootHash()},
		uint64(subtree.Length()), uint64(coinbaseTx.Size()+txT.Size()), 2, 0) //nolint:gosec
	require.NoError(t, err)

	subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
	subtreeValidationClient.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	lanes := *tSettings
	lanes.UtxoStore.LaneMigration = c.migration

	counting := &minedWriteCountingStore{Store: realUtxoStore}
	recording := &readRecordingStore{minedWriteCountingStore: counting}

	if c.belowCheckpoint {
		params := *tSettings.ChainCfgParams
		params.Checkpoints = []chaincfg.Checkpoint{{Height: 2, Hash: block.Hash()}}
		lanes.ChainCfgParams = &params

		_, _, err = blockChainStore.StoreBlock(ctx, block, "")
		require.NoError(t, err)
	}

	validateCtx, cancelValidate := context.WithCancel(ctx)
	defer cancelValidate()

	positionsStore := &faultPositionsStore{Memory: subtreeStore, readErr: c.readErr, existsErr: c.existsErr}
	if c.cancelRead {
		positionsStore.readErr, positionsStore.onRead = context.Canceled, cancelValidate
	}

	bv := &BlockValidation{
		logger:                        logger,
		settings:                      &lanes,
		blockchainClient:              blockchainClient,
		subtreeStore:                  positionsStore,
		txStore:                       blobmemory.New(),
		utxoStore:                     recording,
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
	defer bv.StopCaches()

	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	if c.noReader {
		lanereader.Start(ctx, nil, test.CreateBaseTestSettings(t), nil)
	} else {
		r, stop := startLaneReaderOn(t, tSettings, blockChainStore)
		defer stop()

		if c.forkTook {
			// The index holds the fork's block, off the chain the block under test is on.
			require.True(t, r.ParentJudge(ctx, *forkBlock.Hash()).Place(c.parentPos).Mined)
		}

		if c.rowsAfterLoad {
			// The index holds the parent's block, with no rows yet, before its mined step finishes.
			require.Eventually(t, func() bool {
				state, _ := r.Snapshot().Block(uint32(parentID)) //nolint:gosec // a test block ID
				return state == lane.BlockNoRows
			}, 10*time.Second, 10*time.Millisecond)

			finishParentsMinedStep()
		}
	}

	if c.rpc {
		if c.cancelMetaRead {
			positionsStore.onMetaRead = cancelValidate
		}

		if c.cancelOldIDCheck || c.oldIDCheckErr != nil {
			bv.blockchainClient = &oldIDCheckClient{ClientI: blockchainClient, err: c.oldIDCheckErr, cancel: cancelValidate}
		}

		server := &Server{logger: logger, settings: &lanes, blockValidation: bv, blockchainClient: blockchainClient, subtreeStore: positionsStore, utxoStore: recording, stats: gocore.NewStat("test")}

		blockBytes, err := block.Bytes()
		require.NoError(t, err)

		_, rpcErr := server.ValidateBlock(validateCtx, &blockvalidation_api.ValidateBlockRequest{Block: blockBytes, Height: 2})
		require.ErrorIs(t, errors.UnwrapGRPC(rpcErr), c.wantErr)
		require.Equal(t, c.invalid, errors.Is(errors.UnwrapGRPC(rpcErr), errors.ErrBlockInvalid), "an invalid block: %v", rpcErr)

		return
	}

	// requireReads is the store's reads: none of a record at lanes, and the parent's at off.
	requireReads := func() {
		if c.migration == settings.LaneMigrationLanes {
			require.Empty(t, recording.seen(), "no record is read")
		} else {
			require.Contains(t, recording.seen(), *parentTx.TxIDChainHash())
		}
	}

	if c.belowCheckpoint {
		require.NoError(t, bv.reValidateBlock(ctx, revalidateBlockData{block: block, baseURL: "test"}))

		_, meta, metaErr := blockchainClient.GetBlockHeader(ctx, block.Hash())
		require.NoError(t, metaErr)
		require.False(t, meta.Invalid)
		requireReads()

		return
	}

	err = bv.ValidateBlock(validateCtx, block, "test")

	if c.addedFirst && c.invalid {
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			_, meta, metaErr := blockchainClient.GetBlockHeader(ctx, block.Hash())

			return metaErr == nil && meta.Invalid
		}, 10*time.Second, 10*time.Millisecond, "a parent on no block invalidates the added block")
		requireReads()

		return
	}

	if c.addedFirst {
		require.NoError(t, err)

		select {
		case queued := <-bv.revalidateBlockChan:
			require.Equal(t, block.Hash(), queued.block.Hash())
		case <-time.After(10 * time.Second):
			t.Fatal("the block was not queued to be validated again")
		}

		_, meta, metaErr := blockchainClient.GetBlockHeader(ctx, block.Hash())
		require.NoError(t, metaErr)
		require.False(t, meta.Invalid)
		require.False(t, meta.MinedSet)
		require.Zero(t, counting.writes.Load(), "no mined write")
		requireReads()

		return
	}

	require.Zero(t, counting.writes.Load(), "no mined write")
	requireReads()

	exists, existsErr := blockchainClient.GetBlockExists(ctx, block.Hash())
	require.NoError(t, existsErr)

	if c.wantErr == nil {
		require.NoError(t, err)
		require.True(t, exists)

		return
	}

	require.ErrorIs(t, err, c.wantErr)
	require.Equal(t, c.invalid, errors.Is(err, errors.ErrBlockInvalid), "an invalid block: %v", err)

	// An invalid block is stored marked invalid, as today; a block not judged is not stored, and the
	// block-found worker queues it to be tried again.
	require.Equal(t, c.invalid, exists)

	worker := newRetryTestServer(t, 3)
	worker.forkManager = NewForkManager(ulogger.TestLogger{}, worker.settings)
	worker.processBlockNotify = ttlcache.New[chainhash.Hash, bool]()
	worker.finishProcessedBlock(0, processBlockFound{hash: block.Hash(), baseURL: "http://peer", priority: PriorityNearFork}, err)
	require.Equal(t, !c.invalid && !c.cancelRead, worker.blockPriorityQueue.Contains(*block.Hash()), "the queue tries the block again: %v", err)

	if model.IsLaneParentUnjudged(err) {
		requireCatchupChargesNoPeer(t, block, err)
	}

	// over RPC too, a cancelled check says nothing about the block
	if c.cancelRead {
		rpcCtx, cancelRPC := context.WithCancel(ctx)
		defer cancelRPC()

		positionsStore.onRead = cancelRPC
		server := &Server{logger: logger, settings: &lanes, blockValidation: bv, blockchainClient: blockchainClient, subtreeStore: positionsStore, utxoStore: recording, stats: gocore.NewStat("test")}

		blockBytes, err := block.Bytes()
		require.NoError(t, err)

		_, rpcErr := server.ValidateBlock(rpcCtx, &blockvalidation_api.ValidateBlockRequest{Block: blockBytes, Height: 2})
		require.ErrorIs(t, errors.UnwrapGRPC(rpcErr), errors.ErrContextCanceled)
		require.NotErrorIs(t, errors.UnwrapGRPC(rpcErr), errors.ErrBlockInvalid)
	}

	if c.invalid {
		_, meta, metaErr := blockchainClient.GetBlockHeader(ctx, block.Hash())
		require.NoError(t, metaErr)
		require.True(t, meta.Invalid)
	}
}

// readRecordingStore records the transactions whose records are read.
type readRecordingStore struct {
	*minedWriteCountingStore
	mu    sync.Mutex
	reads []chainhash.Hash
}

func (s *readRecordingStore) record(hash chainhash.Hash) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.reads = append(s.reads, hash)
}

func (s *readRecordingStore) seen() []chainhash.Hash {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.reads)
}

func (s *readRecordingStore) Get(ctx context.Context, hash *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	s.record(*hash)

	return s.minedWriteCountingStore.Get(ctx, hash, f...)
}

func (s *readRecordingStore) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	s.record(*hash)

	return s.minedWriteCountingStore.GetMeta(ctx, hash, data)
}

func (s *readRecordingStore) BatchDecorate(ctx context.Context, items []*utxostore.UnresolvedMetaData, f ...fields.FieldName) error {
	for _, item := range items {
		s.record(item.Hash)
	}

	return s.minedWriteCountingStore.BatchDecorate(ctx, items, f...)
}

// faultPositionsStore is a subtree store that fails the read, or the existence check, of a lane
// positions file.
type faultPositionsStore struct {
	*blobmemory.Memory
	readErr, existsErr error
	// onRead, when set, runs at each read of the file
	onRead func()
	// onMetaRead, when set, runs at each read of a subtree meta file, which then fails as cancelled
	onMetaRead func()
}

// oldIDCheckClient fails the check of a parent's old block IDs: with err, or, without one, by
// cancelling the validation.
type oldIDCheckClient struct {
	blockchain.ClientI
	err    error
	cancel func()
}

func (c *oldIDCheckClient) CheckBlockIsAncestorOfBlock(ctx context.Context, blockIDs []uint32, blockHash *chainhash.Hash) (bool, error) {
	if c.err != nil {
		return false, c.err
	}

	c.cancel()

	return false, context.Canceled
}

func (s *faultPositionsStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	if fileType == fileformat.FileTypeSubtreeMeta && s.onMetaRead != nil {
		s.onMetaRead()

		return nil, context.Canceled
	}

	if fileType == fileformat.FileTypeSubtreeLanePositions && s.onRead != nil {
		s.onRead()
	}

	if fileType == fileformat.FileTypeSubtreeLanePositions && s.readErr != nil {
		return nil, s.readErr
	}

	return s.Memory.GetIoReader(ctx, key, fileType, opts...)
}

func (s *faultPositionsStore) Exists(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (bool, error) {
	if fileType == fileformat.FileTypeSubtreeLanePositions && s.existsErr != nil {
		return false, s.existsErr
	}

	return s.Memory.Exists(ctx, key, fileType, opts...)
}

// requireCatchupChargesNoPeer ends a catch-up with err and checks that it is labelled this node's
// own fault, with nothing charged to or recorded against the peer.
func requireCatchupChargesNoPeer(t *testing.T, block *model.Block, err error) {
	t.Helper()

	server, _, _, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	recorder := newPeerFailureRecordingP2PClient()
	server.p2pClient = recorder

	catchupCtx := &CatchupContext{blockUpTo: block, baseURL: "http://peer:8000", peerID: "honest-primary", startTime: time.Now()}
	require.NoError(t, server.acquireCatchupLock(catchupCtx))

	require.True(t, isLocalCatchupFault(err), "the catch-up worker ends the cycle without charging a peer")

	server.releaseCatchupLock(catchupCtx, &err)

	recorder.mu.Lock()
	defer recorder.mu.Unlock()

	require.Empty(t, recorder.failuresByPeer)
	require.Empty(t, recorder.errorMsgsByPeer)
	require.Empty(t, recorder.maliciousByPeer)
	require.Equal(t, "local_lane_parent_unjudged", server.getCatchupStatusInternal().PreviousAttempt.ErrorType)
}
