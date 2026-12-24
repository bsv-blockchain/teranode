// Package blockvalidation implements block validation for BSV Blockchain nodes in Teranode.
//
// This package provides the core functionality for validating Bitcoin blocks, managing block subtrees,
// and processing transaction metadata. It is designed for high-performance operation at scale,
// supporting features like:
//
// - Concurrent block validation with optimistic mining support
// - Subtree-based block organization and validation
// - Transaction metadata caching and management
// - Automatic chain catchup when falling behind
// - Integration with Kafka for distributed operation
//
// The package exposes gRPC interfaces for block validation operations,
// making it suitable for use in distributed Teranode deployments.
package blockvalidation

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/adaptivefetch"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/blockvalidation_api"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/catchup"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/testhelpers"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/kafka"
	inmemorykafka "github.com/bsv-blockchain/teranode/util/kafka/in_memory_kafka"
	kafkamessage "github.com/bsv-blockchain/teranode/util/kafka/kafka_message"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/test/fault"
	"github.com/jarcoal/httpmock"
	"github.com/jellydator/ttlcache/v3"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

var (
	coinbaseTx, _ = bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff08044c86041b020602ffffffff0100f2052a010000004341041b0e8c2567c12536aa13357b79a073dc4444acb83c4ec7a0e2f99dd7457516c5817242da796924ca4e99947d087fedf9ce467cb9f7c6287078f801df276fdf84ac00000000")

	txIDs = []string{
		"8c14f0db3df150123e6f3dbbf30f8b955a8249b62ac1d1ff16284aefa3d06d87", // Coinbase
		"fff2525b8931402dd09222c50775608f75787bd2b87e56995a7bdd30f79702c4",
		"6359f0868171b1d194cbee1af2f16ea598ae8fad666d9b012c8ed2b79a236ec4",
		"e9a66845e05d5abc0ad04ec80f774a7e585c6e8db975962d069a522137b80c1d",
	}

	merkleRoot, _ = chainhash.NewHashFromStr("f3e94742aca4b5ef85488dc37c06c3282295ffec960994b2c0d5ac2a25a95766")

	prevBlockHashStr = "000000000002d01c1fccc21636b607dfd930d31d01c3a62104612a1719011250"
	bitsStr          = "1b04864c"
)

func TestGetCatchupStatusPopulatesCurrentHeightWhenNotCatchingUp(t *testing.T) {
	suite := NewCatchupTestSuite(t)
	defer suite.Cleanup()

	suite.Server.isCatchingUp.Store(false)

	suite.MockBlockchain.
		On("GetBestBlockHeader", mock.Anything).
		Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 123, ID: 1}, nil).
		Once()

	resp, err := suite.Server.GetCatchupStatus(suite.Ctx, &blockvalidation_api.EmptyMessage{})
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.False(t, resp.IsCatchingUp)
	assert.Equal(t, uint32(123), resp.CurrentHeight)
}

func TestOneTransaction(t *testing.T) {
	var err error

	tSettings := test.CreateBaseTestSettings(t)

	subtrees := make([]*subtree.Subtree, 1)

	subtrees[0], err = subtree.NewTree(1)
	require.NoError(t, err)

	err = subtrees[0].AddCoinbaseNode()
	require.NoError(t, err)

	// blockValidationService, err := New(ulogger.TestLogger{}, nil, nil, nil, nil)
	// require.NoError(t, err)

	// this now needs to be here since we do not have the full subtrees in the Block struct
	// which is used in the CheckMerkleRoot function
	coinbaseHash := coinbaseTx.TxIDChainHash()

	subtrees[0].ReplaceRootNode(coinbaseHash, 0, uint64(coinbaseTx.Size())) //nolint:gosec

	subtreeHashes := make([]*chainhash.Hash, len(subtrees))

	for i, subTree := range subtrees {
		rootHash := subTree.RootHash()
		subtreeHashes[i], _ = chainhash.NewHash(rootHash[:])
	}

	merkleRootHash := coinbaseTx.TxIDChainHash()

	block, err := model.NewBlock(
		&model.BlockHeader{
			HashPrevBlock:  &chainhash.Hash{},
			HashMerkleRoot: merkleRootHash,
		},
		coinbaseTx,
		subtreeHashes,
		0, 0, 0, 0)
	require.NoError(t, err)

	ctx := context.Background()
	subtreeStore := memory.New()

	subtreeBytes, _ := subtrees[0].Serialize()
	_ = subtreeStore.Set(ctx, subtrees[0].RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)

	// loads the subtrees into the block
	err = block.GetAndValidateSubtrees(ctx, ulogger.TestLogger{}, subtreeStore, tSettings.Block.GetAndValidateSubtreesConcurrency)
	require.NoError(t, err)

	// err = blockValidationService.CheckMerkleRoot(block)
	err = block.CheckMerkleRoot(ctx)
	assert.NoError(t, err)
}

func TestTwoTransactions(t *testing.T) {
	coinbaseTx, _ := bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff07044c86041b0147ffffffff0100f2052a01000000434104ad3b4c6ee28cb0c438c87b4efe1c36e1e54c10efc690f24c2c02446def863c50e9bf482647727b415aa81b45d0f7aa42c2cb445e4d08f18b49c027b58b6b4041ac00000000")
	coinbaseTxID, _ := chainhash.NewHashFromStr("de2c2e8628ab837ceff3de0217083d9d5feb71f758a5d083ada0b33a36e1b30e")
	txid1, _ := chainhash.NewHashFromStr("89878bfd69fba52876e5217faec126fc6a20b1845865d4038c12f03200793f48")
	expectedMerkleRoot, _ := chainhash.NewHashFromStr("7a059188283323a2ef0e02dd9f8ba1ac550f94646290d0a52a586e5426c956c5")

	assert.Equal(t, coinbaseTxID, coinbaseTx.TxIDChainHash())

	var err error

	tSettings := test.CreateBaseTestSettings(t)

	subtrees := make([]*subtree.Subtree, 1)

	subtrees[0], err = subtree.NewTree(1)
	require.NoError(t, err)

	empty := &chainhash.Hash{}
	err = subtrees[0].AddNode(*empty, 0, 0)
	require.NoError(t, err)

	err = subtrees[0].AddNode(*txid1, 0, 0)
	require.NoError(t, err)

	// blockValidationService, err := New(ulogger.TestLogger{}, nil, nil, nil, nil)
	// require.NoError(t, err)

	// this now needs to be here since we do not have the full subtrees in the Block struct
	// which is used in the CheckMerkleRoot function
	coinbaseHash := coinbaseTx.TxIDChainHash()

	subtrees[0].ReplaceRootNode(coinbaseHash, 0, uint64(coinbaseTx.Size())) // nolint:gosec

	subtreeHashes := make([]*chainhash.Hash, len(subtrees))

	for i, subTree := range subtrees {
		rootHash := subTree.RootHash()
		subtreeHashes[i], _ = chainhash.NewHash(rootHash[:])
	}

	expectedMerkleRootHash, _ := chainhash.NewHash(expectedMerkleRoot.CloneBytes())
	block, err := model.NewBlock(
		&model.BlockHeader{
			HashPrevBlock:  &chainhash.Hash{},
			HashMerkleRoot: expectedMerkleRootHash,
		},
		coinbaseTx,
		subtreeHashes,
		0, 0, 0, 0)
	assert.NoError(t, err)

	ctx := context.Background()
	subtreeStore := memory.New()

	subtreeBytes, _ := subtrees[0].Serialize()
	_ = subtreeStore.Set(ctx, subtrees[0].RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)

	// loads the subtrees into the block
	err = block.GetAndValidateSubtrees(ctx, ulogger.TestLogger{}, subtreeStore, tSettings.Block.GetAndValidateSubtreesConcurrency)
	require.NoError(t, err)

	// err = blockValidationService.CheckMerkleRoot(block)
	err = block.CheckMerkleRoot(ctx)
	assert.NoError(t, err)
}

func TestMerkleRoot(t *testing.T) {
	var err error

	tSettings := test.CreateBaseTestSettings(t)

	subtrees := make([]*subtree.Subtree, 2)

	subtrees[0], err = subtree.NewTreeByLeafCount(2) // height = 1
	require.NoError(t, err)
	subtrees[1], err = subtree.NewTreeByLeafCount(2) // height = 1
	require.NoError(t, err)

	err = subtrees[0].AddCoinbaseNode()
	require.NoError(t, err)

	hash1, err := chainhash.NewHashFromStr(txIDs[1])
	require.NoError(t, err)
	err = subtrees[0].AddNode(*hash1, 1, 0)
	require.NoError(t, err)

	hash2, err := chainhash.NewHashFromStr(txIDs[2])
	require.NoError(t, err)
	err = subtrees[1].AddNode(*hash2, 1, 0)
	require.NoError(t, err)

	hash3, err := chainhash.NewHashFromStr(txIDs[3])
	require.NoError(t, err)
	err = subtrees[1].AddNode(*hash3, 1, 0)
	require.NoError(t, err)

	assert.Equal(t, txIDs[0], coinbaseTx.TxID())

	prevBlockHash, err := chainhash.NewHashFromStr(prevBlockHashStr)
	if err != nil {
		t.Fail()
	}

	bits, err := hex.DecodeString(bitsStr)
	if err != nil {
		t.Fail()
	}

	// this now needs to be here since we do not have the full subtrees in the Block struct
	// which is used in the CheckMerkleRoot function
	coinbaseHash := coinbaseTx.TxIDChainHash()

	subtrees[0].ReplaceRootNode(coinbaseHash, 0, uint64(coinbaseTx.Size())) //nolint:gosec

	ctx := context.Background()
	subtreeStore := memory.New()

	subtreeHashes := make([]*chainhash.Hash, len(subtrees))

	for i, subTree := range subtrees {
		rootHash := subTree.RootHash()
		subtreeHashes[i], _ = chainhash.NewHash(rootHash[:])

		subtreeBytes, _ := subTree.Serialize()
		_ = subtreeStore.Set(ctx, rootHash[:], fileformat.FileTypeSubtree, subtreeBytes)
	}

	nBits, _ := model.NewNBitFromSlice(bits)

	block, err := model.NewBlock(
		&model.BlockHeader{
			Version:        1,
			Timestamp:      1293623863,
			Nonce:          274148111,
			HashPrevBlock:  prevBlockHash,
			HashMerkleRoot: merkleRoot,
			Bits:           *nBits,
		},
		coinbaseTx,
		subtreeHashes,
		0, 0, 0, 0)
	assert.NoError(t, err)

	// blockValidationService, err := New(ulogger.TestLogger{}, nil, nil, nil, nil)
	// require.NoError(t, err)

	// loads the subtrees into the block
	err = block.GetAndValidateSubtrees(ctx, ulogger.TestLogger{}, subtreeStore, tSettings.Block.GetAndValidateSubtreesConcurrency)
	require.NoError(t, err)

	// err = blockValidationService.CheckMerkleRoot(block)
	err = block.CheckMerkleRoot(ctx)
	assert.NoError(t, err)
}

func TestTtlCache(t *testing.T) {
	cache := ttlcache.New[chainhash.Hash, bool]()

	// Ensure cleanup happens
	defer func() {
		done := make(chan struct{})
		go func() {
			cache.Stop()
			close(done)
		}()
		select {
		case <-done:
			// Successfully stopped
		case <-time.After(100 * time.Millisecond):
			// Timeout - cache might not have been started yet
		}
	}()

	for _, txID := range txIDs {
		hash, _ := chainhash.NewHashFromStr(txID)
		cache.Set(*hash, true, 1*time.Second)
	}

	go cache.Start()

	assert.Equal(t, 4, cache.Len())
	time.Sleep(2 * time.Second)
	assert.Equal(t, 0, cache.Len())
}

func TestBlockHeadersN(t *testing.T) {
	var catchupBlockHeaders []*model.BlockHeader
	for i := 997; i >= 0; i-- {
		catchupBlockHeaders = append(catchupBlockHeaders, &model.BlockHeader{
			Version:        uint32(i), // nolint:gosec
			HashPrevBlock:  &chainhash.Hash{},
			HashMerkleRoot: &chainhash.Hash{},
		})
	}

	// TODO: The batch creation logic has been refactored to use a different approach
	// These tests need to be updated to match the new implementation
	/*
		batchSize := 202
		batches := getBlockBatchGets(catchupBlockHeaders, batchSize)
		assert.Len(t, batches, 5)
		assert.Equal(t, 202, int(batches[0].size))
		assert.Equal(t, catchupBlockHeaders[201].String(), batches[0].hash.String())
		assert.Equal(t, 202, int(batches[1].size))
		assert.Equal(t, catchupBlockHeaders[403].String(), batches[1].hash.String())
		assert.Equal(t, 202, int(batches[2].size))
		assert.Equal(t, catchupBlockHeaders[605].String(), batches[2].hash.String())
		assert.Equal(t, 202, int(batches[3].size))
		assert.Equal(t, catchupBlockHeaders[807].String(), batches[3].hash.String())
		assert.Equal(t, 190, int(batches[4].size))
		assert.Equal(t, catchupBlockHeaders[997].String(), batches[4].hash.String())

		batchSize = 500
		batches = getBlockBatchGets(catchupBlockHeaders, batchSize)
		assert.Len(t, batches, 2)
		assert.Equal(t, 500, int(batches[0].size))
		assert.Equal(t, catchupBlockHeaders[499].String(), batches[0].hash.String())
		assert.Equal(t, 498, int(batches[1].size))
		assert.Equal(t, catchupBlockHeaders[997].String(), batches[1].hash.String())
	*/
}

// processBlockFoundBlockHex is a mainnet-shaped block at height 309 whose coinbase pays
// exactly the subsidy. Its parent is placed on-chain by newProcessBlockFoundHarness.
const processBlockFoundBlockHex = "010000000edfb8ccf30a17b7deae9c1f1a3dbbaeb1741ff5906192b921cbe7ece5ab380081caee50ec9ca9b5686bb6f71693a1c4284a269ab5f90d8662343a18e1a7200f52a83b66ffff00202601000001fdb1010001000000010000000000000000000000000000000000000000000000000000000000000000ffffffff17033501002f6d322d75732fc1eaad86485d9cc712818b47ffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a9141e7ee30c5c564b78533a44aae23bec1be188281d88ac00000000fd3501"

// newProcessBlockFoundHarness builds a Server whose only on-chain entry is the parent of
// the returned block, sitting at the honest position (block height - 1). The store is
// returned so callers can assert what was, or was not, persisted.
func newProcessBlockFoundHarness(ctx context.Context, t *testing.T) (*Server, *blockchain_store.MockStore, *model.Block) {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	// regtest SubsidyReductionInterval is 150, so use mainnet params — but with the
	// proof-of-work limit relaxed, because the fixture and the re-grind below use an
	// easy target that real mainnet params correctly reject (HasMetPowLimit).
	tSettings.ChainCfgParams = test.MainNetParamsForSyntheticPoW()

	blockBytes, err := hex.DecodeString(processBlockFoundBlockHex)
	require.NoError(t, err)

	parsedBlock, err := model.NewBlockFromBytes(blockBytes)
	require.NoError(t, err)

	// CheckHeaderContextual verifies the parent chain returned by GetBlockHeaders is
	// anchored at the block's parent by hash (issue 1467), so the parent stored on-chain
	// must genuinely hash to the block's HashPrevBlock. The fixture hex's parent hash has
	// no known preimage, so craft a real parent header first and re-anchor the fixture
	// block on it, re-grinding the (easy-target) nonce.
	parentHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  &chainhash.Hash{},
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      parsedBlock.Header.Timestamp - 600,
		Bits:           parsedBlock.Header.Bits,
		Nonce:          0,
	}

	blockHeader := &model.BlockHeader{
		Version:        parsedBlock.Header.Version,
		HashPrevBlock:  parentHeader.Hash(),
		HashMerkleRoot: parsedBlock.Header.HashMerkleRoot,
		Timestamp:      parsedBlock.Header.Timestamp,
		Bits:           parsedBlock.Header.Bits,
		Nonce:          0,
	}

	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		require.Less(t, blockHeader.Nonce, uint32(10_000_000), "could not grind a nonce meeting the easy target")
		blockHeader.Nonce++
	}

	block, err := model.NewBlock(blockHeader, parsedBlock.CoinbaseTx, parsedBlock.Subtrees, parsedBlock.TransactionCount, parsedBlock.SizeInBytes, parsedBlock.Height, 0)
	require.NoError(t, err)

	blockchainStore := blockchain_store.NewMockStore()
	blockchainStore.BlockExists[*block.Header.HashPrevBlock] = true
	// processBlockFound settles block.Height against the parent header, so the parent must
	// be resolvable at parent height = block.Height - 1 (deriveBlockHeight). The MockStore's
	// GetBlockHeaders walk chases HashPrevBlock until a hash is absent from the Blocks map,
	// so it terminates at the parent (its own parent, the zero hash, is absent).
	parentOnChain := &model.Block{
		Header: parentHeader,
		Height: block.Height - 1,
	}
	blockchainStore.Blocks[*block.Header.HashPrevBlock] = parentOnChain

	// A node ingesting this block has the parent as its tip. Without a best block the
	// store reports "no best block set", and the below-checkpoint difficulty skip
	// fails closed (correctly — it cannot show the node is still building the
	// certified prefix), which sends the test down the expected-nBits path the mock
	// cannot serve 144-deep ancestors for.
	blockchainStore.BestBlock = parentOnChain

	logger := ulogger.NewErrorTestLogger(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

	txStore := memory.New()

	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockchainStore, nil, utxoStore)
	require.NoError(t, err)

	kafkaConsumerClient := &kafka.KafkaConsumerGroup{}

	subtreeStore := memory.New()
	tSettings.GlobalBlockHeightRetention = uint32(1)

	s := New(ulogger.TestLogger{}, tSettings, nil, txStore, utxoStore, nil, blockchainClient, kafkaConsumerClient, nil, nil)
	s.blockValidation = NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, nil)

	return s, blockchainStore, block
}

func Test_Server_processBlockFound(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s, _, block := newProcessBlockFoundHarness(ctx, t)

	err := s.processBlockFound(context.Background(), block.Hash(), "", "legacy", false, block)
	require.NoError(t, err)
}

// Test_Server_processBlockFound_BoundsPeerFetchDeadline covers ChiR2 from the #1741 review:
// processBlockFound's fetch path runs on the block-processing worker's service-lifetime
// context, which carries no deadline of its own. Before wrapping the fetchSingleBlock call in
// an explicit context.WithTimeout, DoHTTPRequestBodyReader's own default-timeout fallback
// (used since bitcoin-sv/teranode#4742 in place of the old io.ReadAll-based DoHTTPRequest)
// would silently apply http_streaming_timeout (600 s in settings.conf) instead of the 30 s budget every
// sibling fetchSingleBlock call site sets explicitly - a 20x wider window for a hostile or
// slow peer. Assert the peer HTTP request actually carries a deadline no wider than that
// budget, not just that the fetch succeeds.
func Test_Server_processBlockFound_BoundsPeerFetchDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s, _, block := newProcessBlockFoundHarness(ctx, t)

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()

	var sawDeadline bool
	var remaining time.Duration

	httpmock.RegisterResponder(
		"GET",
		"http://test-peer/block/"+block.Hash().String(),
		func(req *http.Request) (*http.Response, error) {
			deadline, ok := req.Context().Deadline()
			sawDeadline = ok

			if ok {
				remaining = time.Until(deadline)
			}

			blockBytes, err := block.Bytes()
			require.NoError(t, err)

			return httpmock.NewBytesResponse(200, blockBytes), nil
		},
	)

	// No useBlock argument here, unlike every other processBlockFound test in this file: this
	// is the one exercising the actual fetchSingleBlock HTTP path rather than bypassing it.
	err := s.processBlockFound(context.Background(), block.Hash(), "peerA", "http://test-peer", false)
	require.NoError(t, err)

	require.True(t, sawDeadline, "peer block fetch must run under a bounded context deadline, not an unbounded one")
	require.Greater(t, remaining, time.Duration(0))
	require.LessOrEqual(t, remaining, peerBlockFetchTimeout+time.Second, "peer fetch deadline must not silently widen to the http_streaming_timeout fallback")
}

// Test_Server_processBlockFound_SettlesPeerSuppliedHeight pins the height settlement at the
// funnel itself, not just the deriveBlockHeight helper in isolation. block.Height is a varint
// in the block body and is not covered by the header hash, so on the peer-fetched route it is
// whatever the peer wrote. processBlockFound must overwrite it from the on-chain parent before
// any consumer reads it — the checkpoint guard, the difficulty skip, block-assembly gating and
// the coinbase subsidy all key off that field.
//
// Without these cases, dropping the `block.Height = settledHeight` write-back leaves every
// other test in the package passing.
func Test_Server_processBlockFound_SettlesPeerSuppliedHeight(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	t.Run("zeroed wire height is settled from the parent", func(t *testing.T) {
		s, _, block := newProcessBlockFoundHarness(ctx, t)
		honestHeight := block.Height

		// An honest peer may leave the field empty; the block must still arrive downstream
		// carrying the derived height, otherwise the checkpoint guard reads 0 and no
		// checkpoint ever matches.
		block.Height = 0

		err := s.processBlockFound(context.Background(), block.Hash(), "", "legacy", false, block)
		require.NoError(t, err)
		require.Equal(t, honestHeight, block.Height, "settled height must be written back onto the block")
	})

	t.Run("spoofed checkpoint height is rejected without being persisted", func(t *testing.T) {
		s, blockchainStore, block := newProcessBlockFoundHarness(ctx, t)

		// The attack the guard exists for: declare the height of a real mainnet checkpoint
		// while the parent sits at 308, so the block would reach the checkpoint guard and the
		// difficulty skip claiming a height it does not hold.
		block.Height = 11111

		err := s.processBlockFound(context.Background(), block.Hash(), "", "legacy", false, block)
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrBlockInvalid))
		require.Contains(t, err.Error(), "peer-inconsistent height")

		// Rejected at the funnel, ahead of storeInvalidBlock. This is the converse hazard: a
		// peer must not be able to get a block persisted invalid by lying about its height,
		// because checkParentInvalid would then cascade that verdict to every descendant.
		persisted, err := blockchainStore.GetBlockExists(ctx, block.Hash())
		require.NoError(t, err)
		require.False(t, persisted, "a height-spoofed block must not be persisted at all")
	})
}

// TestServer_processBlockNotifyHasTTL guards against regressing to a TTL-less
// processBlockNotify cache. Entries are normally removed by explicit Delete when
// catchup completes or fails, but a missed Delete on any error/early-return branch
// would leak the entry permanently unless a TTL acts as a safety net. Setting with
// ttlcache.DefaultTTL must therefore resolve to a real expiry, not 0 (no expiry).
func TestServer_processBlockNotifyHasTTL(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams = &chaincfg.MainNetParams

	s := New(ulogger.TestLogger{}, tSettings, nil, nil, nil, nil, nil, nil, nil, nil)

	var hash chainhash.Hash
	item := s.processBlockNotify.Set(hash, true, ttlcache.DefaultTTL)

	require.False(t, item.ExpiresAt().IsZero(), "processBlockNotify entry must have an expiry so missed Delete paths cannot leak it")
	require.True(t, item.ExpiresAt().After(time.Now()), "processBlockNotify entry expiry must be in the future")
}

// TestServer_processBlockNotifyDoesNotTouchOnHit pins the companion property to the
// TTL above: the safety-net expiry only helps if reads cannot keep pushing it out.
// The enqueue gate in addBlockToPriorityQueue reads this entry on every duplicate
// announcement of an in-flight block, so with touch-on-hit a peer that keeps
// announcing would hold the suppression open indefinitely and the TTL would never
// fire. blockCatchupAttempts already disables touch-on-hit for the same reason.
func TestServer_processBlockNotifyDoesNotTouchOnHit(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams = &chaincfg.MainNetParams

	s := New(ulogger.TestLogger{}, tSettings, nil, nil, nil, nil, nil, nil, nil, nil)

	var hash chainhash.Hash
	originalExpiry := s.processBlockNotify.Set(hash, true, ttlcache.DefaultTTL).ExpiresAt()

	// Any non-zero gap is enough: touch-on-hit recomputes the expiry from "now", so a
	// read after the clock has moved would push it out measurably.
	time.Sleep(10 * time.Millisecond)

	item := s.processBlockNotify.Get(hash)
	require.NotNil(t, item, "entry must still be present")
	require.Equal(t, originalExpiry, item.ExpiresAt(), "reads must not extend the suppression window")
}

func TestServer_processBlockFoundChannel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.UseCatchupWhenBehind = true
	tSettings.ChainCfgParams = &chaincfg.MainNetParams

	blockHex := "010000000edfb8ccf30a17b7deae9c1f1a3dbbaeb1741ff5906192b921cbe7ece5ab380081caee50ec9ca9b5686bb6f71693a1c4284a269ab5f90d8662343a18e1a7200f52a83b66ffff00202601000001fdb1010001000000010000000000000000000000000000000000000000000000000000000000000000ffffffff17033501002f6d322d75732fc1eaad86485d9cc712818b47ffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a9141e7ee30c5c564b78533a44aae23bec1be188281d88ac00000000fd3501"
	blockBytes, err := hex.DecodeString(blockHex)
	require.NoError(t, err)

	block, err := model.NewBlockFromBytes(blockBytes)
	require.NoError(t, err)

	httpmock.ActivateNonDefault(util.HTTPClient())
	httpmock.RegisterResponder(
		"GET",
		`=~^/block/[a-z0-9]+\z`,
		httpmock.NewBytesResponder(200, blockBytes),
	)

	defer func() {
		httpmock.Deactivate()
	}()

	blockchainStore := blockchain_store.NewMockStore()
	blockchainStore.BlockExists[*block.Header.HashPrevBlock] = true
	// Set up a best block so the blockchain client can subscribe
	blockchainStore.BestBlock = &model.Block{
		Header: block.Header,
		Height: 1,
	}

	logger := ulogger.NewErrorTestLogger(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

	txStore := memory.New()
	subtreeStore := memory.New()

	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockchainStore, nil, utxoStore)
	require.NoError(t, err)

	kafkaConsumerClient := &kafka.KafkaConsumerGroup{}

	s := New(ulogger.TestLogger{}, tSettings, nil, txStore, utxoStore, nil, blockchainClient, kafkaConsumerClient, nil, nil)
	s.blockValidation = NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, nil)

	blockFound := processBlockFound{
		hash:    block.Hash(),
		baseURL: "http://localhost:8080",
	}
	for i := 0; i < 10; i++ {
		s.blockFoundCh <- blockFound
	}

	err = s.processBlockFoundChannel(ctx, blockFound)
	require.NoError(t, err)

	// should have put something on the catchup channel
	assert.Len(t, s.catchupCh, 1)
}

func TestServer_catchup(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.CatchupConcurrency = 1

	baseURL := "http://test.com"

	t.Run("catchup", func(t *testing.T) {
		// Create a sub-context for this test that gets cancelled when test ends
		testCtx, testCancel := context.WithCancel(ctx)
		defer testCancel()

		tSettings := test.CreateBaseTestSettings(t)
		tSettings.GlobalBlockHeightRetention = uint32(0)
		tSettings.ChainCfgParams.CoinbaseMaturity = 100
		tSettings.BlockValidation.SecretMiningThreshold = 100

		// Setup
		mockBlockchainStore := blockchain_store.NewMockStore()
		mockBlockchainClient, err := blockchain.NewLocalClient(logger, tSettings, mockBlockchainStore, nil, nil)
		require.NoError(t, err)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		if err != nil {
			panic(err)
		}

		utxoStore, err := sql.New(testCtx, logger, tSettings, utxoStoreURL)
		if err != nil {
			panic(err)
		}
		t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

		_ = utxoStore.SetBlockHeight(100)

		subtreeStore := blobmemory.New()

		testAFCfg := adaptivefetch.DefaultConfig()
		testAFCfg.BootstrapMode = adaptivefetch.ModePessimistic
		testAF, err := adaptivefetch.New(testAFCfg, "test", prometheus.NewRegistry())
		require.NoError(t, err)
		require.NotNil(t, testAF)

		server := &Server{
			logger:              logger,
			settings:            tSettings,
			blockchainClient:    mockBlockchainClient,
			utxoStore:           utxoStore,
			processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
			catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
			headerChainCache:    catchup.NewHeaderChainCache(logger),
			subtreeStore:        subtreeStore,
			adaptiveFetch:       testAF,
		}
		server.fetchSubtreeDataForBlockFn = server.fetchSubtreeDataForBlock

		// Create a chain of test blocks
		blocks := testhelpers.CreateTestBlockChain(t, 100)

		// Set the Height field for each block
		for i, block := range blocks {
			block.Height = uint32(i)
		}
		lastBlock := blocks[len(blocks)-1]

		// Mark first 50 blocks as existing
		for i := 0; i < 50; i++ {
			_, _, err = mockBlockchainStore.StoreBlock(ctx, blocks[i], "test")
			require.NoError(t, err)
		}

		// Set the best block to the last stored block (block 49)
		mockBlockchainStore.BestBlock = blocks[49]
		// Start subscription readers only after the mock's best block is set.
		server.blockValidation = NewBlockValidation(testCtx, logger, tSettings, mockBlockchainClient, subtreeStore, nil, nil, nil, nil)

		// Build headers response - should include common ancestor (block 49) and new blocks (50-99)
		// Headers should be in order from oldest to newest
		headers := make([]byte, 0, 51*80) // 51 headers * 80 bytes each

		// Include the common ancestor (last existing block)
		commonAncestor := blocks[49]
		headers = append(headers, commonAncestor.Header.Bytes()...)

		// Then add all new blocks (50-99)
		for _, block := range blocks[50:] {
			headerBytes := block.Header.Bytes()
			headers = append(headers, headerBytes...)
		}

		// Setup HTTP mocks
		httpmock.ActivateNonDefault(util.HTTPClient())
		defer httpmock.DeactivateAndReset()

		// Register responder for headers_from_common_ancestor with regex to match any hash and query params
		httpmock.RegisterResponder("GET",
			`=~^http://test\.com/headers_from_common_ancestor/.*`,
			func(req *http.Request) (*http.Response, error) {
				t.Logf("headers_from_common_ancestor request: %s", req.URL.String())
				t.Logf("Returning %d bytes of headers", len(headers))
				return httpmock.NewBytesResponse(200, headers), nil
			})

		// Register responder for blocks endpoint
		httpmock.RegisterResponder("GET",
			`=~^http://test\.com/blocks/.*`,
			func(req *http.Request) (*http.Response, error) {
				t.Logf("blocks request: %s", req.URL.String())

				// Parse the requested block hash from the URL
				parts := strings.Split(req.URL.Path, "/")
				if len(parts) < 3 {
					return httpmock.NewStringResponse(400, "Invalid URL"), nil
				}
				requestedHash := parts[2]

				// Find the starting block
				var startIdx = -1
				for i, block := range blocks {
					if block.Hash().String() == requestedHash {
						startIdx = i
						break
					}
				}

				if startIdx == -1 {
					t.Logf("Block not found: %s", requestedHash)
					return httpmock.NewStringResponse(404, "Block not found"), nil
				}

				// Parse the 'n' parameter to determine how many blocks to return
				n := 100
				if nParam := req.URL.Query().Get("n"); nParam != "" {
					if parsedN, err := strconv.Atoi(nParam); err == nil {
						n = parsedN
					}
				}

				t.Logf("Returning blocks from index %d, count %d", startIdx, n)

				// Collect the requested blocks in reverse order (newest first)
				// The server expects blocks to be returned newest-first
				var responseBytes []byte
				actualCount := 0

				// Start from the requested block and go backwards
				for i := startIdx; i >= 0 && actualCount < n; i-- {
					blockBytes, err := blocks[i].Bytes()
					require.NoError(t, err)
					responseBytes = append(responseBytes, blockBytes...)
					actualCount++
				}

				t.Logf("Actually returning %d blocks", actualCount)

				return httpmock.NewBytesResponse(200, responseBytes), nil
			})

		err = server.catchup(ctx, lastBlock, "test-peer-001", baseURL)
		require.NoError(t, err)
	})
}

// Helper functions

func createTestBlock(t *testing.T) *model.Block {
	t.Helper()

	nBits, err := model.NewNBitFromSlice([]byte{0x1b, 0x04, 0x86, 0x4c})
	require.NoError(t, err)

	header := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  &chainhash.Hash{},
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      uint32(time.Now().Unix()), // nolint:gosec
		Bits:           *nBits,
		Nonce:          2083236893,
	}

	block := &model.Block{
		Header: header,
	}

	return block
}

func createServerTestBlockChain(t *testing.T, numBlocks int) []*model.Block {
	t.Helper()

	nBits, err := model.NewNBitFromSlice([]byte{0x1b, 0x04, 0x86, 0x4c})
	require.NoError(t, err)

	blocks := make([]*model.Block, numBlocks)

	// Initialize with a proper genesis block hash
	prevHash, err := chainhash.NewHashFromStr("0000000000000000000000000000000000000000000000000000000000000000")
	require.NoError(t, err)

	for i := 0; i < numBlocks; i++ {
		// Create a unique merkle root hash for each block
		merkleRoot := chainhash.Hash{}
		merkleRoot[0] = byte(i) // Make each merkle root unique
		merkleRoot[1] = byte(i >> 8)
		merkleRoot[2] = byte(i >> 16)
		merkleRoot[3] = byte(i >> 24)

		header := &model.BlockHeader{
			Version:        1,
			HashPrevBlock:  prevHash,
			HashMerkleRoot: &merkleRoot,
			Timestamp:      uint32(time.Now().Unix()), // nolint:gosec
			Bits:           *nBits,
			Nonce:          uint32(2083236893 + i), // nolint:gosec
		}

		testCoinbaseTx := coinbaseTx.Clone()
		testCoinbaseTx.Outputs[0].Satoshis = 2500000000

		block := &model.Block{
			Header:     header,
			Height:     uint32(i), // nolint:gosec
			CoinbaseTx: testCoinbaseTx,
		}

		blocks[i] = block

		// Update prevHash for next block using the actual hash of this block
		prevHash = header.Hash()
	}

	return blocks
}

func TestServer_blockHandler_processBlockFound_happyPath(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tSettings := test.CreateBaseTestSettings(t)

	blocks := testhelpers.CreateTestBlockChain(t, 3)
	testBlock := blocks[2]
	hashStr := testBlock.Hash().String()
	url := "http://localhost:8080"

	blockFoundCh := make(chan processBlockFound, 10)

	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	mockBlockchain := &blockchain.Mock{}
	mockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)
	subChan := make(chan *blockchain_api.Notification, 1)
	mockBlockchain.On("Subscribe", mock.Anything, mock.Anything).Return(subChan, nil)
	mockBlockchain.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchain.On("AddBlock", mock.Anything, testBlock, mock.Anything, mock.Anything).Return(nil)
	mockBlockchain.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{1}, nil)
	mockBlockchain.On("InvalidateBlock", mock.Anything, testBlock.Hash()).Return([]chainhash.Hash{}, nil)
	mockBlockchain.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchain.On("GetBlocksSubtreesNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{testBlock.Header}, []*model.BlockHeaderMeta{{Height: 100}}, nil)
	mockBlockchain.On("SetBlockSubtreesSet", mock.Anything, mock.Anything).Return(nil)
	mockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 100}, nil)

	bv := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, mockBlockchain, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)

	server := &Server{
		logger:              ulogger.TestLogger{},
		settings:            tSettings,
		blockValidation:     bv,
		blockFoundCh:        blockFoundCh,
		stats:               gocore.NewStat("test"),
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
	}

	kafkaMsg := &kafkamessage.KafkaBlockTopicMessage{
		Hash: hashStr,
		URL:  url,
	}

	go func() {
		found := <-blockFoundCh
		hash, err := chainhash.NewHashFromStr(hashStr)
		require.NoError(t, err)
		assert.Equal(t, hash.String(), found.hash.String())
		assert.Equal(t, url, found.baseURL)
		assert.Nil(t, found.reply) // no reply: the Kafka consumer must not wait for validation
	}()

	err := server.blockHandler(context.Background(), kafkaMsg)
	assert.NoError(t, err)
}

func Test_HealthLiveness(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	// Create a minimal server with just enough setup for health checks
	server := &Server{
		logger:              logger,
		settings:            tSettings,
		kafkaConsumerClient: nil, // Tests may not set this
		blockchainClient:    nil,
		subtreeStore:        nil,
		txStore:             nil,
		utxoStore:           nil,
	}

	status, msg, err := server.Health(ctx, true)
	require.Equal(t, http.StatusOK, status)
	require.NoError(t, err)
	require.Equal(t, "OK", msg)
}

func Test_HealthReadiness(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	// Clear the default addresses since we're not starting the servers in tests
	tSettings.BlockValidation.GRPCListenAddress = ""

	// Use actual in-memory stores that have proper health methods
	utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	// Create mock blockchain client
	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("Health", mock.Anything, false).Return(http.StatusOK, "OK", nil)
	// Mock FSM state check
	fsmState := blockchain_api.FSMStateType_RUNNING
	mockBlockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&fsmState, nil)

	server := &Server{
		logger:              logger,
		settings:            tSettings,
		kafkaConsumerClient: nil, // Tests may not set this
		blockchainClient:    mockBlockchainClient,
		subtreeStore:        subtreeStore,
		txStore:             txStore,
		utxoStore:           utxoStore,
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
	}

	status, msg, err := server.Health(ctx, false)
	require.Equal(t, http.StatusOK, status)
	require.NoError(t, err)

	// Parse and validate JSON response
	var jsonMsg map[string]interface{}
	err = json.Unmarshal([]byte(msg), &jsonMsg)
	require.NoError(t, err, "Message should be valid JSON")
	require.Contains(t, jsonMsg, "status", "JSON should contain 'status' field")
	require.Contains(t, jsonMsg, "dependencies", "JSON should contain 'dependencies' field")
}

func Test_HealthReadiness_UnhealthyDependency(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	// Use actual in-memory stores that have proper health methods
	utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	// Create mock dependencies with one unhealthy
	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("Health", mock.Anything, false).Return(http.StatusServiceUnavailable, "Blockchain service unavailable", nil)
	// Mock FSM state check
	fsmState := blockchain_api.FSMStateType_RUNNING
	mockBlockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&fsmState, nil)

	server := &Server{
		logger:              logger,
		settings:            tSettings,
		kafkaConsumerClient: nil,
		blockchainClient:    mockBlockchainClient,
		subtreeStore:        subtreeStore,
		txStore:             txStore,
		utxoStore:           utxoStore,
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
	}

	status, msg, err := server.Health(ctx, false)
	require.Equal(t, http.StatusServiceUnavailable, status)
	require.NoError(t, err)
	require.Contains(t, msg, "Blockchain service unavailable")
}

func Test_HealthGRPC(t *testing.T) {
	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	// Use actual in-memory stores that have proper health methods
	utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	// Create mock dependencies
	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("Health", mock.Anything, false).Return(http.StatusOK, "OK", nil)
	// Mock FSM state check
	fsmState := blockchain_api.FSMStateType_RUNNING
	mockBlockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&fsmState, nil)

	server := &Server{
		logger:              logger,
		settings:            tSettings,
		kafkaConsumerClient: nil,
		blockchainClient:    mockBlockchainClient,
		subtreeStore:        subtreeStore,
		txStore:             txStore,
		utxoStore:           utxoStore,
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
	}

	response, err := server.HealthGRPC(ctx, &blockvalidation_api.EmptyMessage{})
	require.NoError(t, err)
	require.NotNil(t, response)
	require.True(t, response.Ok)
	require.NotNil(t, response.Timestamp)

	// Validate details contain JSON
	var details map[string]interface{}
	err = json.Unmarshal([]byte(response.Details), &details)
	require.NoError(t, err)
	require.Contains(t, details, "status")
	require.Contains(t, details, "dependencies")
}

func Test_HealthGRPC_Unhealthy(t *testing.T) {
	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	// Use actual in-memory stores that have proper health methods
	utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	// Create mock dependencies with one unhealthy
	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("Health", mock.Anything, false).Return(http.StatusServiceUnavailable, "Blockchain service unavailable", nil)
	// Mock FSM state check
	fsmState := blockchain_api.FSMStateType_RUNNING
	mockBlockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&fsmState, nil)

	server := &Server{
		logger:              logger,
		settings:            tSettings,
		kafkaConsumerClient: nil,
		blockchainClient:    mockBlockchainClient,
		subtreeStore:        subtreeStore,
		txStore:             txStore,
		utxoStore:           utxoStore,
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
	}

	response, err := server.HealthGRPC(ctx, &blockvalidation_api.EmptyMessage{})
	require.NoError(t, err)
	require.NotNil(t, response)
	require.False(t, response.Ok)
	require.NotNil(t, response.Timestamp)
	require.Contains(t, response.Details, "Blockchain service unavailable")
}

// Mock kafka consumer for testing is now in mock.go

func (m *mockKafkaConsumer) PauseAll() {
	m.Called()
}

func (m *mockKafkaConsumer) ResumeAll() {
	m.Called()
}

func Test_Start(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	// Use actual in-memory stores
	utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	// Create mock blockchain client
	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("WaitUntilFSMTransitionFromIdleState", mock.Anything).Return(nil)
	// Start launches a best-effort goroutine that waits for FSM RUNNING to arm
	// the adaptive-fetch gate; stub it (Maybe — it races with shutdown).
	mockBlockchainClient.On("WaitForFSMtoTransitionToGivenState", mock.Anything, mock.Anything).Return(nil).Maybe()

	// Create mock kafka consumer
	mockKafkaConsumer := &mockKafkaConsumer{}
	mockKafkaConsumer.On("Start", mock.Anything, mock.Anything, mock.Anything).Return()

	server := &Server{
		logger:              logger,
		settings:            tSettings,
		kafkaConsumerClient: mockKafkaConsumer,
		blockchainClient:    mockBlockchainClient,
		subtreeStore:        subtreeStore,
		txStore:             txStore,
		utxoStore:           utxoStore,
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
	}

	// Create a context with quick timeout since Start() blocks on GRPC server
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	readyCh := make(chan struct{})
	err := server.Start(ctx, readyCh)
	// The error might be nil if the context cancels quickly before the GRPC server fully starts
	// or an error if port binding fails
	if err != nil {
		// If we get an error, it should be context related or port binding
		assert.True(t, strings.Contains(err.Error(), "context") || strings.Contains(err.Error(), "address already in use"),
			"Expected context cancellation or port binding error, got: %v", err)
	}
	mockBlockchainClient.AssertExpectations(t)
}

func Test_Start_FSMTransitionError(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	// Clear the gRPC listen address to prevent port conflicts during testing
	tSettings.BlockValidation.GRPCListenAddress = ""

	// Create mock blockchain client that returns error
	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("WaitUntilFSMTransitionFromIdleState", mock.Anything).Return(errors.New(errors.ERR_BLOCK_NOT_FOUND, "FSM not ready"))
	mockBlockchainClient.On("WaitForFSMtoTransitionToGivenState", mock.Anything, mock.Anything).Return(nil).Maybe()

	// set the GRPC listen address to a random local port to avoid conflicts during testing
	tSettings.BlockValidation.GRPCListenAddress = "localhost:0"

	server := &Server{
		logger:           logger,
		settings:         tSettings,
		blockchainClient: mockBlockchainClient,
	}

	readyCh := make(chan struct{})
	err := server.Start(ctx, readyCh)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "FSM not ready")
	mockBlockchainClient.AssertExpectations(t)
}

// Test_Start_FSMContextCancellation verifies graceful shutdown handling when
// the context is cancelled during the FSM wait. The error must be returned
// (not swallowed) and must be a context error so the service manager can
// distinguish it from a real failure.
func Test_Start_FSMContextCancellation(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.GRPCListenAddress = ""

	mockBlockchainClient := &blockchain.Mock{}
	mockBlockchainClient.On("WaitUntilFSMTransitionFromIdleState", mock.Anything).Return(context.Canceled)
	mockBlockchainClient.On("WaitForFSMtoTransitionToGivenState", mock.Anything, mock.Anything).Return(nil).Maybe()

	tSettings.BlockValidation.GRPCListenAddress = "localhost:0"

	server := &Server{
		logger:           logger,
		settings:         tSettings,
		blockchainClient: mockBlockchainClient,
	}

	readyCh := make(chan struct{})
	err := server.Start(ctx, readyCh)

	require.Error(t, err)
	require.True(t, errors.IsContextError(err), "expected context error, got %v", err)
	mockBlockchainClient.AssertExpectations(t)
}

func Test_Stop(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	// Create mock kafka consumer
	mockKafkaConsumer := &mockKafkaConsumer{}
	mockKafkaConsumer.On("Close").Return(nil)

	server := &Server{
		logger:              logger,
		settings:            tSettings,
		kafkaConsumerClient: mockKafkaConsumer,
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
	}

	// Start the ttl caches so we can stop them
	go server.processBlockNotify.Start()
	go server.catchupAlternatives.Start()
	time.Sleep(10 * time.Millisecond) // Give them time to start

	err := server.Stop(ctx)
	require.NoError(t, err)
	mockKafkaConsumer.AssertExpectations(t)
}

func Test_Stop_KafkaCloseError(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	// Create mock kafka consumer that returns error
	mockKafkaConsumer := &mockKafkaConsumer{}
	mockKafkaConsumer.On("Close").Return(errors.New(errors.ERR_NETWORK_ERROR, "failed to close kafka"))

	server := &Server{
		logger:              logger,
		settings:            tSettings,
		kafkaConsumerClient: mockKafkaConsumer,
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
	}

	// Start the ttl caches so we can stop them
	go server.processBlockNotify.Start()
	go server.catchupAlternatives.Start()
	time.Sleep(10 * time.Millisecond) // Give them time to start

	err := server.Stop(ctx)
	require.NoError(t, err) // Stop doesn't return the kafka error
	mockKafkaConsumer.AssertExpectations(t)
}

func Test_BlockFound(t *testing.T) {
	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	// Create test hash
	hash := chainhash.HashH([]byte("test block"))
	hashBytes := hash.CloneBytes()

	t.Run("block already exists", func(t *testing.T) {
		bv := &BlockValidation{
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
		}
		defer bv.blockExistsCache.Stop()

		// Mark block as existing
		err := bv.SetBlockExists(&hash)
		require.NoError(t, err)

		server := &Server{
			logger:          logger,
			settings:        tSettings,
			blockValidation: bv,
			stats:           gocore.NewStat("test"),
		}

		req := &blockvalidation_api.BlockFoundRequest{
			Hash:    hashBytes,
			BaseUrl: "http://test.com",
		}

		resp, err := server.BlockFound(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)
	})

	t.Run("new block without wait", func(t *testing.T) {
		mockBlockchainClient := &blockchain.Mock{}
		mockBlockchainClient.On("GetBlockExists", mock.Anything, &hash).Return(false, nil)

		bv := &BlockValidation{
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			blockchainClient:              mockBlockchainClient,
		}
		defer bv.blockExistsCache.Stop()

		server := &Server{
			logger:              logger,
			settings:            tSettings,
			blockValidation:     bv,
			blockFoundCh:        make(chan processBlockFound, 10),
			stats:               gocore.NewStat("test"),
			processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
			catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		}

		req := &blockvalidation_api.BlockFoundRequest{
			Hash:           hashBytes,
			BaseUrl:        "http://test.com",
			WaitToComplete: false,
		}

		resp, err := server.BlockFound(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)

		// Give the goroutine time to add to the channel
		time.Sleep(10 * time.Millisecond)

		// Check that block was queued
		require.Equal(t, 1, len(server.blockFoundCh))
		blockFound := <-server.blockFoundCh
		require.Equal(t, hash.String(), blockFound.hash.String())
		require.Equal(t, "http://test.com", blockFound.baseURL)
		require.Nil(t, blockFound.reply)
	})

	t.Run("new block with wait - success", func(t *testing.T) {
		mockBlockchainClient := &blockchain.Mock{}
		mockBlockchainClient.On("GetBlockExists", mock.Anything, &hash).Return(false, nil)

		bv := &BlockValidation{
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			blockchainClient:              mockBlockchainClient,
		}
		defer bv.blockExistsCache.Stop()

		server := &Server{
			logger:              logger,
			settings:            tSettings,
			blockValidation:     bv,
			blockFoundCh:        make(chan processBlockFound, 10),
			stats:               gocore.NewStat("test"),
			processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
			catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		}

		req := &blockvalidation_api.BlockFoundRequest{
			Hash:           hashBytes,
			BaseUrl:        "http://test.com",
			WaitToComplete: true,
		}

		// Process the block in a goroutine
		go func() {
			time.Sleep(10 * time.Millisecond) // Small delay
			blockFound := <-server.blockFoundCh
			require.NotNil(t, blockFound.reply)
			blockFound.reply.answer(nil) // Signal success
		}()

		resp, err := server.BlockFound(ctx, req)
		require.NoError(t, err)
		require.NotNil(t, resp)
	})

	t.Run("new block with wait - error", func(t *testing.T) {
		mockBlockchainClient := &blockchain.Mock{}
		mockBlockchainClient.On("GetBlockExists", mock.Anything, &hash).Return(false, nil)

		bv := &BlockValidation{
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			blockchainClient:              mockBlockchainClient,
		}
		defer bv.blockExistsCache.Stop()

		server := &Server{
			logger:              logger,
			settings:            tSettings,
			blockValidation:     bv,
			blockFoundCh:        make(chan processBlockFound, 10),
			stats:               gocore.NewStat("test"),
			processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
			catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		}

		req := &blockvalidation_api.BlockFoundRequest{
			Hash:           hashBytes,
			BaseUrl:        "http://test.com",
			WaitToComplete: true,
		}

		// Process the block in a goroutine
		go func() {
			time.Sleep(10 * time.Millisecond) // Small delay
			blockFound := <-server.blockFoundCh
			require.NotNil(t, blockFound.reply)
			blockFound.reply.answer(errors.New(errors.ERR_BLOCK_NOT_FOUND, "validation failed"))
		}()

		resp, err := server.BlockFound(ctx, req)
		require.Error(t, err)
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "validation failed")
	})

	t.Run("invalid hash", func(t *testing.T) {
		server := &Server{
			logger:   logger,
			settings: tSettings,
			stats:    gocore.NewStat("test"),
		}

		req := &blockvalidation_api.BlockFoundRequest{
			Hash:    []byte("invalid"), // Too short to be a valid hash
			BaseUrl: "http://test.com",
		}

		resp, err := server.BlockFound(ctx, req)
		require.Error(t, err)
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "failed to create hash from bytes")
	})
}

func Test_ProcessBlock(t *testing.T) {
	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	// Create a test block
	block := createTestBlock(t)
	blockBytes, err := block.Bytes()
	require.NoError(t, err)

	// The mock reports no block as stored, so the parent is missing and the default "legacy"
	// baseURL is refused rather than diverted to catch-up (bitcoin-sv/teranode#4973).
	t.Run("legacy block with height provided and missing parent is refused", func(t *testing.T) {
		// Use actual in-memory stores
		utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
		defer deferFunc()

		mockBlockchainClient := &blockchain.Mock{}

		bv := &BlockValidation{
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			logger:                        logger,
			settings:                      tSettings,
			blockchainClient:              mockBlockchainClient,
			subtreeStore:                  subtreeStore,
			txStore:                       txStore,
			utxoStore:                     utxoStore,
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			stats:                         gocore.NewStat("test"),
		}
		defer bv.blockExistsCache.Stop()

		server := &Server{
			logger:              logger,
			settings:            tSettings,
			blockValidation:     bv,
			blockchainClient:    mockBlockchainClient,
			stats:               gocore.NewStat("test"),
			processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
			catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		}

		// Mock the blockchain client methods
		mockBlockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)

		req := &blockvalidation_api.ProcessBlockRequest{
			Block:  blockBytes,
			Height: 100,
		}

		resp, err := server.ProcessBlock(ctx, req)
		require.Error(t, err)
		require.Nil(t, resp)
		require.True(t, errors.Is(errors.UnwrapGRPC(err), errors.ErrServiceError), "got: %v", err)
		require.Contains(t, err.Error(), "has no stored parent")
	})

	// The height comes from the previous block's header; the parent itself is reported
	// missing, so the call gets past the height check and is refused at the parent check.
	t.Run("height from previous block, missing parent is refused", func(t *testing.T) {
		// Use actual in-memory stores
		utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
		defer deferFunc()

		mockBlockchainClient := &blockchain.Mock{}

		bv := &BlockValidation{
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			logger:                        logger,
			settings:                      tSettings,
			blockchainClient:              mockBlockchainClient,
			subtreeStore:                  subtreeStore,
			txStore:                       txStore,
			utxoStore:                     utxoStore,
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			stats:                         gocore.NewStat("test"),
		}
		defer bv.blockExistsCache.Stop()

		server := &Server{
			logger:              logger,
			settings:            tSettings,
			blockValidation:     bv,
			blockchainClient:    mockBlockchainClient,
			stats:               gocore.NewStat("test"),
			processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
			catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		}

		// Mock getting previous block header
		prevBlockHeader := &model.BlockHeader{}
		prevBlockMeta := &model.BlockHeaderMeta{Height: 99}
		mockBlockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).Return(prevBlockHeader, prevBlockMeta, nil)
		mockBlockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)

		req := &blockvalidation_api.ProcessBlockRequest{
			Block:  blockBytes,
			Height: 0, // No height provided, should fetch from previous block
		}

		resp, err := server.ProcessBlock(ctx, req)
		require.Error(t, err)
		require.Nil(t, resp)
		require.True(t, errors.Is(errors.UnwrapGRPC(err), errors.ErrServiceError), "got: %v", err)
		require.Contains(t, err.Error(), "has no stored parent")
	})

	t.Run("invalid block bytes", func(t *testing.T) {
		server := &Server{
			logger:   logger,
			settings: tSettings,
			stats:    gocore.NewStat("test"),
		}

		req := &blockvalidation_api.ProcessBlockRequest{
			Block:  []byte("invalid block"),
			Height: 100,
		}

		resp, err := server.ProcessBlock(ctx, req)
		require.Error(t, err)
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "failed to create block from bytes")
	})

	t.Run("invalid height after lookup", func(t *testing.T) {
		mockBlockchainClient := &blockchain.Mock{}

		server := &Server{
			logger:           logger,
			settings:         tSettings,
			blockchainClient: mockBlockchainClient,
			stats:            gocore.NewStat("test"),
		}

		// Mock getting previous block header returns error
		mockBlockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).Return(nil, nil, errors.New(errors.ERR_BLOCK_NOT_FOUND, "block not found"))

		req := &blockvalidation_api.ProcessBlockRequest{
			Block:  blockBytes,
			Height: 0,
		}

		resp, err := server.ProcessBlock(ctx, req)
		require.Error(t, err)
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "failed to get previous block header")
	})
}

func Test_ValidateBlock(t *testing.T) {
	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	// Create a test block
	block := createTestBlock(t)
	blockBytes, err := block.Bytes()
	require.NoError(t, err)

	t.Run("success", func(t *testing.T) {
		// Use actual in-memory stores
		utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
		defer deferFunc()

		mockBlockchainClient := &blockchain.Mock{}

		bv := &BlockValidation{
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			logger:                        logger,
			settings:                      tSettings,
			blockchainClient:              mockBlockchainClient,
			subtreeStore:                  subtreeStore,
			txStore:                       txStore,
			utxoStore:                     utxoStore,
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			stats:                         gocore.NewStat("test"),
		}
		defer bv.blockExistsCache.Stop()

		server := &Server{
			logger:              logger,
			settings:            tSettings,
			blockValidation:     bv,
			blockchainClient:    mockBlockchainClient,
			stats:               gocore.NewStat("test"),
			processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
			catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		}

		// Mock blockchain client calls
		mockBlockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)

		// Mock GetBestBlockHeader
		bestBlockHeader := &model.BlockHeader{}
		bestBlockMeta := &model.BlockHeaderMeta{Height: 100}
		mockBlockchainClient.On("GetBestBlockHeader", mock.Anything).Return(bestBlockHeader, bestBlockMeta, nil)

		// Mock GetBlockHeaders - return empty list since there's no previous block
		mockBlockchainClient.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil)

		req := &blockvalidation_api.ValidateBlockRequest{
			Block:  blockBytes,
			Height: 100,
		}

		resp, err := server.ValidateBlock(ctx, req)
		require.Error(t, err) // ValidateBlock now returns error for invalid blocks
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "block is not valid")
	})

	t.Run("invalid block bytes", func(t *testing.T) {
		server := &Server{
			logger:   logger,
			settings: tSettings,
			stats:    gocore.NewStat("test"),
		}

		req := &blockvalidation_api.ValidateBlockRequest{
			Block:  []byte("invalid block"),
			Height: 100,
		}

		resp, err := server.ValidateBlock(ctx, req)
		require.Error(t, err)
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "failed to create block from bytes")
	})

	t.Run("validation failure", func(t *testing.T) {
		// Use actual in-memory stores
		utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
		defer deferFunc()

		mockBlockchainClient := &blockchain.Mock{}

		bv := &BlockValidation{
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			logger:                        logger,
			settings:                      tSettings,
			blockchainClient:              mockBlockchainClient,
			subtreeStore:                  subtreeStore,
			txStore:                       txStore,
			utxoStore:                     utxoStore,
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			stats:                         gocore.NewStat("test"),
		}
		defer bv.blockExistsCache.Stop()

		server := &Server{
			logger:              logger,
			settings:            tSettings,
			blockValidation:     bv,
			blockchainClient:    mockBlockchainClient,
			stats:               gocore.NewStat("test"),
			processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
			catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		}

		// Mock blockchain client to return error
		mockBlockchainClient.On("GetBlock", mock.Anything, mock.Anything).Return(nil, errors.New(errors.ERR_BLOCK_NOT_FOUND, "block not found"))
		mockBlockchainClient.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)

		// Mock GetBlockHeaders. This run is the block's own header, so it is not anchored on the
		// block's parent and cannot carry the median-time-past window — which is what sends
		// ValidateBlock's parentHeaderRun down its hash-walk repair path.
		blockHeaders := []*model.BlockHeader{block.Header}
		blockMetas := []*model.BlockHeaderMeta{{Height: 99}}
		mockBlockchainClient.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return(blockHeaders, blockMetas, nil)

		// The parent is absent from this fixture's store, so the hash walk cannot repair the run
		// either and parentHeaderRun keeps the batched one — leaving the subtest exercising the
		// generic validation-failure path it was written for.
		mockBlockchainClient.On("GetBlockHeader", mock.Anything, mock.Anything).
			Return(nil, nil, errors.New(errors.ERR_BLOCK_NOT_FOUND, "block not found"))

		req := &blockvalidation_api.ValidateBlockRequest{
			Block:  blockBytes,
			Height: 100,
		}

		resp, err := server.ValidateBlock(ctx, req)
		require.Error(t, err) // ValidateBlock now returns error for bloom filter collection failures
		require.Nil(t, resp)
		require.Contains(t, err.Error(), "block is not valid")
	})
}

// TestServer_ValidateBlock_TransientMissingParent_ReturnsIncomplete drives the gRPC
// Server.ValidateBlock handler with a block whose only non-coinbase tx spends an EXTERNAL
// parent (the parentTx fixture) absent from the utxo store. block.Valid's parent-existence
// check hits ErrTxNotFound which is mapped to ErrBlockIncomplete (a transient catchup state,
// not a consensus violation). The gRPC handler must surface a BLOCK_INCOMPLETE error and must
// NOT report BLOCK_INVALID. This guards the Task 3 fix in Server.ValidateBlock. See issue #1031.
//
// This mirrors the synchronous TestBlockValidation_BlockValidMissingParent_NotPersistedInvalid
// but exercises the gRPC entry point. blockAssemblyClient is left nil so
// WaitForBlockAssemblyReady is a no-op.
func TestServer_ValidateBlock_TransientMissingParent_ReturnsIncomplete(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.OptimisticMining = false

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// Subtree validation succeeds — the failure must come from block.Valid's parent lookup.
	subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
	subtreeValidationClient.Mock.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	// Coinbase paying exactly the block subsidy so checkBlockRewardAndFees passes.
	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)
	_, _, err = utxoStore.SpendAndCreate(context.Background(), coinbaseTx, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Child tx that spends the EXTERNAL parentTx fixture. parentTx is deliberately NOT placed
	// in the block and NOT in the utxo store, so block.Valid's parent lookup will miss it.
	childTx := newTx(7, parentTx.TxIDChainHash())
	_, _, err = utxoStore.SpendAndCreate(context.Background(), childTx, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Subtree: coinbase + childTx.
	st, err := subtree.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, st.AddCoinbaseNode())
	require.NoError(t, st.AddNode(*childTx.TxIDChainHash(), 100, 0))

	subtreeMeta := subtree.NewSubtreeMeta(st)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(childTx))

	nodeBytes, err := st.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := st.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), st.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), st.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	subtreeHashes := []*chainhash.Hash{st.RootHash()}

	// Merkle root with coinbase swapped into the placeholder position.
	replicatedSubtree := st.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size()))
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	// Use the regtest expected target so the difficulty gate accepts the block and we reach block.Valid.
	nBits, _ := model.NewNBitFromString("207fffff")
	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  tSettings.ChainCfgParams.GenesisHash,
		HashMerkleRoot: calculatedMerkleRootHash,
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

	block, err := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(st.Length()), //nolint:gosec
		uint64(coinbaseTx.Size()+childTx.Size()), //nolint:gosec
		100, 0,
	)
	require.NoError(t, err)

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

	server := &Server{
		logger:           ulogger.TestLogger{},
		settings:         tSettings,
		blockValidation:  blockValidation,
		blockchainClient: blockchainClient,
		subtreeStore:     subtreeStore,
		utxoStore:        utxoStore,
		stats:            gocore.NewStat("test"),
		// blockAssemblyClient intentionally nil → WaitForBlockAssemblyReady is a no-op.
	}

	blockBytes, err := block.Bytes()
	require.NoError(t, err)

	req := &blockvalidation_api.ValidateBlockRequest{
		Block:  blockBytes,
		Height: 1,
	}

	resp, err := server.ValidateBlock(context.Background(), req)
	require.Error(t, err)
	require.Nil(t, resp)

	// The handler returns errors.WrapGRPC(...); unwrap to recover the typed error code.
	// A transient missing parent must surface as ErrBlockIncomplete and must NOT be
	// reported as ErrBlockInvalid (which would poison the DB on the catchup path).
	unwrapped := errors.UnwrapGRPC(err)
	require.NotNil(t, unwrapped)
	require.True(t, errors.Is(unwrapped, errors.ErrBlockIncomplete),
		"transient missing parent must surface as BLOCK_INCOMPLETE, got: %v", unwrapped)
	require.False(t, errors.Is(unwrapped, errors.ErrBlockInvalid),
		"transient missing parent must NOT be reported as BLOCK_INVALID, got: %v", unwrapped)
}

func Test_consumerMessageHandler(t *testing.T) {
	initPrometheusMetrics()
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	hashStr := "8c14f0db3df150123e6f3dbbf30f8b955a8249b62ac1d1ff16284aefa3d06d87"
	url := "http://test.com"

	t.Run("successful message handling", func(t *testing.T) {
		// Create mock blockchain client
		mockBlockchainClient := &blockchain.Mock{}
		hash, _ := chainhash.NewHashFromStr(hashStr)
		mockBlockchainClient.On("GetBlockExists", mock.Anything, hash).Return(false, nil)

		// Create minimal BlockValidation
		bv := &BlockValidation{
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			blockchainClient:              mockBlockchainClient,
			logger:                        logger,
		}
		defer bv.blockExistsCache.Stop()

		server := &Server{
			logger:              logger,
			settings:            tSettings,
			blockFoundCh:        make(chan processBlockFound, 10),
			blockValidation:     bv,
			stats:               gocore.NewStat("test"),
			processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
			catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		}

		// Set up a mock for blockHandler
		kafkaMsg := &kafkamessage.KafkaBlockTopicMessage{
			Hash: hashStr,
			URL:  url,
		}
		msgBytes, err := proto.Marshal(kafkaMsg)
		require.NoError(t, err)

		msg := &kafka.KafkaMessage{
			Value: msgBytes,
		}

		handler := server.consumerMessageHandler(ctx)

		// Process the message in a goroutine to handle the blockFoundCh
		go func() {
			blockFound := <-server.blockFoundCh
			require.NotNil(t, blockFound)
			blockFound.reply.answer(nil)
		}()

		err = handler(msg)
		require.NoError(t, err)
	})

	t.Run("recoverable error", func(t *testing.T) {
		// Create mock blockchain client
		mockBlockchainClient := &blockchain.Mock{}

		// Create minimal BlockValidation
		bv := &BlockValidation{
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			blockchainClient:              mockBlockchainClient,
			logger:                        logger,
		}
		defer bv.blockExistsCache.Stop()

		server := &Server{
			logger:              logger,
			settings:            tSettings,
			blockValidation:     bv,
			stats:               gocore.NewStat("test"),
			processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
			catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		}

		// Invalid message that will cause a parsing error
		msg := &kafka.KafkaMessage{
			Value: []byte("invalid protobuf"),
		}

		handler := server.consumerMessageHandler(ctx)
		err := handler(msg)
		// blockHandler will return a non-recoverable error for invalid protobuf
		require.NoError(t, err) // Non-recoverable errors return nil to commit the message
	})

	t.Run("context cancellation", func(t *testing.T) {
		// Create mock blockchain client
		mockBlockchainClient := &blockchain.Mock{}
		hash, _ := chainhash.NewHashFromStr(hashStr)
		mockBlockchainClient.On("GetBlockExists", mock.Anything, hash).Return(false, nil).Maybe()

		// Create minimal BlockValidation
		bv := &BlockValidation{
			blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
			blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
			blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
			blockchainClient:              mockBlockchainClient,
			logger:                        logger,
		}
		defer bv.blockExistsCache.Stop()

		server := &Server{
			logger:   logger,
			settings: tSettings,
			// Unbuffered: the inner blockHandler goroutine blocks on this send
			// (no reader in the test), so the handler's select can only fire
			// ctx.Done(). Without this, the buffered send returned immediately
			// and racy select could pick the nil error.
			blockFoundCh:        make(chan processBlockFound),
			blockValidation:     bv,
			stats:               gocore.NewStat("test"),
			processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
			catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		}

		// Create a cancellable context, then cancel before invoking the handler
		// so ctx.Done() is selectable for the very first iteration.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		kafkaMsg := &kafkamessage.KafkaBlockTopicMessage{
			Hash: hashStr,
			URL:  url,
		}
		msgBytes, err := proto.Marshal(kafkaMsg)
		require.NoError(t, err)

		msg := &kafka.KafkaMessage{
			Value: msgBytes,
		}

		handler := server.consumerMessageHandler(ctx)

		err = handler(msg)
		require.Error(t, err)
		require.Equal(t, context.Canceled, err)
	})
}

// TestHealth_IncludesCatchupStatus tests that health check includes catchup metrics
func TestHealth_IncludesCatchupStatus(t *testing.T) {
	server, mockBlockchain, mockUTXO, cleanup := setupTestCatchupServer(t)
	defer cleanup()

	// Mock the Health method for blockchain client
	ctx := context.Background()
	mockBlockchain.On("Health", ctx, false).Return(200, "OK", nil)

	// Return the RUNNING state for the FSM
	runningState := blockchain.FSMStateRUNNING
	mockBlockchain.On("GetFSMCurrentState", ctx).Return(&runningState, nil)

	// Mock the Health method for UTXO store if needed
	mockUTXO.On("Health", ctx, false).Return(200, "OK", nil)

	// Create mock blockchain client
	mockBlockchainClient := &blockchain.Mock{}
	subChan := make(chan *blockchain_api.Notification, 1)
	mockBlockchainClient.On("Subscribe", mock.Anything, mock.Anything).Return(subChan, nil)
	mockBlockchainClient.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchainClient.On("GetBlocksSubtreesNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchainClient.On("SetBlockSubtreesSet", mock.Anything, mock.Anything).Return(nil)

	// Simulate some catchup operations with proper synchronization
	server.catchupAttempts.Store(10)
	server.catchupSuccesses.Store(8)

	// Use mutex for thread-safe access to non-atomic fields
	server.catchupStatsMu.Lock()
	server.lastCatchupTime = time.Now()
	server.lastCatchupResult = true
	server.catchupStatsMu.Unlock()

	server.isCatchingUp.Store(false)

	status, details, err := server.Health(ctx, false)

	require.NoError(t, err)
	assert.Equal(t, 200, status) // http.StatusOK
	assert.Contains(t, details, "CatchupStatus")
	assert.Contains(t, details, "active=false")
	assert.Contains(t, details, "attempts=10")
	assert.Contains(t, details, "successes=8")
	assert.Contains(t, details, "rate=0.80")
}

// TestCatchup_SuccessRateCalculation tests the success rate calculation logic
func TestCatchup_SuccessRateCalculation(t *testing.T) {
	t.Parallel()

	testCases := []struct {
		name         string
		attempts     int64
		successes    int64
		expectedRate float64
	}{
		{"AllSuccess", 10, 10, 1.0},
		{"HalfSuccess", 10, 5, 0.5},
		{"NoSuccess", 10, 0, 0.0},
		{"NoAttempts", 0, 0, 0.0},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			server, _, _, cleanup := setupTestCatchupServer(t)
			defer cleanup()

			server.catchupAttempts.Store(tc.attempts)
			server.catchupSuccesses.Store(tc.successes)

			// Calculate rate as done in health check
			var successRate float64
			if tc.attempts > 0 {
				successRate = float64(tc.successes) / float64(tc.attempts)
			}

			assert.Equal(t, tc.expectedRate, successRate)
		})
	}
}

func TestIsUnvalidatablePeerError(t *testing.T) {
	// Genuine consensus failures — the peer served a block we can prove is invalid.
	require.True(t, isUnvalidatablePeerError(errors.NewBlockInvalidError("bad block")))
	require.True(t, isUnvalidatablePeerError(errors.NewTxInvalidError("bad tx")))

	// Transient catchup-state — our store hasn't caught up; the peer is not at fault.
	require.False(t, isUnvalidatablePeerError(errors.NewTxMissingParentError("parent not yet present")))
	require.False(t, isUnvalidatablePeerError(errors.NewTxNotFoundError("tx not yet present")))
	require.False(t, isUnvalidatablePeerError(errors.NewBlockIncompleteError("incomplete")))

	// Unrelated errors are not peer-malicious either.
	require.False(t, isUnvalidatablePeerError(errors.NewServiceError("service down")))
	require.False(t, isUnvalidatablePeerError(nil))
}

// stateMatrixFixture is a Server over the T01 Stack with the blockchain service's real FSM,
// started in one state, for the BV-STATE-001 matrix.
type stateMatrixFixture struct {
	stack             *testhelpers.Stack
	server            *Server
	subtreeValidation *subtreevalidation.MockSubtreeValidation
}

func newStateMatrixFixture(t *testing.T, state blockchain.FSMStateType, opts ...testhelpers.StackOption) *stateMatrixFixture {
	t.Helper()

	initPrometheusMetrics()

	opts = append([]testhelpers.StackOption{testhelpers.WithFSM(state), testhelpers.WithSettings(func(s *settings.Settings) {
		s.BlockValidation.OptimisticMining = false
	})}, opts...)
	stack := testhelpers.NewStack(t, opts...)

	// The store writes genesis unmined, and validation waits for the parent to be mined.
	require.NoError(t, stack.InnerBlockchain.SetBlockMinedSet(stack.Ctx, stack.Settings.ChainCfgParams.GenesisHash, 0))

	// No expectations: a coinbase-only block never reaches subtree validation, so a call panics.
	subtreeValidation := &subtreevalidation.MockSubtreeValidation{}
	t.Cleanup(func() { subtreeValidation.AssertExpectations(t) })

	server := New(stack.Logger, stack.Settings, stack.SubtreeStore, stack.TxStore, stack.UTXOStore, nil, stack.Blockchain, nil, nil, nil)
	server.blockValidation = NewBlockValidation(stack.Ctx, stack.Logger, stack.Settings, stack.Blockchain,
		stack.SubtreeStore, stack.TxStore, stack.UTXOStore, nil, subtreeValidation)

	return &stateMatrixFixture{stack: stack, server: server, subtreeValidation: subtreeValidation}
}

func (fx *stateMatrixFixture) state(t *testing.T) blockchain.FSMStateType {
	t.Helper()

	state, err := fx.stack.Blockchain.GetFSMCurrentState(fx.stack.Ctx)
	require.NoError(t, err)

	return *state
}

func (fx *stateMatrixFixture) blockExists(t *testing.T, hash *chainhash.Hash) bool {
	t.Helper()

	exists, err := fx.stack.InnerBlockchain.GetBlockExists(fx.stack.Ctx, hash)
	require.NoError(t, err)

	return exists
}

// BV-STATE-001: each operation of the spec's state matrix against the real FSM in IDLE, RUNNING
// and CATCHINGBLOCKS. Only automatic catchup entry may move the FSM; Kafka consumption and the
// adaptive-fetch latch need Start and are covered with the lifecycle tests.
func TestStateMatrix(t *testing.T) {
	genesis := func(fx *stateMatrixFixture) *chainhash.Hash { return fx.stack.Settings.ChainCfgParams.GenesisHash }

	rows := []struct {
		name string
		run  func(t *testing.T, fx *stateMatrixFixture, state blockchain.FSMStateType)
		// moves reports whether the row may change the FSM state, and to what.
		moves func(state blockchain.FSMStateType) blockchain.FSMStateType
	}{
		{
			name: "readiness passes",
			run: func(t *testing.T, fx *stateMatrixFixture, _ blockchain.FSMStateType) {
				resp, err := fx.server.HealthGRPC(fx.stack.Ctx, &blockvalidation_api.EmptyMessage{})
				require.NoError(t, err)
				require.True(t, resp.Ok, resp.Details)
			},
		},
		{
			// BV-STATE-002: the FSM state does not make this service a catchup slot holder.
			name: "GetCatchupStatus answers without a catchup",
			run: func(t *testing.T, fx *stateMatrixFixture, _ blockchain.FSMStateType) {
				resp, err := fx.server.GetCatchupStatus(fx.stack.Ctx, &blockvalidation_api.EmptyMessage{})
				require.NoError(t, err)
				require.False(t, resp.IsCatchingUp)
			},
		},
		{
			name: "BlockFound queues the announcement",
			run: func(t *testing.T, fx *stateMatrixFixture, _ blockchain.FSMStateType) {
				block := ancestorVerdictCoinbaseOnlyBlock(t, genesis(fx), 1)

				_, err := fx.server.BlockFound(fx.stack.Ctx, &blockvalidation_api.BlockFoundRequest{Hash: block.Hash()[:], BaseUrl: "http://peer"})
				require.NoError(t, err)

				select {
				case found := <-fx.server.blockFoundCh:
					require.Equal(t, *block.Hash(), *found.hash)
				case <-time.After(5 * time.Second):
					t.Fatal("BlockFound did not queue the announcement")
				}
			},
		},
		{
			name: "ProcessBlock stores a valid block",
			run: func(t *testing.T, fx *stateMatrixFixture, _ blockchain.FSMStateType) {
				block := ancestorVerdictCoinbaseOnlyBlock(t, genesis(fx), 1)
				blockBytes, err := block.Bytes()
				require.NoError(t, err)

				_, err = fx.server.ProcessBlock(fx.stack.Ctx, &blockvalidation_api.ProcessBlockRequest{Block: blockBytes, Height: 1})
				require.NoError(t, err)
				require.True(t, fx.blockExists(t, block.Hash()))
			},
		},
		{
			name: "ValidateBlock accepts a valid block",
			run: func(t *testing.T, fx *stateMatrixFixture, _ blockchain.FSMStateType) {
				block := ancestorVerdictCoinbaseOnlyBlock(t, genesis(fx), 1)
				blockBytes, err := block.Bytes()
				require.NoError(t, err)

				resp, err := fx.server.ValidateBlock(fx.stack.Ctx, &blockvalidation_api.ValidateBlockRequest{Block: blockBytes, Height: 1})
				require.NoError(t, err)
				require.True(t, resp.Ok)
			},
		},
		{
			name: "RevalidateBlock reconsiders an invalidated block",
			run: func(t *testing.T, fx *stateMatrixFixture, _ blockchain.FSMStateType) {
				block := ancestorVerdictCoinbaseOnlyBlock(t, genesis(fx), 1)
				blockBytes, err := block.Bytes()
				require.NoError(t, err)

				_, err = fx.server.ProcessBlock(fx.stack.Ctx, &blockvalidation_api.ProcessBlockRequest{Block: blockBytes, Height: 1})
				require.NoError(t, err)

				_, err = fx.stack.InnerBlockchain.InvalidateBlock(fx.stack.Ctx, block.Hash())
				require.NoError(t, err)
				// Until the grace window drops the entry, the earlier verdict is replayed (GAP-BV-066).
				require.Eventually(t, func() bool { return !fx.server.blockValidation.blocksCurrentlyValidating.Exists(*block.Hash()) },
					5*time.Second, 5*time.Millisecond, "the finished validation was never dropped")

				_, err = fx.server.RevalidateBlock(fx.stack.Ctx, &blockvalidation_api.RevalidateBlockRequest{Hash: block.Hash()[:]})
				require.NoError(t, err)

				_, meta, err := fx.stack.InnerBlockchain.GetBlockHeader(fx.stack.Ctx, block.Hash())
				require.NoError(t, err)
				require.False(t, meta.Invalid, "valid again")
			},
		},
		{
			// BV-BODY-014: only a node known to be caught up may persist a floater as invalid.
			name: "floater verdict follows the state",
			run: func(t *testing.T, fx *stateMatrixFixture, state blockchain.FSMStateType) {
				fx.subtreeValidation.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Once()
				block, _ := buildFloaterBlock(t, fx.stack.UTXOStore, fx.stack.SubtreeStore)

				err := fx.server.blockValidation.ValidateBlock(fx.stack.Ctx, block, "http://peer")
				if state == blockchain.FSMStateRUNNING {
					require.True(t, errors.Is(err, errors.ErrBlockInvalid), "got %v", err)
					require.True(t, fx.blockExists(t, block.Hash()), "persisted invalid")
					_, meta, err := fx.stack.InnerBlockchain.GetBlockHeader(fx.stack.Ctx, block.Hash())
					require.NoError(t, err)
					require.True(t, meta.Invalid, "persisted invalid")

					return
				}

				require.True(t, errors.Is(err, errors.ErrBlockIncomplete), "got %v", err)
				require.False(t, errors.Is(err, errors.ErrBlockInvalid), "got %v", err)
				require.False(t, fx.blockExists(t, block.Hash()), "not persisted")
			},
		},
		{
			// The refusal from IDLE is not a peer fault: TestProcessCatchupChItem_OperatorIdleIsNotPeerFailure.
			name: "automatic catchup entry",
			run: func(t *testing.T, fx *stateMatrixFixture, state blockchain.FSMStateType) {
				catchupCtx := &CatchupContext{blockUpTo: ancestorVerdictCoinbaseOnlyBlock(t, genesis(fx), 1)}

				var size atomic.Int64
				err := fx.server.setFSMCatchingBlocks(fx.stack.Ctx, catchupCtx, &size)
				if state == blockchain.FSMStateIDLE {
					require.True(t, errors.Is(err, errors.ErrStateError), "got %v", err)
					return
				}

				require.NoError(t, err)
			},
			moves: func(state blockchain.FSMStateType) blockchain.FSMStateType {
				if state == blockchain.FSMStateIDLE {
					return state
				}

				return blockchain.FSMStateCATCHINGBLOCKS
			},
		},
	}

	for _, state := range []blockchain.FSMStateType{blockchain.FSMStateIDLE, blockchain.FSMStateRUNNING, blockchain.FSMStateCATCHINGBLOCKS} {
		for _, row := range rows {
			t.Run(state.String()+"/"+row.name, func(t *testing.T) {
				fx := newStateMatrixFixture(t, state)
				require.Equal(t, state, fx.state(t))

				row.run(t, fx, state)

				want := state
				if row.moves != nil {
					want = row.moves(state)
				}

				require.Equal(t, want, fx.state(t), "FSM state after the operation")
			})
		}
	}
}

// readinessReport is a readiness check's overall status and each dependency's status, by name.
type readinessReport struct {
	status int
	deps   map[string]string
}

// readinessDependency matches one dependency in CheckAll's report. Its error text is not
// escaped, so the report is not always valid JSON.
var readinessDependency = regexp.MustCompile(`\{"resource": "([^"]+)", "status": "(\d+)"`)

func readiness(t *testing.T, server *Server) readinessReport {
	t.Helper()

	status, details, err := server.Health(context.Background(), false)
	require.NoError(t, err)

	report := readinessReport{status: status, deps: map[string]string{}}
	for _, m := range readinessDependency.FindAllStringSubmatch(details, -1) {
		report.deps[m[1]] = m[2]
	}

	return report
}

// unusedAddress returns a local address that nothing listens on.
func unusedAddress(t *testing.T) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := lis.Addr().String()
	require.NoError(t, lis.Close())

	return addr
}

// deadBrokerConsumer is an in-memory consumer that reports a broker nothing listens on, so
// the readiness Kafka check has a broker to ping. In-memory consumers report none.
type deadBrokerConsumer struct {
	kafka.KafkaConsumerGroupI
	broker string
}

func (c deadBrokerConsumer) BrokersURL() []string { return []string{c.broker} }

// BV-OBSERVABILITY-001/002: readiness reports each wired dependency, and fails when any one of
// them fails. Liveness checks none of them. Each row breaks one dependency of a healthy server.
func TestReadinessFailsWhenAnyWiredDependencyFails(t *testing.T) {
	t.Parallel()

	healthDown := errors.NewServiceError("health down")

	rows := []struct {
		dependency string
		wantStatus string
		breakIt    func(t *testing.T, fx *stateMatrixFixture, plan *fault.Plan)
	}{
		{"gRPC Server", "503", func(t *testing.T, fx *stateMatrixFixture, _ *fault.Plan) {
			fx.server.settings.BlockValidation.GRPCListenAddress = unusedAddress(t)
		}},
		{"Kafka", "503", func(t *testing.T, fx *stateMatrixFixture, _ *fault.Plan) {
			consumer, err := kafka.NewKafkaConsumerGroup(kafka.KafkaConsumerConfig{
				Logger:          fx.stack.Logger,
				URL:             &url.URL{Scheme: "memory", Host: "localhost", Path: "/readiness_" + strconv.FormatInt(time.Now().UnixNano(), 10)},
				Topic:           "readiness",
				ConsumerGroupID: "readiness",
			})
			require.NoError(t, err)

			fx.server.kafkaConsumerClient = deadBrokerConsumer{KafkaConsumerGroupI: consumer, broker: unusedAddress(t)}
		}},
		{"BlockchainClient", "0", func(_ *testing.T, fx *stateMatrixFixture, plan *fault.Plan) {
			plan.On("Health").In(fault.StoreBlockchain).Always().Fail(healthDown)
			fx.server.blockchainClient = fault.NewBlockchainClient(fx.server.blockchainClient, plan)
		}},
		{"FSM", "503", func(_ *testing.T, fx *stateMatrixFixture, plan *fault.Plan) {
			plan.On("GetFSMCurrentState").In(fault.StoreBlockchain).Always().Fail(healthDown)
			fx.server.blockchainClient = fault.NewBlockchainClient(fx.server.blockchainClient, plan)
		}},
		{"SubtreeStore", "0", func(_ *testing.T, fx *stateMatrixFixture, plan *fault.Plan) {
			plan.On("Health").In(fault.StoreBlob).Always().Fail(healthDown)
			fx.server.subtreeStore = fault.NewBlobStore(fx.server.subtreeStore, plan)
		}},
		{"TxStore", "0", func(_ *testing.T, fx *stateMatrixFixture, plan *fault.Plan) {
			plan.On("Health").In(fault.StoreBlob).Always().Fail(healthDown)
			fx.server.txStore = fault.NewBlobStore(fx.server.txStore, plan)
		}},
		{"UTXOStore", "0", func(_ *testing.T, fx *stateMatrixFixture, plan *fault.Plan) {
			plan.On("Health").In(fault.StoreUTXO).Always().Fail(healthDown)
			fx.server.utxoStore = fault.NewUTXOStore(fx.server.utxoStore, plan)
		}},
	}

	// BlockchainStore is nested inside the BlockchainClient entry: the client's own report.
	healthy := map[string]string{"BlockchainClient": "200", "BlockchainStore": "200", "FSM": "200", "SubtreeStore": "200", "TxStore": "200", "UTXOStore": "200", "CatchupStatus": "200"}

	t.Run("healthy", func(t *testing.T) {
		fx := newStateMatrixFixture(t, blockchain.FSMStateRUNNING)
		fx.server.settings.BlockValidation.GRPCListenAddress = ""

		report := readiness(t, fx.server)
		require.Equal(t, http.StatusOK, report.status)
		require.Equal(t, healthy, report.deps)
	})

	t.Run("nothing wired", func(t *testing.T) {
		fx := newStateMatrixFixture(t, blockchain.FSMStateRUNNING)
		fx.server.settings.BlockValidation.GRPCListenAddress = ""
		fx.server.blockchainClient, fx.server.subtreeStore, fx.server.txStore, fx.server.utxoStore = nil, nil, nil, nil

		report := readiness(t, fx.server)
		require.Equal(t, http.StatusOK, report.status)
		require.Equal(t, map[string]string{"CatchupStatus": "200"}, report.deps, "an unwired dependency is not checked")
	})

	for _, row := range rows {
		t.Run(row.dependency, func(t *testing.T) {
			fx := newStateMatrixFixture(t, blockchain.FSMStateRUNNING)
			fx.server.settings.BlockValidation.GRPCListenAddress = ""

			plan := fault.NewPlan()
			row.breakIt(t, fx, plan)

			report := readiness(t, fx.server)
			require.Equal(t, http.StatusServiceUnavailable, report.status)

			want := make(map[string]string, len(healthy)+1)
			for name, status := range healthy {
				want[name] = status
			}
			want[row.dependency] = row.wantStatus
			if row.dependency == "BlockchainClient" {
				delete(want, "BlockchainStore") // The failed client has no nested store report.
			}
			require.Equal(t, want, report.deps)

			plan.Reset()

			status, msg, err := fx.server.Health(context.Background(), true)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, status)
			require.Equal(t, "OK", msg)
			require.Empty(t, plan.Calls(), "liveness checked a dependency")
		})
	}
}

// BV-OBSERVABILITY-004: on a server listening for gRPC, readiness checks the server once
// through HealthGRPC, and HealthGRPC skips that check instead of calling itself again.
func TestHealthGRPCDoesNotCallItself(t *testing.T) {
	fx := newStateMatrixFixture(t, blockchain.FSMStateRUNNING)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	grpcServer := grpc.NewServer()
	blockvalidation_api.RegisterBlockValidationAPIServer(grpcServer, fx.server)

	go func() { _ = grpcServer.Serve(lis) }()

	t.Cleanup(grpcServer.Stop)

	fx.server.settings.BlockValidation.GRPCListenAddress = lis.Addr().String()

	calls := func() float64 { return testutil.ToFloat64(prometheusBlockValidationHealth) }

	before := calls()
	report := readiness(t, fx.server)
	require.Equal(t, http.StatusOK, report.status)
	require.Equal(t, "200", report.deps["gRPC Server"])
	require.InDelta(t, 1, calls()-before, 0, "readiness should reach HealthGRPC exactly once")

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)

	t.Cleanup(func() { _ = conn.Close() })

	before = calls()
	resp, err := blockvalidation_api.NewBlockValidationAPIClient(conn).HealthGRPC(context.Background(), &blockvalidation_api.EmptyMessage{})
	require.NoError(t, err)
	require.True(t, resp.Ok, resp.Details)
	require.NotNil(t, resp.Timestamp)
	require.Contains(t, resp.Details, "skipped self-check")
	require.InDelta(t, 1, calls()-before, 0, "HealthGRPC called itself")
}

// lifecycleServer is a Server started on the T01 Stack with the blockchain service's real FSM, a
// free gRPC port and, unless withoutConsumer, a real in-memory Kafka block consumer.
type lifecycleServer struct {
	stack  *testhelpers.Stack
	server *Server
	topic  string
	conn   blockvalidation_api.BlockValidationAPIClient
	done   chan error

	// consumer records whether the server closed the Kafka consumer, or is nil with no consumer.
	consumer *closeRecordingConsumer
}

// closeRecordingConsumer records a Close. The in-memory broker keeps a closed consumer listed
// and still delivers to it, so the topic alone cannot show the server stopped consuming.
type closeRecordingConsumer struct {
	kafka.KafkaConsumerGroupI
	closed atomic.Bool
}

func (c *closeRecordingConsumer) Close() error {
	c.closed.Store(true)
	return c.KafkaConsumerGroupI.Close()
}

func startLifecycleServer(t *testing.T, state blockchain.FSMStateType, withoutConsumer bool) *lifecycleServer {
	t.Helper()

	initPrometheusMetrics()

	stack := testhelpers.NewStack(t, testhelpers.WithFSM(state))

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr := listener.Addr().String()
	require.NoError(t, listener.Close())

	stack.Settings.BlockValidation.GRPCListenAddress = addr

	// The in-memory broker is shared by the process and keeps a closed consumer listed, so each
	// run needs a topic of its own.
	topic := fmt.Sprintf("lifecycle_blocks_%s_%d", strings.NewReplacer("/", "_", " ", "_").Replace(t.Name()), lifecycleTopicSeq.Add(1))

	var (
		consumer  kafka.KafkaConsumerGroupI
		recording *closeRecordingConsumer
	)

	if !withoutConsumer {
		topicURL, err := url.Parse("memory://localhost/" + topic)
		require.NoError(t, err)

		group, err := kafka.NewKafkaConsumerGroup(kafka.KafkaConsumerConfig{
			Logger:          stack.Logger,
			URL:             topicURL,
			Topic:           topic,
			ConsumerGroupID: topic,
		})
		require.NoError(t, err)

		recording = &closeRecordingConsumer{KafkaConsumerGroupI: group}
		consumer = recording
	}

	server := New(stack.Logger, stack.Settings, stack.SubtreeStore, stack.TxStore, stack.UTXOStore, nil, stack.Blockchain, consumer, nil, nil)
	server.blockValidation = NewBlockValidation(stack.Ctx, stack.Logger, stack.Settings, stack.Blockchain,
		stack.SubtreeStore, stack.TxStore, stack.UTXOStore, nil, &subtreevalidation.MockSubtreeValidation{})

	ctx, cancel := context.WithCancel(stack.Ctx)
	readyCh := make(chan struct{})
	done := make(chan error, 1)

	go func() { done <- server.Start(ctx, readyCh) }()

	t.Cleanup(func() {
		cancel()

		select {
		case _ = <-done:
		case <-time.After(10 * time.Second):
			t.Error("Start did not return after its context was cancelled")
		}
	})

	select {
	case <-readyCh:
	case <-time.After(10 * time.Second):
		t.Fatal("Start never served gRPC")
	}

	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	return &lifecycleServer{stack: stack, server: server, topic: topic, conn: blockvalidation_api.NewBlockValidationAPIClient(conn), done: done, consumer: recording}
}

var lifecycleTopicSeq atomic.Int64

// requireServed checks that the gRPC API answers: a catch-up status, and a RevalidateBlock that
// the service itself refuses because the block is not stored (AC-BV-STARTUP-002.1).
func (ls *lifecycleServer) requireServed(t *testing.T) {
	t.Helper()

	ctx, cancel := context.WithTimeout(ls.stack.Ctx, 5*time.Second)
	defer cancel()

	_, err := ls.conn.GetCatchupStatus(ctx, &blockvalidation_api.EmptyMessage{})
	require.NoError(t, err)

	unknown := chainhash.HashH([]byte("not stored"))
	_, err = ls.conn.RevalidateBlock(ctx, &blockvalidation_api.RevalidateBlockRequest{Hash: unknown[:]})
	require.ErrorContains(t, err, "failed to get block")
}

// consuming reports whether the consumer has joined the topic and the server has not closed it.
func (ls *lifecycleServer) consuming() bool {
	return inmemorykafka.GetSharedBroker().HasConsumer(ls.topic) && !ls.consumer.closed.Load()
}

// The FSM's own wait polls once a second, so a gate that let the consumer through would show
// within this window.
const lifecycleHold = 1500 * time.Millisecond

// BV-STARTUP-002 and BV-STARTUP-004, and the state matrix's Kafka and adaptive-fetch rows: in IDLE
// the gRPC API is served while the block consumer waits; leaving IDLE starts the consumer, the
// first RUNNING arms adaptive fetch, and a later return to IDLE stops neither.
func TestStart_HoldsKafkaAndAdaptiveFetchUntilTheFSMLeavesIdle(t *testing.T) {
	ls := startLifecycleServer(t, blockchain.FSMStateIDLE, false)
	ctx := ls.stack.Ctx

	ls.requireServed(t)
	require.Never(t, ls.consuming, lifecycleHold, 50*time.Millisecond, "consuming in IDLE")
	require.False(t, ls.server.adaptiveFetch.Armed(), "adaptive fetch armed in IDLE")

	require.NoError(t, ls.stack.Blockchain.SendFSMEvent(ctx, blockchain.FSMEventCATCHUPBLOCKS))
	require.Eventually(t, ls.consuming, 5*time.Second, 50*time.Millisecond, "not consuming after leaving IDLE")
	require.Never(t, ls.server.adaptiveFetch.Armed, 300*time.Millisecond, 50*time.Millisecond, "adaptive fetch armed before RUNNING")

	require.NoError(t, ls.stack.Blockchain.SendFSMEvent(ctx, blockchain.FSMEventRUN))
	require.Eventually(t, ls.server.adaptiveFetch.Armed, 5*time.Second, 50*time.Millisecond, "adaptive fetch not armed in RUNNING")

	require.NoError(t, ls.stack.Blockchain.Idle(ctx))
	require.Never(t, func() bool { return !ls.consuming() }, lifecycleHold, 50*time.Millisecond, "the consumer stopped when the FSM returned to IDLE")
	require.True(t, ls.server.adaptiveFetch.Armed(), "adaptive fetch disarmed when the FSM returned to IDLE")
	ls.requireServed(t)

	select {
	case err := <-ls.done:
		t.Fatalf("Start returned while its context was live: %v", err)
	default:
	}
}

// BV-STARTUP-003: with no Kafka block consumer, Start serves gRPC in IDLE and fails with
// ERR_SERVICE_ERROR once the FSM leaves IDLE.
func TestStart_WithoutAKafkaConsumerFailsOnceTheFSMLeavesIdle(t *testing.T) {
	ls := startLifecycleServer(t, blockchain.FSMStateIDLE, true)

	ls.requireServed(t)

	select {
	case err := <-ls.done:
		t.Fatalf("Start returned in IDLE: %v", err)
	case <-time.After(lifecycleHold):
	}

	require.NoError(t, ls.stack.Blockchain.SendFSMEvent(ls.stack.Ctx, blockchain.FSMEventRUN))

	select {
	case err := <-ls.done:
		require.True(t, errors.Is(err, errors.ErrServiceError), "got %v", err)
		require.ErrorContains(t, err, "kafkaConsumerClient is nil")

		ls.done <- err // for the cleanup
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not fail after the FSM left IDLE")
	}
}

// BV-STARTUP-001: Init fails on a Subtree Validation client it cannot create, and on a missing
// UTXO store URL.
func TestInit_FailsOnAMissingDependency(t *testing.T) {
	tests := []struct {
		name     string
		settings func(*settings.Settings)
		want     error
		message  string
	}{
		{
			name:     "no subtree validation address",
			settings: func(s *settings.Settings) { s.SubtreeValidation.GRPCAddress = "" },
			want:     errors.ErrServiceError,
			message:  "failed to create subtree validation client",
		},
		{
			name: "no UTXO store URL",
			settings: func(s *settings.Settings) {
				s.SubtreeValidation.GRPCAddress = "localhost:1"
				s.UtxoStore.UtxoStore = nil
			},
			want:    errors.ErrConfiguration,
			message: "could not get utxostore URL",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stack := testhelpers.NewStack(t, testhelpers.WithSettings(tt.settings))
			server := New(stack.Logger, stack.Settings, stack.SubtreeStore, stack.TxStore, stack.UTXOStore, nil, stack.Blockchain, nil, nil, nil)

			err := server.Init(stack.Ctx)
			require.True(t, errors.Is(err, tt.want), "got %v", err)
			require.ErrorContains(t, err, tt.message)
		})
	}
}
