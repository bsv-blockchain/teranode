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
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/testhelpers"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation/subtreevalidation_api"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/kafka"
	kafkamessage "github.com/bsv-blockchain/teranode/util/kafka/kafka_message"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/test/fault"
	"github.com/jarcoal/httpmock"
	"github.com/jellydator/ttlcache/v3"
	"github.com/ordishs/gocore"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

var (
	parentTx, _ = bt.NewTxFromString("010000000000000000ef01b835a938a206fda2e2b3faf124f7ac787a16900e0db9b229ced8c1f0927f94f1000000006b483045022100e565286097d8fe54ff0e16ac5b2cd323430dbcd18709ff623ec159e927d0434e02201896b2a3bede76b383e495c6a7b68d4bd1772418fafc98f0ba033a449e5a6bb74121039f271b930111fd7c818100ee1603d5c5094c68b3d15ad0a58f712e7d766225edffffffff80f0fa02000000001976a91448447c5d25d36e4dcac113b01cf9afc23b671e6e88ac0680969800000000001976a9144b23c629871f2b37d9cd47f183f0c87abf4bebe988aca0860100000000001976a91477833709542fdc936a2e1955e6745035d58a7d6e88ac204e0000000000001976a91476594b34e50a5eb61f40aee6bd1c3f2f2e3b63e488ac204e0000000000001976a9141bf90351db9af76d3def1aabf61af61e8354056788aca0060000000000001976a9145055f82f198d3d69e5b9eafb995c2289e661f26588ac8c2f6002000000001976a914308254c746057d189221c36418ba93337de33bc988ac00000000")
	// tx, _  = hex.DecodeString("0100000001ae73759b118b9c8d54a13ad4ccd5de662bbaa2175ee7f4b413f402affb831ed3000000006b483045022100a6af846212b0c611056a9a30c22f0eed3adc29f8c688e804509b113f322459220220708fb79c66d235d937e8348ac022b3cfa6b64fec8d35a749ea0b2293ad95da014121039f271b930111fd7c818100ee1603d5c5094c68b3d15ad0a58f712e7d766225edffffffff0550c30000000000001976a91448bea2d45f4f6175e47ccb717e4f5d19d8f68f3b88ac204e0000000000001976a91442859b9bada6461d08a0aab8a18105ef30457a8b88ac10270000000000001976a914d0e2122bdeed7b2235f670cdc832f518fb63db9f88ac0c040000000000001976a914d56f84ae869e4a743e929e31218b198f02ce67fe88ac8d0c0100000000001976a91444a8e7fb1a426e4c60597d9d3f534c677d4f858388ac00000000")
	tx1, _ = bt.NewTxFromString("010000000000000000ef0152a9231baa4e4b05dc30c8fbb7787bab5f460d4d33b039c39dd8cc006f3363e4020000006b483045022100ce3605307dd1633d3c14de4a0cf0df1439f392994e561b648897c4e540baa9ad02207af74878a7575a95c9599e9cdc7e6d73308608ee59abcd90af3ea1a5c0cca41541210275f8390df62d1e951920b623b8ef9c2a67c4d2574d408e422fb334dd1f3ee5b6ffffffff706b9600000000001976a914a32f7eaae3afd5f73a2d6009b93f91aa11d16eef88ac05404b4c00000000001976a914aabb8c2f08567e2d29e3a64f1f833eee85aaf74d88ac80841e00000000001976a914a4aff400bef2fa074169453e703c611c6b9df51588ac204e0000000000001976a9144669d92d46393c38594b2f07587f01b3e5289f6088ac204e0000000000001976a914a461497034343a91683e86b568c8945fb73aca0288ac99fe2a00000000001976a914de7850e419719258077abd37d4fcccdb0a659b9388ac00000000")
	tx2    = newTx(1, parentTx.TxIDChainHash())
	tx3    = newTx(3, parentTx.TxIDChainHash())
	tx4    = newTx(4, parentTx.TxIDChainHash())

	hash1 = tx1.TxIDChainHash()
	hash2 = tx2.TxIDChainHash()
	hash3 = tx3.TxIDChainHash()
)

// SafeMockKafkaProducer is a thread-safe mock Kafka producer for testing
type SafeMockKafkaProducer struct {
	sync.Mutex
	mock.Mock
	publishCalled bool
}

func (m *SafeMockKafkaProducer) Publish(msg *kafka.Message) {
	m.Lock()
	defer m.Unlock()
	m.publishCalled = true
}

func (m *SafeMockKafkaProducer) TryPublish(msg *kafka.Message) bool {
	m.Lock()
	defer m.Unlock()
	m.publishCalled = true
	return true
}

func (m *SafeMockKafkaProducer) Start(ctx context.Context, ch chan *kafka.Message) {
	m.Lock()
	defer m.Unlock()
	m.Called(ctx, ch)
}

func (m *SafeMockKafkaProducer) Stop() error {
	m.Lock()
	defer m.Unlock()
	m.Called()

	return nil
}

func (m *SafeMockKafkaProducer) IsPublishCalled() bool {
	m.Lock()
	defer m.Unlock()

	return m.publishCalled
}

func (m *SafeMockKafkaProducer) BrokersURL() []string {
	return []string{}
}

func newTx(random uint32, parentTxHash ...*chainhash.Hash) *bt.Tx {
	tx := bt.NewTx()
	tx.Version = random
	tx.LockTime = 0

	if len(parentTxHash) > 0 {
		tx.Inputs = []*bt.Input{{
			PreviousTxSatoshis: uint64(random),
			PreviousTxOutIndex: random,
			UnlockingScript:    bscript.NewFromBytes([]byte{}),
		}}

		_ = tx.Inputs[0].PreviousTxIDAdd(parentTxHash[0])
	}

	return tx
}

type MockSubtreeValidationClient struct {
	server *subtreevalidation.Server
}

type trackingBlockchainClient struct {
	blockchain.ClientI
	invalidateOnce   sync.Once
	invalidateCalled chan struct{}
	notificationCh   chan *blockchain_api.Notification
	setMinedOnce     sync.Once
	setMinedCalled   chan struct{}

	// fsmStateOverride, when non-nil, makes GetFSMCurrentState report this state
	// instead of delegating to the embedded client. LocalClient hardwires
	// FSMStateRUNNING, so this is how a test drives CATCHINGBLOCKS
	// (or an error) through BlockValidation.isCaughtUp.
	fsmStateOverride    *blockchain.FSMStateType
	fsmStateOverrideErr error
}

func newTrackingBlockchainClient(client blockchain.ClientI) *trackingBlockchainClient {
	return &trackingBlockchainClient{
		ClientI:          client,
		invalidateCalled: make(chan struct{}),
	}
}

func (t *trackingBlockchainClient) withNotificationChannel() *trackingBlockchainClient {
	if t.notificationCh == nil {
		t.notificationCh = make(chan *blockchain_api.Notification, 1)
	}
	return t
}

func (t *trackingBlockchainClient) subscriptionChannel() chan *blockchain_api.Notification {
	if t.notificationCh == nil {
		t.notificationCh = make(chan *blockchain_api.Notification, 1)
	}
	return t.notificationCh
}

func (t *trackingBlockchainClient) withSetMinedTracking() *trackingBlockchainClient {
	if t.setMinedCalled == nil {
		t.setMinedCalled = make(chan struct{})
	}
	return t
}

// withFSMState forces GetFSMCurrentState to report the given state, bypassing
// the embedded LocalClient (which always reports RUNNING). Used to drive the
// catchup branch of BlockValidation.isCaughtUp.
func (t *trackingBlockchainClient) withFSMState(state blockchain.FSMStateType) *trackingBlockchainClient {
	t.fsmStateOverride = &state
	return t
}

// withFSMError forces GetFSMCurrentState to fail, exercising the fail-safe
// branch of isCaughtUp (an FSM-query error must be treated as not-caught-up so
// a transient hiccup never wrongly invalidates a #1031 catchup block).
func (t *trackingBlockchainClient) withFSMError(err error) *trackingBlockchainClient {
	t.fsmStateOverrideErr = err
	return t
}

func (t *trackingBlockchainClient) GetFSMCurrentState(ctx context.Context) (*blockchain.FSMStateType, error) {
	if t.fsmStateOverrideErr != nil {
		return nil, t.fsmStateOverrideErr
	}
	if t.fsmStateOverride != nil {
		return t.fsmStateOverride, nil
	}
	return t.ClientI.GetFSMCurrentState(ctx)
}

func (t *trackingBlockchainClient) InvalidateBlock(ctx context.Context, hash *chainhash.Hash) ([]chainhash.Hash, error) {
	hashes, err := t.ClientI.InvalidateBlock(ctx, hash)
	t.invalidateOnce.Do(func() {
		close(t.invalidateCalled)
	})
	return hashes, err
}

// invalidateWasCalled reports whether InvalidateBlock has been observed yet
// (non-blocking). Used by the #1031 guard test to assert a catchup floater is
// NOT rolled back.
func (t *trackingBlockchainClient) invalidateWasCalled() bool {
	select {
	case <-t.invalidateCalled:
		return true
	default:
		return false
	}
}

func (t *trackingBlockchainClient) Subscribe(ctx context.Context, tag string) (chan *blockchain_api.Notification, error) {
	if t.notificationCh != nil {
		return t.notificationCh, nil
	}
	return t.ClientI.Subscribe(ctx, tag)
}

func (t *trackingBlockchainClient) SetBlockMinedSet(ctx context.Context, hash *chainhash.Hash, minedSetGeneration uint64) error {
	if t.setMinedCalled != nil {
		t.setMinedOnce.Do(func() {
			close(t.setMinedCalled)
		})
	}
	return t.ClientI.SetBlockMinedSet(ctx, hash, minedSetGeneration)
}

func (m *MockSubtreeValidationClient) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	return 0, "MockValidator", nil
}

func (m *MockSubtreeValidationClient) CheckSubtreeFromBlock(ctx context.Context, subtreeHash chainhash.Hash, baseURL string, blockHeight uint32, blockHash, previousBlockHash *chainhash.Hash) error {
	request := subtreevalidation_api.CheckSubtreeFromBlockRequest{
		Hash:              subtreeHash.CloneBytes(),
		BaseUrl:           baseURL,
		BlockHeight:       blockHeight,
		BlockHash:         blockHash.CloneBytes(),
		PreviousBlockHash: previousBlockHash[:],
	}

	_, err := m.server.CheckSubtreeFromBlock(ctx, &request)
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

func (m *MockSubtreeValidationClient) CheckBlockSubtrees(ctx context.Context, block *model.Block, peerID, baseURL string, keepBlockAssemblyHandoff bool) error {
	blockBytes, err := block.Bytes()
	if err != nil {
		return errors.NewServiceError("failed to serialize block for subtree validation", err)
	}

	request := subtreevalidation_api.CheckBlockSubtreesRequest{
		Block:                    blockBytes,
		BaseUrl:                  baseURL,
		PeerId:                   peerID,
		KeepBlockAssemblyHandoff: keepBlockAssemblyHandoff,
	}

	_, err = m.server.CheckBlockSubtrees(ctx, &request)
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// setup prepares a test environment with necessary components for block validation
// testing. It initializes and configures:
// - Transaction metadata store
// - Validator client with mock implementation
// - Subtree validation services
// - Transaction and block storage systems
// The function returns initialized components and a cleanup function to ensure
// proper test isolation. Each configure func adjusts the settings the stores and
// the subtree validation server are built with.
func setup(t *testing.T, configure ...func(*settings.Settings)) (utxostore.Store, subtreevalidation.Interface, blockchain.ClientI, blob.Store, blob.Store, func()) {
	return setupWithSubtreeValidationStore(t, nil, configure...)
}

// setupWithSubtreeValidationStore is setup, with the subtree validation server
// reading the UTXO store through wrap, when wrap is not nil. The returned store
// is the unwrapped one.
func setupWithSubtreeValidationStore(t *testing.T, wrap func(utxostore.Store) utxostore.Store, configure ...func(*settings.Settings)) (utxostore.Store, subtreevalidation.Interface, blockchain.ClientI, blob.Store, blob.Store, func()) {
	// we only need the httpClient, utxoStore and validatorClient when blessing a transaction
	httpmock.ActivateNonDefault(util.HTTPClient())
	httpmock.RegisterResponder(
		"GET",
		`=~^/tx/[a-z0-9]+\z`,
		httpmock.NewBytesResponder(200, tx1.ExtendedBytes()),
	)

	httpmock.RegisterResponder(
		"POST",
		`=~^/subtree/[a-fA-F0-9]{64}/txs`,
		httpmock.NewBytesResponder(200, tx1.ExtendedBytes()),
	)

	ctx := context.Background()
	logger := ulogger.TestLogger{}

	tSettings := test.CreateBaseTestSettings(t)

	for _, fn := range configure {
		fn(tSettings)
	}

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	if err != nil {
		panic(err)
	}

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	if err != nil {
		panic(err)
	}
	t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

	txStore := blobmemory.New()
	subtreeStore := blobmemory.New()

	validatorClient := &validator.MockValidator{UtxoStore: utxoStore}

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	if err != nil {
		panic(err)
	}

	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	if err != nil {
		panic(err)
	}

	nilConsumer := &kafka.KafkaConsumerGroup{}

	subtreeValidationStore := utxostore.Store(utxoStore)
	if wrap != nil {
		subtreeValidationStore = wrap(utxoStore)
	}

	// t.Context() ends the listener and cache goroutines New starts when the test
	// ends; Stop does not, and they would keep the server and its stores reachable.
	subtreeValidationServer, err := subtreevalidation.New(t.Context(), ulogger.TestLogger{}, tSettings, subtreeStore, txStore, subtreeValidationStore, validatorClient, blockchainClient, nilConsumer, nilConsumer, nil, nil)
	if err != nil {
		panic(err)
	}

	err = subtreeValidationServer.Init(context.Background())
	if err != nil {
		panic(err)
	}

	subtreeValidationClient := &MockSubtreeValidationClient{
		server: subtreeValidationServer,
	}

	return utxoStore, subtreeValidationClient, blockchainClient, txStore, subtreeStore, func() {
		// Stop the subtreeValidationServer to clean up goroutines
		if err := subtreeValidationServer.Stop(context.Background()); err != nil {
			// Log the error but don't panic in cleanup
			t.Logf("Error stopping subtreeValidationServer: %v", err)
		}
		httpmock.DeactivateAndReset()
	}
}

// TestBlockValidationValidateBlockSmall verifies the validation of a small block
// with minimal transactions to ensure core validation functionality works correctly.
// This test demonstrates the basic block validation flow with a controlled set of
// test transactions and validates both the merkle root calculation and block structure.
func TestBlockValidationValidateBlockSmall(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	utxoStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	subtree, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	// Create a grandparent transaction for parentTx
	grandParentForParentTx := newTx(1000) // Create without parent
	_, _, err = utxoStore.SpendAndCreate(context.Background(), grandParentForParentTx, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 0, BlockHeight: 0}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Add parentTx to UTXO store since tx1, tx2, tx3, tx4 all reference it as their parent
	// Use WithMinedBlockInfo to set BlockID to 0 (GenesisBlockID) so validation passes
	_, _, err = utxoStore.SpendAndCreate(context.Background(), parentTx, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 0, BlockHeight: 0}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Create tx1 to reference parentTx instead of using the hex string version
	// This ensures the parent relationship is under our control
	// Use version 10 to differentiate from tx2 which uses version 1
	tx1New := newTx(10, parentTx.TxIDChainHash())
	_, _, err = utxoStore.SpendAndCreate(context.Background(), tx1New, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Update hashes to use the new transactions
	hash1New := tx1New.TxIDChainHash()

	subtreeData := subtreepkg.NewSubtreeData(subtree)

	require.NoError(t, subtree.AddNode(*hash1New, 100, 0))
	require.NoError(t, subtree.AddNode(*hash2, 100, 0))
	require.NoError(t, subtree.AddNode(*hash3, 100, 0))

	require.NoError(t, subtreeData.AddTx(tx1New, 1))

	_, _, err = utxoStore.SpendAndCreate(context.Background(), tx2, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	require.NoError(t, subtreeData.AddTx(tx2, 2))

	_, _, err = utxoStore.SpendAndCreate(context.Background(), tx3, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	require.NoError(t, subtreeData.AddTx(tx3, 3))

	_, _, err = utxoStore.SpendAndCreate(context.Background(), tx4, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)

	httpmock.RegisterResponder(
		"GET",
		`=~^/subtree/[a-z0-9]+\z`,
		httpmock.NewBytesResponder(200, nodeBytes),
	)

	subtreeDataBytes, err := subtreeData.Serialize()
	require.NoError(t, err)

	httpmock.RegisterResponder(
		"GET",
		`=~^/subtree_data/[a-z0-9]+\z`,
		httpmock.NewBytesResponder(200, subtreeDataBytes),
	)

	nBits, _ := model.NewNBitFromString("207fffff")

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	coinbase.Outputs = nil
	// Pay just the block subsidy (no fees claimed). At height 100 the coinbase-reward check runs
	// (it is skipped for height 0), and under-claiming is always valid, so this stays robust
	// regardless of the exact fees the subtree txs carry.
	_ = coinbase.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 5000000000)

	subtreeHashes := make([]*chainhash.Hash, 0)
	subtreeHashes = append(subtreeHashes, subtree.RootHash())
	// now create a subtree with the coinbase to calculate the merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbase.TxIDChainHash(), 0, uint64(coinbase.Size())) // nolint: gosec

	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	tSettings := test.CreateBaseTestSettings(t)

	tSettings.ChainCfgParams = test.MainNetParamsForSyntheticPoW()
	// This synthetic PoW fixture uses modern difficulty rules from genesis.
	tSettings.ChainCfgParams.DaaForkHeight = 0

	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  tSettings.ChainCfgParams.GenesisHash,
		HashMerkleRoot: calculatedMerkleRootHash,
		//nolint:gosec
		Timestamp: uint32(time.Now().Unix()),
		Bits:      *nBits,
		Nonce:     0,
	}

	// mine to the target difficulty
	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		blockHeader.Nonce++
	}

	// Height 100 is below mainnet's lowest checkpoint (11111), so difficulty is legitimately
	// skipped by model.BelowCheckpoint (the block cannot meet real mainnet genesis difficulty).
	// The previous height 0 relied on the raw 0 <= highestCheckpoint skip that BelowCheckpoint's
	// height > 0 guard removes. Subsidy is unchanged (50 BTC below the first halving).
	block, err := model.NewBlock(
		blockHeader,
		coinbase,
		subtreeHashes,            // should be the subtree with placeholder
		uint64(subtree.Length()), // nolint:gosec
		123123,
		100, 0)
	require.NoError(t, err)

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	tSettings.GlobalBlockHeightRetention = uint32(0)
	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)
	start := time.Now()

	err = blockValidation.ValidateBlock(context.Background(), block, "http://localhost:8000")
	require.NoError(t, err)

	t.Logf("Time taken: %s\n", time.Since(start))
}

// TestBlockValidationValidateBlock tests block validation at scale by processing
// a larger block with 1024 transactions. This test ensures the validation system
// can handle production-level transaction volumes while maintaining proper
// validation of all block components including merkle roots, transaction validity,
// and block structure.
func TestBlockValidationValidateBlock(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	txCount := 1024
	// subtreeHashes := make([]*chainhash.Hash, 0)

	utxoStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	subtree, err := subtreepkg.NewTreeByLeafCount(txCount)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)

	fees := 0

	for i := 0; i < txCount-1; i++ {
		// Create a parent transaction and add it to the UTXO store
		// This ensures that when we create child transactions, their parents exist
		// Use WithMinedBlockInfo to set BlockID to 0 (GenesisBlockID) so validation passes
		parentTx := newTx(uint32(i + 10000)) // Create parent without parent (no second param)
		_, _, err = utxoStore.SpendAndCreate(context.Background(), parentTx, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 0, BlockHeight: 0}), utxostore.WithCreateOnly())
		require.NoError(t, err)

		//nolint:gosec
		tx := newTx(uint32(i), parentTx.TxIDChainHash())

		require.NoError(t, subtree.AddNode(*tx.TxIDChainHash(), 100, 0))
		require.NoError(t, subtreeMeta.SetTxInpointsFromTx(tx))

		fees += 100

		_, _, err = utxoStore.SpendAndCreate(context.Background(), tx, 0, utxostore.WithCreateOnly())
		require.NoError(t, err)
	}

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)

	httpmock.RegisterResponder(
		"GET",
		`=~^/subtree/[a-z0-9]+\z`,
		httpmock.NewBytesResponder(200, nodeBytes),
	)

	nBits, _ := model.NewNBitFromString("207fffff")
	hashPrevBlock, _ := chainhash.NewHashFromStr("0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206")

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	coinbase.Outputs = nil
	_ = coinbase.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 5000000000+uint64(fees)) // nolint: gosec

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)

	err = subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)
	require.NoError(t, err)

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)

	err = subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes)
	require.NoError(t, err)

	// require.NoError(t, err)
	// t.Logf("subtree hash: %s", subtree.RootHash().String())

	// var merkleRootsubtreeHashes []*chainhash.Hash
	subtreeHashes := make([]*chainhash.Hash, 0)
	subtreeHashes = append(subtreeHashes, subtree.RootHash())
	// now create a subtree with the coinbase to calculate the merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbase.TxIDChainHash(), 0, uint64(coinbase.Size())) // nolint: gosec

	// if len(subtreeHashes) == 1 {
	calculatedMerkleRootHash := replicatedSubtree.RootHash()
	// } else {
	// 	calculatedMerkleRootHash, err = calculateMerkleRoot(merkleRootsubtreeHashes)
	// 	require.NoError(t, err)
	// }

	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  hashPrevBlock,
		HashMerkleRoot: calculatedMerkleRootHash,
		//nolint:gosec
		Timestamp: uint32(time.Now().Unix()),
		Bits:      *nBits,
		Nonce:     0,
	}

	// mine to the target difficulty
	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		blockHeader.Nonce++
	}

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams.CoinbaseMaturity = 0

	block, err := model.NewBlock(
		blockHeader,
		coinbase,
		subtreeHashes,            // should be the subtree with placeholder
		uint64(subtree.Length()), // nolint:gosec
		123123,
		1, 0)
	require.NoError(t, err)

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	tSettings.GlobalBlockHeightRetention = uint32(0)
	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)
	start := time.Now()

	err = blockValidation.ValidateBlock(context.Background(), block, "http://localhost:8000")
	require.NoError(t, err)

	t.Logf("Time taken: %s\n", time.Since(start))
}

// TestBlockValidationShouldNotAllowDuplicateCoinbasePlaceholder verifies that
// the validation system correctly enforces the Bitcoin protocol rule preventing
// duplicate coinbase placeholders within a block's transaction structure.
// This test ensures the integrity of block reward distribution.
func TestBlockValidationShouldNotAllowDuplicateCoinbasePlaceholder(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	utxoStore, subtreeValidationClient, blockchainClient, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	nBits, _ := model.NewNBitFromString("207fffff")
	hashPrevBlock, _ := chainhash.NewHashFromStr("0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206")

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	coinbase.Outputs = nil
	_ = coinbase.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 5000000000+300)

	require.True(t, coinbase.IsCoinbase())

	_, _, err = utxoStore.SpendAndCreate(context.Background(), coinbase, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	subtree, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	require.Error(t, subtree.AddCoinbaseNode())

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)

	httpmock.RegisterResponder(
		"GET",
		`=~^/subtree/[a-z0-9]+\z`,
		httpmock.NewBytesResponder(200, nodeBytes),
	)

	subtreeHashes := make([]*chainhash.Hash, 0)
	subtreeHashes = append(subtreeHashes, subtree.RootHash())
	// now create a subtree with the coinbase to calculate the merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbase.TxIDChainHash(), 0, uint64(coinbase.Size())) // nolint: gosec

	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  hashPrevBlock,
		HashMerkleRoot: calculatedMerkleRootHash,
		//nolint:gosec
		Timestamp: uint32(time.Now().Unix()),
		Bits:      *nBits,
		Nonce:     0,
	}

	// mine to the target difficulty
	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		blockHeader.Nonce++
	}

	tSettings := test.CreateBaseTestSettings(t)

	block := &model.Block{
		Header:           blockHeader,
		CoinbaseTx:       coinbase,
		TransactionCount: uint64(subtree.Length()), // nolint: gosec
		SizeInBytes:      123123,
		Subtrees:         subtreeHashes, // should be the subtree with placeholder
	}

	tSettings.GlobalBlockHeightRetention = uint32(0)
	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)
	start := time.Now()
	// err = blockValidation.ValidateBlock(context.Background(), block, "http://localhost:8000")
	err = blockValidation.ValidateBlock(context.Background(), block, "legacy")
	require.Error(t, err)
	t.Logf("Time taken: %s\n", time.Since(start))
}

// TestBlockValidationShouldNotAllowDuplicateCoinbaseTx ensures that blocks
// containing multiple coinbase transactions are rejected. This validation is
// critical for maintaining the Bitcoin protocol's monetary policy by preventing
// multiple block rewards within a single block.
func TestBlockValidationShouldNotAllowDuplicateCoinbaseTx(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	utxoStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	nBits, _ := model.NewNBitFromString("207fffff")
	hashPrevBlock, _ := chainhash.NewHashFromStr("0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206")

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	coinbase.Outputs = nil
	_ = coinbase.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 5000000000+300)

	require.True(t, coinbase.IsCoinbase())

	_, _, err = utxoStore.SpendAndCreate(context.Background(), coinbase, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	subtree, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*coinbase.TxIDChainHash(), 100, 0))

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)

	httpmock.RegisterResponder(
		"GET",
		`=~^/subtree/[a-z0-9]+\z`,
		httpmock.NewBytesResponder(200, nodeBytes),
	)

	subtreeHashes := make([]*chainhash.Hash, 0)
	subtreeHashes = append(subtreeHashes, subtree.RootHash())
	// now create a subtree with the coinbase to calculate the merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbase.TxIDChainHash(), 0, uint64(coinbase.Size())) // nolint: gosec

	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  hashPrevBlock,
		HashMerkleRoot: calculatedMerkleRootHash,
		//nolint:gosec
		Timestamp: uint32(time.Now().Unix()),
		Bits:      *nBits,
		Nonce:     0,
	}

	// mine to the target difficulty
	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		blockHeader.Nonce++
	}

	tSettings := test.CreateBaseTestSettings(t)

	block := &model.Block{
		Header:           blockHeader,
		CoinbaseTx:       coinbase,
		TransactionCount: uint64(subtree.Length()), // nolint: gosec
		SizeInBytes:      123123,
		Subtrees:         subtreeHashes, // should be the subtree with placeholder
	}

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	tSettings.GlobalBlockHeightRetention = uint32(0)
	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)
	start := time.Now()
	// err = blockValidation.ValidateBlock(context.Background(), block, "http://localhost:8000")
	err = blockValidation.ValidateBlock(context.Background(), block, "legacy")
	require.Error(t, err)
	t.Logf("Time taken: %s\n", time.Since(start))
}

// TestInvalidBlockWithoutGenesisBlock verifies that blocks not properly
// connected to the genesis block are rejected. This test ensures the blockchain's
// fundamental requirement of an unbroken chain back to the genesis block,
// preventing any potential chain splits or invalid block sequences.
func TestInvalidBlockWithoutGenesisBlock(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	utxoStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	subtree, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	// Create parent transaction for tx2, tx3, tx4 (they all reference parentTx)
	// Use WithMinedBlockInfo to set BlockID to 0 (GenesisBlockID) so validation passes
	_, _, err = utxoStore.SpendAndCreate(context.Background(), parentTx, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 0, BlockHeight: 0}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Create tx1 with a parent reference to parentTx
	tx1Test := newTx(10, parentTx.TxIDChainHash())
	hash1Test := tx1Test.TxIDChainHash()

	require.NoError(t, subtree.AddNode(*hash1Test, 100, 0))
	require.NoError(t, subtree.AddNode(*hash2, 100, 0))
	require.NoError(t, subtree.AddNode(*hash3, 100, 0))

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(tx1Test))
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(tx2))
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(tx3))

	_, _, err = utxoStore.SpendAndCreate(context.Background(), tx1Test, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	_, _, err = utxoStore.SpendAndCreate(context.Background(), tx2, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	_, _, err = utxoStore.SpendAndCreate(context.Background(), tx3, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	_, _, err = utxoStore.SpendAndCreate(context.Background(), tx4, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)

	httpmock.RegisterResponder(
		"GET",
		`=~^/subtree/[a-z0-9]+\z`,
		httpmock.NewBytesResponder(200, nodeBytes),
	)

	nBits, _ := model.NewNBitFromString("2000ffff")
	hashPrevBlock, _ := chainhash.NewHashFromStr("ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	coinbase.Outputs = nil

	_ = coinbase.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 5000000000+300)

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	subtreeHashes := make([]*chainhash.Hash, 0)
	subtreeHashes = append(subtreeHashes, subtree.RootHash())
	// now create a subtree with the coinbase to calculate the merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbase.TxIDChainHash(), 0, uint64(coinbase.Size())) // nolint: gosec

	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  hashPrevBlock,
		HashMerkleRoot: calculatedMerkleRootHash,
		//nolint:gosec
		Timestamp: uint32(time.Now().Unix()),
		Bits:      *nBits,
		Nonce:     0,
	}

	// mine to the target difficulty
	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		blockHeader.Nonce++
	}

	tSettings := test.CreateBaseTestSettings(t)
	// Reduce retry settings for faster test failure
	tSettings.BlockValidation.IsParentMinedRetryMaxRetry = 2

	block := &model.Block{
		Header:           blockHeader,
		CoinbaseTx:       coinbase,
		TransactionCount: uint64(subtree.Length()), // nolint: gosec
		SizeInBytes:      123123,
		Subtrees:         subtreeHashes, // should be the subtree with placeholder
	}

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	tSettings.GlobalBlockHeightRetention = uint32(0)
	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)
	start := time.Now()

	err = blockValidation.ValidateBlock(context.Background(), block, "http://localhost:8000")
	require.Error(t, err)

	t.Logf("Time taken: %s\n", time.Since(start))

	// With parent transaction validation fix, blocks now properly validate parent existence
	// This block should still be invalid (either SERVICE_ERROR, BLOCK_INVALID, or BLOCK_ERROR depending on which check fails first)
	require.True(t, errors.Is(err, errors.ErrServiceError) || errors.Is(err, errors.ErrBlockInvalid) || errors.Is(err, errors.ErrBlockError),
		"Expected either SERVICE_ERROR (no genesis connection), BLOCK_INVALID, or BLOCK_ERROR, got: %v", err)
}

func TestInvalidChainWithoutGenesisBlock(t *testing.T) {
	// Given: A blockchain setup with a chain that does not connect to the Genesis block
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	utxoStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	// Ensure transactions are stored
	t.Logf("Storing transactions in utxoStore...")

	txns := []*bt.Tx{tx1, tx2, tx3, tx4}
	for i, tx := range txns {
		_, _, err := utxoStore.SpendAndCreate(context.Background(), tx, 0, utxostore.WithCreateOnly())
		require.NoError(t, err, "Failed to store tx%d: %v", i+1, tx.TxIDChainHash())
		t.Logf("Stored tx%d: %s", i+1, tx.TxIDChainHash())
	}

	// Build the chain starting from a block that does not connect to the Genesis block
	numBlocks := 5
	previousBlockHash, _ := chainhash.NewHashFromStr("ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff")

	var blocks []*model.Block

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.IsParentMinedRetryMaxRetry = 2

	for i := 0; i < numBlocks; i++ {
		subtree, err := subtreepkg.NewTreeByLeafCount(4)
		require.NoError(t, err)
		require.NoError(t, subtree.AddCoinbaseNode())

		require.NoError(t, subtree.AddNode(*hash1, 100, 0))
		require.NoError(t, subtree.AddNode(*hash2, 100, 0))
		require.NoError(t, subtree.AddNode(*hash3, 100, 0))

		nodeBytes, err := subtree.SerializeNodes()
		require.NoError(t, err)

		httpmock.RegisterResponder(
			"GET",
			`=~^/subtree/[a-z0-9]+\z`,
			httpmock.NewBytesResponder(200, nodeBytes),
		)

		nBits, _ := model.NewNBitFromString("2000ffff")

		coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
		require.NoError(t, err)

		coinbase.Outputs = nil

		_ = coinbase.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 5000000000+300)

		subtreeBytes, err := subtree.Serialize()
		require.NoError(t, err)
		err = subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes, options.WithAllowOverwrite(true))
		require.NoError(t, err)

		subtreeHashes := []*chainhash.Hash{subtree.RootHash()}
		// now create a subtree with the coinbase to calculate the merkle root
		replicatedSubtree := subtree.Duplicate()
		replicatedSubtree.ReplaceRootNode(coinbase.TxIDChainHash(), 0, uint64(coinbase.Size())) // nolint: gosec

		calculatedMerkleRootHash := replicatedSubtree.RootHash()

		blockHeader := &model.BlockHeader{
			Version:        1,
			HashPrevBlock:  previousBlockHash,
			HashMerkleRoot: calculatedMerkleRootHash,
			//nolint:gosec
			Timestamp: uint32(time.Now().Unix()),
			Bits:      *nBits,
			Nonce:     0,
		}

		// Mine to the target difficulty
		for {
			if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
				break
			}

			blockHeader.Nonce++
		}

		block, err := model.NewBlock(
			blockHeader,
			coinbase,
			subtreeHashes,            // should be the subtree with placeholder
			uint64(subtree.Length()), // nolint:gosec
			123123,
			0, 0)
		require.NoError(t, err)

		blocks = append(blocks, block)
		previousBlockHash = block.Header.Hash() // Update the previous block hash for the next block
	}

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	tSettings.GlobalBlockHeightRetention = uint32(0)
	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

	// When: The last block in the chain is validated
	start := time.Now()
	err = blockValidation.ValidateBlock(context.Background(), blocks[len(blocks)-1], "http://localhost:8000")

	// Then: An error should be received because the chain does not connect to the Genesis block
	require.Error(t, err)
	t.Logf("Error received as expected: %s", err.Error())
	t.Logf("Time taken: %s\n", time.Since(start))
}

// TestBlockValidationMerkleTreeValidation implements the TNE-1.2 specification
// requirement that Teranode must accurately calculate and validate merkle trees
// for all blocks. This test verifies both successful validation of correct
// merkle roots and proper rejection of blocks with invalid merkle roots.
//
// The test covers:
// - Correct merkle root calculation from transaction set
// - Validation of valid merkle root values
// - Detection and rejection of invalid merkle roots
// - Proper handling of block header verification
func TestBlockValidationMerkleTreeValidation(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tSettings := test.CreateBaseTestSettings(t)

	txCount := 4 // We'll use 4 transactions to keep it simple
	utxoStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)

	defer deferFunc()

	// Create a subtree with our transactions
	subtree, err := subtreepkg.NewTreeByLeafCount(txCount)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)

	// Add transactions to the subtree
	fees := 0

	for i := 0; i < txCount-1; i++ {
		// Create a parent transaction and add it to the UTXO store
		// This ensures that when we create child transactions, their parents exist
		// Use WithMinedBlockInfo to set BlockID to 0 (GenesisBlockID) so validation passes
		parentTx := newTx(uint32(i + 10000)) // Create parent without parent (no second param)
		_, _, err = utxoStore.SpendAndCreate(context.Background(), parentTx, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 0, BlockHeight: 0}), utxostore.WithCreateOnly())
		require.NoError(t, err)

		tx := newTx(uint32(i), parentTx.TxIDChainHash()) //nolint:gosec

		require.NoError(t, subtree.AddNode(*tx.TxIDChainHash(), 100, 0))
		require.NoError(t, subtreeMeta.SetTxInpointsFromTx(tx))

		fees += 100

		_, _, err = utxoStore.SpendAndCreate(context.Background(), tx, 0, utxostore.WithCreateOnly())
		require.NoError(t, err)
	}

	// Create coinbase transaction
	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	coinbase.Outputs = nil
	_ = coinbase.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 5000000000+uint64(fees)) //nolint:gosec

	// Store subtree
	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)

	// Mock the HTTP endpoint for the subtree
	httpmock.RegisterResponder(
		"GET",
		fmt.Sprintf("/subtree/%s", subtree.RootHash().String()),
		httpmock.NewBytesResponder(200, nodeBytes),
	)

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	// Create subtree hashes and calculate merkle root
	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbase.TxIDChainHash(), 0, uint64(coinbase.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	// Create block header with correct merkle root
	nBits, _ := model.NewNBitFromString("207fffff")
	hashPrevBlock, _ := chainhash.NewHashFromStr("0f9188f13cb7b2c71f2a335e3a4fc328bf5beb436012afca590b1a11466e2206")

	//nolint:gosec
	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  hashPrevBlock,
		HashMerkleRoot: calculatedMerkleRootHash,
		Timestamp:      uint32(time.Now().Unix()),
		Bits:           *nBits,
		Nonce:          0,
	}

	// mine to target difficulty
	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		blockHeader.Nonce++
	}

	// Create the block with valid merkle root
	validBlock, err := model.NewBlock(
		blockHeader,
		coinbase,
		subtreeHashes,
		uint64(subtree.Length()), //nolint:gosec
		123123,
		101, 0)
	require.NoError(t, err)

	// Setup blockchain store and client
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// Create block validation instance
	tSettings.BlockValidation.OptimisticMining = false

	tSettings.GlobalBlockHeightRetention = uint32(0)
	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

	// Test valid merkle root
	err = blockValidation.ValidateBlock(context.Background(), validBlock, "http://localhost:8000")
	require.NoError(t, err, "Block validation should succeed with valid merkle root")

	// Create block with invalid merkle root
	invalidBlockHeader := &model.BlockHeader{
		Version:        blockHeader.Version,
		HashPrevBlock:  blockHeader.HashPrevBlock,
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      blockHeader.Timestamp,
		Bits:           blockHeader.Bits,
		Nonce:          blockHeader.Nonce,
	}

	invalidBlockHeader.HashMerkleRoot = coinbase.TxIDChainHash() // Invalid merkle root

	// Mine the invalid block to meet target difficulty
	for {
		if ok, _, _ := invalidBlockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		invalidBlockHeader.Nonce++
	}

	invalidBlock, err := model.NewBlock(
		invalidBlockHeader,
		coinbase,
		[]*chainhash.Hash{subtree.RootHash()},
		uint64(subtree.Length()), //nolint:gosec
		123123,
		0, 0)
	require.NoError(t, err)

	// Test invalid merkle root
	err = blockValidation.ValidateBlock(context.Background(), invalidBlock, "http://localhost:8000")
	require.ErrorContains(t, err, "merkle root does not match")
}

// TestBlockValidationRequestMissingTransaction implements the TNE-2 specification
// requirement for handling missing transactions. When Teranode encounters an unknown
// transaction within a block, it must request and validate that transaction from
// the proposing node according to section 3.11 requirements.
//
// The test verifies:
// - Detection of missing transactions during block validation
// - Successful retrieval of missing transactions from peer nodes
// - Proper validation of retrieved transactions
// - Integration of validated transactions into the transaction store
// - Completion of block validation after resolving missing transactions
func TestBlockValidationRequestMissingTransaction(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tSettings := test.CreateBaseTestSettings(t)

	utxoStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	// Create a chain of transactions
	txs := transactions.CreateTestTransactionChainWithCount(t, 5) // coinbase + 3 transactions
	tx0, tx1, tx2, tx3 := txs[0], txs[1], txs[2], txs[3]

	// Store all transactions except tx3 (which will be our missing transaction)
	for _, tx := range txs[:3] { // Store all except tx3
		_, _, err := utxoStore.SpendAndCreate(context.Background(), tx, 100, utxostore.WithCreateOnly())
		require.NoError(t, err)
	}

	blockIDsMap, err := utxoStore.SetMinedMulti(t.Context(), []*chainhash.Hash{tx0.TxIDChainHash()}, utxostore.MinedBlockInfo{
		BlockID:     0,
		BlockHeight: 1,
		SubtreeIdx:  0,
	})
	require.NoError(t, err)
	require.Len(t, blockIDsMap, 1)
	require.Equal(t, []uint32{0}, blockIDsMap[*tx0.TxIDChainHash()])

	// Create a subtree with our transactions
	subtree, err := subtreepkg.NewTreeByLeafCount(4) // 4 transactions including coinbase
	require.NoError(t, err)

	// Add coinbase placeholder
	require.NoError(t, subtree.AddCoinbaseNode())

	// Add transactions to subtree
	for i, tx := range []*bt.Tx{tx1, tx2, tx3} {
		hash := tx.TxIDChainHash()
		require.NoError(t, subtree.AddNode(*hash, uint64(tx.Size()), uint64(i))) //nolint:gosec
	}

	require.True(t, subtree.IsComplete(), "Subtree should be complete")
	require.Equal(t, subtree.Length(), 4, "Subtree should have 4 transactions")

	// Calculate total fees for coinbase
	fees := uint64(0)
	for _, tx := range []*bt.Tx{tx1, tx2, tx3} {
		fees += tx.TotalInputSatoshis() - tx.TotalOutputSatoshis()
	}

	// Create block header. Use the regtest expected nBits (207fffff) so the difficulty-
	// correctness check passes: block.Height here is 0, which no longer skips difficulty
	// now that the skip uses model.BelowCheckpoint (height > 0 guard) rather than a raw
	// height <= highestCheckpoint(0) comparison.
	nBits, _ := model.NewNBitFromString("207fffff")
	hashPrevBlock := chaincfg.RegressionNetParams.GenesisBlock.BlockHash()

	// Calculate merkle root using coinbase and subtree
	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  &hashPrevBlock,
		HashMerkleRoot: calculatedMerkleRootHash,
		Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
		Bits:           *nBits,
		Nonce:          0,
	}

	// Mine to target difficulty
	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		blockHeader.Nonce++
	}

	// Create the block
	block, err := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()), //nolint:gosec
		func() uint64 {
			totalSize := int64(0)

			for _, tx := range []*bt.Tx{coinbaseTx, tx1, tx2, tx3} {
				size := tx.Size()
				if size < 0 {
					t.Fatal("negative transaction size")
				}

				totalSize += int64(size)
			}

			if totalSize < 0 {
				t.Fatal("negative total size")
			}

			return uint64(totalSize)
		}(),
		0, 0)

	require.NoError(t, err)

	// Setup blockchain store and client
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// Mock HTTP endpoints
	httpmock.RegisterResponder(
		"GET",
		fmt.Sprintf("/subtree/%s", subtreeHashes[0].String()),
		func(req *http.Request) (*http.Response, error) {
			if subtree.Length() < 0 {
				return nil, errors.NewError("negative subtree length")
			}

			nodes := subtree.Nodes

			var responseBytes []byte
			for _, node := range nodes {
				responseBytes = append(responseBytes, node.Hash[:]...)
			}

			return httpmock.NewBytesResponse(200, responseBytes), nil
		},
	)

	subtreeData := subtreepkg.NewSubtreeData(subtree)
	require.NoError(t, subtreeData.AddTx(tx1, 1))
	require.NoError(t, subtreeData.AddTx(tx2, 2))
	require.NoError(t, subtreeData.AddTx(tx3, 3))

	subtreeDataBytes, err := subtreeData.Serialize()
	require.NoError(t, err)

	httpmock.RegisterResponder(
		"GET",
		`=~^/subtree_data/[a-z0-9]+\z`,
		httpmock.NewBytesResponder(200, subtreeDataBytes),
	)

	httpmock.RegisterRegexpMatcherResponder(
		"POST",
		regexp.MustCompile("/subtree/[a-fA-F0-9]{64}/txs$"),
		httpmock.Matcher{},
		func(req *http.Request) (*http.Response, error) {
			body, err := io.ReadAll(req.Body)
			if err != nil {
				return nil, err
			}

			numHashes := len(body) / 32

			var responseBytes []byte

			for i := 0; i < numHashes; i++ {
				hashBytes := body[i*32 : (i+1)*32]
				hash, err := chainhash.NewHash(hashBytes)
				require.NoError(t, err)

				var tx *bt.Tx

				switch hash.String() {
				case tx1.TxIDChainHash().String():
					tx = tx1
				case tx2.TxIDChainHash().String():
					tx = tx2
				case tx3.TxIDChainHash().String():
					tx = tx3
				default:
					return nil, errors.NewError("unexpected hash in request: " + hash.String())
				}

				responseBytes = append(responseBytes, tx.ExtendedBytes()...)
			}

			return httpmock.NewBytesResponse(200, responseBytes), nil
		},
	)

	// Create block validation instance with optimistic mining disabled
	tSettings.BlockValidation.OptimisticMining = false
	tSettings.GlobalBlockHeightRetention = uint32(0)
	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

	// Test block validation - it should request the missing transaction
	err = blockValidation.ValidateBlock(context.Background(), block, "http://localhost:8000")
	require.NoError(t, err, "Block validation should succeed after retrieving missing transaction")

	// Verify that the missing transaction was stored
	exists, err := utxoStore.Get(context.Background(), tx3.TxIDChainHash())
	require.NoError(t, err)
	require.NotEmpty(t, exists, "The missing transaction should have been stored after validation")
}

func TestBlockValidationExcessiveBlockSize(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tests := []struct {
		name               string
		excessiveBlockSize int
		blockSize          uint64
		expectError        bool
		errorMessage       string
	}{
		{
			name:               "Block size within limit",
			excessiveBlockSize: 1000000,
			blockSize:          999999,
			expectError:        false,
		},
		{
			name:               "Block size equals limit",
			excessiveBlockSize: 1000000,
			blockSize:          1000000,
			expectError:        false,
		},
		{
			name:               "Block size exceeds limit",
			excessiveBlockSize: 1000000,
			blockSize:          1000001,
			expectError:        true,
			errorMessage:       "block size 1000001 exceeds excessiveblocksize 1000000",
		},
		{
			name:               "Zero excessive block size (unlimited)",
			excessiveBlockSize: 0,
			blockSize:          5000000000,
			expectError:        false,
		},
		{
			name:               "Very large block within 4GB default",
			excessiveBlockSize: 4294967296,
			blockSize:          4294967295,
			expectError:        false,
		},
		{
			name:               "Block exceeds 4GB default",
			excessiveBlockSize: 4294967296,
			blockSize:          4294967297,
			expectError:        true,
			errorMessage:       "block size 4294967297 exceeds excessiveblocksize 4294967296",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Setup test environment
			utxoStore, subtreeValidationClient, _, txStore, subtreeStore, cleanup := setup(t)
			defer cleanup()

			// Create test settings with specified excessive block size
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.Policy.ExcessiveBlockSize = tt.excessiveBlockSize

			// Create blockchain store
			blockchainStoreURL, err := url.Parse("sqlitememory://")
			require.NoError(t, err)
			blockchainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, blockchainStoreURL, tSettings)
			require.NoError(t, err)

			// Create blockchain client
			blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockchainStore, nil, nil)
			require.NoError(t, err)

			tSettings.GlobalBlockHeightRetention = uint32(1)

			// Create block validator with 10 minute bloom filter expiration
			blockValidator := NewBlockValidation(
				ctx, // Use the context with cancel
				ulogger.TestLogger{},
				tSettings,
				blockchainClient,
				subtreeStore,
				txStore,
				utxoStore,
				nil,
				subtreeValidationClient,
			)

			// Create a valid block header
			nBits, _ := model.NewNBitFromString("2000ffff")
			hashPrevBlock := chaincfg.RegressionNetParams.GenesisHash
			merkleRoot := chainhash.Hash{}

			blockHeader := &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  hashPrevBlock,
				HashMerkleRoot: &merkleRoot,
				Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
				Bits:           *nBits,
				Nonce:          0,
			}

			// Create a test block with specified size and valid header
			block := &model.Block{
				Header:           blockHeader,
				SizeInBytes:      tt.blockSize,
				TransactionCount: 1,
				CoinbaseTx:       tx1,                 // Using tx1 from test setup
				Subtrees:         []*chainhash.Hash{}, // Initialize empty subtrees slice
			}
			// Set the settings to avoid nil pointer dereference

			// Validate the block
			err = blockValidator.ValidateBlock(ctx, block, "test")

			if tt.expectError {
				require.Error(t, err)
				require.Contains(t, err.Error(), tt.errorMessage)
			} else if err != nil {
				// For non-error cases, we only care about the excessive block size check
				// If there are other validation errors, we can ignore them
				require.NotContains(t, err.Error(), "exceeds excessiveblocksize")
			}
		})
	}
}

func TestBlockValidation_IncompleteBlockNilCoinbase(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tests := []struct {
		name        string
		coinbaseTx  *bt.Tx
		expectError string
	}{
		{
			name:        "Nil coinbase tx returns ErrBlockIncomplete",
			coinbaseTx:  nil,
			expectError: "coinbase tx is nil or empty",
		},
		{
			name:        "Coinbase with nil inputs returns ErrBlockIncomplete",
			coinbaseTx:  &bt.Tx{Inputs: nil},
			expectError: "coinbase tx is nil or empty",
		},
		{
			name:        "Coinbase with empty inputs returns ErrBlockIncomplete",
			coinbaseTx:  &bt.Tx{Inputs: []*bt.Input{}},
			expectError: "coinbase tx is nil or empty",
		},
		{
			// A stand-in coinbase: outputs but no input. The header does not commit to it, so it
			// is missing data from the peer, not a miner's invalid coinbase.
			name:        "Output-only coinbase the header does not commit to returns ErrBlockIncomplete",
			coinbaseTx:  &bt.Tx{Outputs: []*bt.Output{{Satoshis: 50 * 100_000_000, LockingScript: &bscript.Script{0x51}}}},
			expectError: "coinbase tx is nil or empty",
		},
		// A zero-input coinbase on a body that carries subtrees is not missing data: the merkle
		// check over the subtrees judges it. TestCoinbaseNotDelivered_ZeroInputOnSubtreeBody covers
		// that shape.
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			utxoStore, subtreeValidationClient, _, txStore, subtreeStore, cleanup := setup(t)
			defer cleanup()

			tSettings := test.CreateBaseTestSettings(t)

			blockchainStoreURL, err := url.Parse("sqlitememory://")
			require.NoError(t, err)
			blockchainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, blockchainStoreURL, tSettings)
			require.NoError(t, err)

			blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockchainStore, nil, nil)
			require.NoError(t, err)

			blockValidator := NewBlockValidation(
				ctx,
				ulogger.TestLogger{},
				tSettings,
				blockchainClient,
				subtreeStore,
				txStore,
				utxoStore,
				nil,
				subtreeValidationClient,
			)

			nBits, _ := model.NewNBitFromString("2000ffff")
			hashPrevBlock := chaincfg.RegressionNetParams.GenesisHash
			merkleRoot := chainhash.Hash{}

			blockHeader := &model.BlockHeader{
				Version:        1,
				HashPrevBlock:  hashPrevBlock,
				HashMerkleRoot: &merkleRoot,
				Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
				Bits:           *nBits,
				Nonce:          0,
			}

			block := &model.Block{
				Header:           blockHeader,
				SizeInBytes:      1000,
				TransactionCount: 1,
				CoinbaseTx:       tt.coinbaseTx,
				Subtrees:         []*chainhash.Hash{},
			}

			err = blockValidator.ValidateBlock(ctx, block, "test")
			require.Error(t, err)
			require.True(t, errors.Is(err, errors.ErrBlockIncomplete), "expected ErrBlockIncomplete, got: %v", err)
			require.False(t, errors.Is(err, errors.ErrBlockInvalid), "should NOT be ErrBlockInvalid")
			require.False(t, errors.Is(err, errors.ErrBlockCorrupt), "should NOT be ErrBlockCorrupt")
			require.Contains(t, err.Error(), tt.expectError)
			requireNothingPersisted(ctx, t, blockchainClient, block.Hash())
		})
	}
}

func Test_validateBlockSubtrees(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tSettings := test.CreateBaseTestSettings(t)

	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  &chainhash.Hash{},
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
		Bits:           model.NBit{},
		Nonce:          0,
	}

	subtree1, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree1.AddCoinbaseNode())
	require.NoError(t, subtree1.AddNode(*hash1, 100, 0))

	subtree2, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree2.AddNode(*hash2, 100, 0))
	require.NoError(t, subtree2.AddNode(*hash3, 100, 0))

	t.Run("smoke test", func(t *testing.T) {
		utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
		defer deferFunc()

		subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
		subtreeValidationClient.Mock.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

		blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, nil, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

		block := &model.Block{
			Header:   blockHeader,
			Subtrees: make([]*chainhash.Hash, 0),
		}

		err = blockValidation.validateBlockSubtrees(t.Context(), block, "", "http://localhost:8000", false)
		require.NoError(t, err)
	})

	t.Run("processing in parallel", func(t *testing.T) {
		utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
		defer deferFunc()

		subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
		subtreeValidationClient.Mock.On("CheckSubtreeFromBlock", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)
		subtreeValidationClient.Mock.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

		blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, nil, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

		block := &model.Block{
			Header:           blockHeader,
			SizeInBytes:      123,
			TransactionCount: 2,
			CoinbaseTx:       tx1,
			Subtrees: []*chainhash.Hash{
				subtree1.RootHash(),
				subtree2.RootHash(),
			},
		}

		require.NoError(t, blockValidation.validateBlockSubtrees(t.Context(), block, "", "http://localhost:8000", false))
	})

	t.Run("fallback to series", func(t *testing.T) {
		utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
		defer deferFunc()

		subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
		// First call - for subtree1 - success
		subtreeValidationClient.Mock.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(nil).
			Once().
			Run(func(args mock.Arguments) {
				// subtree was validated properly, let's add it to our subtree store so it doesn't get checked again
				subtreeBytes, err := subtree1.Serialize()
				require.NoError(t, err)

				require.NoError(t, subtreeStore.Set(context.Background(), subtree1.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))
			})

		blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, nil, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

		block := &model.Block{
			Header:           blockHeader,
			SizeInBytes:      123,
			TransactionCount: 2,
			CoinbaseTx:       tx1,
			Subtrees: []*chainhash.Hash{
				subtree1.RootHash(),
				subtree2.RootHash(),
			},
		}

		require.NoError(t, blockValidation.validateBlockSubtrees(t.Context(), block, "", "http://localhost:8000", false))

		// check that the subtree validation was called 3 times
		assert.Len(t, subtreeValidationClient.Calls, 1)
	})
}

// TestBlockValidation_UnboundCoinbaseLengthTamperBreaksMerkleBinding tampers the coinbase's
// unlocking script AFTER the block was built around the original coinbase txid, which changes the
// coinbase txid and so breaks the merkle binding the header already committed to. The body never
// reaches the merkle-bound branch of block.Valid's coinbase-length check (step 4b): CheckMerkleRoot
// (step 8) fails first, on the same unbound-body principle, and the block stays corrupt with
// nothing persisted (bitcoin-sv/teranode#4692). The bound case — a genuinely merkle-matching body
// whose coinbase length is bad — is covered separately at the service level in
// TestValidateBlock_CoinbaseLengthBinding_Service, where it is condemned invalid.
func TestBlockValidation_UnboundCoinbaseLengthTamperBreaksMerkleBinding(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)

	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// Create a valid block, then tamper with coinbase script length after the fact — this changes
	// the coinbase txid, which the header's merkle root no longer commits to.
	block := createValidBlock(t, tSettings, txMetaStore, subtreeValidationClient, blockchainClient, txStore, subtreeStore)
	block.CoinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x01}) // Too short

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)
	err = blockValidation.ValidateBlock(context.Background(), block, "test")
	require.ErrorContains(t, err, "BLOCK_CORRUPT")
	require.True(t, errors.IsBlockCorrupt(err))
	require.False(t, errors.Is(err, errors.ErrBlockInvalid))

	exists, existsErr := blockchainClient.GetBlockExists(context.Background(), block.Header.Hash())
	require.NoError(t, existsErr)
	require.False(t, exists, "a corrupt (unbound) block must never be persisted")
}

func createValidBlock(t *testing.T, tSettings *settings.Settings, txMetaStore utxostore.Store, subtreeValidationClient subtreevalidation.Interface, blockchainClient blockchain.ClientI, txStore blob.Store, subtreeStore blob.Store) *model.Block {
	// Create a private key and address for outputs
	privateKey, err := bec.NewPrivateKey()
	require.NoError(t, err)
	address, err := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	require.NoError(t, err)

	// Create coinbase transaction
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From(
		"0000000000000000000000000000000000000000000000000000000000000000",
		0xffffffff,
		"",
		0,
	)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	// Create a normal transaction spending the coinbase
	tx1 := bt.NewTx()

	err = tx1.FromUTXOs(&bt.UTXO{
		TxIDHash:      coinbaseTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: coinbaseTx.Outputs[0].LockingScript,
		Satoshis:      coinbaseTx.Outputs[0].Satoshis,
	})
	require.NoError(t, err)

	err = tx1.AddP2PKHOutputFromAddress(address.AddressString, 49*100000000)
	require.NoError(t, err)
	err = tx1.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})
	require.NoError(t, err)

	// Store transactions in txMetaStore
	_, _, err = txMetaStore.SpendAndCreate(context.Background(), coinbaseTx, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)
	_, _, err = txMetaStore.SpendAndCreate(context.Background(), tx1, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Create a subtree with coinbase and tx1
	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*tx1.TxIDChainHash(), uint64(tx1.Size()), 0)) //nolint:gosec

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder(
		"GET",
		`=~^/subtree/[a-z0-9]+\z`,
		httpmock.NewBytesResponder(200, nodeBytes),
	)

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	err = subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)
	require.NoError(t, err)

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	// Calculate merkle root with coinbase
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	// genesis+1 block: ValidateBlock's difficulty gate runs GetNextWorkRequired
	// BEFORE subtree blessing, so the header must carry the regtest-expected target
	// (207fffff). 2000ffff would be rejected on the nBits check before reaching
	// CheckBlockSubtrees and the subtree-error classification path under test.
	nBits, _ := model.NewNBitFromString("207fffff")
	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  tSettings.ChainCfgParams.GenesisHash,
		HashMerkleRoot: calculatedMerkleRootHash,
		Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
		Bits:           *nBits,
		Nonce:          0,
	}

	// Mine to target difficulty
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
		uint64(subtree.Length()),             //nolint:gosec
		uint64(coinbaseTx.Size()+tx1.Size()), //nolint:gosec
		100, 0,
	)
	require.NoError(t, err)

	return block
}

func TestBlockValidation_DoubleSpendInBlock(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	utxoStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// Create a valid block, then add two txs that spend the same UTXO
	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)

	// Coinbase
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	// add the coinbase to the utxo store
	_, _, err = utxoStore.SpendAndCreate(t.Context(), coinbaseTx, 1, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     0,
		BlockHeight: 1,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Two double-spend txs
	tx1 := bt.NewTx()
	tx1.Version = 1
	_ = tx1.FromUTXOs(&bt.UTXO{
		TxIDHash:      coinbaseTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: coinbaseTx.Outputs[0].LockingScript,
		Satoshis:      coinbaseTx.Outputs[0].Satoshis,
	})
	_ = tx1.AddP2PKHOutputFromAddress(address.AddressString, 25*100000000)
	_ = tx1.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	tx2 := bt.NewTx()
	tx2.Version = 2
	_ = tx2.FromUTXOs(&bt.UTXO{
		TxIDHash:      coinbaseTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: coinbaseTx.Outputs[0].LockingScript,
		Satoshis:      coinbaseTx.Outputs[0].Satoshis,
	})
	_ = tx2.AddP2PKHOutputFromAddress(address.AddressString, 25*100000000)
	_ = tx2.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	// Store in utxoStore
	_, _, err = utxoStore.SpendAndCreate(context.Background(), tx1, 2, utxostore.WithCreateOnly())
	require.NoError(t, err)

	// since this was a double spend it should be marked as conflicting
	_, _, err = utxoStore.SpendAndCreate(context.Background(), tx2, 2, utxostore.WithConflicting(true), utxostore.WithCreateOnly())
	require.NoError(t, err)

	err = utxoStore.SetBlockHeight(2)
	require.NoError(t, err)

	// Subtree with both double-spend txs
	subtree, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)

	subtreeData := subtreepkg.NewSubtreeData(subtree)

	_ = subtree.AddCoinbaseNode()
	_ = subtree.AddNode(*tx1.TxIDChainHash(), uint64(tx1.Size()), 0) //nolint:gosec
	_ = subtree.AddNode(*tx2.TxIDChainHash(), uint64(tx2.Size()), 1) //nolint:gosec

	require.NoError(t, subtreeData.AddTx(tx1, 1))
	require.NoError(t, subtreeData.AddTx(tx2, 2))

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)

	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)

	err = subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeToCheck, subtreeBytes)
	require.NoError(t, err)

	subtreeDataBytes, err := subtreeData.Serialize()
	require.NoError(t, err)

	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeData, subtreeDataBytes))

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	// Merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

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

	block, _ := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()), //nolint:gosec
		uint64(coinbaseTx.Size()+tx1.Size()+tx2.Size()), //nolint:gosec
		100, 0,
	)

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

	err = blockValidation.ValidateBlock(context.Background(), block, "http://localhost")
	require.Error(t, err)
	require.ErrorContains(t, err, "BLOCK_INVALID")
	require.ErrorContains(t, err, "has duplicate inputs")
}

func TestBlockValidation_InvalidTransactionChainOrdering(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)

	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)

	// Coinbase
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	// tx2 spends output of tx1, but tx2 is placed before tx1 in the block
	tx1 := bt.NewTx()
	_ = tx1.FromUTXOs(&bt.UTXO{
		TxIDHash:      coinbaseTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: coinbaseTx.Outputs[0].LockingScript,
		Satoshis:      coinbaseTx.Outputs[0].Satoshis,
	})
	_ = tx1.AddP2PKHOutputFromAddress(address.AddressString, 49*100000000)
	_ = tx1.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	tx2 := bt.NewTx()
	_ = tx2.FromUTXOs(&bt.UTXO{
		TxIDHash:      tx1.TxIDChainHash(),
		Vout:          0,
		LockingScript: tx1.Outputs[0].LockingScript,
		Satoshis:      tx1.Outputs[0].Satoshis,
	})
	_ = tx2.AddP2PKHOutputFromAddress(address.AddressString, 48*100000000)
	_ = tx2.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	// Store in txMetaStore
	_, _, _ = txMetaStore.SpendAndCreate(context.Background(), coinbaseTx, 0, utxostore.WithCreateOnly())
	_, _, _ = txMetaStore.SpendAndCreate(context.Background(), tx1, 0, utxostore.WithCreateOnly())
	_, _, _ = txMetaStore.SpendAndCreate(context.Background(), tx2, 0, utxostore.WithCreateOnly())

	// Subtree: coinbase, tx2, tx1 (wrong order: tx2 before tx1)
	subtree, _ := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*tx2.TxIDChainHash(), uint64(tx2.Size()), 0)) //nolint:gosec
	require.NoError(t, subtree.AddNode(*tx1.TxIDChainHash(), uint64(tx1.Size()), 1)) //nolint:gosec

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(tx2))
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(tx1))

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	// Merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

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

	block, _ := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()), //nolint:gosec
		uint64(coinbaseTx.Size()+tx1.Size()+tx2.Size()), //nolint:gosec
		100, 0,
	)

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)
	err = blockValidation.ValidateBlock(context.Background(), block, "test")
	require.Error(t, err)
	require.ErrorContains(t, err, "BLOCK_INVALID")
	require.ErrorContains(t, err, "comes before parent transaction")
}

func TestBlockValidation_InvalidParentBlock(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)

	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)

	// Coinbase
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)

	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	_, _, err = txMetaStore.SpendAndCreate(t.Context(), coinbaseTx, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     0,
		BlockHeight: 0,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Normal tx spending coinbase
	tx1 := bt.NewTx()
	_ = tx1.FromUTXOs(&bt.UTXO{
		TxIDHash:      coinbaseTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: coinbaseTx.Outputs[0].LockingScript,
		Satoshis:      coinbaseTx.Outputs[0].Satoshis,
	})
	_ = tx1.AddP2PKHOutputFromAddress(address.AddressString, 49*100000000)
	_ = tx1.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	// Store transactions
	_, _, _ = txMetaStore.SpendAndCreate(context.Background(), coinbaseTx, 0, utxostore.WithCreateOnly())
	_, _, _ = txMetaStore.SpendAndCreate(context.Background(), tx1, 0, utxostore.WithCreateOnly())

	// Subtree: coinbase, tx1
	subtree, _ := subtreepkg.NewTreeByLeafCount(2)
	_ = subtree.AddCoinbaseNode()
	_ = subtree.AddNode(*tx1.TxIDChainHash(), uint64(tx1.Size()), 0) //nolint:gosec

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(tx1))

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)

	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	// Merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	// Use a random hash for HashPrevBlock (invalid parent)
	invalidPrevBlockHash := chainhash.DoubleHashH([]byte("invalid-parent-block"))

	nBits, _ := model.NewNBitFromString("2000ffff")
	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  &invalidPrevBlockHash,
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

	block, _ := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()),             //nolint:gosec
		uint64(coinbaseTx.Size()+tx1.Size()), //nolint:gosec
		100, 0,
	)

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)
	err = blockValidation.ValidateBlock(context.Background(), block, "test")
	require.Error(t, err)
}

func Test_checkOldBlockIDs(t *testing.T) {
	initPrometheusMetrics()

	testBlock := func() *model.Block {
		prevHash := chainhash.HashH([]byte("prev"))
		merkleRoot := chainhash.HashH([]byte("merkle"))
		return &model.Block{Header: &model.BlockHeader{HashPrevBlock: &prevHash, HashMerkleRoot: &merkleRoot}}
	}

	t.Run("empty map", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := &BlockValidation{
			blockchainClient: blockchainMock,
		}

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()

		blockchainMock.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{}, nil).Once()

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.NoError(t, err)
	})

	t.Run("empty parents", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := &BlockValidation{
			blockchainClient: blockchainMock,
		}

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()

		for i := uint32(0); i < 100; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("txHash_%d", i)))
			oldBlockIDsMap.Set(txHash, []uint32{})
		}

		blockchainMock.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{}, nil).Once()

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.Error(t, err)
		require.Contains(t, err.Error(), "blockIDs is empty for txID")
	})

	t.Run("simple map", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := &BlockValidation{
			blockchainClient: blockchainMock,
		}

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()

		blockIDs := make([]uint32, 0, 100)

		for i := uint32(0); i < 100; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("txHash_%d", i)))
			oldBlockIDsMap.Set(txHash, []uint32{i})

			blockIDs = append(blockIDs, i)
		}

		blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, mock.Anything, mock.Anything).Return(true, nil)
		// an unset oldBlockIDsPrefetchWindow loads the production 10,000 IDs
		blockchainMock.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, uint64(10_000)).Return(blockIDs, nil).Once()

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.NoError(t, err)
	})

	t.Run("lookup and use cache", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := &BlockValidation{
			blockchainClient: blockchainMock,
		}

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()

		for i := uint32(0); i < 100; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("txHash_%d", i)))
			oldBlockIDsMap.Set(txHash, []uint32{1})
		}

		blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, mock.Anything, mock.Anything).Return(true, nil).Once()
		blockchainMock.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{}, nil).Once()

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.NoError(t, err)
	})

	t.Run("not present", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := &BlockValidation{
			blockchainClient: blockchainMock,
		}

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()

		for i := uint32(0); i < 100; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("txHash_%d", i)))
			oldBlockIDsMap.Set(txHash, []uint32{1})
		}

		blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, mock.Anything, mock.Anything).Return(false, nil).Once()
		blockchainMock.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{}, nil).Once()

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.Error(t, err)
		require.Contains(t, err.Error(), "are not from current chain")
	})
}

// Test_checkOldBlockIDs_ParentBlockIDsStayOutOfTheVerdict: the ids are this node's
// own store keys, not block hashes or heights. The verdict crosses to RPC and is
// stored as the invalid block's reason, so they go to the log and the verdict
// names the transaction.
func Test_checkOldBlockIDs_ParentBlockIDsStayOutOfTheVerdict(t *testing.T) {
	initPrometheusMetrics()

	logger := &warnCaptureLogger{Logger: ulogger.TestLogger{}}

	prevHash := chainhash.HashH([]byte("prev"))
	merkleRoot := chainhash.HashH([]byte("merkle"))
	block := &model.Block{Header: &model.BlockHeader{HashPrevBlock: &prevHash, HashMerkleRoot: &merkleRoot}}

	blockchainMock := &blockchain.Mock{}
	blockValidation := &BlockValidation{
		logger:           logger,
		blockchainClient: blockchainMock,
	}

	oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
	oldBlockIDsMap.Set(chainhash.HashH([]byte("child")), []uint32{77123, 88445})

	blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, mock.Anything, mock.Anything).Return(false, nil).Once()
	blockchainMock.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{}, nil).Once()

	err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, block)
	require.ErrorIs(t, err, errors.ErrBlockInvalid)
	require.Contains(t, err.Error(), "are not from current chain")
	require.NotContains(t, err.Error(), "77123")
	require.NotContains(t, err.Error(), "88445")

	require.Contains(t, fmt.Sprint(logger.warned()), "77123", "the ids are still recorded")
	require.Contains(t, fmt.Sprint(logger.warned()), "88445")
}

// Test_checkOldBlockIDs_inMemoryChainCheckRoute exercises the in-memory-chain-check
// route (blockchain_use_in_memory_chain_check=true). Post-#1055 the route holds no
// local set: it resolves every tx by deferring to the authoritative
// CheckBlockIsInCurrentChain, so it never calls the on-chain-prefetch
// GetBlockHeaderIDs RPC. Mirrors the subtests of Test_checkOldBlockIDs above so the
// two routes stay behaviourally equivalent (same pass/fail outcomes per input).
func Test_checkOldBlockIDs_inMemoryChainCheckRoute(t *testing.T) {
	initPrometheusMetrics()

	testBlock := func() *model.Block {
		prevHash := chainhash.HashH([]byte("prev"))
		merkleRoot := chainhash.HashH([]byte("merkle"))
		return &model.Block{Header: &model.BlockHeader{HashPrevBlock: &prevHash, HashMerkleRoot: &merkleRoot}}
	}

	// newBlockValidation returns a BlockValidation configured to dispatch to the
	// in-memory-chain-check route. That route resolves every set via
	// CheckBlockIsInCurrentChain; the on-chain-prefetch GetBlockHeaderIDs RPC should
	// never be called — if it is, that is a bug in the dispatch.
	newBlockValidation := func(blockchainMock *blockchain.Mock) *BlockValidation {
		s := &settings.Settings{}
		s.BlockChain.UseInMemoryChainCheck = true
		return &BlockValidation{
			blockchainClient: blockchainMock,
			settings:         s,
		}
	}

	t.Run("dispatches to in-memory chain check (no prefetch calls)", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := newBlockValidation(blockchainMock)

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
		txHash := chainhash.HashH([]byte("only-tx"))
		oldBlockIDsMap.Set(txHash, []uint32{42})

		// Only CheckBlockIsInCurrentChain should be invoked.
		blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, []uint32{42}, mock.Anything).Return(true, nil).Once()

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.NoError(t, err)

		// Belt-and-braces: assert the on-chain-prefetch RPC was not called.
		blockchainMock.AssertNotCalled(t, "GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything)
		blockchainMock.AssertExpectations(t)
	})

	t.Run("empty map", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := newBlockValidation(blockchainMock)

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.NoError(t, err)
		blockchainMock.AssertNotCalled(t, "CheckBlockIsAncestorOfBlock", mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("empty parents returns ProcessingError", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := newBlockValidation(blockchainMock)

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
		for i := uint32(0); i < 100; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("txHash_%d", i)))
			oldBlockIDsMap.Set(txHash, []uint32{})
		}

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.Error(t, err)
		require.Contains(t, err.Error(), "blockIDs is empty for txID")
	})

	t.Run("all parents on chain", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := newBlockValidation(blockchainMock)

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
		for i := uint32(0); i < 100; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("txHash_%d", i)))
			oldBlockIDsMap.Set(txHash, []uint32{i})
		}

		blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.NoError(t, err)
	})

	t.Run("dedupe cache: identical blockIDs slice hits cache after first lookup", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := newBlockValidation(blockchainMock)

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
		for i := uint32(0); i < 100; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("txHash_%d", i)))
			oldBlockIDsMap.Set(txHash, []uint32{1})
		}

		// Once() — if the dedupe cache fails the mock will fail on the second call.
		blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, []uint32{1}, mock.Anything).Return(true, nil).Once()

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.NoError(t, err)
		blockchainMock.AssertExpectations(t)
	})

	t.Run("not on chain returns BlockInvalidError", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := newBlockValidation(blockchainMock)

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
		for i := uint32(0); i < 100; i++ {
			txHash := chainhash.HashH([]byte(fmt.Sprintf("txHash_%d", i)))
			oldBlockIDsMap.Set(txHash, []uint32{1})
		}

		blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, []uint32{1}, mock.Anything).Return(false, nil).Once()

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.Error(t, err)
		require.Contains(t, err.Error(), "are not from current chain")
	})

	t.Run("RPC error returns ProcessingError", func(t *testing.T) {
		// CheckBlockIsInCurrentChain returning an error (network blip,
		// blockchain service unavailable, etc.) must surface as a
		// ProcessingError — *not* a BlockInvalidError — so the caller
		// retries rather than invalidating the block.
		blockchainMock := &blockchain.Mock{}
		blockValidation := newBlockValidation(blockchainMock)

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
		oldBlockIDsMap.Set(chainhash.HashH([]byte("only")), []uint32{42})

		blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, []uint32{42}, mock.Anything).
			Return(false, errors.NewServiceError("blockchain unavailable")).Once()

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.Error(t, err)
		require.Contains(t, err.Error(), "failed to check if old blocks are part of the current chain")
		require.NotContains(t, err.Error(), "are not from current chain")
	})

}

// Test_checkOldBlockIDs_inMemoryChainCheck_consensusEquivalence proves the
// in-memory-chain-check route forwards every parent-block-ID set verbatim to the
// authoritative CheckBlockIsInCurrentChain and mirrors its verdict — the property
// that keeps a useInMemoryChainCheck=on node consensus-equivalent with an off
// node. Post-#1055 the route makes no local accept/reject of its own: the cases
// the old off-chain prefetch resolved locally (a set with one on-chain id, an
// all-off-chain set, an above-maxBlockID id) are all decided by the store now.
func Test_checkOldBlockIDs_inMemoryChainCheck_consensusEquivalence(t *testing.T) {
	initPrometheusMetrics()

	testBlock := func() *model.Block {
		prevHash := chainhash.HashH([]byte("prev"))
		merkleRoot := chainhash.HashH([]byte("merkle"))
		return &model.Block{Header: &model.BlockHeader{HashPrevBlock: &prevHash, HashMerkleRoot: &merkleRoot}}
	}

	newBlockValidation := func(blockchainMock *blockchain.Mock) *BlockValidation {
		s := &settings.Settings{}
		s.BlockChain.UseInMemoryChainCheck = true
		return &BlockValidation{blockchainClient: blockchainMock, settings: s}
	}

	t.Run("set with one on-chain id is forwarded whole and accepted", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := newBlockValidation(blockchainMock)

		// The full slice {5,7} is forwarded to the authority — ANY-of semantics are
		// the store's job; the route must not pre-filter 5 just because a local set
		// could look off-chain. The store reports on-chain ⇒ accept.
		blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, []uint32{5, 7}, mock.Anything).Return(true, nil).Once()

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
		oldBlockIDsMap.Set(chainhash.HashH([]byte("tx")), []uint32{5, 7})

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.NoError(t, err)
		blockchainMock.AssertExpectations(t)
	})

	t.Run("all-off-chain set is rejected by the authority", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := newBlockValidation(blockchainMock)

		blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, []uint32{1}, mock.Anything).Return(false, nil).Once()

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
		oldBlockIDsMap.Set(chainhash.HashH([]byte("tx")), []uint32{1})

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.Error(t, err)
		require.Contains(t, err.Error(), "are not from current chain")
		blockchainMock.AssertExpectations(t)
	})

	t.Run("above-maxBlockID id is rejected by the authority (no local short-circuit)", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := newBlockValidation(blockchainMock)

		// An id above the store's maxBlockID has no row; the store rejects it. The
		// route must consult the store rather than accepting it locally — the
		// chain-split the old maxBlockID guard defended against is now wholly the
		// store's responsibility.
		blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, []uint32{10}, mock.Anything).Return(false, nil).Once()

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
		oldBlockIDsMap.Set(chainhash.HashH([]byte("tx")), []uint32{10})

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.Error(t, err)
		require.Contains(t, err.Error(), "are not from current chain")
		blockchainMock.AssertCalled(t, "CheckBlockIsAncestorOfBlock", mock.Anything, []uint32{10}, mock.Anything)
		blockchainMock.AssertExpectations(t)
	})

	t.Run("RPC error surfaces as ProcessingError (not BlockInvalid)", func(t *testing.T) {
		blockchainMock := &blockchain.Mock{}
		blockValidation := newBlockValidation(blockchainMock)

		blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, []uint32{1}, mock.Anything).
			Return(false, errors.NewServiceError("blockchain unavailable")).Once()

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
		oldBlockIDsMap.Set(chainhash.HashH([]byte("tx")), []uint32{1})

		err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock())
		require.Error(t, err)
		require.Contains(t, err.Error(), "failed to check if old blocks are part of the current chain")
		require.NotContains(t, err.Error(), "are not from current chain")
	})
}

// Test_checkOldBlockIDs_inMemoryChainCheck_gapIDRejected is the #1055 regression.
// The in-memory-chain-check route must not treat a parent block id as on-chain
// merely because it is absent from the off-chain (negative) set: a phantom /
// id-sequence-gap id (<= maxBlockID, no on_main_chain row) is exactly such an id.
// The route must defer to the authoritative CheckBlockIsInCurrentChain, which
// rejects it, so a useInMemoryChainCheck=on node stays consensus-equivalent with
// an off node. Before the fix the route short-circuited the gap id to on-chain
// locally (absent from the prefetched off-chain set ⇒ "on chain") and never
// consulted CheckBlockIsInCurrentChain, accepting a block the store rejects.
func Test_checkOldBlockIDs_inMemoryChainCheck_gapIDRejected(t *testing.T) {
	initPrometheusMetrics()

	prevHash := chainhash.HashH([]byte("prev"))
	merkleRoot := chainhash.HashH([]byte("merkle"))
	testBlock := &model.Block{Header: &model.BlockHeader{HashPrevBlock: &prevHash, HashMerkleRoot: &merkleRoot}}

	blockchainMock := &blockchain.Mock{}
	s := &settings.Settings{}
	s.BlockChain.UseInMemoryChainCheck = true
	blockValidation := &BlockValidation{blockchainClient: blockchainMock, settings: s}

	// Gap id 50: well below any plausible maxBlockID and in no off-chain set, yet
	// it has no committed on_main_chain row. The authoritative check rejects it.
	const gapID uint32 = 50
	blockchainMock.On("CheckBlockIsAncestorOfBlock", mock.Anything, []uint32{gapID}, mock.Anything).Return(false, nil).Once()

	oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
	oldBlockIDsMap.Set(chainhash.HashH([]byte("tx")), []uint32{gapID})

	err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, testBlock)
	require.Error(t, err)
	require.Contains(t, err.Error(), "are not from current chain")

	// The fix: the route consulted the authoritative check rather than accepting
	// the gap id from its absence in a local set. (It also no longer fetches the
	// off-chain set into this service — only CheckBlockIsInCurrentChain is called.)
	blockchainMock.AssertCalled(t, "CheckBlockIsAncestorOfBlock", mock.Anything, []uint32{gapID}, mock.Anything)
	blockchainMock.AssertExpectations(t)
}

// Test_checkOldBlockIDs_nilHeader guards the round-1 fix: a nil block header (or
// nil HashPrevBlock) must return a clean error rather than panicking when the
// guard, tracing, or logging dereferences the header. Regression test for the
// panic Copilot flagged.
func Test_checkOldBlockIDs_nilHeader(t *testing.T) {
	initPrometheusMetrics()

	blockValidation := &BlockValidation{
		blockchainClient: &blockchain.Mock{},
		settings:         &settings.Settings{},
	}

	oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
	oldBlockIDsMap.Set(chainhash.HashH([]byte("tx")), []uint32{1})

	t.Run("nil header", func(t *testing.T) {
		require.NotPanics(t, func() {
			err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, &model.Block{Header: nil})
			require.Error(t, err)
			require.Contains(t, err.Error(), "header or HashPrevBlock is nil")
		})
	})

	t.Run("nil HashPrevBlock", func(t *testing.T) {
		merkleRoot := chainhash.HashH([]byte("merkle"))
		block := &model.Block{Header: &model.BlockHeader{HashPrevBlock: nil, HashMerkleRoot: &merkleRoot}}
		require.NotPanics(t, func() {
			err := blockValidation.checkOldBlockIDs(t.Context(), oldBlockIDsMap, block)
			require.Error(t, err)
			require.Contains(t, err.Error(), "header or HashPrevBlock is nil")
		})
	})
}

// Test_checkOldBlockIDs_inMemoryChainCheck_realStore is the sqlitememory +
// LocalClient end-to-end guard for the in-memory-chain-check route, run against a
// REAL blockchain store (per the repo testing rules — no mocking the blockchain
// store). It proves the route agrees with the store's own ancestor walk from the
// block's parent: an id above maxBlockID is rejected by BOTH, and the parent's own
// id is accepted by BOTH. The route defers every set to CheckBlockIsAncestorOfBlock,
// so agreement holds by construction; this differential assertion is the
// regression guard that fails loudly if a future change re-introduces a local
// accept/reject path that can diverge from the store (the interior-gap divergence
// #1055 fixed is covered deterministically by
// Test_checkOldBlockIDs_inMemoryChainCheck_gapIDRejected).
func Test_checkOldBlockIDs_inMemoryChainCheck_realStore(t *testing.T) {
	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockChain.UseInMemoryChainCheck = true

	blockChainStore, err := blockchain_store.NewStore(logger, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	blockchainClient, err := blockchain.NewLocalClient(logger, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	bv := &BlockValidation{blockchainClient: blockchainClient, settings: tSettings}

	// The block sits on genesis, so its history is genesis alone.
	testBlock := func() *model.Block {
		merkleRoot := chainhash.HashH([]byte("merkle"))
		return &model.Block{Header: &model.BlockHeader{HashPrevBlock: tSettings.ChainCfgParams.GenesisHash, HashMerkleRoot: &merkleRoot}}
	}

	// Genesis is the only (hence best) block, so its id is the highest known block id.
	_, bestMeta, err := blockchainClient.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	maxBlockID := bestMeta.ID

	// Wait until the best block reports on-chain, so the store is in a stable,
	// queryable state before the differential checks below.
	//
	// Note: this does NOT prove the async startup rebuild has finished. While
	// mainChainRebuilding > 0, CheckBlockIsInCurrentChain takes the CTE fallback
	// (CheckBlockIsInCurrentChain.go), which already finds the best block on-chain —
	// so this gate can pass mid-rebuild, before the in-memory off-chain set is the
	// active path. That's fine: the differential below asserts route == store
	// regardless of which internal path the store takes, so it holds either way. The
	// exact "rebuild done" signal was the OffChainBlockIDs rebuilding flag, removed
	// with that RPC in this PR.
	require.Eventually(t, func() bool {
		onChain, e := blockchainClient.CheckBlockIsInCurrentChain(ctx, []uint32{maxBlockID})
		return e == nil && onChain
	}, 15*time.Second, 25*time.Millisecond, "best block should report on-chain")

	// Differential test: for each candidate block id, the route's accept/reject MUST
	// match the store's CheckBlockIsAncestorOfBlock answer from the block's parent. The above-maxBlockID
	// case is the one the old local fast path got wrong (it would accept while the
	// store rejects); the differential assertion catches any such divergence
	// regardless of the store's exact maxBlockID.
	candidates := []uint32{maxBlockID + 1000, maxBlockID + 1, maxBlockID}
	for _, id := range candidates {
		onChain, rpcErr := blockchainClient.CheckBlockIsAncestorOfBlock(ctx, []uint32{id}, testBlock().Header.HashPrevBlock)
		require.NoError(t, rpcErr, "RPC error for id %d", id)

		m := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
		m.Set(chainhash.HashH([]byte(fmt.Sprintf("tx-%d", id))), []uint32{id})
		routeErr := bv.checkOldBlockIDs(ctx, m, testBlock())
		accepted := routeErr == nil
		if !accepted {
			require.Contains(t, routeErr.Error(), "are not from current chain", "id %d rejected for the wrong reason", id)
		}

		require.Equal(t, onChain, accepted,
			"consensus divergence at id %d: store ancestor=%v but in-memory-chain-check route accepted=%v (maxBlockID=%d)",
			id, onChain, accepted, maxBlockID)
	}
}

// BenchmarkCheckOldBlockIDs measures the per-block cost of both chain-membership
// routes at realistic tx counts, with parents referencing a small set of recent
// on-chain blocks (so every tx resolves via the local fastPath — the production
// happy path). It is the guard Oli asked for against a silent regression to the
// per-set ancestor lookup: if a change stops the fastPath from
// resolving locally, ns/op and allocs/op here jump (and lookups would dominate),
// surfacing the regression instead of letting callers fall back to SQL unnoticed.
//
//	go test -tags testtxmetacache -bench BenchmarkCheckOldBlockIDs -benchmem ./services/blockvalidation/
func BenchmarkCheckOldBlockIDs(b *testing.B) {
	initPrometheusMetrics()

	const distinctParents = uint32(64) // recent main-chain blocks the block's txs spend from

	testBlock := func() *model.Block {
		prevHash := chainhash.HashH([]byte("prev"))
		merkleRoot := chainhash.HashH([]byte("merkle"))
		return &model.Block{Header: &model.BlockHeader{HashPrevBlock: &prevHash, HashMerkleRoot: &merkleRoot}}
	}

	buildMap := func(numTxs int) *txmap.SyncedMap[chainhash.Hash, []uint32] {
		m := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
		for i := 0; i < numTxs; i++ {
			parent := uint32(i)%distinctParents + 1 // ids 1..distinctParents, all on chain
			m.Set(chainhash.HashH([]byte(fmt.Sprintf("bench-tx-%d", i))), []uint32{parent})
		}
		return m
	}

	for _, numTxs := range []int{1_000, 10_000} {
		oldBlockIDsMap := buildMap(numTxs)

		b.Run(fmt.Sprintf("on-chain-prefetch/%d", numTxs), func(b *testing.B) {
			recent := make([]uint32, distinctParents)
			for i := range recent {
				recent[i] = uint32(i) + 1
			}
			mockClient := &blockchain.Mock{}
			mockClient.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return(recent, nil)
			mockClient.On("CheckBlockIsAncestorOfBlock", mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

			s := &settings.Settings{} // UseInMemoryChainCheck=false → on-chain prefetch route
			bv := &BlockValidation{blockchainClient: mockClient, settings: s}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := bv.checkOldBlockIDs(context.Background(), oldBlockIDsMap, testBlock()); err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("in-memory-chain-check/%d", numTxs), func(b *testing.B) {
			mockClient := &blockchain.Mock{}
			// Post-#1055 this route defers every distinct parent-set to the
			// authoritative CheckBlockIsAncestorOfBlock. buildMap spreads the N txs
			// across 64 distinct single-parent sets ({1}…{64}), so the dedupe cache
			// collapses the N txs to one lookup per distinct set (64 lookups), not one;
			// measures that delegated cost.
			mockClient.On("CheckBlockIsAncestorOfBlock", mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

			s := &settings.Settings{}
			s.BlockChain.UseInMemoryChainCheck = true // in-memory-chain-check route
			bv := &BlockValidation{blockchainClient: mockClient, settings: s}

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := bv.checkOldBlockIDs(context.Background(), oldBlockIDsMap, testBlock()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestBlockValidation_ParentAndChildInSameBlock(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)

	// Coinbase
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	_, _, err = txMetaStore.SpendAndCreate(t.Context(), coinbaseTx, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     0,
		BlockHeight: 0,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	// parentTx spends coinbase
	parentTx := bt.NewTx()
	_ = parentTx.FromUTXOs(&bt.UTXO{
		TxIDHash:      coinbaseTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: coinbaseTx.Outputs[0].LockingScript,
		Satoshis:      coinbaseTx.Outputs[0].Satoshis,
	})
	_ = parentTx.AddP2PKHOutputFromAddress(address.AddressString, 1e8)
	_ = parentTx.AddP2PKHOutputFromAddress(address.AddressString, 1e8)
	_ = parentTx.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	// childTx1 spends parentTx
	childTx1 := bt.NewTx()
	_ = childTx1.FromUTXOs(&bt.UTXO{
		TxIDHash:      parentTx.TxIDChainHash(),
		Vout:          1,
		LockingScript: parentTx.Outputs[1].LockingScript,
		Satoshis:      parentTx.Outputs[1].Satoshis,
	})
	_ = childTx1.AddP2PKHOutputFromAddress(address.AddressString, parentTx.Outputs[1].Satoshis-1000)
	_ = childTx1.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	childTx2 := bt.NewTx()
	_ = childTx2.FromUTXOs(&bt.UTXO{
		TxIDHash:      parentTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: parentTx.Outputs[0].LockingScript,
		Satoshis:      parentTx.Outputs[0].Satoshis,
	})
	_ = childTx2.AddP2PKHOutputFromAddress(address.AddressString, parentTx.Outputs[0].Satoshis-1000)
	_ = childTx2.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	_, _, err = txMetaStore.SpendAndCreate(context.Background(), parentTx, 101, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     101,
		BlockHeight: 101,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	_, _, err = txMetaStore.SpendAndCreate(context.Background(), childTx1, 101, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     101,
		BlockHeight: 101,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	_, _, err = txMetaStore.SpendAndCreate(context.Background(), childTx2, 101, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     101,
		BlockHeight: 101,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Subtree: coinbase, tx1, tx2 (correct order)
	subtree, _ := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*parentTx.TxIDChainHash(), uint64(parentTx.Size()), 0)) //nolint:gosec
	require.NoError(t, subtree.AddNode(*childTx1.TxIDChainHash(), uint64(childTx1.Size()), 1)) //nolint:gosec
	require.NoError(t, subtree.AddNode(*childTx2.TxIDChainHash(), uint64(childTx2.Size()), 2)) //nolint:gosec

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(parentTx))
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(childTx1))
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(childTx2))

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)

	err = subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)
	require.NoError(t, err)

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	// Merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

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

	block, _ := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()), //nolint:gosec
		uint64(coinbaseTx.Size()+parentTx.Size()+childTx1.Size()), //nolint:gosec
		100, 0,
	)

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)
	err = blockValidation.ValidateBlock(context.Background(), block, "test")
	require.NoError(t, err, "Block with parent and child tx in correct order should be valid")
}

// TestBlockValidation_TransactionChainInSameBlock validates a block containing a chain of transactions (parent -> child -> grandchild, etc.) all mined in the same block using the transaction chain utility.
func TestBlockValidation_TransactionChainInSameBlock(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// Create a chain of transactions: coinbase -> tx1 -> tx2 -> ...
	chainLen := uint32(6)
	txs := transactions.CreateTestTransactionChainWithCount(t, chainLen)
	coinbaseTx := txs[0]

	// Store all transactions in the txMetaStore
	for i, tx := range txs {
		blockID := uint32(0)
		blockHeight := uint32(0)

		if i > 0 {
			blockID = 101
			blockHeight = 101
		}

		_, _, err := txMetaStore.SpendAndCreate(context.Background(), tx, blockID, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
			BlockID:     blockID,
			BlockHeight: blockHeight,
			SubtreeIdx:  0,
		}), utxostore.WithCreateOnly())
		require.NoError(t, err)
	}

	// Build the subtree for all non-coinbase txs (chain)
	subtree, err := subtreepkg.NewTreeByLeafCount(8)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	for i, tx := range txs[1:] {
		require.NoError(t, subtree.AddNode(*tx.TxIDChainHash(), uint64(tx.Size()), uint64(i))) //nolint:gosec
	}

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	for _, tx := range txs[1:] {
		require.NoError(t, subtreeMeta.SetTxInpointsFromTx(tx))
	}

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	// Merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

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

	totalSize := int64(coinbaseTx.Size()) //nolint:gosec

	for _, tx := range txs[1:] {
		size := tx.Size()
		if size < 0 {
			t.Fatal("negative transaction size")
		}

		totalSize += int64(size)
	}

	if totalSize < 0 {
		t.Fatal("negative total size")
	}

	block, err := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()), //nolint:gosec
		uint64(totalSize),        //nolint:gosec
		100, 0,
	)
	require.NoError(t, err)

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)
	err = blockValidation.ValidateBlock(context.Background(), block, "test")
	require.NoError(t, err, "Block with transaction chain in correct order should be valid")
}

// TestBlockValidation_DuplicateTransactionInBlock ensures that a block containing the exact same transaction (same txid and content) more than once is rejected as invalid.
func TestBlockValidation_DuplicateTransactionInBlock(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// Create coinbase and a normal transaction
	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)

	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	// Normal tx spending coinbase
	normalTx := bt.NewTx()
	_ = normalTx.FromUTXOs(&bt.UTXO{
		TxIDHash:      coinbaseTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: coinbaseTx.Outputs[0].LockingScript,
		Satoshis:      coinbaseTx.Outputs[0].Satoshis,
	})
	_ = normalTx.AddP2PKHOutputFromAddress(address.AddressString, 49*100000000)
	_ = normalTx.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	// Store both in txMetaStore
	_, _, err = txMetaStore.SpendAndCreate(context.Background(), coinbaseTx, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)
	_, _, err = txMetaStore.SpendAndCreate(context.Background(), normalTx, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Build subtree with coinbase and the same normalTx twice
	subtree, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*normalTx.TxIDChainHash(), 1, uint64(normalTx.Size()))) //nolint:gosec
	require.NoError(t, subtree.AddNode(*normalTx.TxIDChainHash(), 1, uint64(normalTx.Size()))) //nolint:gosec
	require.NoError(t, subtree.AddNode(*normalTx.TxIDChainHash(), 1, uint64(normalTx.Size()))) //nolint:gosec

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(normalTx))

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	// Merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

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

	totalSize := int64(coinbaseTx.Size()) + 2*int64(normalTx.Size())

	block, err := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()), //nolint:gosec
		uint64(totalSize),        //nolint:gosec
		100, 0,
	)
	require.NoError(t, err)

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)
	err = blockValidation.ValidateBlock(context.Background(), block, "test")
	require.Error(t, err, "Block with duplicate transaction should be invalid")
	// Optionally check for a specific error message if the implementation provides one
	require.ErrorContains(t, err, "duplicate transaction")
}

func TestBlockValidation_RevalidateIsCalledOnHeaderError(t *testing.T) {
	// Setup minimal block and dependencies
	ctx := context.Background()

	// Create a mock blockchain client
	mockBlockchain := &blockchain.Mock{}
	// Mock GetNextWorkRequired for difficulty validation (in case it's called)
	defaultNBits6, _ := model.NewNBitFromString("2000ffff")
	mockBlockchain.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).Return(defaultNBits6, nil).Maybe()

	// Simulate GetBlockHeaders returns error
	mockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return(nil, nil, errors.NewError("header fetch error"))
	mockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)

	// Other dependencies can be nil or no-op for this test
	txStore := blobmemory.New()
	subtreeStore := blobmemory.New()

	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)
	t.Cleanup(func() { _ = utxoStore.Close(context.Background()) })

	subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}

	// Use a custom revalidateBlockChan to observe the call
	revalidateChan := make(chan revalidateBlockData, 1)

	bv := &BlockValidation{
		logger:                        logger,
		settings:                      tSettings,
		blockchainClient:              mockBlockchain,
		subtreeStore:                  subtreeStore,
		txStore:                       txStore,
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

	// Create a valid coinbase transaction
	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)

	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From(
		"0000000000000000000000000000000000000000000000000000000000000000",
		0xffffffff,
		"",
		0,
	)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))
	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	// The header must be MINED to its own (regtest-easy) target: the two header-only
	// proof-of-work gates now run above the parent-header fetch, so an unmined header would be
	// rejected there and the header-fetch error under test would never be reached
	// (bitcoin-sv/teranode#4844).
	powNBits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  &chainhash.Hash{},
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
		Bits:           *powNBits,
		Nonce:          0,
	}

	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		blockHeader.Nonce++
	}

	block := &model.Block{
		Header:           blockHeader,
		CoinbaseTx:       coinbaseTx,
		TransactionCount: 1,
		SizeInBytes:      uint64(coinbaseTx.Size()), //nolint:gosec
		Subtrees:         subtreeHashes,
	}

	// Call ValidateBlock (should trigger ReValidateBlock due to header error)
	err = bv.ValidateBlock(ctx, block, "test")
	require.Error(t, err)
	t.Logf("ValidateBlock error: %v", err)

	// Check that the block was put on the revalidateBlockChan
	select {
	case data := <-revalidateChan:
		require.Equal(t, block, data.block)
		// Optionally check baseURL, retries, etc.
	case <-time.After(1 * time.Second):
		t.Fatal("ReValidateBlock was not called (block not put on revalidateBlockChan)")
	}
}

// Helper for revalidate block tests
func setupRevalidateBlockTest(t *testing.T) (*BlockValidation, *model.Block, *blockchain.Mock, *bt.Tx) {
	initPrometheusMetrics()

	mockBlockchain := &blockchain.Mock{}
	mockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{{
		Version:        1,
		HashPrevBlock:  &chainhash.Hash{},
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
		Bits:           model.NBit{},
		Nonce:          0,
	}}, []*model.BlockHeaderMeta{{}}, nil)

	mockBlockchain.On("InvalidateBlock", mock.Anything, mock.Anything).Return([]chainhash.Hash{}, nil)
	// Mock GetNextWorkRequired for difficulty validation
	defaultNBits, _ := model.NewNBitFromString("2000ffff")
	mockBlockchain.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).Return(defaultNBits, nil)
	// Mock GetBestBlockHeader for bloom filter pruning
	mockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 200}, nil)

	tSettings := test.CreateBaseTestSettings(t)
	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	t.Cleanup(deferFunc)

	bv := &BlockValidation{
		logger:                        ulogger.TestLogger{},
		settings:                      tSettings,
		blockchainClient:              mockBlockchain,
		subtreeStore:                  subtreeStore,
		txStore:                       txStore,
		utxoStore:                     txMetaStore,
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
	t.Cleanup(bv.StopCaches)

	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)

	// Coinbase
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	_, _, err := txMetaStore.SpendAndCreate(t.Context(), coinbaseTx, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     0,
		BlockHeight: 0,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	// parentTx spends coinbase
	parentTx := bt.NewTx()
	_ = parentTx.FromUTXOs(&bt.UTXO{
		TxIDHash:      coinbaseTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: coinbaseTx.Outputs[0].LockingScript,
		Satoshis:      coinbaseTx.Outputs[0].Satoshis,
	})
	_ = parentTx.AddP2PKHOutputFromAddress(address.AddressString, 1e8)
	_ = parentTx.AddP2PKHOutputFromAddress(address.AddressString, 1e8)
	_ = parentTx.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	// childTx1 spends parentTx
	childTx1 := bt.NewTx()
	_ = childTx1.FromUTXOs(&bt.UTXO{
		TxIDHash:      parentTx.TxIDChainHash(),
		Vout:          1,
		LockingScript: parentTx.Outputs[1].LockingScript,
		Satoshis:      parentTx.Outputs[1].Satoshis,
	})
	_ = childTx1.AddP2PKHOutputFromAddress(address.AddressString, parentTx.Outputs[1].Satoshis-1000)
	_ = childTx1.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	childTx2 := bt.NewTx()
	_ = childTx2.FromUTXOs(&bt.UTXO{
		TxIDHash:      parentTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: parentTx.Outputs[0].LockingScript,
		Satoshis:      parentTx.Outputs[0].Satoshis,
	})
	_ = childTx2.AddP2PKHOutputFromAddress(address.AddressString, parentTx.Outputs[0].Satoshis-1000)
	_ = childTx2.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	_, _, err = txMetaStore.SpendAndCreate(context.Background(), parentTx, 101, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     101,
		BlockHeight: 101,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	_, _, err = txMetaStore.SpendAndCreate(context.Background(), childTx1, 101, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     101,
		BlockHeight: 101,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	_, _, err = txMetaStore.SpendAndCreate(context.Background(), childTx2, 101, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     101,
		BlockHeight: 101,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Subtree: coinbase, tx1, tx2 (correct order)
	subtree, _ := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*parentTx.TxIDChainHash(), uint64(parentTx.Size()), 0)) //nolint:gosec
	require.NoError(t, subtree.AddNode(*childTx1.TxIDChainHash(), uint64(childTx1.Size()), 1)) //nolint:gosec
	require.NoError(t, subtree.AddNode(*childTx2.TxIDChainHash(), uint64(childTx2.Size()), 2)) //nolint:gosec

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(parentTx))
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(childTx1))
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(childTx2))

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	err = subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)
	require.NoError(t, err)

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	// Merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	nBits, _ := model.NewNBitFromString("2000ffff")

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

	block, _ := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()), //nolint:gosec
		uint64(coinbaseTx.Size()+parentTx.Size()+childTx1.Size()), //nolint:gosec
		100, 0,
	)

	// Update the GetBlockHeaders mock to return the block's actual parent chain — the
	// regtest genesis header, since the block is anchored on the regtest genesis hash.
	// CheckHeaderContextual verifies the chain is anchored at the block's parent (issue
	// 1467), so returning the block's own header no longer passes. The meta ID is kept
	// so the bloom filter hash still matches between storage and retrieval.
	genesisHeader := regtestGenesisHeader(t)
	require.True(t, genesisHeader.Hash().IsEqual(blockHeader.HashPrevBlock), "fixture block must be anchored on the regtest genesis")

	for _, call := range mockBlockchain.ExpectedCalls {
		if call.Method == "GetBlockHeaders" {
			call.ReturnArguments = mock.Arguments{[]*model.BlockHeader{genesisHeader}, []*model.BlockHeaderMeta{{ID: 100}}, nil}
			break
		}
	}

	mockBlockchain.On("GetBlock", mock.Anything, mock.Anything).Return(block, nil)
	mockBlockchain.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{100}, nil)
	// reValidateBlock waits for the parent to be mined before block.Valid reads tx BlockIDs.
	mockBlockchain.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil)

	return bv, block, mockBlockchain, coinbaseTx
}

func TestBlockValidation_reValidateBlock_Success(t *testing.T) {
	bv, block, _, _ := setupRevalidateBlockTest(t)

	blockData := revalidateBlockData{
		block:   block,
		baseURL: "test",
	}

	err := bv.reValidateBlock(context.Background(), blockData)
	require.NoError(t, err)
}

func TestBlockValidation_reValidateBlock_InvalidBlock(t *testing.T) {
	bv, block, mockBlockchain, coinbaseTx := setupRevalidateBlockTest(t)

	// Make the block invalid by corrupting the coinbase output value to be too high
	// This will be caught by the block reward validation in checkBlockRewardAndFees
	originalSatoshis := coinbaseTx.Outputs[0].Satoshis
	coinbaseTx.Outputs[0].Satoshis = originalSatoshis * 1000 // Make it way too high

	// Step 2: Recalculate the merkle root since we modified the coinbase transaction
	// Get the subtree from the store
	subtreeBytes, err := bv.subtreeStore.Get(context.Background(), block.Subtrees[0][:], fileformat.FileTypeSubtree)
	require.NoError(t, err)
	subtreeReader := bytes.NewReader(subtreeBytes)
	subtree, err := subtreepkg.NewSubtreeFromReader(subtreeReader)
	require.NoError(t, err)

	// Recalculate merkle root with the modified coinbase transaction
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size()))
	newMerkleRoot := replicatedSubtree.RootHash()

	// Step 3: Update the block header with the new merkle root
	block.Header.HashMerkleRoot = newMerkleRoot

	// Step 3.1: Re-mine the block since changing merkle root changed the hash
	// Reset nonce and mine again to meet target difficulty
	block.Header.Nonce = 0
	for {
		if ok, _, _ := block.Header.HasMetTargetDifficulty(); ok {
			break
		}
		block.Header.Nonce++
	}

	blockData := revalidateBlockData{
		block:   block,
		baseURL: "test",
	}

	err = bv.reValidateBlock(context.Background(), blockData)
	require.Error(t, err)

	invalidateBlockCallCount := 0
	for _, call := range mockBlockchain.Calls {
		if call.Method == "InvalidateBlock" {
			invalidateBlockCallCount++
		}
	}

	// The main purpose of this test is to verify that InvalidateBlock gets called when validation fails
	// We don't need to check the specific hash, just that it was called
	require.Greater(t, invalidateBlockCallCount, 0, "InvalidateBlock should have been called at least once")
}

func TestBlockValidation_RevalidateBlockChan_Retries(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tSettings := test.CreateBaseTestSettings(t)

	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	// Create a dummy block
	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	subtree, _ := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, subtree.AddCoinbaseNode())

	// Store the subtree in the subtreeStore to prevent nil dereference panics
	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	err = subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)
	require.NoError(t, err)

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}
	nBits, _ := model.NewNBitFromString("2000ffff")
	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  tSettings.ChainCfgParams.GenesisHash,
		HashMerkleRoot: &chainhash.Hash{},
		Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
		Bits:           *nBits,
		Nonce:          0,
	}

	// Mine the block to meet the difficulty target
	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}
		blockHeader.Nonce++
	}

	block, _ := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()),  //nolint:gosec
		uint64(coinbaseTx.Size()), //nolint:gosec
		100, 0,
	)

	// Use a mock blockchain client that always returns error for GetBlockHeaders
	mockBlockchain := &blockchain.Mock{}
	// Mock GetNextWorkRequired for difficulty validation
	defaultNBits2, _ := model.NewNBitFromString("2000ffff")
	mockBlockchain.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).Return(defaultNBits2, nil)

	var callCount int

	var mu sync.Mutex

	wg := sync.WaitGroup{}
	wg.Add(1)

	mockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return(nil, nil, errors.NewError("always fail")).Run(func(args mock.Arguments) {
		mu.Lock()
		defer mu.Unlock()

		callCount++

		if callCount == 4 {
			wg.Done()
		}
	})

	mockBlockchain.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchain.On("GetBlocksSubtreesNotSet", mock.Anything).Return([]*model.Block{}, nil)
	subChan := make(chan *blockchain_api.Notification, 1)
	mockBlockchain.On("Subscribe", mock.Anything, mock.Anything).Return(subChan, nil)

	bv := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, mockBlockchain, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)

	bv.revalidateBlockChan <- revalidateBlockData{block: block}

	waitCh := make(chan struct{})
	go func() {
		wg.Wait()
		close(waitCh)
	}()

	select {
	case <-waitCh:
		// Success
	case <-time.After(2 * time.Second):
		t.Fatal("reValidateBlock was not called 4 times (initial + 3 retries)")
	}

	mu.Lock()
	require.Equal(t, 4, callCount, "reValidateBlock should be called 4 times (initial + 3 retries)")
	mu.Unlock()
}

// TestBlockValidation_OptimisticMining_CorruptBody_InvalidateRoute proves the invalidate-route
// tradeoff on the opt-in optimistic-background path (bitcoin-sv/teranode#4692): a corrupt body that
// was already AddBlock'd BEFORE block.Valid ran must NOT be left silently accepted. On this one
// opt-in path (both optimistic flags set) it takes the invalidate route — InvalidateBlock is
// called directly (poison-loudly, never silently accept). The integrity floor runs before the add,
// so a body only reaches this route with a defect the floor does not check, here a repeated
// transaction.
func TestBlockValidation_OptimisticMining_CorruptBody_InvalidateRoute(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tSettings := test.CreateBaseTestSettings(t)
	// Opt in to optimistic mining on peer paths so the add-before-validate path runs.
	tSettings.BlockValidation.OptimisticMining = true
	tSettings.BlockValidation.OptimisticMiningPeerBlocks = true

	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	// A bound body that repeats a transaction: the integrity floor passes it, so it is added, and
	// the background block.Valid's duplicate check returns corrupt.
	subtree, merkleRoot := boundDuplicateTxSubtree(t, coinbaseTx)
	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}
	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)

	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\z`, httpmock.NewBytesResponder(200, nodeBytes))

	nBits, _ := model.NewNBitFromString("207fffff")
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

	block, _ := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()),  //nolint:gosec
		uint64(coinbaseTx.Size()), //nolint:gosec
		100, 0,
	)

	invalidateBlockCalled := make(chan struct{})

	mockBlockchain := &blockchain.Mock{}
	// Mock GetNextWorkRequired for difficulty validation - return the same nBits as block
	mockBlockchain.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).Return(nBits, nil)
	mockBlockchain.On("AddBlock", mock.Anything, block, mock.Anything, mock.Anything).Return(nil)
	mockBlockchain.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{1}, nil)
	mockBlockchain.On("InvalidateBlock", mock.Anything, block.Header.Hash()).Return([]chainhash.Hash{}, nil).Run(func(args mock.Arguments) {
		// Signal that InvalidateBlock was called
		close(invalidateBlockCalled)
	})
	mockBlockchain.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchain.On("GetBlocksSubtreesNotSet", mock.Anything).Return([]*model.Block{}, nil)
	subChan := make(chan *blockchain_api.Notification, 1)
	mockBlockchain.On("Subscribe", mock.Anything, mock.Anything).Return(subChan, nil)
	mockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)
	mockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil)
	mockBlockchain.On("SetBlockSubtreesSet", mock.Anything, mock.Anything).Return(nil)
	mockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 100}, nil)
	mockBlockchain.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil)

	txMetaStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	// Let subtree validation pass so the corrupt verdict comes from the background block.Valid.
	// The real service would find the repeated transaction while validating the subtree and reject
	// the block synchronously, before the optimistic AddBlock this test pins.
	subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
	subtreeValidationClient.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	bv := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, mockBlockchain, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	err = subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)
	require.NoError(t, err)

	err = bv.ValidateBlock(ctx, block, "test", false)
	require.NoError(t, err)

	// bitcoin-sv/teranode#4692: this block repeats a transaction, a tier-2 CORRUPT body that only
	// the background block.Valid finds. On the opt-in optimistic-background path the body was already AddBlock'd
	// before block.Valid ran, so leaving it accepted would be a silently-accepted corrupt tip. The
	// guard therefore takes the invalidate route: InvalidateBlock is called.
	select {
	case <-invalidateBlockCalled:
		// correct: the optimistic-background corrupt body takes the invalidate route
	case <-time.After(2 * time.Second):
		t.Fatal("corrupt body on the opt-in optimistic-background path must take the invalidate route (bitcoin-sv/teranode#4692): InvalidateBlock was not called")
	}
}

// TestBlockValidation_OptimisticMining_RejectsFutureTimestampSynchronously proves the issue #1149
// fix: under optimistic mining, a block whose timestamp is more than two hours in the future is
// rejected synchronously at receipt time, BEFORE it is optimistically added to the chain. Before
// the fix the 2-hours-in-the-future check ran only in the background block.Valid() goroutine, so
// ValidateBlock returned nil and the too-far-future block was transiently added then reverted.
func TestBlockValidation_OptimisticMining_RejectsFutureTimestampSynchronously(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.OptimisticMining = true
	tSettings.BlockValidation.OptimisticMiningPeerBlocks = true

	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	subtree, _ := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, subtree.AddCoinbaseNode())
	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}
	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)

	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\z`, httpmock.NewBytesResponder(200, nodeBytes))

	// The header commits to the body, so the only thing wrong with this block is its timestamp.
	merkleRoot, err := subtree.RootHashWithReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size()))
	require.NoError(t, err)

	nBits, _ := model.NewNBitFromString("207fffff")
	// Timestamp three hours in the future — past the two-hour bound.
	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  tSettings.ChainCfgParams.GenesisHash,
		HashMerkleRoot: merkleRoot,
		Timestamp:      uint32(time.Now().Add(3 * time.Hour).Unix()), //nolint:gosec
		Bits:           *nBits,
		Nonce:          0,
	}

	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		blockHeader.Nonce++
	}

	block, _ := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()),  //nolint:gosec
		uint64(coinbaseTx.Size()), //nolint:gosec
		100, 0,
	)

	mockBlockchain := &blockchain.Mock{}
	mockBlockchain.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).Return(nBits, nil)
	// No AddBlock at all is expected: a contextual header failure is a FINAL verdict on the header
	// alone, whatever the body, so nothing is persisted (bitcoin-sv/teranode#4844) —
	// and the accept-path AddBlock must never fire either. Registered so a regression surfaces as
	// the assertion below rather than a missing-mock panic.
	mockBlockchain.On("AddBlock", mock.Anything, block, mock.Anything, mock.Anything).Return(nil).Maybe()
	// GetBlockHeaderIDs is only reached inside the optimistic background goroutine, which must not
	// start when the header is rejected synchronously — mark it Maybe so a regression (block added
	// optimistically) surfaces via the AssertNotCalled check below rather than a missing-mock panic.
	mockBlockchain.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{1}, nil).Maybe()
	mockBlockchain.On("InvalidateBlock", mock.Anything, mock.Anything).Return([]chainhash.Hash{}, nil).Maybe()
	mockBlockchain.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchain.On("GetBlocksSubtreesNotSet", mock.Anything).Return([]*model.Block{}, nil)
	subChan := make(chan *blockchain_api.Notification, 1)
	mockBlockchain.On("Subscribe", mock.Anything, mock.Anything).Return(subChan, nil)
	mockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)
	mockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil)
	mockBlockchain.On("SetBlockSubtreesSet", mock.Anything, mock.Anything).Return(nil).Maybe()
	mockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 100}, nil)
	mockBlockchain.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil)

	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	bv := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, mockBlockchain, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	err = subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)
	require.NoError(t, err)

	// The block must be rejected synchronously, with the future-timestamp reason surfaced directly
	// from ValidateBlock rather than swallowed by the optimistic background goroutine.
	err = bv.ValidateBlock(ctx, block, "test", false)
	require.Error(t, err)
	require.Contains(t, err.Error(), "two hours in the future")
	// The class is GAP-BV-050: BV-HEADER-006 makes this a clock-dependent outcome, not an invalid
	// verdict. TestKnownDefect_FutureDatedBlock_IsNotClassifiedInvalid (bvgaps) asserts it.

	// The optimistic background goroutine (which alone calls GetBlockHeaderIDs) must never start,
	// confirming the rejection happened before the optimistic AddBlock.
	mockBlockchain.AssertNotCalled(t, "GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything)

	// And nothing is persisted: the two-hours-in-the-future rule is time-dependent, so a stored
	// invalid record would make a block that later becomes valid permanently unacceptable
	// (bitcoin-sv/teranode#4844).
	mockBlockchain.AssertNotCalled(t, "AddBlock", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
}

// TestBlockValidation_DirectPath_RejectsCheckpointHashMismatch verifies checkpoint
// enforcement on the direct (non-catchup) ValidateBlock path (gap-analysis #4697):
// a block whose height matches a hardcoded checkpoint but whose hash differs must be
// rejected synchronously, before subtree validation and the optimistic AddBlock —
// otherwise the difficulty-skip for sub-checkpoint heights would let a fabricated
// block at a checkpoint height through with no checkpoint assertion.
func TestBlockValidation_DirectPath_RejectsCheckpointHashMismatch(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.OptimisticMining = true
	tSettings.BlockValidation.OptimisticMiningPeerBlocks = true

	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	subtree, _ := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, subtree.AddCoinbaseNode())
	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	nBits, _ := model.NewNBitFromString("207fffff")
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

	const checkpointHeight = 100
	block, _ := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()),  //nolint:gosec
		uint64(coinbaseTx.Size()), //nolint:gosec
		checkpointHeight, 0,
	)

	// Configure a checkpoint at the block's height whose hash differs from the block.
	// (The block hash is deterministic from the mined header; any other hash mismatches.)
	otherHash, err := chainhash.NewHashFromStr("00000000000000000000000000000000000000000000000000000000deadbeef")
	require.NoError(t, err)
	require.False(t, block.Hash().IsEqual(otherHash))
	tSettings.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: checkpointHeight, Hash: otherHash}}

	// Matches only an invalid write (AddBlock with WithInvalid(true)), so it cannot be satisfied by
	// an accept-path write. The mock hands the variadic options to testify as a single
	// []StoreBlockOption arg, which ProcessStoreBlockOptions resolves. Registered so a regression
	// surfaces as the assertion below rather than a missing-mock panic — the checkpoint verdict is
	// final and reached before the body is bound, so it must write nothing at all
	// (bitcoin-sv/teranode#4844).
	invalidStore := mock.MatchedBy(func(opts []blockchainoptions.StoreBlockOption) bool {
		return blockchainoptions.ProcessStoreBlockOptions(opts...).Invalid
	})

	mockBlockchain := &blockchain.Mock{}
	mockBlockchain.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).Return(nBits, nil).Maybe()
	mockBlockchain.On("AddBlock", mock.Anything, block, mock.Anything, invalidStore).Return(nil).Maybe()
	// GetBlockHeaderIDs is only reached inside the optimistic background goroutine, which must
	// not start when the header is rejected synchronously.
	mockBlockchain.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{1}, nil).Maybe()
	mockBlockchain.On("InvalidateBlock", mock.Anything, mock.Anything).Return([]chainhash.Hash{}, nil).Maybe()
	mockBlockchain.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchain.On("GetBlocksSubtreesNotSet", mock.Anything).Return([]*model.Block{}, nil)
	subChan := make(chan *blockchain_api.Notification, 1)
	mockBlockchain.On("Subscribe", mock.Anything, mock.Anything).Return(subChan, nil)
	mockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)
	// Not reached: the guard now runs before GetBlockHeaders, but registered defensively.
	mockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).
		Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil).Maybe()
	mockBlockchain.On("SetBlockSubtreesSet", mock.Anything, mock.Anything).Return(nil).Maybe()
	mockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 100}, nil).Maybe()
	mockBlockchain.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil).Maybe()

	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	bv := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, mockBlockchain, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)

	// The block must be rejected synchronously with the checkpoint-conflict reason.
	err = bv.ValidateBlock(ctx, block, "test", false)
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrBlockInvalid))
	require.Contains(t, err.Error(), "conflicts with hardcoded checkpoint")

	// Nothing was persisted — not even an invalid record. A checkpoint conflict is a verdict on the
	// header alone, reached before any body/header binding, and it is final, so there is nothing a
	// later state change could recover; writing a row per fabricated announcement would itself be
	// the denial of service, and that row would carry the peer's chosen coinbase
	// (bitcoin-sv/teranode#4844). The accept path never ran either (GetBlockHeaderIDs unused).
	mockBlockchain.AssertNotCalled(t, "AddBlock", mock.Anything, block, mock.Anything, invalidStore)
	mockBlockchain.AssertNotCalled(t, "AddBlock", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	mockBlockchain.AssertNotCalled(t, "GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything)
}

// TestBlockValidation_DirectPath_AcceptsMatchingCheckpoint is the positive control for the
// guard above: a block sitting AT a configured checkpoint height whose hash IS the checkpoint
// hash must pass the gate untouched. This is what backs the "can never reject a legitimate
// block" claim — the mismatch test alone would still pass if the guard rejected everything at
// a checkpoint height.
//
// Reaching GetBlockHeaders is the proof: it is the first blockchain call after the gate, and
// the mismatch test asserts the converse (the gate returns before it).
func TestBlockValidation_DirectPath_AcceptsMatchingCheckpoint(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tSettings := test.CreateBaseTestSettings(t)

	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	subtree, _ := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, subtree.AddCoinbaseNode())
	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	nBits, _ := model.NewNBitFromString("207fffff")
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

	const checkpointHeight = 100
	block, _ := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()),  //nolint:gosec
		uint64(coinbaseTx.Size()), //nolint:gosec
		checkpointHeight, 0,
	)

	// The checkpoint at this height IS this block — the legitimate case.
	tSettings.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: checkpointHeight, Hash: block.Hash()}}

	mockBlockchain := &blockchain.Mock{}
	mockBlockchain.On("GetNextWorkRequired", mock.Anything, mock.Anything, mock.Anything).Return(nBits, nil).Maybe()
	mockBlockchain.On("AddBlock", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil).Maybe()
	mockBlockchain.On("GetBlockHeaderIDs", mock.Anything, mock.Anything, mock.Anything).Return([]uint32{1}, nil).Maybe()
	mockBlockchain.On("InvalidateBlock", mock.Anything, mock.Anything).Return([]chainhash.Hash{}, nil).Maybe()
	mockBlockchain.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	mockBlockchain.On("GetBlocksSubtreesNotSet", mock.Anything).Return([]*model.Block{}, nil)
	subChan := make(chan *blockchain_api.Notification, 1)
	mockBlockchain.On("Subscribe", mock.Anything, mock.Anything).Return(subChan, nil)
	mockBlockchain.On("GetBlockExists", mock.Anything, mock.Anything).Return(false, nil)
	mockBlockchain.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).
		Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil).Maybe()
	mockBlockchain.On("SetBlockSubtreesSet", mock.Anything, mock.Anything).Return(nil).Maybe()
	mockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(&model.BlockHeader{}, &model.BlockHeaderMeta{Height: 100}, nil).Maybe()
	mockBlockchain.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil).Maybe()

	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	bv := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, mockBlockchain, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)

	// The block fails later on in this harness (no real parent chain or subtree data), which is
	// fine — what matters is that it was NOT stopped by the checkpoint gate.
	err := bv.ValidateBlock(ctx, block, "test", false)
	if err != nil {
		require.NotContains(t, err.Error(), "conflicts with hardcoded checkpoint")
	}

	mockBlockchain.AssertCalled(t, "GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything)
}

// TestDeriveBlockHeight covers the height-corroboration that closes the poisoning vector.
// block.Height is a peer-supplied varint NOT covered by the header hash, so on the
// peer-fetched route processBlockFound settles it against the on-chain parent before any
// consumer (checkpoint guard, difficulty skip, block-assembly gating, coinbase subsidy)
// reads it. An honest peer sends the correct height or 0; a lying non-zero height that would
// relabel the honest tip with a checkpoint height is rejected here, before validation, so it
// can never reach storeInvalidBlock and poison the real block.
func TestDeriveBlockHeight(t *testing.T) {
	const cp = 100 // a checkpoint height, for the poisoning case

	tests := []struct {
		name       string
		claimed    uint32
		parent     uint32
		want       uint32
		wantReject bool
	}{
		{name: "honest height passes", claimed: 501, parent: 500, want: 501},
		{name: "genesis child derived", claimed: 1, parent: 0, want: 1},
		{name: "wire height zeroed is derived", claimed: 0, parent: cp - 1, want: cp},
		{name: "honest height at a checkpoint", claimed: cp, parent: cp - 1, want: cp},
		// The poisoning attempt: relabel the honest tip (real height 501) as checkpoint height 100.
		{name: "spoofed checkpoint height rejected", claimed: cp, parent: 500, wantReject: true},
		{name: "wire height one past rejected", claimed: cp + 1, parent: cp - 1, wantReject: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := deriveBlockHeight(tc.claimed, tc.parent)
			if tc.wantReject {
				require.Error(t, err)
				require.True(t, errors.Is(err, errors.ErrBlockInvalid))
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// buildBlockWithReservedID builds a valid block at height 1 holding a coinbase and one
// child transaction, stores both transactions unmined in txMetaStore and the subtree in
// subtreeStore, and reserves the block's id the way quick validation does. The returned
// block carries that reserved id (1 on a fresh store), as a ProcessBlock caller can send it.
func buildBlockWithReservedID(ctx context.Context, t *testing.T, tSettings *settings.Settings, blockchainClient blockchain.ClientI, txMetaStore utxostore.Store, subtreeStore blob.Store) (block *model.Block, coinbaseTx, childTx *bt.Tx) {
	t.Helper()

	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)

	// Coinbase
	coinbaseTx = bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	// Child tx spending coinbase
	childTx = bt.NewTx()
	_ = childTx.FromUTXOs(&bt.UTXO{
		TxIDHash:      coinbaseTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: coinbaseTx.Outputs[0].LockingScript,
		Satoshis:      coinbaseTx.Outputs[0].Satoshis,
	})
	_ = childTx.AddP2PKHOutputFromAddress(address.AddressString, 49*100000000)
	_ = childTx.FillAllInputs(ctx, &unlocker.Getter{PrivateKey: privateKey})

	// Store both in txMetaStore
	_, _, err := txMetaStore.SpendAndCreate(ctx, coinbaseTx, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     0,
		BlockHeight: 0,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)
	_, _, err = txMetaStore.SpendAndCreate(ctx, childTx, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	// Build subtree with coinbase and normalTx
	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*childTx.TxIDChainHash(), uint64(childTx.Size()), 0)) //nolint:gosec

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(childTx))

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	// Merkle root
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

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

	totalSize := int64(coinbaseTx.Size()) + int64(childTx.Size()) //nolint:gosec

	block, err = model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()), //nolint:gosec
		uint64(totalSize),        //nolint:gosec
		1, 1,
	)
	require.NoError(t, err)

	// A pre-assigned block id must be the one reserved for the hash; the store
	// refuses any other. On a fresh store the first reservation is id 1.
	reservedID, err := blockchainClient.AssignBlockID(ctx, block.Hash())
	require.NoError(t, err)
	require.Equal(t, uint64(block.ID), reservedID)

	return block, coinbaseTx, childTx
}

// TestBlockValidation_SetMined_UpdatesTxMeta ensures that after block validation, calling setTxMined marks all block transactions as mined in the txMetaStore.
func TestBlockValidation_SetMined_UpdatesTxMeta(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	block, coinbaseTx, childTx := buildBlockWithReservedID(ctx, t, tSettings, blockchainClient, txMetaStore, subtreeStore)

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)
	err = blockValidation.ValidateBlock(context.Background(), block, "test")
	require.NoError(t, err, "Block should be valid")

	err = blockValidation.setTxMinedStatus(context.Background(), block.Hash())
	require.NoError(t, err, "setTxMined should succeed")

	// Assert that both txs are marked as mined in the txMetaStore
	metaCoinbase, err := txMetaStore.Get(context.Background(), coinbaseTx.TxIDChainHash())
	require.NoError(t, err)
	metaChildTx, err := txMetaStore.Get(context.Background(), childTx.TxIDChainHash())
	require.NoError(t, err)

	// Both should have blockID and blockHeight set to the block's values
	require.NotEmpty(t, metaCoinbase.BlockIDs)
	require.NotEmpty(t, metaCoinbase.BlockHeights)
	require.NotEmpty(t, metaChildTx.BlockIDs)
	require.NotEmpty(t, metaChildTx.BlockHeights)

	require.Equal(t, metaChildTx.BlockIDs[0], uint32(0x1))
	require.Equal(t, metaChildTx.BlockHeights[0], uint32(0x1))
	require.Equal(t, metaChildTx.SubtreeIdxs[0], 0)
}

// TestBlockValidation_ReservedBlockIDStillTagsTransactions covers a block that reaches full
// validation already holding a block id, which a ProcessBlock caller can send. Full
// validation must store the block under that id but leave mined_set false, so the
// setMinedChan worker tags its transactions and runs the post-storage double-spend check.
// Storing it with mined_set true made the worker skip the block, and the child transaction
// was never tagged. The test makes no direct setTxMinedStatus call: the worker has to do it.
// It runs once per AddBlock call site: the normal path and the optimistic-mining path.
func TestBlockValidation_ReservedBlockIDStillTagsTransactions(t *testing.T) {
	t.Run("normal", func(t *testing.T) {
		testReservedBlockIDStillTagsTransactions(t, false)
	})

	t.Run("optimistic mining", func(t *testing.T) {
		testReservedBlockIDStillTagsTransactions(t, true)
	})
}

func testReservedBlockIDStillTagsTransactions(t *testing.T, optimisticMining bool) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.OptimisticMining = optimisticMining
	tSettings.BlockValidation.OptimisticMiningPeerBlocks = optimisticMining
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// The blockchain server sends BlockSubtreesSet once a block's subtrees are processed, and
	// that is what wakes the setMinedChan worker. LocalClient does not send it, so the test does.
	tracker := newTrackingBlockchainClient(blockchainClient).withNotificationChannel()
	notificationCh := tracker.subscriptionChannel()

	block, _, childTx := buildBlockWithReservedID(ctx, t, tSettings, blockchainClient, txMetaStore, subtreeStore)
	reservedID := block.ID

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, tracker, subtreeStore, txStore, txMetaStore, nil, subtreeValidationClient)
	require.NoError(t, blockValidation.ValidateBlock(ctx, block, "test", !optimisticMining))

	_, headerMeta, err := blockchainClient.GetBlockHeader(ctx, block.Hash())
	require.NoError(t, err)
	require.Equal(t, reservedID, headerMeta.ID, "the block must be stored under the id reserved for it")

	blockHash := block.Hash()
	notificationCh <- &blockchain_api.Notification{
		Type: model.NotificationType_BlockSubtreesSet,
		Hash: blockHash[:],
	}

	require.Eventually(t, func() bool {
		meta, getErr := txMetaStore.Get(ctx, childTx.TxIDChainHash())
		if getErr != nil {
			return false
		}

		return slices.Contains(meta.BlockIDs, reservedID)
	}, 10*time.Second, 20*time.Millisecond, "the setMinedChan worker must tag the child transaction with the block's id")

	require.Eventually(t, func() bool {
		mined, minedErr := blockchainClient.GetBlockIsMined(ctx, block.Hash())

		return minedErr == nil && mined
	}, 10*time.Second, 20*time.Millisecond, "mined_set must be set once the transactions are tagged")
}

// TestBlockValidation_SetMinedChan_TriggersSetTxMined ensures that sending a block hash into setMinedChan triggers setTxMined in the background goroutine.
func TestBlockValidation_SetMinedChan_TriggersSetTxMined(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// Use the real setup to get all dependencies
	utxoStore, subtreeValidationClient, blockchainClient, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

	// Create a valid block and validate it so it is in the stores
	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)

	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	childTx := bt.NewTx()
	_ = childTx.FromUTXOs(&bt.UTXO{
		TxIDHash:      coinbaseTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: coinbaseTx.Outputs[0].LockingScript,
		Satoshis:      coinbaseTx.Outputs[0].Satoshis,
	})
	_ = childTx.AddP2PKHOutputFromAddress(address.AddressString, 49*100000000)
	_ = childTx.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	_, _, err := utxoStore.SpendAndCreate(context.Background(), coinbaseTx, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     0,
		BlockHeight: 0,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)
	_, _, err = utxoStore.SpendAndCreate(context.Background(), childTx, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*childTx.TxIDChainHash(), uint64(childTx.Size()), 0)) //nolint:gosec

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(childTx))

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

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

	totalSize := int64(coinbaseTx.Size()) + int64(childTx.Size()) //nolint:gosec
	block, err := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()), //nolint:gosec
		uint64(totalSize),        //nolint:gosec
		100, 0,
	)
	require.NoError(t, err)

	err = blockValidation.ValidateBlock(context.Background(), block, "test")
	require.NoError(t, err, "Block should be valid")

	blockHash := block.Hash()
	blockValidation.setMinedChan <- blockHash

	// Wait for the goroutine to process
	time.Sleep(200 * time.Millisecond)

	// After success, block hash should be deleted from blockHashesCurrentlyValidated
	_, exists := blockValidation.blockHashesCurrentlyValidated.Get(*blockHash)
	require.False(t, exists, "block hash should be deleted from blockHashesCurrentlyValidated after success")
}

// TestSetMinedRetryBackoff pins the exponential-with-cap backoff sequence used
// by the setMinedChan worker. Operators rely on this curve to size alert
// thresholds: 1s + 2s + 4s + 8s + 6×16s = 111s total before drop on a
// permanently-unrecoverable block.
func TestSetMinedRetryBackoff(t *testing.T) {
	cases := []struct {
		attempt int
		want    time.Duration
	}{
		{attempt: 0, want: 1 * time.Second},  // defensive: 0/negative -> base
		{attempt: 1, want: 1 * time.Second},  // first retry
		{attempt: 2, want: 2 * time.Second},  // doubling
		{attempt: 3, want: 4 * time.Second},  // doubling
		{attempt: 4, want: 8 * time.Second},  // doubling
		{attempt: 5, want: 16 * time.Second}, // hits the cap
		{attempt: 6, want: 16 * time.Second}, // stays at the cap
		{attempt: 9, want: 16 * time.Second}, // stays at the cap
		{attempt: 63, want: 16 * time.Second},
	}
	for _, tc := range cases {
		got := setMinedRetryBackoff(tc.attempt)
		require.Equalf(t, tc.want, got, "setMinedRetryBackoff(%d)", tc.attempt)
	}

	// Sanity-check the total budget so changes to the constants are obvious in code review.
	var total time.Duration
	for i := 1; i <= setMinedMaxRetries; i++ {
		total += setMinedRetryBackoff(i)
	}
	require.Equal(t, 111*time.Second, total, "total worst-case backoff before drop changed - update operator docs")
}

// TestScheduleSetMinedRetry covers the off-loaded retry: instead of sleeping the
// backoff inline on the sole setMinedChan drainer, the worker hands the wait + re-enqueue
// to a dedicated, ctx-cancellable, WaitGroup-tracked goroutine that re-enqueues via the
// non-blocking enqueueSetMined.
func TestScheduleSetMinedRetry(t *testing.T) {
	// The overflow path increments a counter that is nil until the metrics are initialised.
	initPrometheusMetrics()

	t.Run("re-enqueues after the backoff without blocking the caller", func(t *testing.T) {
		u := newSetMinedTestBV(1)
		ctx := context.Background()
		h := chainhash.HashH([]byte("retry-me"))

		const backoff = 500 * time.Millisecond

		start := time.Now()
		u.scheduleSetMinedRetry(ctx, &h, backoff)
		// The caller (the worker) must return immediately - it cannot block for the
		// backoff, otherwise it stops draining setMinedChan. A generous fraction of the
		// backoff keeps this from flaking under CI/-race load while still failing loudly
		// if scheduling ever waits out the full backoff inline.
		require.Less(t, time.Since(start), backoff/2, "scheduling must not block the worker for the backoff")

		select {
		case got := <-u.setMinedChan:
			require.True(t, got.IsEqual(&h), "the original block hash must be re-enqueued")
		case <-time.After(2 * time.Second):
			t.Fatal("block was never re-enqueued onto setMinedChan")
		}

		u.backgroundTasks.Wait() // goroutine must have finished after the re-enqueue
	})

	t.Run("context cancellation before the timer fires drops the retry", func(t *testing.T) {
		u := newSetMinedTestBV(1)
		ctx, cancel := context.WithCancel(context.Background())
		h := chainhash.HashH([]byte("cancel-before-fire"))

		// Long backoff so ctx wins the race.
		u.scheduleSetMinedRetry(ctx, &h, 10*time.Second)
		cancel()

		// The goroutine must exit promptly on ctx cancellation rather than wait out the
		// full backoff.
		done := make(chan struct{})
		go func() { u.backgroundTasks.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("retry goroutine did not exit on context cancellation")
		}

		require.Len(t, u.setMinedChan, 0, "nothing must be re-enqueued after cancellation")
		require.Nil(t, u.popSetMinedOverflow(), "nothing must land in the overflow set after cancellation")
		_, pending := u.setMinedRetryPending.Load(h)
		require.False(t, pending, "the pending marker must be cleared on cancellation")
	})

	t.Run("full channel: retry lands in overflow without blocking", func(t *testing.T) {
		// With the buffer full, enqueueSetMined parks the hash in the overflow set rather
		// than blocking (the worker is the sole drainer, so a blocking self-send would
		// wedge it). Prove the off-loaded retry honours that: it re-enqueues into overflow
		// and the goroutine finishes instead of parking on the send.
		u := newSetMinedTestBV(1)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		filler := chainhash.HashH([]byte("filler"))
		u.setMinedChan <- &filler // saturate the buffer

		h := chainhash.HashH([]byte("overflow-me"))
		u.scheduleSetMinedRetry(ctx, &h, 0) // fire immediately

		done := make(chan struct{})
		go func() { u.backgroundTasks.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("retry goroutine blocked instead of overflowing on a full channel")
		}

		require.Len(t, u.setMinedChan, 1, "the buffer stays full; the retry must not have displaced it")
		got := u.popSetMinedOverflow()
		require.NotNil(t, got, "the retry must be parked in the overflow set")
		require.True(t, got.IsEqual(&h), "the overflowed hash must be the retried block")
	})
}

// setMinedFaultClient is a thin decorator over a real blockchain.ClientI. It leaves
// every method delegating to the real (sqlitememory-backed) client except the two the
// setMinedChan worker uses to reach the retry branch, which it fault-injects for two
// specific hashes. sqlitememory cannot itself produce "GetBlockHeader succeeds but
// GetBlock fails", which is exactly the state that drives setTxMinedStatus into the
// retry path, so a decorator is the minimal way to exercise the production wiring.
type setMinedFaultClient struct {
	blockchain.ClientI

	// retryHash: header lookup succeeds (mined_set=false) so the worker proceeds to
	// setTxMinedStatus, but the block fetch inside setTxMinedStatus fails, forcing the
	// bounded-retry branch that now off-loads the re-enqueue via scheduleSetMinedRetry.
	retryHash        *chainhash.Hash
	getBlockAttempts atomic.Int32

	// nextHash: header lookup reports mined_set=true so the worker short-circuits at
	// its MinedSet guard. Seeing this proves the worker kept draining setMinedChan
	// instead of stalling on retryHash's backoff.
	nextHash     *chainhash.Hash
	nextHashSeen chan struct{}
	nextHashOnce sync.Once
}

func (c *setMinedFaultClient) GetBlockHeader(ctx context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	switch {
	case c.retryHash != nil && hash.IsEqual(c.retryHash):
		return &model.BlockHeader{}, &model.BlockHeaderMeta{ID: 1, MinedSet: false}, nil
	case c.nextHash != nil && hash.IsEqual(c.nextHash):
		c.nextHashOnce.Do(func() { close(c.nextHashSeen) })
		return &model.BlockHeader{}, &model.BlockHeaderMeta{ID: 2, MinedSet: true}, nil
	default:
		return c.ClientI.GetBlockHeader(ctx, hash)
	}
}

func (c *setMinedFaultClient) GetBlock(ctx context.Context, hash *chainhash.Hash) (*model.Block, error) {
	if c.retryHash != nil && hash.IsEqual(c.retryHash) {
		c.getBlockAttempts.Add(1)
		// A generic (non-ErrBlockNotFound) failure so setTxMinedStatus takes the retry
		// path rather than the "block is gone, drop it" path.
		return nil, errors.NewServiceError("injected GetBlock failure for retry hash")
	}

	return c.ClientI.GetBlock(ctx, hash)
}

// TestSetMinedChanWorker_RetryDoesNotStallDrain is the production-level companion to
// TestScheduleSetMinedRetry: it exercises the changed worker call site (start()'s
// setTxMined failure branch). It proves the worker keeps draining setMinedChan during a
// failed block's backoff instead of sleeping inline, and that the failed block is
// genuinely re-enqueued for a later retry.
func TestSetMinedChanWorker_RetryDoesNotStallDrain(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	utxoStore, subtreeValidationClient, blockchainClient, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)

	retryHash := chainhash.HashH([]byte("worker-retry-hash"))
	nextHash := chainhash.HashH([]byte("worker-next-hash"))

	faultClient := &setMinedFaultClient{
		ClientI:      blockchainClient,
		retryHash:    &retryHash,
		nextHash:     &nextHash,
		nextHashSeen: make(chan struct{}),
	}

	// NewBlockValidation launches the setMinedChan worker over faultClient.
	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, faultClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

	// retryHash fails in setTxMinedStatus and must be re-enqueued off the worker; nextHash
	// is enqueued right behind it. The first retry backoff is 1s (setMinedRetryBackoff(1)),
	// so if the worker slept inline (the old behaviour) nextHash could not be seen for ~1s.
	blockValidation.setMinedChan <- &retryHash
	blockValidation.setMinedChan <- &nextHash

	// The worker must process nextHash well within the 1s backoff, proving it kept draining.
	select {
	case <-faultClient.nextHashSeen:
	case <-time.After(500 * time.Millisecond):
		t.Fatal("worker did not drain nextHash within the retry backoff - the retry stalled the drain loop")
	}

	// The failed block must be re-enqueued and retried (a second GetBlock attempt) after
	// the backoff elapses, confirming scheduleSetMinedRetry actually put it back.
	require.Eventually(t, func() bool {
		return faultClient.getBlockAttempts.Load() >= 2
	}, 3*time.Second, 20*time.Millisecond, "failed block was never re-enqueued for retry")
}

// TestSetMinedChanWorker_RetryPendingDedup guards the retry-counter regression: while a
// block's setTxMined retry is waiting out its backoff, re-triggers for the same hash
// (e.g. a child re-triggering its not-yet-mined parent) must be skipped rather than run a
// second setTxMinedStatus. Re-processing during the window would advance the per-block
// retry counter faster than the intended backoff steps and drop the block as
// manual_intervention_required prematurely.
func TestSetMinedChanWorker_RetryPendingDedup(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	utxoStore, subtreeValidationClient, blockchainClient, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)

	retryHash := chainhash.HashH([]byte("dedup-retry-hash"))

	faultClient := &setMinedFaultClient{
		ClientI:   blockchainClient,
		retryHash: &retryHash,
	}

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, faultClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

	// First failure schedules a retry and marks the block retry-pending for the 1s backoff.
	blockValidation.setMinedChan <- &retryHash
	require.Eventually(t, func() bool {
		_, pending := blockValidation.setMinedRetryPending.Load(retryHash)
		return pending
	}, 2*time.Second, 5*time.Millisecond, "first failure must schedule a pending retry")

	require.Equal(t, int32(1), faultClient.getBlockAttempts.Load(), "exactly one setTxMinedStatus attempt so far")

	// Simulate a burst of re-triggers for the same block during the backoff window.
	for i := 0; i < 5; i++ {
		blockValidation.setMinedChan <- &retryHash
	}

	// The worker must drain them (consume from the channel) but skip each - proven by the
	// channel emptying while the attempt count stays put and the retry counter stays at 1.
	require.Eventually(t, func() bool {
		return len(blockValidation.setMinedChan) == 0
	}, 500*time.Millisecond, 5*time.Millisecond, "re-triggers must be drained by the worker")
	require.Equal(t, int32(1), faultClient.getBlockAttempts.Load(), "re-triggers during the backoff must be skipped, not re-processed")

	attempts, ok := blockValidation.setMinedRetries.Load(retryHash)
	require.True(t, ok, "retry counter must be tracked for the failing block")
	require.Equal(t, uint64(1), attempts, "skipped re-triggers must not inflate the retry counter")
}

// setMinedRequeueClient is a decorator over a real blockchain.ClientI that drives every run
// for one hash into setTxMinedStatus's re-queue path. The worker's GetBlockHeader (odd calls)
// reports invalid=false; the run's own GetBlockHeader (even calls) reports invalid=true, so the
// run sees the flag move before it started and asks the worker to re-queue.
type setMinedRequeueClient struct {
	blockchain.ClientI

	hash        *chainhash.Hash
	headerCalls atomic.Int32
}

func (c *setMinedRequeueClient) GetBlockHeader(ctx context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	if hash.IsEqual(c.hash) {
		n := c.headerCalls.Add(1)
		return &model.BlockHeader{}, &model.BlockHeaderMeta{ID: 1, Invalid: n%2 == 0}, nil
	}

	return c.ClientI.GetBlockHeader(ctx, hash)
}

func (c *setMinedRequeueClient) GetBlock(ctx context.Context, hash *chainhash.Hash) (*model.Block, error) {
	if hash.IsEqual(c.hash) {
		return &model.Block{Header: &model.BlockHeader{}}, nil
	}

	return c.ClientI.GetBlock(ctx, hash)
}

// TestSetMinedChanWorker_RequeueKeepsRetryCounterAndBacksOff covers a run whose block state moved
// under it. That run did not fail, so the worker must leave the retry counter exactly where it was:
// resetting it would let one refusal wipe out the attempts a block with real storage errors has
// already used, and charging it would drop a block whose state is merely busy. The re-queue must go
// through the backoff path, not straight back on setMinedChan, so a generation that keeps moving
// cannot drive back-to-back full re-tags.
func TestSetMinedChanWorker_RequeueKeepsRetryCounterAndBacksOff(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	utxoStore, subtreeValidationClient, blockchainClient, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)

	h := chainhash.HashH([]byte("requeue-hash"))
	client := &setMinedRequeueClient{ClientI: blockchainClient, hash: &h}

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, client, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

	// The block has already used one charged attempt for a real failure.
	blockValidation.setMinedRetries.Store(h, uint64(1))

	blockValidation.setMinedChan <- &h

	require.Eventually(t, func() bool {
		_, pending := blockValidation.setMinedRetryPending.Load(h)
		return pending
	}, 2*time.Second, 5*time.Millisecond, "the re-queue must go through the backoff path")

	require.Equal(t, int32(2), client.headerCalls.Load(), "exactly one run so far: the re-queue must wait out its backoff")

	attempts, ok := blockValidation.setMinedRetries.Load(h)
	require.True(t, ok, "a re-queue must not reset the retry counter")
	require.Equal(t, uint64(1), attempts, "a re-queue must not charge the retry counter")

	// After the 1s backoff the block is picked up again, and the counter is still untouched.
	require.Eventually(t, func() bool {
		return client.headerCalls.Load() >= 4
	}, 3*time.Second, 20*time.Millisecond, "the re-queued block was never processed again")

	attempts, ok = blockValidation.setMinedRetries.Load(h)
	require.True(t, ok)
	require.Equal(t, uint64(1), attempts, "repeated re-queues must leave the retry counter alone")
}

// TestIsParentFinalizing guards the child parent-wait fix: checkParentProcessingComplete
// must treat a parent that is either actively being processed OR waiting out a setTxMined
// retry backoff as "still finalizing", so a child keeps waiting across the parent's whole
// retry window instead of falling through to the bounded parent-mined wait and giving up.
func TestIsParentFinalizing(t *testing.T) {
	u := &BlockValidation{
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
	}
	h := chainhash.HashH([]byte("parent"))

	require.False(t, u.isParentFinalizing(&h), "an unknown block is not finalizing")

	// Actively being processed by the setMined worker.
	_ = u.blockHashesCurrentlyValidated.Put(h)
	require.True(t, u.isParentFinalizing(&h), "a block in blockHashesCurrentlyValidated is finalizing")
	require.NoError(t, u.blockHashesCurrentlyValidated.Delete(h))
	require.False(t, u.isParentFinalizing(&h), "no longer finalizing once the claim is released")

	// Waiting out a retry backoff (the off-loaded case the old code did not cover).
	u.setMinedRetryPending.Store(h, struct{}{})
	require.True(t, u.isParentFinalizing(&h), "a block with a pending setMined retry is finalizing")
	u.setMinedRetryPending.Delete(h)
	require.False(t, u.isParentFinalizing(&h), "no longer finalizing once the retry fires")
}

// TestBlockValidation_BlockchainSubscription_TriggersSetMined ensures that receiving a NotificationType_Block on the blockchainSubscription triggers setMined.
func TestBlockValidation_BlockchainSubscription_TriggersSetMined(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	utxoStore, subtreeValidationClient, blockchainClient, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)

	tracker := newTrackingBlockchainClient(blockchainClient).withNotificationChannel()
	notificationCh := tracker.subscriptionChannel()

	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)

	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	childTx := bt.NewTx()
	_ = childTx.FromUTXOs(&bt.UTXO{
		TxIDHash:      coinbaseTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: coinbaseTx.Outputs[0].LockingScript,
		Satoshis:      coinbaseTx.Outputs[0].Satoshis,
	})
	_ = childTx.AddP2PKHOutputFromAddress(address.AddressString, 49*100000000)
	_ = childTx.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	_, _, err := utxoStore.SpendAndCreate(context.Background(), coinbaseTx, 0, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{
		BlockID:     0,
		BlockHeight: 0,
		SubtreeIdx:  0,
	}), utxostore.WithCreateOnly())
	require.NoError(t, err)
	_, _, err = utxoStore.SpendAndCreate(context.Background(), childTx, 0, utxostore.WithCreateOnly())
	require.NoError(t, err)

	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*childTx.TxIDChainHash(), uint64(childTx.Size()), 0)) //nolint:gosec

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(childTx))

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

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

	totalSize := int64(coinbaseTx.Size()) + int64(childTx.Size()) //nolint:gosec
	block, err := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()), //nolint:gosec
		uint64(totalSize),        //nolint:gosec
		100, 0,
	)
	require.NoError(t, err)

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, tracker, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)
	err = blockValidation.ValidateBlock(context.Background(), block, "test")
	require.NoError(t, err, "Block should be valid")

	blockHash := block.Hash()

	// Simulate receiving a blockchain notification
	notificationCh <- &blockchain_api.Notification{
		Type: model.NotificationType_BlockSubtreesSet,
		Hash: blockHash[:],
	}

	time.Sleep(200 * time.Millisecond)

	_, exists := blockValidation.blockHashesCurrentlyValidated.Get(*blockHash)
	require.False(t, exists, "block hash should be deleted from blockHashesCurrentlyValidated after success")
}

func TestBlockValidation_InvalidBlock_PublishesToKafka(t *testing.T) {
	initPrometheusMetrics()

	tSettings := test.CreateBaseTestSettings(t)
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// Duplicate Transaction Setup
	privateKey, _ := bec.NewPrivateKey()
	address, _ := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)

	coinbaseTx := bt.NewTx()
	_ = coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0)
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'})
	_ = coinbaseTx.AddP2PKHOutputFromAddress(address.AddressString, 50*100000000)

	normalTx := bt.NewTx()
	_ = normalTx.FromUTXOs(&bt.UTXO{
		TxIDHash:      coinbaseTx.TxIDChainHash(),
		Vout:          0,
		LockingScript: coinbaseTx.Outputs[0].LockingScript,
		Satoshis:      coinbaseTx.Outputs[0].Satoshis,
	})
	_ = normalTx.AddP2PKHOutputFromAddress(address.AddressString, 49*100000000)
	_ = normalTx.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey})

	subtree, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*normalTx.TxIDChainHash(), 1, uint64(normalTx.Size()))) // nolint: gosec
	require.NoError(t, subtree.AddNode(*normalTx.TxIDChainHash(), 1, uint64(normalTx.Size()))) // nolint: gosec
	require.NoError(t, subtree.AddNode(*normalTx.TxIDChainHash(), 1, uint64(normalTx.Size()))) // nolint: gosec

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)

	txMetaStore, subtreeValidationClient, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	err = subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes)
	require.NoError(t, err)
	t.Logf("Stored subtree with hash: %s", subtree.RootHash().String())

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) // nolint: gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	nBits, _ := model.NewNBitFromString("2000ffff")
	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  tSettings.ChainCfgParams.GenesisHash,
		HashMerkleRoot: calculatedMerkleRootHash,
		Timestamp:      uint32(time.Now().Unix()), // nolint: gosec
		Bits:           *nBits,
		Nonce:          0,
	}

	for {
		if ok, _, _ := blockHeader.HasMetTargetDifficulty(); ok {
			break
		}

		blockHeader.Nonce++
	}

	totalSize := int64(coinbaseTx.Size()) + 2*int64(normalTx.Size())
	block, err := model.NewBlock(
		blockHeader,
		coinbaseTx,
		subtreeHashes,
		uint64(subtree.Length()), // nolint: gosec
		uint64(totalSize),        // nolint: gosec
		100, 0,
	)
	require.NoError(t, err)

	// Use our thread-safe mock
	mockKafka := &SafeMockKafkaProducer{}
	mockKafka.On("Publish", mock.MatchedBy(func(msg *kafka.Message) bool {
		return true
	})).Return(nil).Once()
	mockKafka.On("Start", mock.Anything, mock.Anything).Return()

	bv := &BlockValidation{
		logger:                        ulogger.TestLogger{},
		settings:                      tSettings,
		blockchainClient:              blockchainClient,
		subtreeStore:                  subtreeStore,
		txStore:                       txStore,
		utxoStore:                     txMetaStore,
		subtreeValidationClient:       subtreeValidationClient,
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
		invalidBlockKafkaProducer:     mockKafka,
		subtreeExistsCache:            expiringmap.New[chainhash.Hash, bool](10 * time.Minute),
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
		setMinedChan:                  make(chan *chainhash.Hash, 1),
		stats:                         gocore.NewStat("blockvalidation"),
	}
	defer bv.StopCaches()

	err = bv.ValidateBlock(context.Background(), block, "test")
	t.Logf("ValidateBlock error type: %T, value: %v", err, err)
	require.Error(t, err)

	// Use the thread-safe method to check if Publish was called
	require.True(t, mockKafka.IsPublishCalled(), "Kafka Publish should be called for invalid block (duplicate transaction)")
}

func TestBlockValidation_SubtreeError_Classification(t *testing.T) {
	initPrometheusMetrics()

	tests := []struct {
		name          string
		subtreeErr    error
		wantContains  string // substring expected in ValidateBlock's returned error
		wantPersisted bool   // whether the block should end up stored (as invalid)
	}{
		{
			name:          "missing parent is transient, not persisted",
			subtreeErr:    errors.NewTxMissingParentError("parent tx not yet in store"),
			wantContains:  "BLOCK_INCOMPLETE",
			wantPersisted: false,
		},
		{
			name:          "tx not found is transient, not persisted",
			subtreeErr:    errors.NewTxNotFoundError("tx not yet in store"),
			wantContains:  "BLOCK_INCOMPLETE",
			wantPersisted: false,
		},
		{
			// Subtree validation runs ABOVE block.Valid, so nothing has reconciled the block's
			// subtree list against the header's merkle root when this verdict is reached: the body
			// is still whatever the serving peer chose. It is a verdict on the DELIVERY, so the peer
			// is struck, the body is re-downloaded, and the hash is not condemned
			// (bitcoin-sv/teranode#4844).
			name:          "tx invalid on an unbound subtree list is corrupt, not persisted",
			subtreeErr:    errors.NewTxInvalidError("tx fails script validation"),
			wantContains:  "BLOCK_CORRUPT",
			wantPersisted: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
			defer deferFunc()

			tSettings := test.CreateBaseTestSettings(t)
			blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
			require.NoError(t, err)
			blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
			require.NoError(t, err)

			// Inject the subtree-validation error at the CheckBlockSubtrees boundary.
			subtreeValidationClient := &subtreevalidation.MockSubtreeValidation{}
			subtreeValidationClient.Mock.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				Return(tc.subtreeErr)

			block := createValidBlock(t, tSettings, utxoStore, subtreeValidationClient, blockchainClient, txStore, subtreeStore)

			blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

			err = blockValidation.ValidateBlock(context.Background(), block, "http://localhost")
			require.Error(t, err)
			require.ErrorContains(t, err, tc.wantContains)

			exists, existsErr := blockchainClient.GetBlockExists(context.Background(), block.Header.Hash())
			require.NoError(t, existsErr)
			require.Equal(t, tc.wantPersisted, exists,
				"transient errors must NOT persist the block; consensus errors must")
		})
	}
}

// TestBlockValidation_BlockValidMissingParent_NotPersistedInvalid drives the synchronous
// block.Valid path (OptimisticMining=false) with a block whose only non-coinbase tx spends
// an EXTERNAL parent (the parentTx fixture) that is absent from the utxo store. block.Valid's
// parent-existence check (getParentTxMetaBlockIDs) then hits ErrTxNotFound which Task 2 maps
// to ErrBlockIncomplete — a transient catchup state, not a consensus violation. The
// ValidateBlock consumer must surface BLOCK_INCOMPLETE and must NOT persist the block as
// invalid. See issue #1031.
//
// Note: the child tx must spend an external parent (NOT the in-block coinbase). A tx whose
// parent is in the same block is resolved via b.txMap and never reaches the store lookup, so
// it would not exercise the ErrBlockIncomplete path.
func TestBlockValidation_BlockValidMissingParent_NotPersistedInvalid(t *testing.T) {
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.OptimisticMining = false // force the synchronous block.Valid path

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	localClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// Force CATCHINGBLOCKS so isCaughtUp() is false: a not-yet-absorbed parent is a
	// transient #1031 catchup-ordering state, NOT a floater. The block must surface
	// BLOCK_INCOMPLETE (retry) and must NOT be persisted invalid. LocalClient hardwires
	// FSMStateRUNNING (caught up), which would wrongly route to the floater
	// invalidate+persist path — see TestBlockValidation_FloaterPersistedInvalidWhenCaughtUp.
	blockchainClient := newTrackingBlockchainClient(localClient).withFSMState(blockchain.FSMStateCATCHINGBLOCKS)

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
	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*childTx.TxIDChainHash(), 100, 0))

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(childTx))

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	// Merkle root with coinbase swapped into the placeholder position.
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	// Use the regtest expected target so the ValidateBlock difficulty gate (GetNextWorkRequired
	// at genesis+1) accepts the block and we reach block.Valid.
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
		uint64(subtree.Length()), //nolint:gosec
		uint64(coinbaseTx.Size()+childTx.Size()), //nolint:gosec
		100, 0,
	)
	require.NoError(t, err)

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, utxoStore, nil, subtreeValidationClient)

	err = blockValidation.ValidateBlock(context.Background(), block, "http://localhost")
	require.Error(t, err)
	require.ErrorContains(t, err, "BLOCK_INCOMPLETE")
	require.False(t, errors.Is(err, errors.ErrBlockInvalid))

	exists, existsErr := blockchainClient.GetBlockExists(context.Background(), block.Header.Hash())
	require.NoError(t, existsErr)
	require.False(t, exists, "transient missing-parent during block.Valid must not persist the block as invalid")
}

func TestCheckParentInvalid_CascadeIsIntentional(t *testing.T) {
	bv := &BlockValidation{}

	// A genuinely-invalid parent cascades to its child (intended; see issue #1031 site D).
	require.True(t, bv.checkParentInvalid(&model.BlockHeaderMeta{Invalid: true}))

	// A valid parent does not.
	require.False(t, bv.checkParentInvalid(&model.BlockHeaderMeta{Invalid: false}))

	// Unknown parent metadata is not treated as invalid.
	require.False(t, bv.checkParentInvalid(nil))
}

// The verdict is the same in every row; the returned reason names what the store showed, so a block that
// mines a transaction its chain already holds is not reported as a floater.
func TestBlockValidation_FloaterPersistedInvalidWhenCaughtUp(t *testing.T) {
	for _, tc := range []struct {
		name string
		// minedIn is where the child is already mined: "" for nowhere, "parent" for the block's
		// parent, "fork" for a block on a competing branch.
		minedIn    string
		wantReason []string
		// hangLabelRead holds the label's read of the child's record past the label's deadline. Its
		// configured timeout is longer than the caller's deadline, so it gets half the caller's time.
		// The row must already be stored invalid, and announced, when that read starts.
		hangLabelRead bool
	}{
		{name: "parent gone, child never mined", wantReason: []string{"missing parent", "not in the UTXO store"}},
		{name: "child already mined in the block's parent", minedIn: "parent", wantReason: []string{"repeat", "already mined in the block at height 1 on this block's chain"}},
		{name: "child mined only on a fork", minedIn: "fork", wantReason: []string{"missing parent"}},
		{name: "the label's read hangs, the verdict is still stored", minedIn: "parent", hangLabelRead: true, wantReason: []string{"missing parent"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			floaterPersistedInvalidWhenCaughtUp(t, tc.minedIn, tc.wantReason, tc.hangLabelRead)
		})
	}
}

func floaterPersistedInvalidWhenCaughtUp(t *testing.T, minedIn string, wantReason []string, hangLabelRead bool) {
	t.Helper()
	initPrometheusMetrics()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	utxoStore, _, _, txStore, subtreeStore, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockValidation.OptimisticMining = false // force the synchronous block.Valid path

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

	// The block's parent B1, and a fork block F1 beside it, both on genesis.
	baseTime := uint32(time.Now().Add(-time.Hour).Unix()) //nolint:gosec
	blockB1 := ancestorVerdictCoinbaseOnlyBlockAt(t, tSettings.ChainCfgParams.GenesisHash, 1, baseTime)
	require.NoError(t, blockchainClient.AddBlock(ctx, blockB1, "test"))
	blockF1 := ancestorVerdictCoinbaseOnlyBlockAt(t, tSettings.ChainCfgParams.GenesisHash, 1, baseTime+1)
	require.NoError(t, blockchainClient.AddBlock(ctx, blockF1, "test"))

	_, b1Meta, err := blockchainClient.GetBlockHeader(ctx, blockB1.Hash())
	require.NoError(t, err)
	require.NoError(t, blockchainClient.SetBlockMinedSet(ctx, blockB1.Hash(), b1Meta.MinedSetGeneration))

	createOpts := []utxostore.CreateOption{utxostore.WithCreateOnly()}
	switch minedIn {
	case "parent", "fork":
		minedBlock := blockB1
		if minedIn == "fork" {
			minedBlock = blockF1
		}

		_, minedMeta, err := blockchainClient.GetBlockHeader(ctx, minedBlock.Hash())
		require.NoError(t, err)
		createOpts = append(createOpts, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: minedMeta.ID, BlockHeight: 1}))
	}

	// Child tx that spends the EXTERNAL parentTx fixture. parentTx is deliberately NOT placed
	// in the block and NOT in the utxo store, so block.Valid's parent lookup will miss it.
	childTx := newTx(7, parentTx.TxIDChainHash())
	_, _, err = utxoStore.SpendAndCreate(context.Background(), childTx, 0, createOpts...)
	require.NoError(t, err)

	// Subtree: coinbase + childTx.
	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*childTx.TxIDChainHash(), 100, 0))

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
	require.NoError(t, subtreeMeta.SetTxInpointsFromTx(childTx))

	nodeBytes, err := subtree.SerializeNodes()
	require.NoError(t, err)
	httpmock.RegisterResponder("GET", `=~^/subtree/[a-z0-9]+\z`, httpmock.NewBytesResponder(200, nodeBytes))

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	subtreeMetaBytes, err := subtreeMeta.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

	subtreeHashes := []*chainhash.Hash{subtree.RootHash()}

	// Merkle root with coinbase swapped into the placeholder position.
	replicatedSubtree := subtree.Duplicate()
	replicatedSubtree.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec
	calculatedMerkleRootHash := replicatedSubtree.RootHash()

	// Use the regtest expected target so the ValidateBlock difficulty gate (GetNextWorkRequired
	// at genesis+1) accepts the block and we reach block.Valid.
	nBits, _ := model.NewNBitFromString("207fffff")
	blockHeader := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  blockB1.Hash(),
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
		uint64(subtree.Length()), //nolint:gosec
		uint64(coinbaseTx.Size()+childTx.Size()), //nolint:gosec
		2, 0,
	)
	require.NoError(t, err)

	var validationStore utxostore.Store = utxoStore

	producer := &capturingInvalidBlockProducer{}

	validateCtx := context.Background()

	storedBeforeLabel := false

	if hangLabelRead {
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })

		validationStore = hangingBlockIDsStore{Store: utxoStore, hash: *childTx.TxIDChainHash(), release: release, onHang: func() {
			_, hangMeta, hangErr := blockchainClient.GetBlockHeader(context.Background(), block.Header.Hash())
			storedBeforeLabel = hangErr == nil && hangMeta.Invalid && len(producer.messages()) == 1
		}}

		var cancelValidate context.CancelFunc
		validateCtx, cancelValidate = context.WithTimeout(context.Background(), 4*time.Second)
		defer cancelValidate()
	}

	blockValidation := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, blockchainClient, subtreeStore, txStore, validationStore, nil, subtreeValidationClient)
	blockValidation.floaterLabelTimeout = time.Minute
	blockValidation.invalidBlockKafkaProducer = producer

	err = blockValidation.ValidateBlock(validateCtx, block, "http://localhost")
	require.Error(t, err)
	require.NoError(t, validateCtx.Err(), "the label must leave the caller time to store the verdict")
	require.True(t, errors.Is(err, errors.ErrBlockInvalid), "caught-up floater must surface BLOCK_INVALID, got: %v", err)
	require.ErrorIs(t, err, errors.ErrBlockIncomplete, "the verdict keeps block.Valid's cause")

	for _, want := range wantReason {
		require.ErrorContains(t, err, want)
	}

	if minedIn != "parent" || hangLabelRead {
		require.NotContains(t, err.Error(), "repeat")
	}

	exists, existsErr := blockchainClient.GetBlockExists(context.Background(), block.Header.Hash())
	require.NoError(t, existsErr)
	require.True(t, exists, "caught-up floater must be persisted as invalid (storeInvalidBlock)")

	_, storedMeta, metaErr := blockchainClient.GetBlockHeader(context.Background(), block.Header.Hash())
	require.NoError(t, metaErr)
	require.True(t, storedMeta.Invalid, "the stored block must be marked invalid")

	if hangLabelRead {
		require.True(t, storedBeforeLabel, "the verdict must be stored and announced before the label's reads start")
	}

	// The announcement carries the label the error alone gives; only the log and the error say repeat.
	msgs := producer.messages()
	require.Len(t, msgs, 1, "exactly one invalid-block message must be published")

	var msg kafkamessage.KafkaInvalidBlockTopicMessage
	require.NoError(t, proto.Unmarshal(msgs[0], &msg))
	require.Equal(t, block.Hash().String(), msg.GetBlockHash())
	require.True(t, strings.HasPrefix(msg.GetReason(), "missing parent: "), "announced reason: %s", msg.GetReason())
}

// failingGetUtxoStore fails every Get, as a store that cannot be read does.
type failingGetUtxoStore struct {
	utxostore.Store
}

func (failingGetUtxoStore) Get(context.Context, *chainhash.Hash, ...fields.FieldName) (*meta.Data, error) {
	return nil, errors.NewStorageError("store unavailable")
}

// failingAncestryClient fails every ancestry check.
type failingAncestryClient struct {
	blockchain.ClientI
}

func (failingAncestryClient) CheckBlockIsAncestorOfBlock(context.Context, []uint32, *chainhash.Hash) (bool, error) {
	return false, errors.NewServiceError("blockchain unavailable")
}

// hangingBlockIDsStore holds a read of hash's block ids until the caller's context ends or release
// closes, then fails it. onHang, when set, runs as the read starts to hang.
type hangingBlockIDsStore struct {
	utxostore.Store
	hash    chainhash.Hash
	release chan struct{}
	onHang  func()
}

func (s hangingBlockIDsStore) Get(ctx context.Context, hash *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	if *hash == s.hash && len(f) > 0 && f[0] == fields.BlockIDs {
		if s.onHang != nil {
			s.onHang()
		}

		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-s.release:
			return nil, errors.NewServiceError("released after the test")
		}
	}

	return s.Store.Get(ctx, hash, f...)
}

// hangingAncestryClient answers no ancestry check until the caller's context ends.
type hangingAncestryClient struct {
	blockchain.ClientI
}

func (hangingAncestryClient) CheckBlockIsAncestorOfBlock(ctx context.Context, _ []uint32, _ *chainhash.Hash) (bool, error) {
	<-ctx.Done()

	return false, ctx.Err()
}

// The label falls back to what the parent's state alone says whenever the store cannot show a
// repeat on the block's own chain, so a failed read never changes the verdict or invents one.
func TestFloaterReasonFallsBackToTheParentsState(t *testing.T) {
	ctx := context.Background()

	utxoStore, _, _, _, _, deferFunc := setup(t)
	defer deferFunc()

	tSettings := test.CreateBaseTestSettings(t)
	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// The main chain genesis, B1, B2, and a fork block F1 on genesis.
	baseTime := uint32(time.Now().Add(-time.Hour).Unix()) //nolint:gosec
	blockB1 := ancestorVerdictCoinbaseOnlyBlockAt(t, tSettings.ChainCfgParams.GenesisHash, 1, baseTime)
	require.NoError(t, blockchainClient.AddBlock(ctx, blockB1, "test"))
	blockF1 := ancestorVerdictCoinbaseOnlyBlockAt(t, tSettings.ChainCfgParams.GenesisHash, 1, baseTime+1)
	require.NoError(t, blockchainClient.AddBlock(ctx, blockF1, "test"))
	blockB2 := ancestorVerdictCoinbaseOnlyBlockAt(t, blockB1.Hash(), 2, baseTime+2)
	require.NoError(t, blockchainClient.AddBlock(ctx, blockB2, "test"))

	idOf := func(block *model.Block) uint32 {
		_, blockMeta, err := blockchainClient.GetBlockHeader(ctx, block.Hash())
		require.NoError(t, err)

		return blockMeta.ID
	}

	storeMined := func(tx *bt.Tx, mined ...utxostore.MinedBlockInfo) {
		_, _, err := utxoStore.SpendAndCreate(ctx, tx, 0, utxostore.WithCreateOnly(), utxostore.WithMinedBlockInfo(mined...))
		require.NoError(t, err)
	}

	// minedTx is mined in B1. seedTx is restored by cmd/seedimport under the seed block B2 with its
	// own height 1. twiceTx is mined in F1, then in B2. snapshotTx is restored by cmd/seeder under
	// the genesis id at height 7.
	minedTx := newTx(8, parentTx.TxIDChainHash())
	storeMined(minedTx, utxostore.MinedBlockInfo{BlockID: idOf(blockB1), BlockHeight: 1})

	seedTx := newTx(9, parentTx.TxIDChainHash())
	storeMined(seedTx, utxostore.MinedBlockInfo{BlockID: idOf(blockB2), BlockHeight: 1})

	twiceTx := newTx(10, parentTx.TxIDChainHash())
	storeMined(twiceTx, utxostore.MinedBlockInfo{BlockID: idOf(blockF1), BlockHeight: 1}, utxostore.MinedBlockInfo{BlockID: idOf(blockB2), BlockHeight: 2})

	snapshotTx := newTx(11, parentTx.TxIDChainHash())
	storeMined(snapshotTx, utxostore.MinedBlockInfo{BlockID: model.GenesisBlockID, BlockHeight: 7})

	blockOn := func(parent *model.Block) *model.Block {
		return &model.Block{Header: &model.BlockHeader{HashPrevBlock: parent.Hash(), HashMerkleRoot: &chainhash.Hash{}}}
	}

	missingErr := func(tx *bt.Tx, unmined bool) error {
		return model.NewMissingParentIncompleteError(*tx.TxIDChainHash(), *parentTx.TxIDChainHash(), unmined)
	}

	repeat := func(tx *bt.Tx, height int) string {
		return fmt.Sprintf("repeat: transaction %s is already mined in the block at height %d on this block's chain", tx.TxIDChainHash().String(), height)
	}

	for _, tc := range []struct {
		name      string
		utxoStore utxostore.Store
		client    blockchain.ClientI
		block     *model.Block
		err       error
		want      string
		// callerTime, when set, is the caller's deadline; otherwise the caller has none, as on the
		// optimistic path.
		callerTime time.Duration
	}{
		{name: "the store shows the repeat", utxoStore: utxoStore, client: blockchainClient, block: blockOn(blockB1), err: missingErr(minedTx, false), want: repeat(minedTx, 1)},
		{name: "the store shows the repeat and the parent is unmined", utxoStore: utxoStore, client: blockchainClient, block: blockOn(blockB1), err: missingErr(minedTx, true), want: repeat(minedTx, 1)},
		{name: "a record imported under the seed block's id", utxoStore: utxoStore, client: blockchainClient, block: blockOn(blockB2), err: missingErr(seedTx, false), want: repeat(seedTx, 1)},
		{name: "a record mined on a fork and then on the block's chain", utxoStore: utxoStore, client: blockchainClient, block: blockOn(blockB2), err: missingErr(twiceTx, false), want: repeat(twiceTx, 2)},
		{name: "the transaction is mined only on a fork", utxoStore: utxoStore, client: blockchainClient, block: blockOn(blockF1), err: missingErr(minedTx, false), want: "missing parent: "},
		{name: "the record lists the labelled block itself", utxoStore: utxoStore, client: blockchainClient, block: blockB1, err: missingErr(minedTx, false), want: "missing parent: "},
		{name: "a record restored under the genesis id", utxoStore: utxoStore, client: blockchainClient, block: blockOn(blockB1), err: missingErr(snapshotTx, false), want: "missing parent: "},
		{name: "the block has no header", utxoStore: utxoStore, client: blockchainClient, block: &model.Block{}, err: missingErr(minedTx, false), want: "missing parent: "},
		{name: "the error names no transaction", utxoStore: utxoStore, client: blockchainClient, block: blockOn(blockB1), err: errors.NewBlockIncompleteError("parent missing"), want: "floater: "},
		{name: "the transaction cannot be read, parent gone", utxoStore: failingGetUtxoStore{utxoStore}, client: blockchainClient, block: blockOn(blockB1), err: missingErr(minedTx, false), want: "missing parent: "},
		{name: "the transaction cannot be read, parent unmined", utxoStore: failingGetUtxoStore{utxoStore}, client: blockchainClient, block: blockOn(blockB1), err: missingErr(minedTx, true), want: "floater: "},
		{name: "the chain cannot be checked", utxoStore: utxoStore, client: failingAncestryClient{blockchainClient}, block: blockOn(blockB1), err: missingErr(minedTx, false), want: "missing parent: "},
		{name: "the chain check hangs past the label's deadline", utxoStore: utxoStore, client: hangingAncestryClient{blockchainClient}, block: blockOn(blockB1), err: missingErr(minedTx, false), want: "missing parent: "},
		{name: "the chain check hangs and the caller has less time than the label", utxoStore: utxoStore, client: hangingAncestryClient{blockchainClient}, block: blockOn(blockB1), err: missingErr(minedTx, false), want: "missing parent: ", callerTime: 400 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			labelTimeout := 100 * time.Millisecond
			callerCtx := ctx

			if tc.callerTime > 0 {
				// The label's own deadline is longer than the caller's, so only the halving bounds it.
				labelTimeout = 5 * time.Second

				var cancel context.CancelFunc
				callerCtx, cancel = context.WithTimeout(ctx, tc.callerTime)
				defer cancel()
			}

			u := &BlockValidation{logger: ulogger.TestLogger{}, utxoStore: tc.utxoStore, blockchainClient: tc.client, floaterLabelTimeout: labelTimeout}

			start := time.Now()
			got := u.floaterReason(callerCtx, tc.block, tc.err)
			require.Less(t, time.Since(start), time.Second, "the label's reads must stop near their deadline")
			require.NoError(t, callerCtx.Err(), "the caller must keep time to act on the verdict")
			require.True(t, strings.HasPrefix(got, tc.want), "got %q", got)
		})
	}
}

func TestQuickValidateOutpointOnly_GateBounds(t *testing.T) {
	// A store that reports fast-path support; the gate now asks the store, not settings.
	u := &BlockValidation{
		settings:  test.CreateBaseTestSettings(t),
		utxoStore: &utxostore.MockUtxostore{SupportsOutpointOnlySpendResult: true},
	}
	// Two hardcoded checkpoints; highest is height 200.
	u.settings.ChainCfgParams = &chaincfg.Params{Checkpoints: []chaincfg.Checkpoint{{Height: 100}, {Height: 200}}}

	u.settings.BlockValidation.OutpointOnlyBelowCheckpoint = false
	require.False(t, u.quickValidateOutpointOnly(&model.Block{Height: 150}), "off by default")

	u.settings.BlockValidation.OutpointOnlyBelowCheckpoint = true
	require.True(t, u.quickValidateOutpointOnly(&model.Block{Height: 150}), "on, below highest checkpoint")
	require.True(t, u.quickValidateOutpointOnly(&model.Block{Height: 200}), "on, at highest checkpoint")
	require.False(t, u.quickValidateOutpointOnly(&model.Block{Height: 201}), "on, above highest checkpoint")

	// Store-capability dimension: a store that does not support the fast path keeps it off
	// even below the checkpoint with the flag on.
	u.utxoStore = &utxostore.MockUtxostore{SupportsOutpointOnlySpendResult: false}
	require.False(t, u.quickValidateOutpointOnly(&model.Block{Height: 150}), "unsupported store keeps it off")
}

// BenchmarkSetTxMinedStatusOneSubtree times setMined over a stored block of 511 transactions in one subtree,
// each spending its own stored parent: the worker's run for one block, record writes and the block's
// mined_set write included.
func BenchmarkSetTxMinedStatusOneSubtree(b *testing.B) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(b)

	utxoURL, err := url.Parse("sqlitememory:///bench_set_tx_mined")
	require.NoError(b, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoURL)
	require.NoError(b, err)
	b.Cleanup(func() { _ = utxoStore.Close(ctx) })

	chainStore, err := blockchain_store.NewStore(logger, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(b, err)
	b.Cleanup(func() { _ = chainStore.Close(ctx) })

	chain, err := blockchain.NewLocalClient(logger, tSettings, chainStore, nil, nil)
	require.NoError(b, err)

	subtreeStore := blobmemory.New()

	payTo, err := bscript.NewP2PKHFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa")
	require.NoError(b, err)

	const txCount = 511

	st, err := subtreepkg.NewIncompleteTreeByLeafCount(txCount + 1)
	require.NoError(b, err)
	require.NoError(b, st.AddCoinbaseNode())

	for i := 0; i < txCount; i++ {
		parent := bt.NewTx()
		in := &bt.Input{PreviousTxOutIndex: 0, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{0x00}), PreviousTxSatoshis: 20_000, PreviousTxScript: payTo}
		require.NoError(b, in.PreviousTxIDAdd(&chainhash.Hash{byte(i), byte(i >> 8), 0xbe}))
		parent.Inputs = append(parent.Inputs, in)
		parent.Outputs = append(parent.Outputs, &bt.Output{Satoshis: 10_000, LockingScript: payTo})

		_, err = utxoStore.Create(ctx, parent, 1)
		require.NoError(b, err)

		child := bt.NewTx()
		childIn := &bt.Input{PreviousTxOutIndex: 0, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{0x00}), PreviousTxSatoshis: 10_000, PreviousTxScript: payTo}
		require.NoError(b, childIn.PreviousTxIDAdd(parent.TxIDChainHash()))
		child.Inputs = append(child.Inputs, childIn)
		child.Outputs = append(child.Outputs, &bt.Output{Satoshis: 9_000, LockingScript: payTo})

		_, err = utxoStore.Create(ctx, child, 1)
		require.NoError(b, err)
		require.NoError(b, st.AddNode(*child.TxIDChainHash(), 1_000, uint64(child.Size())))
	}

	stBytes, err := st.Serialize()
	require.NoError(b, err)
	require.NoError(b, subtreeStore.Set(ctx, st.RootHash()[:], fileformat.FileTypeSubtree, stBytes))

	coinbase := bt.NewTx()
	require.NoError(b, coinbase.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))
	coinbase.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x01, 0x00, 0x00, 0xbe})
	require.NoError(b, coinbase.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 50*100_000_000))

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(b, err)

	header := &model.BlockHeader{Version: 4, HashPrevBlock: tSettings.ChainCfgParams.GenesisHash, HashMerkleRoot: st.RootHash(), Timestamp: uint32(time.Now().Unix()), Bits: *nBits} //nolint:gosec
	for ok, _, _ := header.HasMetTargetDifficulty(); !ok; ok, _, _ = header.HasMetTargetDifficulty() {
		header.Nonce++
	}

	block := &model.Block{Header: header, CoinbaseTx: coinbase, Height: 1, Subtrees: []*chainhash.Hash{st.RootHash()}, TransactionCount: txCount + 1}
	require.NoError(b, chain.AddBlock(ctx, block, "bench"))

	bv := &BlockValidation{
		logger:                        logger,
		settings:                      tSettings,
		blockchainClient:              chain,
		utxoStore:                     utxoStore,
		subtreeStore:                  subtreeStore,
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](2 * time.Minute),
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
	}

	b.ReportAllocs()

	for b.Loop() {
		if err := bv.setTxMinedStatus(ctx, block.Hash()); err != nil {
			b.Fatal(err)
		}
	}
}

// The commit-sequence crash test (spec_test_plan.md, backlog 20): a workload over three blocks, one
// fault at one call, a restart over the same stores when the fault was a crash, then the
// section 8 invariants once the sweeps have run.
const (
	crashTxsPerBlock   = 3 // with the coinbase, four leaves; two SetMinedMulti batches of two
	crashInterval      = 100 * time.Millisecond
	crashSettleLimit   = 15 * time.Second
	crashStepAttempts  = 5
	crashCasesEnv      = "BV_CRASH_CASES" // "all", or a number of shuffled cases
	crashSeedEnv       = "BV_CRASH_SEED"
	crashFundingAmount = uint64(100000000)
)

// crashFixture holds the stores that outlive every Block Validation instance of one case,
// and the three chained blocks the workload commits.
type crashFixture struct {
	stack  *testhelpers.Stack
	blocks []*model.Block
	txs    [][]*bt.Tx // each block's transactions, without the coinbase
}

func newCrashFixture(t *testing.T, opts ...testhelpers.StackOption) *crashFixture {
	t.Helper()

	initPrometheusMetrics()

	stack := testhelpers.NewStack(t, append([]testhelpers.StackOption{testhelpers.WithSettings(func(s *settings.Settings) {
		s.BlockValidation.PeriodicProcessingInterval = crashInterval
		s.BlockValidation.OptimisticMining = false
		s.UtxoStore.MaxMinedBatchSize = 2
	})}, opts...)...)

	ctx := stack.Ctx
	f := &crashFixture{stack: stack}

	privateKey, err := bec.NewPrivateKey()
	require.NoError(t, err)
	address, err := bscript.NewAddressFromPublicKey(privateKey.PubKey(), true)
	require.NoError(t, err)

	const blockCount = 3

	funding := bt.NewTx()
	require.NoError(t, funding.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))
	funding.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'C', 'r', 'a', 's', 'h'})

	for range blockCount * crashTxsPerBlock {
		require.NoError(t, funding.AddP2PKHOutputFromAddress(address.AddressString, crashFundingAmount))
	}

	_, _, err = stack.InnerUTXOStore.SpendAndCreate(ctx, funding, 0,
		utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 0, BlockHeight: 0}), utxostore.WithCreateOnly())
	require.NoError(t, err)

	// The store writes genesis unmined, and ValidateBlock waits for the parent to be mined.
	require.NoError(t, stack.InnerBlockchain.SetBlockMinedSet(ctx, stack.Settings.ChainCfgParams.GenesisHash, 0))

	prev := stack.Settings.ChainCfgParams.GenesisHash
	timestamp := uint32(time.Now().Unix()) //nolint:gosec

	for b := range blockCount {
		height := uint32(b + 1) //nolint:gosec

		subtree, err := subtreepkg.NewTreeByLeafCount(crashTxsPerBlock + 1)
		require.NoError(t, err)
		require.NoError(t, subtree.AddCoinbaseNode())

		txs := make([]*bt.Tx, 0, crashTxsPerBlock)

		for i := range crashTxsPerBlock {
			vout := uint32(b*crashTxsPerBlock + i) //nolint:gosec

			tx := bt.NewTx()
			require.NoError(t, tx.FromUTXOs(&bt.UTXO{
				TxIDHash:      funding.TxIDChainHash(),
				Vout:          vout,
				LockingScript: funding.Outputs[vout].LockingScript,
				Satoshis:      crashFundingAmount,
			}))
			require.NoError(t, tx.AddP2PKHOutputFromAddress(address.AddressString, crashFundingAmount-1000))
			require.NoError(t, tx.FillAllInputs(ctx, &unlocker.Getter{PrivateKey: privateKey}))

			// Subtree validation has created the transaction, unmined, before the block arrives.
			_, _, err = stack.InnerUTXOStore.SpendAndCreate(ctx, tx, 0, utxostore.WithCreateOnly())
			require.NoError(t, err)
			require.NoError(t, subtree.AddNode(*tx.TxIDChainHash(), uint64(tx.Size()), 1000)) //nolint:gosec

			txs = append(txs, tx)
		}

		subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)
		for _, tx := range txs {
			require.NoError(t, subtreeMeta.SetTxInpointsFromTx(tx))
		}

		subtreeBytes, err := subtree.Serialize()
		require.NoError(t, err)
		require.NoError(t, stack.InnerSubtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

		subtreeMetaBytes, err := subtreeMeta.Serialize()
		require.NoError(t, err)
		require.NoError(t, stack.InnerSubtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, subtreeMetaBytes))

		coinbaseTx := coinbaseAtHeight(t, height)

		replicated := subtree.Duplicate()
		replicated.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec

		header := minedBIP34Header(t, minedTagBlockVersion, prev, replicated.RootHash())
		header.Timestamp = timestamp + uint32(b) //nolint:gosec

		for ok, _, _ := header.HasMetTargetDifficulty(); !ok; ok, _, _ = header.HasMetTargetDifficulty() {
			header.Nonce++
		}

		size := uint64(coinbaseTx.Size()) //nolint:gosec
		for _, tx := range txs {
			size += uint64(tx.Size()) //nolint:gosec
		}

		block, err := model.NewBlock(header, coinbaseTx, []*chainhash.Hash{subtree.RootHash()}, uint64(subtree.Length()), size, height, 0) //nolint:gosec
		require.NoError(t, err)

		f.blocks = append(f.blocks, block)
		f.txs = append(f.txs, txs)
		prev = block.Hash()
	}

	return f
}

// crashInstance is one run of Block Validation: a process that a crash ends. Its client and
// stores are fault decorators on plan over the fixture's stores, so after a crash nothing it
// still runs reaches them.
type crashInstance struct {
	ctx    context.Context
	cancel context.CancelFunc
	plan   *fault.Plan
	bv     *BlockValidation
}

func (f *crashFixture) start(t *testing.T, plan *fault.Plan) *crashInstance {
	t.Helper()

	ctx, cancel := context.WithCancel(f.stack.Ctx)

	// A process has its own blockchain client; the blockchain service and its store outlive it.
	local, err := blockchain.NewLocalClient(ulogger.TestLogger{}, f.stack.Settings, f.stack.InnerBlockchainStore, nil, nil)
	require.NoError(t, err)

	chain := testhelpers.NotifyingClient{ClientI: fault.NewBlockchainClient(local, plan)}

	subtreeValidation := &subtreevalidation.MockSubtreeValidation{}
	subtreeValidation.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	bv := NewBlockValidation(ctx, ulogger.TestLogger{}, f.stack.Settings, chain,
		fault.NewBlobStore(f.stack.InnerSubtreeStore, plan), fault.NewBlobStore(f.stack.InnerTxStore, plan),
		fault.NewUTXOStore(f.stack.InnerUTXOStore, plan), nil, subtreeValidation)

	inst := &crashInstance{ctx: ctx, cancel: cancel, plan: plan, bv: bv}

	go func() {
		select {
		case <-plan.CrashDone():
			cancel()
		case <-ctx.Done():
		}
	}()

	return inst
}

func (inst *crashInstance) crashed() bool {
	select {
	case <-inst.plan.Crashed():
		return true
	default:
		return false
	}
}

func (inst *crashInstance) stop() {
	inst.cancel()

	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	inst.bv.Wait(waitCtx)
	inst.bv.StopCaches()
}

// blockState is one block's flags and the IDs its transactions carry, read from the stores.
type blockState struct {
	meta   *model.BlockHeaderMeta
	tagged []bool // per transaction: it carries the block's ID at the block's height
	files  bool   // the subtree file exists
	ids    [][]uint32
}

// state reads block b's state; meta is nil while the block is not stored.
func (f *crashFixture) state(ctx context.Context, b int) (blockState, error) {
	_, meta, err := f.stack.InnerBlockchain.GetBlockHeader(ctx, f.blocks[b].Hash())
	if err != nil && !errors.Is(err, errors.ErrBlockNotFound) {
		return blockState{}, err
	}

	st := blockState{meta: meta}

	for _, tx := range f.txs[b] {
		data, err := f.stack.InnerUTXOStore.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.BlockHeights)
		if err != nil {
			return blockState{}, err
		}

		tagged := false

		if meta != nil {
			if i := slices.Index(data.BlockIDs, meta.ID); i >= 0 && i < len(data.BlockHeights) {
				tagged = data.BlockHeights[i] == meta.Height
			}
		}

		st.tagged = append(st.tagged, tagged)
		st.ids = append(st.ids, data.BlockIDs)
	}

	st.files, err = f.stack.InnerSubtreeStore.Exists(ctx, f.blocks[b].Subtrees[0][:], fileformat.FileTypeSubtree)

	return st, err
}

// violations lists the spec_test_plan.md section 8 invariants the stores break now; empty means
// they all hold. The transaction checks cover each block's transactions but not its coinbase.
func (f *crashFixture) violations(ctx context.Context) []string {
	var out []string

	states := make([]blockState, len(f.blocks))

	for b := range f.blocks {
		st, err := f.state(ctx, b)
		if err != nil {
			return []string{fmt.Sprintf("block %d: %v", b+1, err)}
		}

		states[b] = st
	}

	for b, st := range states {
		name := fmt.Sprintf("block %d", b+1)
		m := st.meta

		if m == nil {
			for i, ids := range st.ids {
				if len(ids) > 0 {
					out = append(out, fmt.Sprintf("N0 %s: not stored but transaction %d is tagged in blocks %v", name, i, ids))
				}
			}

			continue
		}

		if m.SubtreesSet && !m.Invalid && !st.files {
			out = append(out, "I-1 "+name+": subtrees_set but its subtree file is missing")
		}

		for i, tagged := range st.tagged {
			switch {
			case m.MinedSet && !m.Invalid && !tagged:
				out = append(out, fmt.Sprintf("I-2 %s: mined_set but transaction %d is untagged", name, i))
			case m.MinedSet && m.Invalid && tagged:
				out = append(out, fmt.Sprintf("I-3 %s: invalid with mined_set but transaction %d is tagged", name, i))
			case !m.SubtreesSet && tagged:
				out = append(out, fmt.Sprintf("I-4 %s: not subtrees_set but transaction %d is tagged", name, i))
			}

			if len(st.ids[i]) > 1 {
				out = append(out, fmt.Sprintf("I-8 %s: transaction %d is tagged in blocks %v", name, i, st.ids[i]))
			}
		}

		if m.MinedSet && !m.SubtreesSet {
			out = append(out, "I-5 "+name+": mined_set without subtrees_set")
		}

		if b > 0 && m.MinedSet && !states[b-1].meta.MinedSet {
			out = append(out, "I-7 "+name+": mined_set before its parent")
		}

		if b > 0 && states[b-1].meta.Invalid && !m.Invalid {
			out = append(out, "I-10 "+name+": valid child of an invalid block")
		}
	}

	if blocks, err := f.stack.InnerBlockchain.GetBlocksMinedNotSet(ctx); err != nil || len(blocks) > 0 {
		out = append(out, fmt.Sprintf("I-6: %d blocks await mined-tagging (err %v)", len(blocks), err))
	}

	if blocks, err := f.stack.InnerBlockchain.GetBlocksSubtreesNotSet(ctx); err != nil || len(blocks) > 0 {
		out = append(out, fmt.Sprintf("I-6: %d blocks await subtrees_set (err %v)", len(blocks), err))
	}

	return out
}

// crashStep is one step of the workload: a peer announcing a block or an operator call. A
// step whose call fails is retried, as a peer re-announces and an operator retries; a step is
// done when its effect has settled.
type crashStep struct {
	name    string
	run     func(ctx context.Context, f *crashFixture, inst *crashInstance) error
	settled func(sts []blockState) bool
}

func crashValidate(b int) crashStep {
	return crashStep{
		name: fmt.Sprintf("validate block %d", b+1),
		run: func(ctx context.Context, f *crashFixture, inst *crashInstance) error {
			block, err := model.NewBlockFromBytes(mustBytes(f.blocks[b]))
			if err != nil {
				return err
			}

			return inst.bv.ValidateBlock(ctx, block, "test")
		},
		settled: func(sts []blockState) bool { return sts[b].meta != nil && sts[b].meta.MinedSet },
	}
}

func crashInvalidate(b int) crashStep {
	return crashStep{
		name: fmt.Sprintf("invalidate block %d", b+1),
		run: func(ctx context.Context, f *crashFixture, inst *crashInstance) error {
			_, err := inst.bv.blockchainClient.InvalidateBlock(ctx, f.blocks[b].Hash())
			return err
		},
		settled: func(sts []blockState) bool {
			for _, st := range sts[b:] {
				if st.meta == nil || !st.meta.Invalid || !st.meta.MinedSet {
					return false
				}
			}

			return true
		},
	}
}

func crashRevalidate(b int) crashStep {
	return crashStep{
		name: fmt.Sprintf("revalidate block %d", b+1),
		run: func(ctx context.Context, f *crashFixture, inst *crashInstance) error {
			return inst.bv.blockchainClient.RevalidateBlock(ctx, f.blocks[b].Hash())
		},
		settled: func(sts []blockState) bool { return sts[b].meta != nil && !sts[b].meta.Invalid && sts[b].meta.MinedSet },
	}
}

func mustBytes(block *model.Block) []byte {
	b, err := block.Bytes()
	if err != nil {
		panic(err)
	}

	return b
}

// crashWorkload commits three blocks, invalidates and revalidates the tip, then invalidates the
// middle block, so the end state holds a valid block and two invalid ones whose tags were reverted.
var crashWorkload = []crashStep{
	crashValidate(0), crashValidate(1), crashValidate(2),
	crashInvalidate(2), crashRevalidate(2), crashInvalidate(1),
}

// do runs one step on inst until it settles. It returns early, with no error, if inst crashed.
func (f *crashFixture) do(inst *crashInstance, step crashStep) error {
	var err error

	for attempt := 0; attempt < crashStepAttempts; attempt++ {
		if err = step.run(inst.ctx, f, inst); err == nil || inst.crashed() {
			break
		}

		time.Sleep(crashInterval)
	}

	if inst.crashed() {
		return nil
	}

	if err != nil {
		return errors.NewProcessingError("%s failed %d times", step.name, crashStepAttempts, err)
	}

	deadline := time.Now().Add(crashSettleLimit)

	for time.Now().Before(deadline) {
		if inst.crashed() {
			return nil
		}

		sts := make([]blockState, len(f.blocks))
		ok := true

		for b := range f.blocks {
			if sts[b], err = f.state(inst.ctx, b); err != nil {
				ok = false
				break
			}
		}

		if ok && step.settled(sts) {
			return nil
		}

		time.Sleep(10 * time.Millisecond)
	}

	return errors.NewProcessingError("%s did not settle within %s", step.name, crashSettleLimit)
}

// run runs the workload, restarting Block Validation over the same stores after a crash and
// repeating the step the crash interrupted. It returns the number of restarts.
func (f *crashFixture) run(t *testing.T, plan *fault.Plan) int {
	t.Helper()

	inst := f.start(t, plan)
	restarts := 0

	for i := 0; i < len(crashWorkload); {
		err := f.do(inst, crashWorkload[i])

		if inst.crashed() {
			// An apply-then-crash write may still be running on a background goroutine; stopping
			// cancels its context, so let it land first.
			select {
			case <-inst.plan.CrashDone():
			case <-time.After(crashSettleLimit):
				t.Fatal("the crashing call never finished")
			}

			inst.stop()

			inst = f.start(t, fault.NewPlan())
			restarts++

			continue
		}

		require.NoError(t, err)

		i++
	}

	// Two processing intervals after the last step, every invariant holds and the end state is
	// the workload's: block 1 valid and tagged, blocks 2 and 3 invalid with their tags reverted.
	var last []string

	require.Eventually(t, func() bool {
		last = f.violations(inst.ctx)

		sts := make([]blockState, len(f.blocks))
		for b := range f.blocks {
			sts[b], _ = f.state(inst.ctx, b)
		}

		if sts[0].meta == nil || sts[1].meta == nil || sts[2].meta == nil ||
			sts[0].meta.Invalid || !sts[1].meta.Invalid || !sts[2].meta.Invalid {
			last = append(last, "the end state is not block 1 valid, blocks 2 and 3 invalid")
		}

		return len(last) == 0
	}, crashSettleLimit, crashInterval, "invariants broken after the workload: %v", &last)

	time.Sleep(2 * crashInterval)
	require.Empty(t, f.violations(inst.ctx), "invariants broken two intervals after converging")

	inst.stop()

	return restarts
}

// crashCase is one fault: a mode applied to the nth call of a method.
type crashCase struct {
	method string
	store  string
	nth    int
	mode   string
}

func (c crashCase) name() string { return fmt.Sprintf("%s_%d_%s", c.method, c.nth, c.mode) }

func (c crashCase) inject(plan *fault.Plan) {
	rule := plan.On(c.method).In(c.store).Nth(c.nth)
	injected := errors.NewServiceError("injected %s failure", c.method)

	switch c.mode {
	case "crash":
		rule.Crash()
	case "apply_then_crash":
		rule.ApplyThenCrash()
	case "fail":
		rule.Fail(injected)
	case "apply_then_fail":
		rule.ApplyThenFail(injected)
	}
}

// crashTargets are the commit sequence's writes, with the interface the fault is placed on.
var crashTargets = []struct{ method, store string }{
	{"AddBlock", fault.StoreBlockchain},
	{"SetBlockSubtreesSet", fault.StoreBlockchain},
	{"SendNotification", fault.StoreBlockchain},
	{"SetMinedMulti", fault.StoreUTXO},
	{"SetBlockMinedSet", fault.StoreBlockchain},
	{"InvalidateBlock", fault.StoreBlockchain},
	{"RevalidateBlock", fault.StoreBlockchain},
}

// TestCommitSequenceConvergesAfterACrashOrFailure crashes or fails Block Validation at one write
// of the commit sequence, restarts it over the same stores after a crash, and checks that the
// sweeps bring the stores back to spec_test_plan.md section 8 (backlog 20; BV-COMMIT-*, BV-NFR-004).
func TestCommitSequenceConvergesAfterACrashOrFailure(t *testing.T) {
	t.Parallel()

	// A fault-free run counts each write, so every case targets a call the workload makes.
	dry := fault.NewPlan()
	require.Zero(t, newCrashFixture(t).run(t, dry), "the fault-free run restarted")

	var cases []crashCase

	for _, target := range crashTargets {
		n := 0

		for _, call := range dry.CallsTo(target.method) {
			if call.Store == target.store {
				n++
			}
		}

		require.Positive(t, n, "the workload never calls %s", target.method)

		for nth := 1; nth <= n; nth++ {
			for _, mode := range []string{"crash", "apply_then_crash", "fail", "apply_then_fail"} {
				cases = append(cases, crashCase{target.method, target.store, nth, mode})
			}
		}
	}

	// By default one case per write, from a fixed seed, so a PR run is repeatable; the
	// nightly run sets BV_CRASH_CASES=all.
	seed := int64(1)
	if s := os.Getenv(crashSeedEnv); s != "" {
		parsed, err := strconv.ParseInt(s, 10, 64)
		require.NoError(t, err)

		seed = parsed
	}

	rand.New(rand.NewSource(seed)).Shuffle(len(cases), func(i, j int) { cases[i], cases[j] = cases[j], cases[i] }) //nolint:gosec

	selected := make([]bool, len(cases))

	switch s := os.Getenv(crashCasesEnv); s {
	case "all":
		for i := range selected {
			selected[i] = true
		}
	case "":
		seen := map[string]bool{}

		for i, c := range cases {
			if !seen[c.method] {
				seen[c.method] = true
				selected[i] = true
			}
		}
	default:
		parsed, err := strconv.Atoi(s)
		require.NoError(t, err)

		for i := range min(parsed, len(cases)) {
			selected[i] = true
		}
	}

	running := 0

	for _, sel := range selected {
		if sel {
			running++
		}
	}

	t.Logf("running %d of %d cases, %s=%d", running, len(cases), crashSeedEnv, seed)

	// Every case gets a subtest, so -run on a case's name finds it; an unselected one skips
	// and names the setting that runs it.
	for i, c := range cases {
		t.Run(c.name(), func(t *testing.T) {
			if !selected[i] {
				t.Skipf("not selected; set %s=all to run every case", crashCasesEnv)
			}

			plan := fault.NewPlan()
			c.inject(plan)

			restarts := newCrashFixture(t).run(t, plan)

			injected := 0
			for _, call := range plan.Calls() {
				if call.Injected {
					injected++
				}
			}

			require.Equal(t, 1, injected, "the fault never fired")
			require.Equal(t, strings.Contains(c.mode, "crash"), restarts == 1, "restarts: %d", restarts)
		})
	}
}

// resubscribeClient fails or closes the first blockchain subscription, hands out live for every
// later one, and records when each Subscribe call is made.
type resubscribeClient struct {
	blockchain.ClientI
	closeFirst bool
	live       chan *blockchain_api.Notification

	mu    sync.Mutex
	calls []time.Time
}

func (c *resubscribeClient) Subscribe(ctx context.Context, source string) (chan *blockchain_api.Notification, error) {
	c.mu.Lock()
	c.calls = append(c.calls, time.Now())
	first := len(c.calls) == 1
	c.mu.Unlock()

	if first && c.closeFirst {
		ch := make(chan *blockchain_api.Notification)
		close(ch)

		return ch, nil
	}

	if first {
		return nil, errors.NewServiceError("blockchain unavailable")
	}

	return c.live, nil
}

func (c *resubscribeClient) subscribed() []time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return append([]time.Time(nil), c.calls...)
}

// BV-STARTUP-008: the tagging worker's blockchain subscription is kept alive. It resubscribes
// 5 s after a failed subscribe and 1 s after the subscription channel closes.
func TestSetMinedSubscriptionResubscribes(t *testing.T) {
	tests := []struct {
		name       string
		closeFirst bool
		delay      time.Duration
	}{
		{name: "after a failed subscribe", delay: 5 * time.Second},
		{name: "after the channel closes", closeFirst: true, delay: time.Second},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stack := testhelpers.NewStack(t)
			client := &resubscribeClient{ClientI: stack.Blockchain, closeFirst: tt.closeFirst, live: make(chan *blockchain_api.Notification)}

			ctx, cancel := context.WithCancel(stack.Ctx)
			bv := NewBlockValidation(ctx, stack.Logger, stack.Settings, client, stack.SubtreeStore, stack.TxStore, stack.UTXOStore, nil, &subtreevalidation.MockSubtreeValidation{})

			t.Cleanup(func() {
				cancel()

				waitCtx, waitCancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer waitCancel()

				bv.Wait(waitCtx)
				bv.StopCaches()
			})

			require.Eventually(t, func() bool { return len(client.subscribed()) >= 2 }, tt.delay+3*time.Second, 20*time.Millisecond, "never resubscribed")

			calls := client.subscribed()
			gap := calls[1].Sub(calls[0])
			require.GreaterOrEqual(t, gap, tt.delay-100*time.Millisecond, "resubscribed too early")

			// An unbuffered send completes only while the worker reads the subscription, and the
			// worker skips a nil notification. The window outlasts the 1 s reconnect delay.
			requireReading := func() {
				select {
				case client.live <- nil:
				case <-time.After(2 * time.Second):
					t.Fatal("the worker is not reading the second subscription")
				}
			}

			requireReading()
			require.Never(t, func() bool { return len(client.subscribed()) > 2 }, 1500*time.Millisecond, 20*time.Millisecond, "the second subscription did not hold")
			requireReading()
		})
	}
}

// An outage case fails one call of one hard dependency while block 1 of the crash fixture
// validates, on the full or the optimistic path (BV-STARTUP-009).
type outageCase struct {
	optimistic bool
	store      string // a fault.Store* constant, or outageSubtreeValidation
	method     string
	nth        int
}

const outageSubtreeValidation = "subtreevalidation.Interface"

func (c outageCase) name() string {
	path := "full"
	if c.optimistic {
		path = "optimistic"
	}

	return fmt.Sprintf("%s/%s.%s_%d", path, c.store, c.method, c.nth)
}

// outageRun validates block 1 once with plan on every store and the client, and returns the
// first attempt's error. Without a fault it is the dry run that lists the calls.
type outageRun struct {
	fixture *crashFixture
	inst    *crashInstance
	strikes *corruptStrikeP2PClient
	block   *model.Block
}

func newOutageRun(t *testing.T, optimistic bool, plan *fault.Plan, subtreeValidationErr error, dry bool) *outageRun {
	t.Helper()

	f := newCrashFixture(t, testhelpers.WithInvalidBlocksTopic())
	f.stack.Settings.BlockValidation.OptimisticMining = optimistic
	f.stack.Settings.BlockValidation.OptimisticMiningPeerBlocks = optimistic
	if dry {
		// Discover validation calls before a periodic sweep can use the same methods.
		f.stack.Settings.BlockValidation.PeriodicProcessingInterval = time.Hour
	}

	ctx, cancel := context.WithCancel(f.stack.Ctx)
	t.Cleanup(cancel)

	local, err := blockchain.NewLocalClient(ulogger.TestLogger{}, f.stack.Settings, f.stack.InnerBlockchainStore, nil, nil)
	require.NoError(t, err)

	chain := testhelpers.NotifyingClient{ClientI: fault.NewBlockchainClient(local, plan)}

	// The service fails its first call only; a retry reaches it.
	subtreeValidation := &subtreevalidation.MockSubtreeValidation{}
	if subtreeValidationErr != nil {
		subtreeValidation.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(subtreeValidationErr).Once()
	}

	subtreeValidation.On("CheckBlockSubtrees", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil)

	strikes := &corruptStrikeP2PClient{}

	bv := NewBlockValidation(ctx, ulogger.TestLogger{}, f.stack.Settings, chain,
		fault.NewBlobStore(f.stack.InnerSubtreeStore, plan), fault.NewBlobStore(f.stack.InnerTxStore, plan),
		fault.NewUTXOStore(f.stack.InnerUTXOStore, plan), nil, subtreeValidation, strikes)

	inst := &crashInstance{ctx: ctx, cancel: cancel, plan: plan, bv: bv}
	t.Cleanup(inst.stop)
	require.Eventually(t, func() bool {
		return plan.Count("GetBlocksSubtreesNotSet") > 0 && plan.Count("GetBlocksMinedNotSet") > 0
	}, 5*time.Second, time.Millisecond, "the startup sweeps did not run")

	block, err := model.NewBlockFromBytes(mustBytes(f.blocks[0]))
	require.NoError(t, err)

	return &outageRun{fixture: f, inst: inst, strikes: strikes, block: block}
}

func (r *outageRun) validate() error {
	return r.inst.bv.ValidateBlockWithOptions(r.inst.ctx, r.block, "http://peer", &ValidateBlockOptions{PeerID: "peer-1"})
}

// settle waits for the block to be stored valid and tagged, and fails as soon as it is seen
// stored invalid.
func (r *outageRun) settle(t *testing.T) {
	t.Helper()

	deadline := time.Now().Add(crashSettleLimit)

	for {
		st, err := r.fixture.state(r.inst.ctx, 0)
		require.NoError(t, err)

		if st.meta != nil {
			require.False(t, st.meta.Invalid, "the block was stored invalid")

			if st.meta.MinedSet {
				return
			}
		}

		require.True(t, time.Now().Before(deadline), "the block was not stored valid and tagged within %s", crashSettleLimit)
		time.Sleep(10 * time.Millisecond)
	}
}

// BV-STARTUP-009, BV-VERDICT-008: a failed call to any hard dependency while a block validates
// is LOCAL. The block is never stored invalid, no peer is struck, nothing is published as
// invalid, and validating it again succeeds.
func TestDependencyOutageNeverMarksABlockInvalid(t *testing.T) {
	t.Parallel()

	var cases []outageCase

	for _, optimistic := range []bool{false, true} {
		dry := fault.NewPlan()
		run := newOutageRun(t, optimistic, dry, nil, true)
		require.NoError(t, run.validate())
		run.settle(t)

		seen := map[outageCase]int{}

		for _, call := range dry.Calls() {
			if !fault.ReturnsError(call.Store, call.Method) ||
				call.Method == "Subscribe" || call.Method == "GetBlocksSubtreesNotSet" || call.Method == "GetBlocksMinedNotSet" {
				continue
			}

			key := outageCase{optimistic: optimistic, store: call.Store, method: call.Method}
			seen[key]++
			key.nth = seen[key]
			cases = append(cases, key)
		}

		cases = append(cases, outageCase{optimistic: optimistic, store: outageSubtreeValidation, method: "CheckBlockSubtrees", nth: 1})
	}

	for _, c := range cases {
		t.Run(c.name(), func(t *testing.T) {
			require.NotContains(t, []string{"Subscribe", "GetBlocksSubtreesNotSet", "GetBlocksMinedNotSet"}, c.method,
				"startup or sweep calls are not validation outage cases")

			plan := fault.NewPlan()

			var subtreeValidationErr error
			if c.store == outageSubtreeValidation {
				subtreeValidationErr = errors.NewServiceError("subtree validation unavailable")
			} else {
				plan.On(c.method).In(c.store).Nth(c.nth).Fail(errors.NewStorageError("%s unavailable", c.store))
			}

			run := newOutageRun(t, c.optimistic, plan, subtreeValidationErr, false)

			err := run.validate()
			for _, verdict := range []error{errors.ErrBlockInvalid, errors.ErrBlockCorrupt, errors.ErrBlockIncomplete, errors.ErrBlockHeaderContext, errors.ErrBlockPolicyDeclined} {
				require.False(t, errors.Is(err, verdict), "a local failure came back as a verdict on the block: %v", err)
			}

			if err != nil {
				// Until the grace window drops the entry, the failed attempt's result is replayed (GAP-BV-066).
				require.Eventually(t, func() bool { return !run.inst.bv.blocksCurrentlyValidating.Exists(*run.block.Hash()) },
					5*time.Second, 5*time.Millisecond, "the failed validation was never dropped")
				require.NoError(t, run.validate(), "validating the block again after the outage")
			}

			run.settle(t)

			if c.store != outageSubtreeValidation {
				injected := 0

				for _, call := range plan.Calls() {
					if call.Injected {
						injected++
					}
				}

				require.Equal(t, 1, injected, "the fault never fired")
			}

			require.Empty(t, run.strikes.recorded(), "a peer was struck")
			require.Empty(t, run.fixture.stack.InvalidBlocks.Messages(), "the block was published as invalid")
		})
	}
}

// verdictClass is one row of the BV-VERDICT-001 table: the error code a failed validation
// returns and the effects it has. A LOCAL outcome returns no verdict code.
type verdictClass struct {
	name      string
	code      error
	persisted bool // stored as an invalid record
	strikes   int  // direct strikes on the serving peer; INVALID strikes only through the notification
	notified  bool // one invalid-block notification, keyed by the block hash
	retryable bool // a later attempt can still commit the block
}

var (
	verdictCorrupt        = verdictClass{name: "CORRUPT", code: errors.ErrBlockCorrupt, strikes: 1, retryable: true}
	verdictInvalid        = verdictClass{name: "INVALID", code: errors.ErrBlockInvalid, persisted: true, notified: true}
	verdictHeaderFinal    = verdictClass{name: "HEADER-FINAL", code: errors.ErrBlockInvalid, notified: true}
	verdictIncomplete     = verdictClass{name: "INCOMPLETE", code: errors.ErrBlockIncomplete, retryable: true}
	verdictPolicyDeclined = verdictClass{name: "POLICY-DECLINED", code: errors.ErrBlockPolicyDeclined, retryable: true}
	verdictLocal          = verdictClass{name: "LOCAL", retryable: true}

	verdictCodes = []error{errors.ErrBlockInvalid, errors.ErrBlockCorrupt, errors.ErrBlockIncomplete,
		errors.ErrBlockHeaderContext, errors.ErrBlockPolicyDeclined}
)

const (
	verdictPeerID          = "peer-1"
	verdictPeerURL         = "http://peer"
	verdictBlockHeight     = uint32(1)
	verdictQuietWindow     = 300 * time.Millisecond
	verdictPowLimitBreaker = "2100ffff" // declares a target easier than any network's proof-of-work limit
)

// verdictHarness is one Block Validation over fresh stores, with the invalid-blocks topic
// captured, a strike recorder, and a fault plan on its blockchain client.
type verdictHarness struct {
	stack   *testhelpers.Stack
	plan    *fault.Plan
	strikes *corruptStrikeP2PClient
	inst    *crashInstance
	bits    model.NBit // the difficulty a block on genesis must declare
	time    uint32
}

func newVerdictHarness(t *testing.T, adjust func(*settings.Settings)) *verdictHarness {
	t.Helper()

	initPrometheusMetrics()

	plan := fault.NewPlan()
	stack := testhelpers.NewStack(t, testhelpers.WithFaults(plan), testhelpers.WithInvalidBlocksTopic(),
		testhelpers.WithSettings(func(s *settings.Settings) {
			s.BlockValidation.OptimisticMining = false
			s.ChainCfgParams.Checkpoints = nil

			if adjust != nil {
				adjust(s)
			}
		}))

	// The store writes genesis unmined, and ValidateBlock waits for the parent to be mined.
	require.NoError(t, stack.InnerBlockchain.SetBlockMinedSet(stack.Ctx, stack.Settings.ChainCfgParams.GenesisHash, 0))

	ctx, cancel := context.WithCancel(stack.Ctx)
	strikes := &corruptStrikeP2PClient{}

	// Coinbase-only bodies never reach subtree validation; a call fails on the empty mock.
	bv := NewBlockValidation(ctx, ulogger.TestLogger{}, stack.Settings, stack.Blockchain, stack.SubtreeStore, stack.TxStore,
		stack.UTXOStore, nil, &subtreevalidation.MockSubtreeValidation{}, strikes)

	inst := &crashInstance{ctx: ctx, cancel: cancel, plan: plan, bv: bv}
	t.Cleanup(inst.stop)

	// NewBlockValidation starts the invalid-block producer on a goroutine, and Publish drops a
	// message sent before it is ready, so publish a probe until the topic shows it.
	probe := &kafka.Message{Key: []byte("verdict-harness-probe")}
	require.Eventually(t, func() bool {
		bv.invalidBlockKafkaProducer.Publish(probe)

		for _, msg := range stack.InvalidBlocks.Messages() {
			if string(msg.Key) == string(probe.Key) {
				return true
			}
		}

		return false
	}, 5*time.Second, 10*time.Millisecond, "the invalid-block producer never started")

	timestamp := uint32(time.Now().Unix()) //nolint:gosec

	bits, err := stack.InnerBlockchain.GetNextWorkRequired(ctx, stack.Settings.ChainCfgParams.GenesisHash, int64(timestamp))
	require.NoError(t, err)

	return &verdictHarness{stack: stack, plan: plan, strikes: strikes, inst: inst, bits: *bits, time: timestamp}
}

// coinbaseOnlyBlock builds a block whose whole body is coinbase, so the header's merkle root is
// the coinbase txid and the body is bound to the header.
func coinbaseOnlyBlock(t *testing.T, header *model.BlockHeader, coinbase *bt.Tx, height uint32) *model.Block {
	t.Helper()

	block, err := model.NewBlock(header, coinbase, []*chainhash.Hash{}, 1, uint64(coinbase.Size()), height, 0) //nolint:gosec
	require.NoError(t, err)

	return block
}

// blockOnGenesis is a coinbase-only block at height 1 on genesis whose header commits to coinbase.
func (h *verdictHarness) blockOnGenesis(t *testing.T, coinbase *bt.Tx) *model.Block {
	t.Helper()

	header := minedHeaderWithBits(t, h.stack.Settings.ChainCfgParams.GenesisHash, coinbase.TxIDChainHash(), h.bits, h.time)

	return coinbaseOnlyBlock(t, header, coinbase, verdictBlockHeight)
}

// honestBlock is a valid coinbase-only block at height 1 on genesis.
func (h *verdictHarness) honestBlock(t *testing.T) *model.Block {
	t.Helper()

	return h.blockOnGenesis(t, coinbaseAtHeight(t, verdictBlockHeight))
}

func (h *verdictHarness) validate(block *model.Block) error {
	return h.inst.bv.ValidateBlockWithOptions(h.inst.ctx, block, verdictPeerURL, &ValidateBlockOptions{PeerID: verdictPeerID})
}

// notifications counts the invalid-block messages published for hash.
func (h *verdictHarness) notifications(hash *chainhash.Hash) int {
	count := 0

	for _, msg := range h.stack.InvalidBlocks.Messages() {
		if string(msg.Key) == hash.String() {
			count++
		}
	}

	return count
}

// A verdict case makes one validation step fail. failing is the block that fails; retry is
// the block a later attempt offers, after undo removes the cause.
type verdictCase struct {
	name   string
	step   string // a fragment of the error the failing step returns
	class  verdictClass
	adjust func(*settings.Settings)
	build  func(t *testing.T, h *verdictHarness) (failing, retry *model.Block, undo func())
}

func verdictCases() []verdictCase {
	sameBlock := func(t *testing.T, h *verdictHarness) (*model.Block, *model.Block, func()) {
		block := h.honestBlock(t)
		return block, block, nil
	}

	headerFailing := func(mutate func(t *testing.T, h *verdictHarness, coinbase *bt.Tx) *model.BlockHeader) func(*testing.T, *verdictHarness) (*model.Block, *model.Block, func()) {
		return func(t *testing.T, h *verdictHarness) (*model.Block, *model.Block, func()) {
			coinbase := coinbaseAtHeight(t, verdictBlockHeight)
			block := coinbaseOnlyBlock(t, mutate(t, h, coinbase), coinbase, verdictBlockHeight)

			return block, block, nil
		}
	}

	return []verdictCase{
		{
			name:   "size gate: larger than excessiveblocksize",
			step:   "exceeds excessiveblocksize",
			class:  verdictPolicyDeclined,
			adjust: func(s *settings.Settings) { s.Policy.ExcessiveBlockSize = 1 },
			build: func(t *testing.T, h *verdictHarness) (*model.Block, *model.Block, func()) {
				block := h.honestBlock(t)
				return block, block, func() { h.stack.Settings.Policy.ExcessiveBlockSize = 0 }
			},
		},
		{
			name:  "coinbase precheck: coinbase not delivered",
			step:  "coinbase tx is nil or empty",
			class: verdictIncomplete,
			build: func(t *testing.T, h *verdictHarness) (*model.Block, *model.Block, func()) {
				honest := h.honestBlock(t)

				missing, err := model.NewBlockFromBytes(mustBytes(honest))
				require.NoError(t, err)

				missing.CoinbaseTx = nil

				return missing, honest, nil
			},
		},
		{
			name:  "proof of work: target easier than the network limit",
			step:  "easier than the network proof-of-work limit",
			class: verdictHeaderFinal,
			build: headerFailing(func(t *testing.T, h *verdictHarness, coinbase *bt.Tx) *model.BlockHeader {
				return minedHeaderWithBits(t, h.stack.Settings.ChainCfgParams.GenesisHash, coinbase.TxIDChainHash(),
					nBitsFrom(t, verdictPowLimitBreaker), h.time)
			}),
		},
		{
			name:  "proof of work: hash misses its own target",
			step:  "does not meet target difficulty",
			class: verdictHeaderFinal,
			build: headerFailing(func(t *testing.T, h *verdictHarness, coinbase *bt.Tx) *model.BlockHeader {
				header := minedHeaderWithBits(t, h.stack.Settings.ChainCfgParams.GenesisHash, coinbase.TxIDChainHash(), h.bits, h.time)
				for ok, _, _ := header.HasMetTargetDifficulty(); ok; ok, _, _ = header.HasMetTargetDifficulty() {
					header.Nonce++
				}

				return header
			}),
		},
		{
			name:  "checkpoint: another hash is checkpointed at this height",
			step:  "conflicts with hardcoded checkpoint",
			class: verdictHeaderFinal,
			adjust: func(s *settings.Settings) {
				s.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: int32(verdictBlockHeight), Hash: &chainhash.Hash{0x01}}}
			},
			build: sameBlock,
		},
		{
			name:  "difficulty: bits other than the expected ones",
			step:  "incorrect difficulty bits",
			class: verdictHeaderFinal,
			build: headerFailing(func(t *testing.T, h *verdictHarness, coinbase *bt.Tx) *model.BlockHeader {
				harder := h.bits
				harder[3]-- // one exponent step down: a 256 times harder target, still within the limit

				return minedHeaderWithBits(t, h.stack.Settings.ChainCfgParams.GenesisHash, coinbase.TxIDChainHash(), harder, h.time)
			}),
		},
		{
			name:  "parent check: parent stored invalid",
			step:  "parent block is invalid",
			class: verdictInvalid,
			build: func(t *testing.T, h *verdictHarness) (*model.Block, *model.Block, func()) {
				parent := h.blockOnGenesis(t, overpayingCanaryCoinbase(t, verdictBlockHeight))
				require.ErrorIs(t, h.validate(parent), errors.ErrBlockInvalid, "the parent was not stored invalid")

				bits, err := h.stack.InnerBlockchain.GetNextWorkRequired(h.inst.ctx, parent.Hash(), int64(h.time+1))
				require.NoError(t, err)

				coinbase := coinbaseAtHeight(t, verdictBlockHeight+1)
				header := minedHeaderWithBits(t, parent.Hash(), coinbase.TxIDChainHash(), *bits, h.time+1)
				child := coinbaseOnlyBlock(t, header, coinbase, verdictBlockHeight+1)

				return child, child, nil
			},
		},
		{
			name:  "block body: bound coinbase pays more than the subsidy",
			step:  "checkBlockRewardAndFees",
			class: verdictInvalid,
			build: func(t *testing.T, h *verdictHarness) (*model.Block, *model.Block, func()) {
				block := h.blockOnGenesis(t, overpayingCanaryCoinbase(t, verdictBlockHeight))
				return block, block, nil
			},
		},
		{
			name:  "block body: coinbase does not match the merkle root",
			step:  "header merkle root is not the coinbase txid",
			class: verdictCorrupt,
			build: func(t *testing.T, h *verdictHarness) (*model.Block, *model.Block, func()) {
				honest := h.honestBlock(t)
				substituted := coinbaseOnlyBlock(t, honest.Header, coinbaseAtHeight(t, verdictBlockHeight), verdictBlockHeight)

				return substituted, honest, nil
			},
		},
		{
			name:  "store call: expected difficulty unreadable",
			step:  "failed to get expected work required",
			class: verdictLocal,
			build: func(t *testing.T, h *verdictHarness) (*model.Block, *model.Block, func()) {
				h.plan.On("GetNextWorkRequired").In(fault.StoreBlockchain).Nth(1).Fail(errors.NewStorageError("blockchain store unavailable"))
				return sameBlock(t, h)
			},
		},
	}
}

// BV-VERDICT-001, BV-VERDICT-008: a failure at each validation step resolves to exactly one
// outcome class, with that class's persist, strike, notify and retry effects and no others.
func TestVerdictClassHasExactlyItsTableEffects(t *testing.T) {
	for _, c := range verdictCases() {
		t.Run(c.class.name+"/"+c.name, func(t *testing.T) {
			h := newVerdictHarness(t, c.adjust)
			failing, retry, undo := c.build(t, h)
			hash := failing.Hash()

			err := h.validate(failing)
			require.Error(t, err)
			require.ErrorContains(t, err, c.step, "the block failed at another step")
			require.NotContains(t, err.Error(), "%!", "the error message has a format verb with no argument")

			var matched []error

			for _, code := range verdictCodes {
				if errors.Is(err, code) {
					matched = append(matched, code)
				}
			}

			if c.class.code == nil {
				require.Empty(t, matched, "a local failure came back as a verdict: %v", err)
				require.True(t, isLocalCatchupFault(err), "a local failure is not classed local: %v", err)
			} else {
				require.Equal(t, []error{c.class.code}, matched, "not exactly one outcome class: %v", err)
				require.False(t, isLocalCatchupFault(err), "a verdict is also classed local: %v", err)
			}

			_, meta, metaErr := h.stack.InnerBlockchain.GetBlockHeader(h.inst.ctx, hash)
			if c.class.persisted {
				require.NoError(t, metaErr)
				require.True(t, meta.Invalid, "the block was stored, but not as invalid")
			} else {
				require.ErrorIs(t, metaErr, errors.ErrBlockNotFound, "the block was stored")
			}

			strikes := h.strikes.recorded()
			require.Len(t, strikes, c.class.strikes, "strikes on the serving peer: %v", strikes)

			for _, strike := range strikes {
				require.Equal(t, verdictPeerID, strike.peerID)
			}

			if c.class.notified {
				require.Eventually(t, func() bool { return h.notifications(hash) == 1 }, 5*time.Second, 5*time.Millisecond,
					"no invalid-block notification for the block")
				require.Never(t, func() bool { return h.notifications(hash) > 1 }, verdictQuietWindow, 10*time.Millisecond,
					"more than one invalid-block notification")
			} else {
				require.Never(t, func() bool { return h.notifications(hash) > 0 }, verdictQuietWindow, 10*time.Millisecond,
					"the block was published as invalid")
			}

			// Until the grace window drops the entry, the failed attempt's result is replayed (GAP-BV-066).
			require.Eventually(t, func() bool { return !h.inst.bv.blocksCurrentlyValidating.Exists(*hash) },
				5*time.Second, 5*time.Millisecond, "the failed validation was never dropped")

			if undo != nil {
				undo()
			}

			if !c.class.retryable {
				require.ErrorIs(t, h.validate(retry), errors.ErrBlockInvalid, "a final verdict was lifted by trying again")
				return
			}

			require.NoError(t, h.validate(retry), "the block could not be committed after the cause was removed")

			_, meta, err = h.stack.InnerBlockchain.GetBlockHeader(h.inst.ctx, retry.Hash())
			require.NoError(t, err)
			require.False(t, meta.Invalid, "the retried block was stored invalid")
		})
	}
}

type maliciousRecordingP2PClient struct {
	maliciousAbortP2PClient

	mu        sync.Mutex
	malicious []string
}

func (m *maliciousRecordingP2PClient) RecordCatchupMalicious(_ context.Context, peerID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.malicious = append(m.malicious, peerID)

	return nil
}

func (m *maliciousRecordingP2PClient) reports() []string {
	m.mu.Lock()
	defer m.mu.Unlock()

	return append([]string(nil), m.malicious...)
}

type inheritedInvalidEnv struct {
	server           *Server
	validation       *BlockValidation
	client           *maliciousRecordingP2PClient
	blockchainClient blockchain.ClientI
	settings         *settings.Settings
}

func newInheritedInvalidEnv(t *testing.T) *inheritedInvalidEnv {
	t.Helper()

	initPrometheusMetrics()

	tSettings := test.CreateBaseTestSettings(t)

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	subtreeStore := blobmemory.New()

	t.Cleanup(func() {
		_ = subtreeStore.Close(context.Background())
	})

	bv := &BlockValidation{
		logger:                        ulogger.TestLogger{},
		settings:                      tSettings,
		blockchainClient:              blockchainClient,
		subtreeStore:                  subtreeStore,
		lastValidatedBlocks:           expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute),
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
		stats:                         gocore.NewStat("blockvalidation"),
	}

	client := &maliciousRecordingP2PClient{}

	server := &Server{
		logger:              ulogger.TestLogger{},
		settings:            tSettings,
		blockValidation:     bv,
		blockchainClient:    blockchainClient,
		p2pClient:           client,
		processBlockNotify:  ttlcache.New[chainhash.Hash, bool](),
		catchupAlternatives: ttlcache.New[chainhash.Hash, []processBlockCatchup](),
		blockCatchupAttempts: ttlcache.New[chainhash.Hash, int](
			ttlcache.WithTTL[chainhash.Hash, int](10*time.Minute),
			ttlcache.WithDisableTouchOnHit[chainhash.Hash, int](),
		),
	}

	return &inheritedInvalidEnv{server: server, validation: bv, client: client, blockchainClient: blockchainClient, settings: tSettings}
}

func (e *inheritedInvalidEnv) newBlock(t *testing.T, prevHash *chainhash.Hash, height uint32, coinbaseScript []byte) *model.Block {
	t.Helper()

	coinbaseTx := bt.NewTx()
	require.NoError(t, coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))

	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes(coinbaseScript)

	require.NoError(t, coinbaseTx.AddP2PKHOutputFromAddress("mrjZYVrgH5rXfF1GAsxzGY9bFZYqP1wjnk", 50*100000000))

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	header := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  prevHash,
		HashMerkleRoot: coinbaseTx.TxIDChainHash(),
		Timestamp:      uint32(time.Now().Unix()), // nolint: gosec
		Bits:           *nBits,
	}

	for {
		if ok, _, _ := header.HasMetTargetDifficulty(); ok {
			break
		}

		header.Nonce++
	}

	block, err := model.NewBlock(header, coinbaseTx, []*chainhash.Hash{}, 0, uint64(coinbaseTx.Size()), height, 0) // nolint: gosec
	require.NoError(t, err)

	return block
}

var (
	validCoinbaseScript   = []byte{0x03, 0x64, 0x00, 0x00, 0x00, '/', 'T', 'e', 's', 't'}
	invalidCoinbaseScript = []byte{0x01}
)

func (e *inheritedInvalidEnv) storeInvalid(t *testing.T, block *model.Block, peerID string) {
	t.Helper()

	require.NoError(t, e.blockchainClient.AddBlock(context.Background(), block, peerID, blockchainoptions.WithInvalid(true)))
}

// TestValidateBlock_InheritedInvalidVerdicts drives ValidateBlockWithOptions against a
// sqlitememory blockchain store and checks which invalid verdicts carry the inherited mark.
func TestValidateBlock_InheritedInvalidVerdicts(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	validate := func(env *inheritedInvalidEnv, block *model.Block, opts *ValidateBlockOptions) error {
		return env.validation.ValidateBlockWithOptions(ctx, block, "http://peer", opts)
	}

	t.Run("ChildOfInvalidParentOnTheUncachedHeaderPath", func(t *testing.T) {
		env := newInheritedInvalidEnv(t)

		parent := env.newBlock(t, env.settings.ChainCfgParams.GenesisHash, 1, validCoinbaseScript)
		env.storeInvalid(t, parent, "")

		child := env.newBlock(t, parent.Hash(), 2, validCoinbaseScript)

		err := validate(env, child, &ValidateBlockOptions{PeerID: "peer-a"})
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrBlockInvalid), "got: %v", err)
		require.Contains(t, err.Error(), "parent block is invalid")
		require.True(t, isInheritedInvalidError(err))
	})

	t.Run("ChildOfInvalidParentOnTheCachedHeaderPath", func(t *testing.T) {
		env := newInheritedInvalidEnv(t)

		parent := env.newBlock(t, env.settings.ChainCfgParams.GenesisHash, 1, validCoinbaseScript)
		env.storeInvalid(t, parent, "")

		child := env.newBlock(t, parent.Hash(), 2, validCoinbaseScript)

		opts := &ValidateBlockOptions{PeerID: "peer-a", IsCatchupMode: true, CachedHeaders: []*model.BlockHeader{parent.Header}}

		err := validate(env, child, opts)
		require.Error(t, err)
		require.Contains(t, err.Error(), "parent block is invalid")
		require.True(t, isInheritedInvalidError(err), "production catchup takes this branch")
	})

	t.Run("RepeatedAnnouncementOfInvalidChildStaysInherited", func(t *testing.T) {
		env := newInheritedInvalidEnv(t)

		parent := env.newBlock(t, env.settings.ChainCfgParams.GenesisHash, 1, validCoinbaseScript)
		env.storeInvalid(t, parent, "")

		child := env.newBlock(t, parent.Hash(), 2, validCoinbaseScript)
		env.storeInvalid(t, child, "peer-a")

		err := validate(env, child, &ValidateBlockOptions{PeerID: "peer-a"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "already exists as invalid")
		require.True(t, isInheritedInvalidError(err), "the stored child is invalid through its parent")
	})

	t.Run("PeerReservingItsOwnInvalidBlockIsNotInherited", func(t *testing.T) {
		env := newInheritedInvalidEnv(t)

		bad := env.newBlock(t, env.settings.ChainCfgParams.GenesisHash, 1, invalidCoinbaseScript)
		env.storeInvalid(t, bad, "peer-a")

		err := validate(env, bad, &ValidateBlockOptions{PeerID: "peer-a"})
		require.Error(t, err)
		require.Contains(t, err.Error(), "already exists as invalid")
		require.False(t, isInheritedInvalidError(err), "a valid parent means the block is invalid on its own")
		require.True(t, shouldReportConsensusMalicious(err), "the peer stays chargeable")
	})

	t.Run("OwnConsensusFailureIsNotInherited", func(t *testing.T) {
		env := newInheritedInvalidEnv(t)

		bad := env.newBlock(t, env.settings.ChainCfgParams.GenesisHash, 1, invalidCoinbaseScript)

		err := validate(env, bad, &ValidateBlockOptions{PeerID: "peer-a"})
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrBlockInvalid), "got: %v", err)
		require.Contains(t, err.Error(), "bad coinbase length")
		require.False(t, isInheritedInvalidError(err))
	})
}

// TestProcessCatchupChItem_InheritedInvalidIsNotReportedMalicious drives the real catchup
// consumer with a block whose parent this node holds invalid.
func TestProcessCatchupChItem_InheritedInvalidIsNotReportedMalicious(t *testing.T) {
	const peerID = "honest-peer"

	t.Run("DescendantOfInvalidParentIsNotReported", func(t *testing.T) {
		env := newInheritedInvalidEnv(t)

		parent := env.newBlock(t, env.settings.ChainCfgParams.GenesisHash, 1, validCoinbaseScript)
		env.storeInvalid(t, parent, "")

		child := env.newBlock(t, parent.Hash(), 2, validCoinbaseScript)

		env.server.catchupFunc = func(ctx context.Context, block *model.Block, peer, baseURL string) error {
			return env.validation.ValidateBlockWithOptions(ctx, block, baseURL, &ValidateBlockOptions{PeerID: peer})
		}

		for i := 0; i < 3; i++ {
			env.server.processCatchupChItem(context.Background(), processBlockCatchup{block: child, peerID: peerID, baseURL: "http://peer"})
		}

		require.Empty(t, env.client.reports(), "an honest peer on a chain with a locally invalid block is not malicious")
	})

	t.Run("PeersOwnInvalidBlockIsReported", func(t *testing.T) {
		env := newInheritedInvalidEnv(t)

		bad := env.newBlock(t, env.settings.ChainCfgParams.GenesisHash, 1, invalidCoinbaseScript)

		env.server.catchupFunc = func(ctx context.Context, block *model.Block, peer, baseURL string) error {
			return env.validation.ValidateBlockWithOptions(ctx, block, baseURL, &ValidateBlockOptions{PeerID: peer})
		}

		env.server.processCatchupChItem(context.Background(), processBlockCatchup{block: bad, peerID: peerID, baseURL: "http://peer"})

		require.Equal(t, []string{peerID}, env.client.reports())
	})
}
