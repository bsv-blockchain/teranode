/*
Package validator implements BSV Blockchain transaction validation functionality.

This package provides comprehensive transaction validation for BSV Blockchain nodes,
including BDK transaction validation, UTXO management, and policy enforcement.

Key features:
  - Transaction validation against Bitcoin consensus rules
  - UTXO spending and creation
  - BDK transaction validation
  - Policy enforcement
  - Block assembly integration
  - Kafka integration for transaction metadata

Usage:

	validator := NewTxValidator(logger, policy, params)
	err := validator.ValidateTransaction(tx, blockHeight, nil)
*/
package validator

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-batcher/v2"
	bt "github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/validator/validator_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/txmetacache"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/kafka"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/tracing"
	aeroTest "github.com/bsv-blockchain/testcontainers-aerospike-go"
	"github.com/cespare/xxhash/v2"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func BenchmarkValidator(b *testing.B) {
	tx, err := bt.NewTxFromString("010000000000000000ef01f3f0d33a5c5afd524043762f8b812999caa5a225e6e20ecdb71a7e0e1c207b43530000006a473044022049e20908f21bdcb901b5c5a9a93b238446606267e19db4e662df1a7c4a5bae08022036960a340515e2cfee79b9c194093f24f253d4243bf9d0baa97352983e2263fa412102a98c1a3be041da2591761fbef4b2ab0f147aef36c308aee66df0b9825218de23ffffffff10000000000000001976a914a8d6bd6648139d95dac35d411c592b05bc0973aa88ac01000000000000000070006a0963657274696861736822314c6d763150594d70387339594a556e374d3948565473446b64626155386b514e4a403263333934306361313334353331373035326334346630613861636362323162323165633131386465646330396538643764393064323166333935663063613000000000")
	if err != nil {
		panic(err)
	}

	tSettings := test.CreateBaseTestSettings(b)

	blockAssemblyClient, err := blockassembly.NewClient(context.Background(), ulogger.TestLogger{}, tSettings)
	require.NoError(b, err)

	ctx := context.Background()
	logger := ulogger.TestLogger{}

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(b, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(b, err)

	v, err := New(ctx, logger, tSettings, utxoStore, nil, nil, nil, blockAssemblyClient, nil)
	if err != nil {
		panic(err)
	}

	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		if _, err = v.Validate(context.Background(), tx, chaincfg.GenesisActivationHeight, WithSkipPolicyChecks(true)); err != nil {
			log.Printf("ERROR: %v\n", err)
		} else {
			fmt.Println("asd")
		}
	}
}

func TestValidate_CoinbaseTransaction(t *testing.T) {
	tracing.SetupMockTracer()

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	// need to add spendable utxo to utxo store

	// delete spends set to false
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	blockAssemblyClient, err := blockassembly.NewClient(context.Background(), ulogger.TestLogger{}, tSettings)
	require.NoError(t, err)

	v, err := New(context.Background(), ulogger.TestLogger{}, tSettings, utxoStore, nil, nil, nil, blockAssemblyClient, nil)
	if err != nil {
		panic(err)
	}

	// model.CoinbaseHex encodes height 1019 with a legacy non-minimal 3-byte push, which the strict
	// (SV Node parity) extractor now rejects. This test only needs a block-height context to exercise
	// that Validate refuses a coinbase transaction, so use the height literally rather than extracting
	// it. Height-extraction parity is covered in util/coinbase_test.go and model/*_test.go.
	const height = uint32(1019)

	_, err = v.Validate(context.Background(), coinbase, height, WithSkipPolicyChecks(true))
	require.Error(t, err)
}

func TestValidate_ValidTransaction(t *testing.T) {
	t.Run("Mined transactions return blockIDs", func(t *testing.T) {
		tracing.SetupMockTracer()

		// delete spends set to false
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)

		tSettings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)

		txMeta, err := utxoStore.Create(ctx, tests.ParentTx, 122)
		require.NoError(t, err)

		assert.Len(t, txMeta.BlockIDs, 0)

		txMeta, err = utxoStore.Create(ctx, tests.Tx, 123)
		require.NoError(t, err)

		assert.Len(t, txMeta.BlockIDs, 0)

		err = utxoStore.SetBlockHeight(123)
		require.NoError(t, err)
		err = utxoStore.SetMedianBlockTime(1700000000)
		require.NoError(t, err)

		blockAssemblyClient, err := blockassembly.NewClient(context.Background(), ulogger.TestLogger{}, tSettings)
		require.NoError(t, err)

		v, err := New(ctx, logger, tSettings, utxoStore, nil, nil, nil, blockAssemblyClient, nil)
		require.NoError(t, err)

		// validate the transaction and make sure we are not getting blockIDs
		txMeta, err = v.Validate(ctx, tests.Tx, 123)
		require.NoError(t, err)

		assert.Len(t, txMeta.BlockIDs, 0)

		// set the transaction as mined
		blockIDsMap, err := utxoStore.SetMinedMulti(t.Context(), []*chainhash.Hash{tests.Tx.TxIDChainHash()}, utxostore.MinedBlockInfo{
			BlockID:     125,
			BlockHeight: 123,
			SubtreeIdx:  0,
		})
		require.NoError(t, err)
		require.Len(t, blockIDsMap, 1)
		require.Equal(t, []uint32{125}, blockIDsMap[*tests.Tx.TxIDChainHash()])

		// validate the transaction and make sure we are getting blockIDs
		txMeta, err = v.Validate(ctx, tests.Tx, 123)
		require.NoError(t, err)

		assert.Len(t, txMeta.BlockIDs, 1)
		assert.Equal(t, uint32(125), txMeta.BlockIDs[0])
	})
}

func TestValidate_BlockAssemblyAndTxMetaChannels(t *testing.T) {
	tracing.SetupMockTracer()

	txHex := "010000000000000000ef01febe0cbd7d87d44cbd4b5adac0a5bfcdbd2b672c9113f5d74a6459a2b85569db010000008b48304502207ec38d0a4ef79c3a4286ba3e5a5b6ede1fa678af9242465140d78a901af9e4e0022100c26c377d44b761469cf0bdcdbf4931418f2c5a02ce6b72bbb7af52facd7228c1014104bc9eb4fe4cb53e35df7e7734c4c3cd91c6af7840be80f4a1fff283e2cd6ae8f7713cb263a4590263240e3c01ec36bc603c32281ac08773484dc69b8152e48cecffffffff60b74700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac0230424700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac1027000000000000166a148ac9bdc626352d16e18c26f431e834f9aae30e2800000000"
	tx, err := bt.NewTxFromString(txHex)
	require.NoError(t, err)

	utxoStore, _ := nullstore.NewNullStore()
	_ = utxoStore.SetBlockHeight(257727)
	//nolint:gosec
	_ = utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))

	initPrometheusMetrics()

	tSettings := settings.NewSettings()
	tSettings.ChainCfgParams = &chaincfg.MainNetParams

	txmetaKafkaProducerClient := kafka.NewKafkaAsyncProducerMock()
	rejectedTxKafkaProducerClient := kafka.NewKafkaAsyncProducerMock()

	blockAssembler := &MockBlockAssemblyStore{}

	v := &Validator{
		logger:                        ulogger.TestLogger{},
		settings:                      tSettings,
		txValidator:                   NewTxValidator(ulogger.TestLogger{}, tSettings),
		utxoStore:                     utxoStore,
		blockAssembler:                blockAssembler,
		stats:                         gocore.NewStat("validator"),
		txmetaKafkaProducerClient:     txmetaKafkaProducerClient,
		rejectedTxKafkaProducerClient: rejectedTxKafkaProducerClient,
	}

	txMeta, err := v.Validate(t.Context(), tx, 257727, WithSkipPolicyChecks(true))
	require.NoError(t, err)

	// check the kafka channels
	require.Equal(t, 1, len(txmetaKafkaProducerClient.PublishChannel()), "txMetaKafkaChan should have 1 message")
	require.Equal(t, 0, len(rejectedTxKafkaProducerClient.PublishChannel()), "rejectedTxKafkaChan should be empty")

	msg := <-txmetaKafkaProducerClient.PublishChannel()
	assert.NotNil(t, msg)

	// parse the binary batch format kafka message
	// Format: [4 bytes entry count] [32 bytes hash] [1 byte action] [4 bytes content len] [content]
	data := msg.Value
	require.GreaterOrEqual(t, len(data), 4, "message too short")

	entryCount := binary.LittleEndian.Uint32(data[0:4])
	require.Equal(t, uint32(1), entryCount, "expected 1 entry in batch")

	// Read hash (offset 4, 32 bytes)
	var hash chainhash.Hash
	copy(hash[:], data[4:36])
	assert.Equal(t, tx.TxID(), hash.String())

	// check the block assembly store
	assert.Len(t, blockAssembler.storedTxs, 1)
	assert.Len(t, blockAssembler.removedTxs, 0)

	assert.Equal(t, tx.TxID(), blockAssembler.storedTxs[0].txHash.String())
	assert.Equal(t, txMeta.Fee, blockAssembler.storedTxs[0].fee)
	assert.Equal(t, txMeta.SizeInBytes, blockAssembler.storedTxs[0].size)
	assert.Equal(t, uint32(257727), blockAssembler.storedTxs[0].validatedHeight, "block assembly is told the height the tx was validated at")
}

func TestValidate_RejectedTransactionChannel(t *testing.T) {
	tracing.SetupMockTracer()

	txHex := "010000000000000000ef01febe0cbd7d87d44cbd4b5adac0a5bfcdbd2b672c9113f5d74a6459a2b85569db010000008b48304502207ec38d0a4ef79c3a4286ba3e5a5b6ede1fa678af9242465140d78a901af9e4e0022100c26c377d44b761469cf0bdcdbf4931418f2c5a02ce6b72bbb7af52facd7228c1014104bc9eb4fe4cb53e35df7e7734c4c3cd91c6af7840be80f4a1fff283e2cd6ae8f7713cb263a4590263240e3c01ec36bc603c32281ac08773484dc69b8152e48cecffffffff60b74700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac0230424700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac1027000000000000166a148ac9bdc626352d16e18c26f431e834f9aae30e2800000000"
	tx, err := bt.NewTxFromString(txHex)
	require.NoError(t, err)

	// Calculate actual input amount
	inputAmount := tx.Inputs[0].PreviousTxSatoshis

	// Make the transaction invalid by making output satoshis exceed input satoshis
	// This will fail the basic sanity check: sum(outputs) must be <= sum(inputs)
	for _, output := range tx.Outputs {
		output.Satoshis = inputAmount * 2 // Make total outputs > inputs
	}

	utxoStore, _ := nullstore.NewNullStore()
	_ = utxoStore.SetBlockHeight(257727)
	//nolint:gosec
	_ = utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))

	initPrometheusMetrics()

	tSettings := settings.NewSettings()
	tSettings.ChainCfgParams = &chaincfg.MainNetParams

	txmetaKafkaProducerClient := kafka.NewKafkaAsyncProducerMock()
	rejectedTxKafkaProducerClient := kafka.NewKafkaAsyncProducerMock()

	v := &Validator{
		logger:                        ulogger.TestLogger{},
		settings:                      tSettings,
		txValidator:                   NewTxValidator(ulogger.TestLogger{}, tSettings),
		utxoStore:                     utxoStore,
		blockAssembler:                nil,
		stats:                         gocore.NewStat("validator"),
		txmetaKafkaProducerClient:     txmetaKafkaProducerClient,
		rejectedTxKafkaProducerClient: rejectedTxKafkaProducerClient,
	}

	_, err = v.Validate(context.Background(), tx, 100, WithSkipPolicyChecks(false))
	require.Error(t, err)

	require.Equal(t, 0, len(txmetaKafkaProducerClient.PublishChannel()), "txMetaKafkaChan should be empty")
	require.Equal(t, 1, len(rejectedTxKafkaProducerClient.PublishChannel()), "rejectedTxKafkaChan should have 1 message")
}

func TestValidate_InValidDoubleSpendTx(t *testing.T) {
}

func TestValidateTransactionBatch_DuplicateOutpointCreatesConflicting(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.Disabled = true
	tSettings.BatcherDrainMode = false
	tSettings.UtxoStore.SpendBatcherSize = 2
	tSettings.UtxoStore.SpendBatcherDurationMillis = 5_000
	tSettings.UtxoStore.SpendWaitTimeout = 10 * time.Second

	utxoStoreURL, err := url.Parse("sqlitememory:///validator_duplicate_outpoint_batch")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)
	// sqlitememory has no busy_timeout and an unbounded connection pool
	// (util/sql.go), so the two concurrent validations in this batch can race on
	// the shared in-memory DB and surface a transient "database is locked"
	// StorageError. The validator collapses any non-UTXO spend error into
	// ERR_PROCESSING (Validator.go:723) instead of ERR_TX_CONFLICTING, which is
	// the CI flake. Pin the dev-mode pool to a single connection so all SQL
	// serialises — the concurrent batch path is still exercised; only DB access
	// is serialised. Production uses Aerospike, so this is test hygiene.
	utxoStore.RawDB().SetMaxOpenConns(1)
	require.NoError(t, utxoStore.SetBlockHeight(100))
	require.NoError(t, utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))) //nolint:gosec

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("DUPLICATE_SPEND_BATCH_TEST_KEY!!"))
	parentTx := transactions.Create(t,
		transactions.WithCoinbaseData(1, "/duplicate spend batch test/"),
		transactions.WithP2PKHOutputs(1, 100_000, publicKey),
	)
	// Attach mined-block info so the parent appears as a confirmed tx with
	// recorded BlockHeights; without this, the validator's consensus-mode
	// rejection (bad-txns-unconfirmed-input-in-block) would fire before
	// reaching the conflicting-spend code path this test exercises.
	_, err = utxoStore.Create(ctx, parentTx, 1, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 1, SubtreeIdx: 0}))
	require.NoError(t, err)

	txA := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(parentTx, 0, privateKey),
		transactions.WithP2PKHOutputs(1, 90_000, publicKey),
	)
	txB := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(parentTx, 0, privateKey),
		transactions.WithP2PKHOutputs(1, 80_000, publicKey),
	)
	require.NotEqual(t, txA.TxID(), txB.TxID())

	server := NewServer(logger, tSettings, utxoStore, nil, nil, nil, nil, nil, nil)
	require.NoError(t, server.Init(ctx))

	createConflicting := true
	skipPolicyChecks := true
	skipTxMetaPublishing := true
	addTxToBlockAssembly := false
	resp, err := server.ValidateTransactionBatch(ctx, &validator_api.ValidateTransactionBatchRequest{
		Transactions: []*validator_api.ValidateTransactionRequest{
			{
				TransactionData:      txA.Bytes(),
				BlockHeight:          100,
				CreateConflicting:    &createConflicting,
				SkipPolicyChecks:     &skipPolicyChecks,
				SkipTxmetaPublishing: &skipTxMetaPublishing,
				AddTxToBlockAssembly: &addTxToBlockAssembly,
			},
			{
				TransactionData:      txB.Bytes(),
				BlockHeight:          100,
				CreateConflicting:    &createConflicting,
				SkipPolicyChecks:     &skipPolicyChecks,
				SkipTxmetaPublishing: &skipTxMetaPublishing,
				AddTxToBlockAssembly: &addTxToBlockAssembly,
			},
		},
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
	require.Len(t, resp.Errors, 2)

	var successCount, conflictingCount int
	for _, errReason := range resp.Errors {
		if errReason == nil {
			successCount++
			continue
		}
		require.Equal(t, errors.ERR_TX_CONFLICTING, errReason.GetCode())
		conflictingCount++
	}
	require.Equal(t, 1, successCount)
	require.Equal(t, 1, conflictingCount)

	var txAData, txBData meta.Data
	errA := utxoStore.GetMeta(ctx, txA.TxIDChainHash(), &txAData)
	errB := utxoStore.GetMeta(ctx, txB.TxIDChainHash(), &txBData)
	require.NoError(t, errA)
	require.NoError(t, errB)
	require.ElementsMatch(t, []bool{false, true}, []bool{txAData.Conflicting, txBData.Conflicting})
}

func TestValidate_TxMetaStoreError(t *testing.T) {
}

func TestValidate_BlockAssemblyError(t *testing.T) {
	tracing.SetupMockTracer()

	txHex := "010000000000000000ef01febe0cbd7d87d44cbd4b5adac0a5bfcdbd2b672c9113f5d74a6459a2b85569db010000008b48304502207ec38d0a4ef79c3a4286ba3e5a5b6ede1fa678af9242465140d78a901af9e4e0022100c26c377d44b761469cf0bdcdbf4931418f2c5a02ce6b72bbb7af52facd7228c1014104bc9eb4fe4cb53e35df7e7734c4c3cd91c6af7840be80f4a1fff283e2cd6ae8f7713cb263a4590263240e3c01ec36bc603c32281ac08773484dc69b8152e48cecffffffff60b74700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac0230424700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac1027000000000000166a148ac9bdc626352d16e18c26f431e834f9aae30e2800000000"
	tx, err := bt.NewTxFromString(txHex)
	require.NoError(t, err)

	parenTxHex := "010000000000000000ef01154d5d31268f7ea94c80a7bf6de54e47812712feec25c17b8feceb570dfd9daf000000008b4830450220612b3ec065ec2b2a1757d97b7f57fba3c363645355cf6e1a5a1834411e6ab425022100bd071b90d391eb75dc9e2eea8b6774f36bf9c55439a971f0d1f4470b6448aef601410426e4e0654f72721b97a03c8170417c9ddabadcef97fe8ea626176ea62665b55ca2ff485f84df12ddec171e01ee8f9c7472c6c8467b0cf74ae8b3b614ed16cbdbffffffff008a6600000000001976a91429be45311cc66a5a6cc4a42516dbb7c9b126a3c188ac0280841e00000000001976a914996ed5e55d68aef653c85339f83873fac1321f0788ac60b74700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac00000000"

	parentTx, err := bt.NewTxFromString(parenTxHex)
	require.NoError(t, err)

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams = &chaincfg.MainNetParams

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	_ = utxoStore.SetBlockHeight(257727)
	//nolint:gosec
	_ = utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))

	// Attach mined-block info so the parent appears as a confirmed tx with
	// recorded BlockHeights; without this, the validator's consensus-mode
	// rejection (bad-txns-unconfirmed-input-in-block) would fire before the
	// block-assembly error path this test wants to exercise.
	_, err = utxoStore.Create(context.Background(), parentTx, 257726, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 257726, SubtreeIdx: 0}))
	require.NoError(t, err)

	initPrometheusMetrics()

	txmetaKafkaProducerClient := kafka.NewKafkaAsyncProducerMock()
	rejectedTxKafkaProducerClient := kafka.NewKafkaAsyncProducerMock()

	blockAssembler := &MockBlockAssemblyStore{}
	blockAssembler.returnError = errors.NewServiceError("block assembly error")

	v := &Validator{
		logger:                        logger,
		settings:                      tSettings,
		txValidator:                   NewTxValidator(logger, tSettings),
		utxoStore:                     utxoStore,
		blockAssembler:                blockAssembler,
		stats:                         gocore.NewStat("validator"),
		txmetaKafkaProducerClient:     txmetaKafkaProducerClient,
		rejectedTxKafkaProducerClient: rejectedTxKafkaProducerClient,
	}

	txMetaData, err := v.Validate(t.Context(), tx, 257727, WithSkipPolicyChecks(true))
	require.Error(t, err)
	require.Nil(t, txMetaData)

	// The tx is durably persisted with its inputs spent, but sendToBlockAssembler
	// failed, so it is NOT in block assembly. It must stay Locked: unlocking an
	// undelivered tx would let a child spending it enter this node's mining
	// template without its parent. The block assembler's unmined-transaction
	// loader heals this in the safe order - add to the subtree processor first,
	// clear Locked second.
	txMeta, err := utxoStore.Get(t.Context(), tx.TxIDChainHash())
	require.NoError(t, err)
	assert.Equal(t, true, txMeta.Locked)

	// check the kafka channels, nothing should have been sent, since the tx never was sent correctly to the block assembly
	require.Equal(t, 0, len(txmetaKafkaProducerClient.PublishChannel()), "txMetaKafkaChan should be empty")
	require.Equal(t, 0, len(rejectedTxKafkaProducerClient.PublishChannel()), "rejectedTxKafkaChan should have 1 message")
}

// TestValidate_PanicDuringBlockAssemblyDeliveryKeepsLock covers the specific
// failure mode unlockLockedTxOnExit's `delivered` flag exists to close: a panic
// unwinding from inside the addToBlockAssembly window (after the tx is durably
// persisted and Locked, before sendToBlockAssembler returns), rather than an
// ordinary error return. On main, before the deferred-unlock refactor, a panic
// there simply skipped the tail-of-function unlock statement, so the tx stayed
// Locked. If the deferred helper used `err == nil` as its proxy for "delivered",
// this would incorrectly unlock the tx, since err is nil for the entire window
// regardless of whether a panic occurs. Gating on an explicit `delivered` flag
// that is only set true after sendToBlockAssembler actually returns keeps this
// panic-safe.
func TestValidate_PanicDuringBlockAssemblyDeliveryKeepsLock(t *testing.T) {
	tracing.SetupMockTracer()

	txHex := "010000000000000000ef01febe0cbd7d87d44cbd4b5adac0a5bfcdbd2b672c9113f5d74a6459a2b85569db010000008b48304502207ec38d0a4ef79c3a4286ba3e5a5b6ede1fa678af9242465140d78a901af9e4e0022100c26c377d44b761469cf0bdcdbf4931418f2c5a02ce6b72bbb7af52facd7228c1014104bc9eb4fe4cb53e35df7e7734c4c3cd91c6af7840be80f4a1fff283e2cd6ae8f7713cb263a4590263240e3c01ec36bc603c32281ac08773484dc69b8152e48cecffffffff60b74700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac0230424700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac1027000000000000166a148ac9bdc626352d16e18c26f431e834f9aae30e2800000000"
	tx, err := bt.NewTxFromString(txHex)
	require.NoError(t, err)

	parenTxHex := "010000000000000000ef01154d5d31268f7ea94c80a7bf6de54e47812712feec25c17b8feceb570dfd9daf000000008b4830450220612b3ec065ec2b2a1757d97b7f57fba3c363645355cf6e1a5a1834411e6ab425022100bd071b90d391eb75dc9e2eea8b6774f36bf9c55439a971f0d1f4470b6448aef601410426e4e0654f72721b97a03c8170417c9ddabadcef97fe8ea626176ea62665b55ca2ff485f84df12ddec171e01ee8f9c7472c6c8467b0cf74ae8b3b614ed16cbdbffffffff008a6600000000001976a91429be45311cc66a5a6cc4a42516dbb7c9b126a3c188ac0280841e00000000001976a914996ed5e55d68aef653c85339f83873fac1321f0788ac60b74700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac00000000"

	parentTx, err := bt.NewTxFromString(parenTxHex)
	require.NoError(t, err)

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams = &chaincfg.MainNetParams

	utxoStoreURL, err := url.Parse("sqlitememory:///test_panic_during_block_assembly")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	_ = utxoStore.SetBlockHeight(257727)
	//nolint:gosec
	_ = utxoStore.SetMedianBlockTime(uint32(time.Now().Unix()))

	_, err = utxoStore.Create(context.Background(), parentTx, 257726, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 257726, SubtreeIdx: 0}))
	require.NoError(t, err)

	initPrometheusMetrics()

	blockAssembler := &MockBlockAssemblyStore{panicOnStore: true}

	v := &Validator{
		logger:                        logger,
		settings:                      tSettings,
		txValidator:                   NewTxValidator(logger, tSettings),
		utxoStore:                     utxoStore,
		blockAssembler:                blockAssembler,
		stats:                         gocore.NewStat("validator"),
		txmetaKafkaProducerClient:     kafka.NewKafkaAsyncProducerMock(),
		rejectedTxKafkaProducerClient: kafka.NewKafkaAsyncProducerMock(),
	}

	func() {
		defer func() {
			r := recover()
			require.NotNil(t, r, "the mock must actually panic for this test to exercise anything")
		}()

		_, _ = v.Validate(t.Context(), tx, 257727, WithSkipPolicyChecks(true))
	}()

	// The tx was durably persisted, spent, and Locked before the panic. It was
	// never delivered to block assembly (the panic unwound from inside
	// sendToBlockAssembler), so it must stay Locked - exactly as it would on the
	// ordinary sendToBlockAssembler-returns-an-error path.
	txMeta, err := utxoStore.Get(t.Context(), tx.TxIDChainHash())
	require.NoError(t, err)
	require.True(t, txMeta.Locked, "a tx must stay locked when a panic unwinds before it was actually delivered to block assembly")
}

// Under strict lane input, validating a child whose parent record has no lane position fails with a
// processing error before any spend: the parent output stays unspent and the child is not created.
// A parent with a position validates. Real sqlitememory store, through Validate.
func TestValidate_StrictLaneInputParentPosition(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	for _, tc := range []struct {
		name           string
		strict         bool
		parentPosition uint64
		// childStored creates the child before the store has a position source, so a resubmit
		// reads back a record without its own position.
		childStored bool
		wantErr     bool
	}{
		{name: "strict, parent without a position", strict: true, wantErr: true},
		{name: "strict, parent with a position", strict: true, parentPosition: lane.Pack(5, 1)},
		{name: "shadow, parent without a position"},
		{name: "strict, resubmit of a child stored without a position", strict: true, parentPosition: lane.Pack(5, 1), childStored: true, wantErr: true},
		{name: "shadow, resubmit of a child stored without a position", parentPosition: lane.Pack(5, 1), childStored: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			logger := ulogger.NewErrorTestLogger(t)

			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			tSettings.UtxoStore.SetLaneConversionFinished(tc.strict)

			storeURL, err := url.Parse("sqlitememory:///validate_strict_lane_" + strings.NewReplacer(" ", "_", ",", "").Replace(tc.name))
			require.NoError(t, err)

			utxoStore, err := sql.New(ctx, logger, tSettings, storeURL)
			require.NoError(t, err)

			t.Cleanup(func() { _ = utxoStore.Close(ctx) })

			require.NoError(t, utxoStore.SetBlockHeight(123))
			require.NoError(t, utxoStore.SetMedianBlockTime(1700000000))

			opts := []utxostore.CreateOption{utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 1, BlockHeight: 122})}
			if tc.parentPosition != lane.None {
				opts = append(opts, utxostore.WithLanePosition(tc.parentPosition))
			}

			// The parent is created before the store has a position source, so it holds only the
			// position the case names. The source then gives the child's own position.
			_, err = utxoStore.Create(ctx, tests.ParentTx, 122, opts...)
			require.NoError(t, err)

			if tc.childStored {
				_, _, err = utxoStore.SpendAndCreate(ctx, tests.Tx, 123)
				require.NoError(t, err)
			}

			utxoStore.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(5, 2)))

			v := &Validator{
				logger:                        logger,
				settings:                      tSettings,
				txValidator:                   NewTxValidator(logger, tSettings),
				utxoStore:                     utxoStore,
				blockAssembler:                &MockBlockAssemblyStore{},
				stats:                         gocore.NewStat("validator"),
				txmetaKafkaProducerClient:     kafka.NewKafkaAsyncProducerMock(),
				rejectedTxKafkaProducerClient: kafka.NewKafkaAsyncProducerMock(),
			}

			refusal := lane.StrictReasonParentMissing
			if tc.childStored {
				refusal = lane.StrictReasonOwnMissing
			}

			before := lane.StrictRefusals("validator", lane.StrictStoreRead, refusal)

			childMeta, err := v.Validate(ctx, tests.Tx, 123, WithSkipPolicyChecks(true), WithAddTXToBlockAssembly(false))

			if tc.wantErr {
				require.InDelta(t, before+1, lane.StrictRefusals("validator", lane.StrictStoreRead, refusal), 0, "the refusal is counted once")
			}

			if !tc.wantErr {
				require.NoError(t, err)
				require.NotNil(t, childMeta)

				return
			}

			require.Error(t, err)
			require.ErrorIs(t, err, errors.ErrProcessing)
			require.False(t, errors.Is(err, errors.ErrTxInvalid), "a missing position says nothing about the transaction")

			if tc.childStored {
				require.ErrorContains(t, err, "existing transaction")

				return
			}

			for _, input := range tests.Tx.Inputs {
				vout := input.PreviousTxOutIndex

				utxoHash, err := util.UTXOHashFromOutput(tests.ParentTx.TxIDChainHash(), tests.ParentTx.Outputs[vout], vout)
				require.NoError(t, err)

				spendStatus, err := utxoStore.GetSpend(ctx, &utxostore.Spend{TxID: tests.ParentTx.TxIDChainHash(), Vout: vout, UTXOHash: utxoHash})
				require.NoError(t, err)
				require.Nil(t, spendStatus.SpendingData, "the parent output must stay unspent")
			}

			_, err = utxoStore.Get(ctx, tests.Tx.TxIDChainHash(), fields.Fee)
			require.ErrorIs(t, err, errors.ErrTxNotFound, "the child must not be created")
		})
	}
}

// TestValidate_ConsensusRejectsUnconfirmedParent: a tx whose parent exists in
// the UTXO store but has no recorded BlockHeights (i.e. parent UTXO is not yet
// confirmed) must be rejected in consensus mode with
// bad-txns-unconfirmed-input-in-block. Exercises the full path:
// getUtxoBlockHeightAndExtendForParentTx → unconfirmedParentHeight sentinel →
// ScriptVerifierGoBDK.substituteUnconfirmedHeights → BDK MEMPOOL_HEIGHT →
// DoSError(UnconfirmedInputInBlock).
func TestValidate_ConsensusRejectsUnconfirmedParent(t *testing.T) {
	tracing.SetupMockTracer()

	txHex := "010000000000000000ef01febe0cbd7d87d44cbd4b5adac0a5bfcdbd2b672c9113f5d74a6459a2b85569db010000008b48304502207ec38d0a4ef79c3a4286ba3e5a5b6ede1fa678af9242465140d78a901af9e4e0022100c26c377d44b761469cf0bdcdbf4931418f2c5a02ce6b72bbb7af52facd7228c1014104bc9eb4fe4cb53e35df7e7734c4c3cd91c6af7840be80f4a1fff283e2cd6ae8f7713cb263a4590263240e3c01ec36bc603c32281ac08773484dc69b8152e48cecffffffff60b74700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac0230424700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac1027000000000000166a148ac9bdc626352d16e18c26f431e834f9aae30e2800000000"
	tx, err := bt.NewTxFromString(txHex)
	require.NoError(t, err)

	parentTxHex := "010000000000000000ef01154d5d31268f7ea94c80a7bf6de54e47812712feec25c17b8feceb570dfd9daf000000008b4830450220612b3ec065ec2b2a1757d97b7f57fba3c363645355cf6e1a5a1834411e6ab425022100bd071b90d391eb75dc9e2eea8b6774f36bf9c55439a971f0d1f4470b6448aef601410426e4e0654f72721b97a03c8170417c9ddabadcef97fe8ea626176ea62665b55ca2ff485f84df12ddec171e01ee8f9c7472c6c8467b0cf74ae8b3b614ed16cbdbffffffff008a6600000000001976a91429be45311cc66a5a6cc4a42516dbb7c9b126a3c188ac0280841e00000000001976a914996ed5e55d68aef653c85339f83873fac1321f0788ac60b74700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac00000000"
	parentTx, err := bt.NewTxFromString(parentTxHex)
	require.NoError(t, err)

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams = &chaincfg.MainNetParams

	utxoStoreURL, err := url.Parse("sqlitememory:///test_t13_consensus_reject")
	require.NoError(t, err)
	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	_ = utxoStore.SetBlockHeight(257727)
	_ = utxoStore.SetMedianBlockTime(uint32(time.Now().Unix())) //nolint:gosec

	// Create the parent WITHOUT WithMinedBlockInfo so its BlockHeights stays
	// empty — this is the "parent UTXO not yet confirmed" case under test.
	_, err = utxoStore.Create(ctx, parentTx, 257726)
	require.NoError(t, err)

	initPrometheusMetrics()

	v := &Validator{
		logger:                        logger,
		settings:                      tSettings,
		txValidator:                   NewTxValidator(logger, tSettings),
		utxoStore:                     utxoStore,
		blockAssembler:                &MockBlockAssemblyStore{},
		stats:                         gocore.NewStat("validator"),
		txmetaKafkaProducerClient:     kafka.NewKafkaAsyncProducerMock(),
		rejectedTxKafkaProducerClient: kafka.NewKafkaAsyncProducerMock(),
	}

	txMetaData, err := v.Validate(t.Context(), tx, 257727, WithSkipPolicyChecks(true))
	require.Error(t, err)
	require.Nil(t, txMetaData)
	require.Contains(t, err.Error(), "bad-txns-unconfirmed-input-in-block",
		"consensus-mode validation must surface the BDK UnconfirmedInputInBlock rejection for unconfirmed parents")
}

// TestValidate_ConsensusAcceptsUnconfirmedParentAtCandidateHeight is the
// accept-counterpart of TestValidate_ConsensusRejectsUnconfirmedParent and
// the validator-level regression for the legacy-sync wedge at testnet
// 1730003: same fixtures, same unconfirmed parent (BlockHeights empty in the
// UTXO store), but WithUnconfirmedParentsAtCandidateHeight(true) — the option
// the legacy CheckSubtreeFromBlock branch sets — resolves the sentinel to the
// candidate height. Runs the real TxValidator + GoBDK end to end: proves BDK
// accepts the child once the parent resolves at the candidate height instead
// of translating the sentinel to MEMPOOL_HEIGHT.
func TestValidate_ConsensusAcceptsUnconfirmedParentAtCandidateHeight(t *testing.T) {
	tracing.SetupMockTracer()

	txHex := "010000000000000000ef01febe0cbd7d87d44cbd4b5adac0a5bfcdbd2b672c9113f5d74a6459a2b85569db010000008b48304502207ec38d0a4ef79c3a4286ba3e5a5b6ede1fa678af9242465140d78a901af9e4e0022100c26c377d44b761469cf0bdcdbf4931418f2c5a02ce6b72bbb7af52facd7228c1014104bc9eb4fe4cb53e35df7e7734c4c3cd91c6af7840be80f4a1fff283e2cd6ae8f7713cb263a4590263240e3c01ec36bc603c32281ac08773484dc69b8152e48cecffffffff60b74700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac0230424700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac1027000000000000166a148ac9bdc626352d16e18c26f431e834f9aae30e2800000000"
	tx, err := bt.NewTxFromString(txHex)
	require.NoError(t, err)

	parentTxHex := "010000000000000000ef01154d5d31268f7ea94c80a7bf6de54e47812712feec25c17b8feceb570dfd9daf000000008b4830450220612b3ec065ec2b2a1757d97b7f57fba3c363645355cf6e1a5a1834411e6ab425022100bd071b90d391eb75dc9e2eea8b6774f36bf9c55439a971f0d1f4470b6448aef601410426e4e0654f72721b97a03c8170417c9ddabadcef97fe8ea626176ea62665b55ca2ff485f84df12ddec171e01ee8f9c7472c6c8467b0cf74ae8b3b614ed16cbdbffffffff008a6600000000001976a91429be45311cc66a5a6cc4a42516dbb7c9b126a3c188ac0280841e00000000001976a914996ed5e55d68aef653c85339f83873fac1321f0788ac60b74700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac00000000"
	parentTx, err := bt.NewTxFromString(parentTxHex)
	require.NoError(t, err)

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams = &chaincfg.MainNetParams

	utxoStoreURL, err := url.Parse("sqlitememory:///test_t13_consensus_accept_hinted")
	require.NoError(t, err)
	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	_ = utxoStore.SetBlockHeight(257727)
	_ = utxoStore.SetMedianBlockTime(uint32(time.Now().Unix())) //nolint:gosec

	// Parent created WITHOUT WithMinedBlockInfo — BlockHeights stays empty,
	// identical to the reject test. Only the option below differs.
	_, err = utxoStore.Create(ctx, parentTx, 257726)
	require.NoError(t, err)

	initPrometheusMetrics()

	v := &Validator{
		logger:                        logger,
		settings:                      tSettings,
		txValidator:                   NewTxValidator(logger, tSettings),
		utxoStore:                     utxoStore,
		blockAssembler:                &MockBlockAssemblyStore{},
		stats:                         gocore.NewStat("validator"),
		txmetaKafkaProducerClient:     kafka.NewKafkaAsyncProducerMock(),
		rejectedTxKafkaProducerClient: kafka.NewKafkaAsyncProducerMock(),
	}

	// The flag is compatible with block assembly enabled (the legacy branch
	// sets it in every FSM state, including RUNNING where assembly stays on);
	// assembly is disabled here only because the test scenario mirrors the
	// catch-up (CATCHINGBLOCKS) deployment state.
	txMetaData, err := v.Validate(t.Context(), tx, 257727,
		WithSkipPolicyChecks(true),
		WithUnconfirmedParentsAtCandidateHeight(true),
		WithAddTXToBlockAssembly(false),
	)
	require.NoError(t, err,
		"with UnconfirmedParentsAtCandidateHeight, consensus-mode validation must accept a child of an unconfirmed same-block parent")
	require.NotNil(t, txMetaData)

	// Side-effect contract (deliberate, pinned here so it stays documented):
	// tx-level blessing mutates the store BEFORE any block-level membership
	// verdict. From the validator's perspective this scenario is identical to
	// an external floater (a parent that is unconfirmed and NOT in the block)
	// — membership is only decided later by block validation's
	// checkParentsExistOnChain, which returns BlockIncompleteError for an
	// unmined parent (pinned in model/Block_test.go "parent has no block ID")
	// so the block is never accepted while the floater stays unmined. The
	// store state left behind is exactly what a policy-mode mempool-chain
	// admission of the same txs would produce, and is handled by the same
	// unmined-tx cleanup machinery:
	//   - the child's meta exists, unmined (no BlockIDs / BlockHeights yet)
	//   - the parent's spent output records the child as its spender
	childMeta, err := utxoStore.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.BlockHeights)
	require.NoError(t, err)
	require.Empty(t, childMeta.BlockIDs, "blessed child must be unmined until block acceptance")
	require.Empty(t, childMeta.BlockHeights, "blessed child must be unmined until block acceptance")

	spentVout := tx.Inputs[0].PreviousTxOutIndex
	parentUtxoHash, err := util.UTXOHashFromOutput(parentTx.TxIDChainHash(), parentTx.Outputs[spentVout], spentVout)
	require.NoError(t, err)

	spendStatus, err := utxoStore.GetSpend(ctx, &utxostore.Spend{
		TxID:     parentTx.TxIDChainHash(),
		Vout:     spentVout,
		UTXOHash: parentUtxoHash,
	})
	require.NoError(t, err)
	require.NotNil(t, spendStatus.SpendingData, "parent output must be marked spent by the blessed child")
	require.Equal(t, *tx.TxIDChainHash(), *spendStatus.SpendingData.TxID)
}

func TestValidateTx4da809a914526f0c4770ea19b5f25f89e9acf82a4184e86a0a3ae8ad250e3b80(t *testing.T) {
	initPrometheusMetrics()

	// [height 257727] tx 4da809a914526f0c4770ea19b5f25f89e9acf82a4184e86a0a3ae8ad250e3b80 failed validation: arc error 463: transaction output 1 has non 0 value op return
	txid := "4da809a914526f0c4770ea19b5f25f89e9acf82a4184e86a0a3ae8ad250e3b80"
	tx, err := bt.NewTxFromString("010000000000000000ef01febe0cbd7d87d44cbd4b5adac0a5bfcdbd2b672c9113f5d74a6459a2b85569db010000008b48304502207ec38d0a4ef79c3a4286ba3e5a5b6ede1fa678af9242465140d78a901af9e4e0022100c26c377d44b761469cf0bdcdbf4931418f2c5a02ce6b72bbb7af52facd7228c1014104bc9eb4fe4cb53e35df7e7734c4c3cd91c6af7840be80f4a1fff283e2cd6ae8f7713cb263a4590263240e3c01ec36bc603c32281ac08773484dc69b8152e48cecffffffff60b74700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac0230424700000000001976a9148ac9bdc626352d16e18c26f431e834f9aae30e2888ac1027000000000000166a148ac9bdc626352d16e18c26f431e834f9aae30e2800000000")
	require.NoError(t, err)
	assert.Equal(t, txid, tx.TxID())

	height := uint32(257727)
	utxos := []uint32{253237}

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams, _ = chaincfg.GetChainParams("mainnet")

	v := &Validator{
		txValidator: NewTxValidator(
			ulogger.TestLogger{},
			tSettings,
		),
	}

	ctx := context.Background()

	ctx, _, endSpan := tracing.Tracer("validator").Start(ctx, "Test")
	defer endSpan()

	err = v.validateTransaction(ctx, tx, height, utxos, &Options{SkipPolicyChecks: true})
	require.NoError(t, err)
}

func TestValidateTxda47bd83967d81f3cf6520f4ff81b3b6c4797bfe7ac2b5969aedbf01a840cda6(t *testing.T) {
	initPrometheusMetrics()

	// [height 249976] tx da47bd83967d81f3cf6520f4ff81b3b6c4797bfe7ac2b5969aedbf01a840cda6 failed validation: transaction input 2 unlocking script is not push only
	txid := "da47bd83967d81f3cf6520f4ff81b3b6c4797bfe7ac2b5969aedbf01a840cda6"
	tx, err := bt.NewTxFromString("010000000000000000ef03fe1a25c8774c1e827f9ebdae731fe609ff159d6f7c15094e1d467a99a01e03100000000002012affffffffa086010000000000018253a080075d834402e916390940782236b29d23db6f52dfc940a12b3eff99159c0000000000ffffffffa086010000000000100f5468616e6b7320456c69676975732161e4ed95239756bbb98d11dcf973146be0c17cc1cc94340deb8bc4d44cd88e92000000000a516352676a675168948cffffffff40548900000000000763516751676a680220aa4400000000001976a9149bc0bbdd3024da4d0c38ed1aecf5c68dd1d3fa1288ac20aa4400000000001976a914169ff4804fd6596deb974f360c21584aa1e19c9788ac00000000")
	require.NoError(t, err)
	assert.Equal(t, txid, tx.TxID())

	height := uint32(249976)
	utxos := []uint32{249957, 249957, 249957}

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams, _ = chaincfg.GetChainParams("mainnet")

	v := &Validator{
		txValidator: NewTxValidator(ulogger.TestLogger{}, tSettings),
	}

	ctx := context.Background()

	ctx, _, endSpan := tracing.Tracer("validator").Start(ctx, "Test")
	defer endSpan()

	err = v.validateTransaction(ctx, tx, height, utxos, &Options{SkipPolicyChecks: true})
	require.NoError(t, err)
}

func TestValidateTx956685dffd466d3051c8372c4f3bdf0e061775ed054d7e8f0bc5695ca747d604(t *testing.T) {
	initPrometheusMetrics()

	// height 229369] tx 956685dffd466d3051c8372c4f3bdf0e061775ed054d7e8f0bc5695ca747d604 failed validation: arc error 462: transaction input total satoshis cannot be zero
	txid := "956685dffd466d3051c8372c4f3bdf0e061775ed054d7e8f0bc5695ca747d604"
	tx, err := bt.NewTxFromString("010000000000000000ef015400c3490d91f3f742e73e81bc37dfca4f24f9a73a17c90ccab3012ddbc795bb000000008a473044022006a960f73ea637af867f69ed69edd291bee1d6daec241649caf909fb864dcd3b022011c82189c4a3379aba85fdb907d341db8067e426d7660fbba05c12fa370fa8aa0141048e69627b4807fe4ab00002a01c4a26a50d558cce969708e75dc5bfb345bbe92f06082757c85cbcac4ff0bbb91e221c59d3f9e675125da07e8110fd7d9b0ab6eeffffffff00000000000000001976a9146f9e896bb7cd9d27ca5b18c3ec9587ff0be7895188ac0100000000000000001976a9144477154cba7f0474a578fe734e00bd60513fbab588ac00000000")
	require.NoError(t, err)
	assert.Equal(t, txid, tx.TxID())

	var height uint32 = 229369

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams, _ = chaincfg.GetChainParams("mainnet")
	tSettings.Policy.MinMiningTxFee = 0

	v := &Validator{
		txValidator: NewTxValidator(ulogger.TestLogger{}, tSettings),
	}

	ctx := context.Background()

	ctx, _, endSpan := tracing.Tracer("validator").Start(ctx, "Test")
	defer endSpan()

	err = v.validateTransaction(ctx, tx, height, []uint32{height}, &Options{SkipPolicyChecks: true})
	require.NoError(t, err)
}

func TestValidateTx7f4244335dec8d941e3fc1847ac3d020fac9347a0c0335294bf56ede8aa5840f(t *testing.T) {
	initPrometheusMetrics()

	// Testnet [height 1553037] tx 7f4244335dec8d941e3fc1847ac3d020fac9347a0c0335294bf56ede8aa5840f
	txid := "7f4244335dec8d941e3fc1847ac3d020fac9347a0c0335294bf56ede8aa5840f"
	tx, err := bt.NewTxFromString("010000000000000000ef02ace09f3a7c70c37abc89fcbfc8bcbc74524b210ad75868341c8339f4f241eb06000000000160ffffffff0100000000000000fd860b264b5341412d314d2076302e3161736d0a7777772e746f6b656e6f766174652e636f6d0a0a0a0a757661608763616a6853795379517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f75816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b817f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7ea87801697f77527f7c7f587f7c815188547f7c83697c517f7c76014c9f6476014c8763755167014d8852687f7c687f7c76264b5341412d314d2076302e3161736d0a7777772e746f6b656e6f766174652e636f6d0a0a0a0a8763757b207db001ff1daaf52a399624a358e30a645d4c9eb9a1fbd77d019907618fb4610588756c756c6c6c6c6c6c76074b5341412d314d886c6c6c6c7604474d4558886c756c76055452414445886c756c756c751f546f6b656e6f766174652068617665206372656174656420612074657374207c7e42206576656e7420666f7220474d45582e2054686973207472616465206973206265696e67206d616e616765642062793a0a427579657220637573746f6469616e3a207e5a7a7a607c827b7d9f637c0820202020202020207e7c7f677f68757e0c0a7573696e67206b65793a207e59797e423032303130323033303430353036303730383039313031313132313331343135313631373138313932303231323232333234323532363237323832393330333133327e587a607c827b7d9f637c0820202020202020207e7c7f677f68757e170a616e640a53656c6c657220637573746f6469616e3a207e577a7e10456c617320636172626f6e20202020207e537a7e0d0a7573696e67206b6579203a207e547a76074b5341412d314d887e423032313833313039386135313533643635653335363361343630333661646265636638613564313736336164343236303133363838396336346465343531333061647e537a7e090a0a666f72202020207e7c7e1e0a0a546869732074726164652077617320636f6e6669726d6564206174207e787e9b20616e642068617320612032346820736574746c656d656e7420706572696f642e0a54686520736574746c656d656e7420616374696f6e2063616e206265207472696767657265642062792061207369676e61747572652066726f6d2074686520546f6b656e6f76617465207465737420637573746f6479206c656467657220616e792074696d65206166746572206d69646e69676874206f6e207e7c7f517f527f517f527f517f527f517f537f7c6b7e7c6b7e7c6b7e7c6b7e7c547f517f527f517f6b7c6b7e7c6b7e07543a3a2e5a2d2d886c517f517f517f0130947c0130945a95937c013094016495937c01309402e80395936c517f0130947c0130945a95936c517f0130947c0130945a95936c02303094517f6e815a9f698152a1697c5a959302100e956c02303094517f6e815a9f6981569f697c5a9593013c95936c02303094517f6e815a9f6981569f697c815a9593936c0330303094527f815a9f69517f815a9f69815a9f697c727b7c8c76637c011f937c8c6876637c011c937c8c6876637c011f937c8c6876637c011e937c8c6876637c011f937c8c6876637c011e937c8c6876637c011f937c8c6876637c011f937c8c6876637c011e937c8c6876637c011f937c8c6863011e93687c02e407947654967c549776647b76013ca0638b68677b8b687c026d0195937c02b50595025547939303805101957d937c0380510193760380510196025547947602b505967c02b505977c54957c76026e01a1648c6876026d01967b9302e407937c026d019776011fa163517c0067011f9468766378549763011c67011d686ea16377527c0067946868766376011fa163537c0067011f946868766376011ea163547c0067011e946868766376011fa163557c0067011f946868766376011ea163567c0067011e946868766376011fa163577c0067011f946868766376011fa163587c0067011f946868766376011ea163597c0067011e946868766376011fa1635a7c0067011f946868766376011ea1635b7c0067011e94686876635c7c0068757b7602e803960130937c7602e803970164960130937c760164975a960130937c5a970130937e7e7e012d7e7b765a960130937c5a970130937e7e012d7e7c765a960130937c5a970130937e7e7b7c7e482e0a0a466f72206d6f726520696e666f726d6174696f6e207365653a2068747470733a2f2f726563656970747669657765722e746f6b656e6f766174652e636f6d2f74726164652f7e7b7e4f0a4b5341412d314d2056657273696f6e3a20302e310a54686973207472616465206973207265636f72646564206f6e2074686520546f6b656e6f76617465207472616465206c65646765722e0a0a0a7e827c7e527a7e82090100000000000000fd7c7e7c7e6777527a20479896769e7aef3cdf4e64de14a3ec9f0a0ccb13227e8186597280311135cfcb8801667f77607f5c7f7701427f01177f77607f5d7f7701427f567f77517f7701197f02d5007f775a7f4c4c54686973207472616e73616374696f6e20697320616e2061636b6e6f776c656467656d656e742062792074686520546f6b656e6f76617465207465737420637573746f6469616e20666f7220557a6c607c827b7d9f637c0820202020202020207e7c7f677f687578887e1e200a686173207369676e6564207573696e67207075626c6963206b6579207e54797e120a746861742064656c6976657279206f66207e537a7e1c0a746f207468652062757965722076696120637573746f6469616e207e547a7e0b0a7573696e67206b6579207e537a7e1b0a69732061626c6520746f2070726f6365656420746f6461792c207e52797e7c7e827c7e014d7c7e090000000000000000fd7c7e68aa537a01207f7b7b88547f757c547f517f527f517f777b7502303094517f817c815a95937c0230309481517f7c815a95937b0330303094517f517f517f817c815a95937c81016495937c8102e80395937c7b7c8c76637c011f937c8c6876637c011c937c8c6876637c011f937c8c6876637c011e937c8c6876637c011f937c8c6876637c011e937c8c6876637c011f937c8c6876637c011f937c8c6876637c011e937c8c6876637c011f937c8c6863011e93687c02e407947654967c549776647b76013ca0638b68677b8b687c026d0195937c02b5059502554793930380510195a27baa517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e01007e8100011f80517e9321414136d08c5ed2bf3ba048afe6dcaebafeffffffffffffffffffffffffffffff007d5296789f637897785296789f639467776867776876927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e827c7e23022079be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798027c7e827c7e01307c7e01c27e2102b405d7f0322a89d0f9f3a98e6f938fdc1c969a8d1382a2bf66a71ae74a1e83b0adab6d51bd9ee9fd08f78288f3362f9c31e13f3058b878993c6f1404c7ac2190495e00b84e02000000fffffffff4010000000000000151010100000000000000fd870b264b5341412d314d2076302e3161736d0a7777772e746f6b656e6f766174652e636f6d0a0a0a0a757661608763616a6853795379517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f75816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b816b817f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f6c7f7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7e7c6b7ea8527901697f77527f7c7f587f7c815188547f7c83697c517f7c76014c9f6476014c8763755167014d8852687f7c687f7c76264b5341412d314d2076302e3161736d0a7777772e746f6b656e6f766174652e636f6d0a0a0a0a8763757b207db001ff1daaf52a399624a358e30a645d4c9eb9a1fbd77d019907618fb4610588756c756c6c6c6c6c6c76074b5341412d314d886c6c6c6c7604474d4558886c756c76055452414445886c756c756c751f546f6b656e6f766174652068617665206372656174656420612074657374207c7e42206576656e7420666f7220474d45582e2054686973207472616465206973206265696e67206d616e616765642062793a0a427579657220637573746f6469616e3a207e5a7a7a607c827b7d9f637c0820202020202020207e7c7f677f68757e0c0a7573696e67206b65793a207e59797e423032303130323033303430353036303730383039313031313132313331343135313631373138313932303231323232333234323532363237323832393330333133327e587a607c827b7d9f637c0820202020202020207e7c7f677f68757e170a616e640a53656c6c657220637573746f6469616e3a207e577a7e10456c617320636172626f6e20202020207e537a7e0d0a7573696e67206b6579203a207e547a76074b5341412d314d887e423032313833313039386135313533643635653335363361343630333661646265636638613564313736336164343236303133363838396336346465343531333061647e537a7e090a0a666f72202020207e7c7e1e0a0a546869732074726164652077617320636f6e6669726d6564206174207e787e9b20616e642068617320612032346820736574746c656d656e7420706572696f642e0a54686520736574746c656d656e7420616374696f6e2063616e206265207472696767657265642062792061207369676e61747572652066726f6d2074686520546f6b656e6f76617465207465737420637573746f6479206c656467657220616e792074696d65206166746572206d69646e69676874206f6e207e7c7f517f527f517f527f517f527f517f537f7c6b7e7c6b7e7c6b7e7c6b7e7c547f517f527f517f6b7c6b7e7c6b7e07543a3a2e5a2d2d886c517f517f517f0130947c0130945a95937c013094016495937c01309402e80395936c517f0130947c0130945a95936c517f0130947c0130945a95936c02303094517f6e815a9f698152a1697c5a959302100e956c02303094517f6e815a9f6981569f697c5a9593013c95936c02303094517f6e815a9f6981569f697c815a9593936c0330303094527f815a9f69517f815a9f69815a9f697c727b7c8c76637c011f937c8c6876637c011c937c8c6876637c011f937c8c6876637c011e937c8c6876637c011f937c8c6876637c011e937c8c6876637c011f937c8c6876637c011f937c8c6876637c011e937c8c6876637c011f937c8c6863011e93687c02e407947654967c549776647b76013ca0638b68677b8b687c026d0195937c02b50595025547939303805101957d937c0380510193760380510196025547947602b505967c02b505977c54957c76026e01a1648c6876026d01967b9302e407937c026d019776011fa163517c0067011f9468766378549763011c67011d686ea16377527c0067946868766376011fa163537c0067011f946868766376011ea163547c0067011e946868766376011fa163557c0067011f946868766376011ea163567c0067011e946868766376011fa163577c0067011f946868766376011fa163587c0067011f946868766376011ea163597c0067011e946868766376011fa1635a7c0067011f946868766376011ea1635b7c0067011e94686876635c7c0068757b7602e803960130937c7602e803970164960130937c760164975a960130937c5a970130937e7e7e012d7e7b765a960130937c5a970130937e7e012d7e7c765a960130937c5a970130937e7e7b7c7e482e0a0a466f72206d6f726520696e666f726d6174696f6e207365653a2068747470733a2f2f726563656970747669657765722e746f6b656e6f766174652e636f6d2f74726164652f7e7b7e4f0a4b5341412d314d2056657273696f6e3a20302e310a54686973207472616465206973207265636f72646564206f6e2074686520546f6b656e6f76617465207472616465206c65646765722e0a0a0a7e827c7e527a7e82090100000000000000fd7c7e7c7e6777527a20479896769e7aef3cdf4e64de14a3ec9f0a0ccb13227e8186597280311135cfcb8801667f77607f5c7f7701427f01177f77607f5d7f7701427f567f77517f7701197f02d5007f775a7f4c4c54686973207472616e73616374696f6e20697320616e2061636b6e6f776c656467656d656e742062792074686520546f6b656e6f76617465207465737420637573746f6469616e20666f7220557a6c607c827b7d9f637c0820202020202020207e7c7f677f687578887e1e200a686173207369676e6564207573696e67207075626c6963206b6579207e54797e120a746861742064656c6976657279206f66207e537a7e1c0a746f207468652062757965722076696120637573746f6469616e207e547a7e0b0a7573696e67206b6579207e537a7e1b0a69732061626c6520746f2070726f6365656420746f6461792c207e52797e7c7e827c7e014d7c7e090000000000000000fd7c7e68aa537a01207f7b7b88547f757c547f517f527f517f777b7502303094517f817c815a95937c0230309481517f7c815a95937b0330303094517f517f517f817c815a95937c81016495937c8102e80395937c7b7c8c76637c011f937c8c6876637c011c937c8c6876637c011f937c8c6876637c011e937c8c6876637c011f937c8c6876637c011e937c8c6876637c011f937c8c6876637c011f937c8c6876637c011e937c8c6876637c011f937c8c6863011e93687c02e407947654967c549776647b76013ca0638b68677b8b687c026d0195937c02b5059502554793930380510195a27baa517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f517f7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e01007e8100011f80517e9321414136d08c5ed2bf3ba048afe6dcaebafeffffffffffffffffffffffffffffff007d5296789f637897785296789f639467776867776876927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f76927f7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e7c7e827c7e23022079be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798027c7e827c7e01307c7e01c27e2102b405d7f0322a89d0f9f3a98e6f938fdc1c969a8d1382a2bf66a71ae74a1e83b0adab6d5100000000")
	require.NoError(t, err)
	assert.Equal(t, txid, tx.TxID())

	var height uint32 = 1553037

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams, _ = chaincfg.GetChainParams("testnet")

	v := &Validator{
		txValidator: NewTxValidator(ulogger.TestLogger{}, tSettings),
	}

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	err = v.validateTransaction(ctx, tx, height, []uint32{1553030, 1550102}, &Options{SkipPolicyChecks: true})
	require.NoError(t, err)
}

// func TestValidateTxdad5ecab132387e8e9b4e0330910c71930e637d840a5818eb92928668e52bbe5(t *testing.T) {
// 	initPrometheusMetrics()

// 	// [BLOCK][00000000000005a493a0720037aa5ff71c8f25ef36c51bfddcff7ae91bf48bf7] error extracting coinbase height: %!w(MISSING): 61: the coinbase signature script must start with the serialized block height
// 	txid := "dad5ecab132387e8e9b4e0330910c71930e637d840a5818eb92928668e52bbe5"
// 	tx, err := bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff33fabe6d6da722619098d70f00c6766cf515725d8b83194469797f756d2e39c75e469c70d60100000000000000062f503253482fffffffffcfa7da0700000000001976a9142ce4bc0302990935f84afca3ae1a0fc8877953a788ac60dc0700000000001976a9147c3ddd3ff49f2c0565aecbec80476fb00cee3edf88acb53a0800000000001976a914677085ab0ad5edab1ae1609858a32b95d36c866488aca18e0800000000001976a91474c2105825da113e5a21fde9b0d557eb3e6185f988ac55a70800000000001976a914eb24b0a111784ae67d465509cd852140ba66eb2888ac052b0900000000001976a914e7639725ba2925155a3bb2987268ad57236c59e988acf5640900000000001976a9145a312a517cd74b094561f78bdcd268ea46cd9c9188ac3f970900000000001976a91458a08ccf0fb238718d3904714000b17a81f0060d88acc2031000000000001976a914006e5858de7a93f56c168e77e2acc273fa09ce8288aca78f1000000000001976a914cf70f86013e29f133fdcc3c602e034338a19a90d88acf2a41000000000001976a914e0bd337faa5e94981d19fda04d9d1b8713b9809a88ac20dc1000000000001976a914482abbed049cf6fac24de223002510ffc38413e388ac830c1100000000001976a91491bf8d466b9803625bd48ac340bedd79e207ab5788ace9191100000000001976a91403dd220097e6be6676ee974cac5b3f458fdf051088ac41221200000000001976a9140f198b4b4a80e33f0d186d370dab582aef4a2a5d88ac9d351900000000001976a9144b47eb499f82d9c6927c93d63937332ca2cd602a88ac1d5e1900000000001976a91486a1c0a9f1157f084cda0920b3561ac495a525bc88acc8ff1900000000001976a9142ff545d2b6440d9029c7a1303fd212dcb52f43cd88ac9f181a00000000001976a914e2aa191e9b0279b2203759b88eec218778bb905f88ac98e61a00000000001976a914adfc4367b204d75386c83775e97164b987d9297d88ac67ba2000000000001976a91418a99959bce205725051f5ead31c4b88379a4fcb88ac62cb2000000000001976a9141dc79b2c61ba9e2381fedb4a63f54ea8cf950fc888ac65e22000000000001976a914e295305eb7e0a8e86f79fd0c5125a1b5c44c6aa588ac52622100000000001976a914ab15c53ced26f585c651f5ac28f006533fbdfb9288ac45052300000000001976a914a26b7247c5792672787e661c4b8fb629c97b83ae88ac92102300000000001976a914dced5af0a68dd47868205ad2067e92d98ea404de88aca1b72300000000001976a9141fa35cac70662f25661512847857999a00ce658f88aca5cb2300000000001976a914336d7d0d979311d9e9a3030cacb096d1a3845a0988acafd72300000000001976a91422636bf2ed0a6cf7b0e0fe2262bc30d50aaaaecf88ac15522600000000001976a91455f59189c3ce1c01a3833d088548bbb4c0364bf688acb81f2900000000001976a914f1f630e1649d4c90b6e9731bfb5c9170e8e7853788acf9f82900000000001976a914161199f7bbed0222b94d03dcdd24b15a705f5f1188ac1bba2a00000000001976a91438458f419b21b7ca10e0d6e7fefc85a523142bf388ac45ef2b00000000001976a91409c11b45c26ebef128252033da7605ff23684cca88acbdba3000000000001976a91407f021706161902974f6d62eec4612a77ceed20a88ac821f3100000000001976a9146f8c32f2c4147e0df5341d5adc58aa3cea1197f588ac0d1b3200000000001976a9141f91d93c73bbbd2506d3a0897d127c5de539fbe088ac62363200000000001976a9147f829605652e03ae9eeb8c37f8f2eb067192efd288ac3fc33200000000001976a91406346c4a74b9ba1526b92d50d016205e985fdab088ace9853300000000001976a914c759eb303f3ac4816da9efb71cbfb7bead3c316c88acb7ca3400000000001976a914a1e3eaba6014b21ad41c787a56591b7d952d716788acb0483600000000001976a9147c651c6877484d6ae06cf431cc5913f25a680a6088acbd1b3900000000001976a91497e95d5f876b8091824df8f93b564a70649607b688acd3523b00000000001976a91490ea32f17da5f97879bf02c5a228fa39645f7d9088acf73e3d00000000001976a914fd20b8cc38caf437312b5ecfdc9bb5fd5b0b271888ac22403d00000000001976a914c3a2f3551409af20a481ecfdb03fd2e3848343d588ac538c3d00000000001976a914cf2013b84b2fdae45d89554268635a76a4f0e8b988ac54ed3d00000000001976a914f19595088875fe2c80a118e4c7e24a82370cfd8e88ac99153e00000000001976a914bd947691320e51efb5db70cb70ec78d12840153988ac4eea3e00000000001976a91408d0008497c7d48e222699e1b38b663e9531849e88ac6e383f00000000001976a914ae84e741f3242a9e211bc36ceebcecff23aaea8c88ac8deb4100000000001976a914e10542ae9e9513fa89b35ae85d3c5c05f5aed95888ac13884200000000001976a914a33e478d9859f0a1c67f63ad0664c7124dacbb5f88acb62d4300000000001976a9141dfd861550dc47711a83a8ae2149df95be229e5688acc34d4300000000001976a914b8b755603d7c9e683b977671ecbeb79241ffcd8988ac12564300000000001976a9140a57e95b1bf862cf3c03b1c12e602f0442ba71fb88acf37f4300000000001976a91454a22bab38b27589d32e2b9c8c2428905dc1702c88acc04f4500000000001976a9145f604b9bbf6ff99bf0a4da8976d093ddbad5e79088ac7d254600000000001976a9143e9e24b602b382961357ed807eda5445d080678488ace05b4600000000001976a9148012d70eea0df45f2138f39bb20db8c60a2a421788ac72154700000000001976a914d82c42385a8383eb49d16674ac52dff8cbbc8c1b88ac38904700000000001976a914e349adcc7bab6e87ef16b7980c052c893c40e98588acc6434900000000001976a914345281ac54380e98ec5001ecfaea019600da68ba88ac29304a00000000001976a91433c1b0a94ee653f820adc8a0ebb46f3e03b9787c88ac02274b00000000001976a914711081cae27af99f99373efa25ae4f64c6ef6ba788ac2bb84b00000000001976a9145c7aa6fee64734943022d863c50525ba0caccab088ace6694c00000000001976a914195146c454bb21d4beba91b9bcc917bd957a39a388acd3a74c00000000001976a914d7d8ffdac53afd1bc3e1d7d20b29c4190f546d3d88ac1bd34c00000000001976a91450b4b36a79926000b7639779b2e6983c7bd7663588ac33224d00000000001976a9141dc3351755df6f0de6dedefd7c6cf2e4b435795888ac409f4e00000000001976a914ff85800ad6297e8ce459a04f6746477dd01f570b88acaeac4e00000000001976a914e7f1b2240b9e590980cf9958b2fa82c7ef06edd988aca7fa5500000000001976a9147487fe51c0a6a2188317835d21ada968ffb2e35688ac1cdd5600000000001976a914754f36491050c2cc39925b15182e0af97c9f724c88acef975700000000001976a9140676d03b8b826effc748a062241fd861f4fab58388ac00485b00000000001976a9147e1ce11b9186cf0ef3cd6f95cd0c085875e4715c88ac18895b00000000001976a9147ae1dcf9f1d50785536ea8198b188d73804a78e088acacb75b00000000001976a91469f3c972ba4798b4e715a9ac551e827eac806eb288acf6c05e00000000001976a9147fcc2253397dcf99e698167d18904a06e57e0dd588ac26b26000000000001976a91491827adef9de1adf76225769dbffd946893fa33188acd95c6100000000001976a9141d15c59d7e2a423518da141027047d15462f3c9988acd1916400000000001976a914669a712c3073b70b009357f239d32c99e79a431d88ac8bed6400000000001976a914237c5b18b794fe15036b4d61cb89f650e7bb1bf188ac7ef46500000000001976a91416e90674cf5a97d4726b80932ce186c989da9f7d88ace2426600000000001976a9140382de4d788d215ff9b90fe587dcb61f1069528688ac2a296700000000001976a9145479d3a0114c8cddf9db7a9968c2080310099b5188acfcc46800000000001976a914e69f755fcbb511cfc0d12722c3186e18f3ce589688ac4d786c00000000001976a914c5a09a8e77c60888a127f03f27a50ca1101bae8f88ac91246d00000000001976a91436a5289cb68303ef16c92eff57170af92baf4e7088ac9cd16d00000000001976a91466e1c71eec5d8b98932176c25d6f8704483303ad88ac853a6e00000000001976a9140ddcabcf7f2ad748bbc2ee205e55d9c2c9aa79f888acd5c27100000000001976a9146a98b950eaf4683ac1e738890b6a26ad8870b76888aceade7100000000001976a9144ff8472b4bf4482dd19dd530e8f6bae3c337241b88ac5b997600000000001976a91421bd2c39039c8d2fbee1bd069105de8599d9c26f88acc69d7900000000001976a91431029f074bd861c8f236c1c0adf1ae855680830488acc5a87e00000000001976a9146f7b51c376fd6dea8edb2007d049f60bb6071a1488ac9c368000000000001976a914d1b47911a42a2d1c4d26c42a1b94ba626780e86288ac4b278200000000001976a914580d858c05806ce0a0c4d5c725fe70f95aeeee0688acb7f38200000000001976a914c52c18005c5773e5b513aadc31c8a1fed3fe7ad588ac78518600000000001976a914c008f4c184c98d0647002af1bd47511a4017dbd488ac0eaa8700000000001976a914e1fe17adaba3338ec693468fc797662b005deb6088acee7c8800000000001976a914093064e56638d7d2b7f122d073f36f2adbddae3988acac7e8800000000001976a9145d79c60441d02be3fe14028982be5ded8b8f283f88ac93a68800000000001976a914069c0fe194b28e2dcb5d259fe358e7ed93ef723c88ac37f18800000000001976a91483aa26f9c40165c65a7087157ce153ee063a295788ac69468a00000000001976a9142c7de0b3d2d0557da88435e95fad0ed78ebd280b88ac47cc8d00000000001976a9140cb6f1c0e7e968a543379bb5ce61d388c127a94488ac09a98f00000000001976a914625bffc6c22886c997cc87c8384a5c874e0a3f8b88acb6659100000000001976a91495d69476ecd7c53639097cc1258df7a12669efc288ac5f549400000000001976a91428846a2ab65473d7d42723fdcaad02c15dff5b1c88ac037e9c00000000001976a9148c9360e25a76046c63816a38476253821850035588ace1b9a400000000001976a914dd7a879a2330eaddbff7ca726c4f35442e9ba3fd88ac476daa00000000001976a914e42684e3f0797bb2c126cada06532eb3042d1bbe88ac7418af00000000001976a9144a26821fb905593af5dd4d59d3e60d23dfe2a56c88acd1adb200000000001976a9145f403767b993718e333a14e99dd36d85f7420ddc88acaf69b500000000001976a914509341b5913426c95a82c45522d723bd0994b17688acfdbcb500000000001976a914309467cf0306dd5a9d782132ae020215cc6a3e7e88acf926b700000000001976a9147f92bc474f4d80ac06c8f02d57915bf550c8447b88acd6a4ba00000000001976a914e205b664ff00fd8be0a78cbee242d60f83af69e188acf0bbbb00000000001976a91404a64323ddc9c0385aaeebe53eea5c8f2eed6cf588ac8a7fbc00000000001976a914c4ccb62dfe223631f2e86c47c3fd6663dd49d4a288acbd2dbd00000000001976a914da5837964c5edd60088af63aaaf97f862a6fe4c888aca563c400000000001976a9143a7ab2cefaeb6345aef29bae00530548f65bc3fe88ac7e85c400000000001976a914ec8f348275950702f627f83cf31613b035a7ca2e88ac9285c400000000001976a914fe8548ba52272233428c51268aca61f8b7046e8688ace647cb00000000001976a9147c459dc456f019604044dbbbe96a0108d781d5cd88ac434ed100000000001976a91464eb5bbd8ab5393cc2e22e07ed63d6ebef5a8e3888acb891e300000000001976a9149d1f7e94a069768d1a400cd008eb9bfef87eace688ac85f9ec00000000001976a914b21d7936b1f919be9129cecff10f7ee9948972ad88acb367ed00000000001976a914f770bd8837733b0e33eb0817ccc087ced11901ca88acaefeed00000000001976a914e9b71ac3599a3c431414b9554587d7d87dfa2fe488acd014ef00000000001976a91477d07e5e8923c38e7f1c76b3096cc1cad2f1e48c88acb2bdef00000000001976a91462322eadf7c572830bac797a0d43cb0e0afea08988ac1786f000000000001976a91485a837db1cfb5e0c0ac07b6deab52f96e2aadc9288aca959f500000000001976a914044ce4661a426460ee298a4fc0be56d9531cab3688ac5876ff00000000001976a914055dd083a5db9bae3771c7b59443ff65f3bcac3588acd51e0001000000001976a914aefe856bbf3082f969f18f45ddc0ef40d6d6e22988ac01a50d01000000001976a914ee3b1fd4dcea91460a2c55ae8193d6e4836717b688ac35c10d01000000001976a914eabe80ff2219adf238cee601eb86296760534d7a88ac26522301000000001976a914d2236f9f3440b372ff6b82adf163497207544a6d88acecbc2301000000001976a914c33286f9c471d838cfd03498e846d1d3c03d072088ac56cd2901000000001976a914a5aef750d2240b740172e349e7a4eb6ad2b608f088ac2c692b01000000001976a9147339aac893eafd1795bab89c18a7eac8c8e0632288ac8b0e2d01000000001976a914c0d73c61fc15d89f04595cefcbeeec809ebe939788acdddc3101000000001976a9144ffc55d9053f5955ea367f861773e6707c29f8bd88acbff33101000000001976a914465726c2fd42218e0f4efa15f9ca23607fa3aefe88ac604b3a01000000001976a914d4e2b8073c3d2b244547574afde509e7f6db9dd788ac42214301000000001976a9140aca7ad87e8ed090e2d8823028ea1b2253f2db9788ac5fbd4e01000000001976a914822d54065586040f7e8c15ac4c7053f8b83dfb1f88ac82145101000000001976a914e73203a76ecb13a763b9396ee1d15a0c4c6a201288ac576c5d01000000001976a91444ee365dc5924fdb46b8db0db9f8965f1528390e88ac70e75d01000000001976a91419429cadd990e47a8b5f9f8064a5c024139cd6b088acc6505e01000000001976a914bcf82a713a320942ce47e073787b48e73ed21bc388ac998a6501000000001976a9142b737f1c7a55c4dc3700ccaff637042b5268710088ac11606901000000001976a9140af27cf6a67f19572ab58189994866937284e13f88acc1fb7301000000001976a914f617548af99e3dedc5b6b49bd23dda66dab58c9f88ac58a78401000000001976a91472bdf07695dba63a8f66047a7fbaab1859531fdf88ac87b59101000000001976a914a739fc4a3078bded68ca37a8f51aab017565eb7c88ac4bb8a001000000001976a914d766fbabc1881c81a87c32b2aef4053f0039603488ac27d2a001000000001976a914015dbc353e51ced0794cd834666e715ff649ee6988ac4a3ba301000000001976a914211860c881a8c9adf853eb6b29d0eb36113c07c188ac1e3ea401000000001976a914d60a86e3722e05fc1edde4b3f18bf37c133169ec88ac5838b501000000001976a91481721c0ef7136b22fca8ba5386850e53479b53aa88ac7cf3b601000000001976a9143dbb1f0660fa3cc5b4fbe3bd916113794571f1a988ac3765c501000000001976a91470e9e21c844119978e6e4121081636a0968b3e1388ac0f1fd201000000001976a91495ab2e374619aad24375d0e374ee697e9075cb5488ac394bd401000000001976a9144ed72d734ce7080b17203f07263646b81c5f747488ac3551dd01000000001976a91410519f2852d61880aa241691187df0a2fab8631388ac1e071202000000001976a9149ef0d190d4e5ebb2f153ba2035cdb65b6ad3a62c88ace5531c02000000001976a914bc589b3115f57c322c367f9e044e69e67934cf4588acad574202000000001976a91425468390939811de50f08d42145f52466e6c5d9a88ace3b74302000000001976a914f025c7c67f6b5abbfd852906b6abea1f557ff75088ac7d914b02000000001976a9149fa4252895df699ccdf0f1e170dffe7d253d83e788accf0d5102000000001976a91458624438e431f9f2c842fbbe6aaf63e3825f4ab388ace34b5d02000000001976a914af947fd64a628b78ba7e26604787bff8337246dc88ac39537902000000001976a9145414002817073c9e52de5931bcad90121719eb1888acb9717e02000000001976a914160767ea477550a19b9fbb7d91cc3047e8adac3588ac46e79802000000001976a914e98e479f97347d6e9cca87bb924abbe1bda8028788ac4ea2a802000000001976a914d9f4097a319c5c7d7ca9024776e84ac482fa127988acd16ac202000000001976a914fa183499bcf8cc1bae1763cf50fd61f9601ec83088acfbb01403000000001976a914c168323170c52e9a28c4b069da735bffe8d651ab88ac305b1a03000000001976a914e75c0a4d431629abd09a64ef76739510e560c75288ac78cd4103000000001976a914c9f77268f2a519c756a066e6336740eac35812ac88acbf696f03000000001976a9148c2e965c648b96706212fa8802eb317b9f80615188acb9487703000000001976a914730f40ca59fa6c61a140ca07db33f33c143a649488acd7ba8e03000000001976a914626cfbd1437fb8d623b339c908dd2f966bc51ec988acbdaaee03000000001976a91480207c9f445b47ec5e2a4607861ea2d8fd87718188acb7ab0804000000001976a91466d60d45b8aa75b88fd1bb4d8b8a7950950dc6e588ac51e91404000000001976a91416a6074ae677b4b08c88f5f2b761bb46cebce82388ac03122c04000000001976a914062cf90576517139e955b1253b225e6b5007724f88ac15eb4504000000001976a914391ecba1418302c1822c7c65f9aeb647795ed81c88acfbd7ab04000000001976a9149e964bfd4d25ad4e168b50f86ed2a2f32b5203fe88ac6a71dc04000000001976a914ba0b189cd808746a1efc9921665dfcfe301222e288aca053e404000000001976a9145833a28fb708738333c4a660132d1f58fc51513488acf34e0a05000000001976a9140e395d4568e071968db0e8e775f891021d4c82f088ac5c747305000000001976a91459a41625ae4cfc02de7ab175163d9b58a05d469988ac54e07405000000001976a914de845847f9853f4bdb99753be0457e47e0863bc888acb5b9c105000000001976a9145361e583312eac7c94946d80314f89c0590e900888aca90c8806000000001976a91419d933d12a0c2d171344a691c4b8177bd934443288ac45b7df06000000001976a914bb7a6eaef7fb4e4605f1e0add3dd40cdaa9f578f88ac6f981909000000001976a91427cc7e0def9fb434d51d98ee523bcc1e7514390688ac47a16809000000001976a914e5145dd1908a5cd08ece0a7b7b1bf57133b39f1088ac186c8209000000001976a9140653fee4df7b43c93d22d9f90efa9856f256cecc88ac32efda0b000000001976a9149c7a3ddca3446a6e36160495a78317fe1cb8f1cc88ace4b6f22a000000001976a9147db536ce753378064c58ccc9cffdc222626fd0f788ac8267e20000000000434104ffd03de44a6e11b9917f3a29f9443283d9871c9d743ef30d5eddcd37094b64d1b3d8090496b53256786bf5c82932ec23c3b74d9f05a6f95a8b5529352656664bac00000000000000002120c388ce687e4c5d6d758584927b920632946411118fdb9aacac8c8f0906967a3400000000")
// 	require.NoError(t, err)
// 	assert.Equal(t, txid, tx.TxID())

// 	var height uint32 = 196794

// 	v := &Validator{}

// 	ctx := context.Background()

// 	ctx, span := tracing.Start(ctx, "Test")
// 	defer span.End()

// 	err = v.validateTransaction(span, tx, height)
// 	require.NoError(t, err)

// }

var testTransactions = []TestTx{
	{
		TxID:        "ba4f9786bb34571bd147448ab3c303ae4228b9c22c89e58cc50e26ff7538bf80",
		BlockHeight: 264084,
		ExtendedTx:  "010000000000000000ef0140ed240a0a018469a1cdd3656800c23ec796d698d82ea336c4b6fb72b141c9cd000000008b483045022100de3b4c67e8a3eb09f18e8b5834257c0a27812df490365b8ac0e30e1d3dcc01630220426997ee904736647ae2e0b93cb2a11511f7b33e8f8a8ce0c5265cbd5b113ae8504104b1796b0e02f327e1a6f61abdff028374de9c80d6189460b0b7035752a2d00364fb19f16868ba34a4e93350e49e6ff8bfb48d23ab15f14871b01d6562f69b9973ffffffff0065cd1d000000001976a914990a8e1eb7a69c41602bd46fed56b6a38fd9bc1e88ac0300e1f505000000001976a914ac625f248f3be5c1c17767b8b2b93dd03553984788ace0e2cf17000000001976a9142c00769e224ac558cf0e726c8e4d6aa9d34f6e5688ac107a0700000000001976a9144bd0ac767d24acc4c5af736767b7b3acd1a6776188ac00000000",
		UTXOHeights: []uint32{264074},
	},
	{
		TxID:        "0fb02dfd6811c72379ddcd4b25352ff85d77f8cc52723ee087c50042236ff470",
		BlockHeight: 478632,
		ExtendedTx:  "010000000000000000ef0225894047a817115970e49cc0b77dc2e1fd5d185632c244c055512dc490e82a5a000000006a47304402205bccbecf7d1658032759c4d182a8170174ad7dc687d58555707198a1e230f84f02203ae6804eef77319876223db1b354828e1beeccaeafb6d667879436eef7aa5f3141210300e3b001c4addf714e8c4d5ac1427fb19349d3d05e416e47fc6186cd2d95eb0effffffff962fb15b000000001976a9145632e2f253ac71e2dda1a8dcec6eac384a74251b88ac88ad2770b0bc82235a6414c68d4eb8764750c48178ffa01f6a93ba972dc1e418000000006b483045022100c348ff56a2f00b608fadb4583b76a9a91079bf25b507ef44da562e8aa90fbdd202204fc40afdb76409527a05cfb67fbc67d496e6b0bd720121a26779123b5dd30212412102381da97b922c1584ca700f97650f1a2c2dcdba8a480ff998541504263f5ce551ffffffff00e1f505000000001976a914f9878c4ef91c883c451bee25ca6daf17da20a29688ac0116b16d61000000001976a914cc401501b36a914bc31f2322612b673cbb98a2d788ac00000000",
		UTXOHeights: []uint32{478632, 478632},
	},
}

func TestValidateTransactions(t *testing.T) {
	initPrometheusMetrics()
	// interpreter.InjectExternalVerifySignatureFn(bdksecp256k1.VerifySignature) // Use import bdksecp256k1 "github.com/bitcoin-sv/bdk/module/gobdk/secp256k1"

	for _, testData := range testTransactions {
		tx, err := bt.NewTxFromString(testData.ExtendedTx)
		require.NoError(t, err)

		tSettings := test.CreateBaseTestSettings(t)
		tSettings.ChainCfgParams, _ = chaincfg.GetChainParams("mainnet")

		v := &Validator{
			txValidator: NewTxValidator(ulogger.TestLogger{}, tSettings),
		}

		ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
		defer endSpan()

		err = v.validateTransaction(ctx, tx, testData.BlockHeight, testData.UTXOHeights, &Options{SkipPolicyChecks: true})
		require.NoError(t, err, fmt.Sprintf("Failed with TxID %v", testData.TxID))
	}
}

func TestValidateTxba4f9786bb34571bd147448ab3c303ae4228b9c22c89e58cc50e26ff7538bf80(t *testing.T) {
	initPrometheusMetrics()

	// [height 249976] tx ba4f9786bb34571bd147448ab3c303ae4228b9c22c89e58cc50e26ff7538bf80 failed validation: script execution failed: false stack entry at end of script execution
	txid := "ba4f9786bb34571bd147448ab3c303ae4228b9c22c89e58cc50e26ff7538bf80"
	tx, err := bt.NewTxFromString("010000000000000000ef0140ed240a0a018469a1cdd3656800c23ec796d698d82ea336c4b6fb72b141c9cd000000008b483045022100de3b4c67e8a3eb09f18e8b5834257c0a27812df490365b8ac0e30e1d3dcc01630220426997ee904736647ae2e0b93cb2a11511f7b33e8f8a8ce0c5265cbd5b113ae8504104b1796b0e02f327e1a6f61abdff028374de9c80d6189460b0b7035752a2d00364fb19f16868ba34a4e93350e49e6ff8bfb48d23ab15f14871b01d6562f69b9973ffffffff0065cd1d000000001976a914990a8e1eb7a69c41602bd46fed56b6a38fd9bc1e88ac0300e1f505000000001976a914ac625f248f3be5c1c17767b8b2b93dd03553984788ace0e2cf17000000001976a9142c00769e224ac558cf0e726c8e4d6aa9d34f6e5688ac107a0700000000001976a9144bd0ac767d24acc4c5af736767b7b3acd1a6776188ac00000000")
	require.NoError(t, err)
	assert.Equal(t, txid, tx.TxID())

	var height uint32 = 249976

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams, _ = chaincfg.GetChainParams("mainnet")

	v := &Validator{
		txValidator: NewTxValidator(ulogger.TestLogger{}, tSettings),
	}

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	err = v.validateTransaction(ctx, tx, height, []uint32{height}, &Options{SkipPolicyChecks: true})
	require.NoError(t, err)
}

func TestValidateTx944d2299bbc9fbd46ce18de462690907341cad4730a4d3008d70637f41a363b7(t *testing.T) {
	initPrometheusMetrics()
	// interpreter.InjectExternalVerifySignatureFn(bdksecp256k1.VerifySignature) // Use import bdksecp256k1 "github.com/bitcoin-sv/bdk/module/gobdk/secp256k1"

	txid := "944d2299bbc9fbd46ce18de462690907341cad4730a4d3008d70637f41a363b7"
	tx, err := bt.NewTxFromString("010000000000000000ef01b136c673a9b815af2bfdeccc9479deec3273ee98a188c26d3c14b5e6bfcbca0b010000006b48304502200241ac9536c536f21e522dec152e69674094b371b14c26edf706e1db0e6487190221008ee66bdafc7d39ee041e1425a7b2df780702e9b066c3a1e9715b03b23fbd99be41210373c9cb2feaa59dd208ad90dc4c8f32dac7a30a65e590fa16e2a421637927ae63feffffff4004fb0b000000001976a91471902a65346b0d951358ec9a1b306ecd36d284ae88ac0280969800000000001976a914dd37ee4ce93278fbc398abcda001d1d855841e0788ac3cd35d0b000000001976a914d04ad25d93764cf83aca0ca0c7cbb7ba8850f75888ac00000000")
	require.NoError(t, err)
	assert.Equal(t, txid, tx.TxID())

	var height uint32 = 478631

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams, _ = chaincfg.GetChainParams("mainnet")

	v := &Validator{
		txValidator: NewTxValidator(ulogger.TestLogger{}, tSettings),
	}

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	err = v.validateTransaction(ctx, tx, height, []uint32{height}, &Options{SkipPolicyChecks: true})
	require.NoError(t, err)
}

func TestIsFinal7b27e3ed7ebf878d985f5fcc35bfbf0e3116489ff75f5e7eec8480780975920c(t *testing.T) {
	tx, err := bt.NewTxFromString("010000000000000000ef01ffd5c45f91eac31aa75de5cb1cac9d559f25e732f620b09582bf5d9b8aaa6d41010000006b48304502207c2cc4f80d58a524384364c250611a78a312045ef1ed6ab7def42438ce743cfc022100c8686df6eadcd8638fc91d4aee36e4d60793bcc71ff298f9600c869e14a1058601210319564fb11701a3aa24057afcdc24db5b1880339ec8612914cbd0b6ad8ba9211f10ffffff124a1700000000001976a914335df8a6ed745a6fb37ea8c1c3ff3d4257d222aa88ac0240420f00000000001976a9140b655a2a9748b30d6a1c9df810f116d2c8386b3d88acc2e00700000000001976a9145ebf8758fba212df6ed18eceecc1533574a8dc8988ac602d2653")

	require.NoError(t, err)
	assert.Equal(t, "7b27e3ed7ebf878d985f5fcc35bfbf0e3116489ff75f5e7eec8480780975920c", tx.TxIDChainHash().String())

	err = util.IsTransactionFinal(tx, 290918, 1395011852) // Block time
	require.NoError(t, err)
}
func TestIsFinalb633531280f980108329e3e0b9335b2290892d120916f9e17a9e3033bde1260b(t *testing.T) {
	tx, err := bt.NewTxFromString("010000000000000000ef017eac59de00f046e6d0a68d24963ae6273dc743e6eb47435389feb797ba2eed11000000008b4830450220781bf3ae77e09c900c5b5bcd4ef8800d0bb2313cff3691eedec4193d0daed489022100b1c3b624e1d8ffeed997067dc14cf95587ac85aa4406cc2823ee1540ac69c6a101410420ecf1f137e2aec6a47ae844b695772ab5a9177d4a830b328fbe753c41dc2d99cee9e13de3de5bb85e56b83b6923a147365b19747e7afe16c92625d5b121374eff0000ffb8b10e00000000001976a914d20671f2248ff5176fc245b1c4f72256f77bc00988ac01a88a0e00000000001976a9143910660af6df1e1aed432be83d8e9036d69ed14988ac81cd7c53")

	require.NoError(t, err)
	assert.Equal(t, "b633531280f980108329e3e0b9335b2290892d120916f9e17a9e3033bde1260b", tx.TxIDChainHash().String())

	// Block time          1400689692
	// Median time past is 1400686491
	err = util.IsTransactionFinal(tx, 301926, 1400689692) // Block time
	require.NoError(t, err)
}

// txFeeSize represents transaction metadata for block assembly testing.
type txFeeSize struct {
	txHash          *chainhash.Hash
	fee             uint64
	size            uint64
	txInpoints      subtree.TxInpoints
	validatedHeight uint32
	lanePosition    uint64
	// unminedParents is the unmined parent lane positions the validator handed over
	unminedParents []uint64
}

// MockBlockAssemblyStore provides a test double for block assembly storage operations.
type MockBlockAssemblyStore struct {
	returnError  error
	panicOnStore bool
	storedTxs    []txFeeSize
	removedTxs   []chainhash.Hash
}

func (s *MockBlockAssemblyStore) Store(_ context.Context, hash *chainhash.Hash, fee, size uint64, txInpoints subtree.TxInpoints, validatedHeight uint32, lanePosition uint64, unminedParents []uint64) (bool, error) {
	if s.panicOnStore {
		// Simulates a nil/misconfigured block-assembly client panicking mid-delivery,
		// e.g. inside the real gRPC client's Store() call.
		panic("simulated panic: block assembler Store()")
	}

	if s.returnError != nil {
		return false, s.returnError
	}

	if s.storedTxs == nil {
		s.storedTxs = make([]txFeeSize, 0)
	}

	s.storedTxs = append(s.storedTxs, txFeeSize{
		txHash:          hash,
		fee:             fee,
		size:            size,
		txInpoints:      txInpoints,
		validatedHeight: validatedHeight,
		lanePosition:    lanePosition,
		unminedParents:  unminedParents,
	})

	return true, nil
}

func (s *MockBlockAssemblyStore) RemoveTx(_ context.Context, hash *chainhash.Hash) error {
	if s.returnError != nil {
		return s.returnError
	}

	if s.removedTxs == nil {
		s.removedTxs = make([]chainhash.Hash, 0)
	}

	s.removedTxs = append(s.removedTxs, *hash)

	return nil
}

func Benchmark_validateInternal(b *testing.B) {
	txF65eHex, err := os.ReadFile("./testdata/f65ec8dcc934c8118f3c65f86083c2b7c28dad0579becd0cfe87243e576d9ae9")
	require.NoError(b, err)
	tx, err := bt.NewTxFromBytes(txF65eHex)
	require.NoError(b, err)

	tSettings := test.CreateBaseTestSettings(b)
	tSettings.ChainCfgParams, _ = chaincfg.GetChainParams("mainnet")

	v := &Validator{
		txValidator: NewTxValidator(ulogger.TestLogger{}, tSettings),
	}

	utxoHeights := make([]uint32, len(tx.Inputs))
	for i := range utxoHeights {
		utxoHeights[i] = 740975
	}

	for i := 0; i < b.N; i++ {
		err = v.validateTransaction(context.Background(), tx, 740975, utxoHeights, &Options{SkipPolicyChecks: true})
		require.NoError(b, err)
	}
}

func TestExtendedTxa1f6a4ffcfd7bb4775790932aff1f82ac6a9b3b3e76c8faf8b11328e948afcca(t *testing.T) {
	parentTx, err := bt.NewTxFromString("0100000001c323b444df62c6d1290d6be7a7db120a914c2c52ba330dcef240291e5251dc68010000006b48304502202b72aba30dd51ab93939397932ba7db51a728ab395cddfff161220f53959e03e022100cda87f332e80184c2e28eedb42b2334248e9a0ef90bb676b8504e449dcac924d012102786409cdbb55392b04e55d32d3f0c6964193b61dc537cc75f565c6535f4a9c5affffffff0101000000000000000000000000")
	require.NoError(t, err)

	script, err := hex.DecodeString("76a914bd29edb61cd56669749a8cad8debff14391f848f88ac")
	require.NoError(t, err)

	parentTx.Inputs[0].PreviousTxScript = bscript.NewFromBytes(script)
	parentTx.Inputs[0].PreviousTxSatoshis = 100_000_000

	require.True(t, parentTx.IsExtended())

	tx, err := bt.NewTxFromString("010000000165ad3fbf66422ec03e83850f2fdb7a6f8f8b099cf517e723a4d817c72bf7e638000000000151ffffffff0101000000000000001976a914ffca5cf550ad617598d10342b78317c2a563b77888ac00000000")
	require.NoError(t, err)
	assert.Equal(t, "a1f6a4ffcfd7bb4775790932aff1f82ac6a9b3b3e76c8faf8b11328e948afcca", tx.TxID())

	assert.False(t, tx.IsExtended())

	ctx := context.Background()

	container, err := aeroTest.RunContainer(ctx, aeroTest.WithImage(test.AerospikeImage))
	test.SkipIfContainerUnavailable(t, err)

	t.Cleanup(func() {
		err = container.Terminate(ctx)
		require.NoError(t, err)
	})

	host, err := container.Host(ctx)
	require.NoError(t, err)

	port, err := container.ServicePort(ctx)
	require.NoError(t, err)

	aerospikeContainerURL := fmt.Sprintf("aerospike://%s:%d/test?set=test&expiration=1m&externalStore=file://./data/externalStore", host, port)
	aeroURL, err := url.Parse(aerospikeContainerURL)
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)

	// teranode db client
	var db *teranode_aerospike.Store
	db, err = teranode_aerospike.New(ctx, ulogger.TestLogger{}, tSettings, aeroURL)
	require.NoError(t, err)

	db.SetExternalStore(memory.New())

	_, err = db.Create(ctx, parentTx, 500_000)
	require.NoError(t, err)

	err = db.PreviousOutputsDecorate(ctx, tx)
	require.NoError(t, err)

	assert.True(t, tx.IsExtended())

	for _, input := range tx.Inputs {
		assert.NotNil(t, input.PreviousTxScript, "PreviousTxScript should not be nil")
	}
}

func Test_getUtxoBlockHeights(t *testing.T) {
	ctx := context.Background()

	tx, err := bt.NewTxFromString("010000000000000000ef03fe1a25c8774c1e827f9ebdae731fe609ff159d6f7c15094e1d467a99a01e03100000000002012affffffffa086010000000000018253a080075d834402e916390940782236b29d23db6f52dfc940a12b3eff99159c0000000000ffffffffa086010000000000100f5468616e6b7320456c69676975732161e4ed95239756bbb98d11dcf973146be0c17cc1cc94340deb8bc4d44cd88e92000000000a516352676a675168948cffffffff40548900000000000763516751676a680220aa4400000000001976a9149bc0bbdd3024da4d0c38ed1aecf5c68dd1d3fa1288ac20aa4400000000001976a914169ff4804fd6596deb974f360c21584aa1e19c9788ac00000000")
	require.NoError(t, err)

	txBytes := tx.Bytes() // non-extended tx
	txNonExtended, err := bt.NewTxFromBytes(txBytes)
	require.NoError(t, err)

	tSettings := settings.NewSettings()

	t.Run("not mined parent txs", func(t *testing.T) {
		mockUtxoStore := utxostore.MockUtxostore{}

		v := &Validator{
			settings:  tSettings,
			utxoStore: &mockUtxoStore,
		}

		mockUtxoStore.On("GetBlockState").Return(utxostore.BlockState{Height: 1000, MedianTime: 1000000000})

		// Extended transactions are re-extended from the store too
		// (GHSA-v76m-6vc7-g7c7), so the parent read must carry outputs.
		mockUtxoStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return([]utxostore.ParentOutput{
			{Status: utxostore.ParentOutputNotMined, Satoshis: 1000000, LockingScript: bscript.NewFromBytes([]byte{0x51})},
			{Status: utxostore.ParentOutputNotMined, Satoshis: 1000000, LockingScript: bscript.NewFromBytes([]byte{0x51})},
			{Status: utxostore.ParentOutputNotMined, Satoshis: 1000000, LockingScript: bscript.NewFromBytes([]byte{0x51})},
		}, nil).Once()

		utxoHashes, err := v.getUtxoBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), nil)
		require.NoError(t, err)

		// Fallback writes the unconfirmedParentHeight sentinel instead of
		// blockState.Height+1; the BDK adapter translates it at the call boundary
		// (MEMPOOL_HEIGHT in consensus, candidate height in policy).
		expected := []uint32{unconfirmedParentHeight, unconfirmedParentHeight, unconfirmedParentHeight}

		if !reflect.DeepEqual(utxoHashes, expected) {
			t.Errorf("getUtxoBlockHeightsAndExtendTx() got = %v, want %v", utxoHashes, expected)
		}
	})

	t.Run("mined parent txs", func(t *testing.T) {
		mockUtxoStore := utxostore.MockUtxostore{}

		v := &Validator{
			settings:  tSettings,
			utxoStore: &mockUtxoStore,
		}

		mockUtxoStore.On("GetBlockState").Return(utxostore.BlockState{Height: 1000, MedianTime: 1000000000})

		// One call for all three inputs, in input order. The parent recorded in
		// blocks 125 and 126 resolves to its lowest height, which is 125.
		mockUtxoStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return([]utxostore.ParentOutput{
			{Status: utxostore.ParentOutputMined, Height: 125, Satoshis: 1000000, LockingScript: bscript.NewFromBytes([]byte{0x51})},
			{Status: utxostore.ParentOutputNotMined, Satoshis: 2000000, LockingScript: bscript.NewFromBytes([]byte{0x51})},
			{Status: utxostore.ParentOutputMined, Height: 768, Satoshis: 3000000, LockingScript: bscript.NewFromBytes([]byte{0x51})},
		}, nil).Once()

		utxoHashes, err := v.getUtxoBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), nil)
		require.NoError(t, err)

		// Middle slot is the unconfirmed-parent fallback: writes the sentinel
		// rather than blockState.Height+1.
		expected := []uint32{125, unconfirmedParentHeight, 768}

		if !reflect.DeepEqual(utxoHashes, expected) {
			t.Errorf("getUtxoBlockHeightsAndExtendTx() got = %v, want %v", utxoHashes, expected)
		}
	})

	t.Run("non extended mined parent txs", func(t *testing.T) {
		mockUtxoStore := utxostore.MockUtxostore{}

		v := &Validator{
			settings:  tSettings,
			utxoStore: &mockUtxoStore,
		}

		expectedOutputs := make(map[string][]*bt.Output)
		expectedOutputs["10031ea0997a461d4e09157c6f9d15ff09e61f73aebd9e7f821e4c77c8251afe"] = []*bt.Output{
			{
				LockingScript: bscript.NewFromBytes([]byte("10031ea0997a461d4e09157c6f9d15ff09e61f73aebd9e7f821e4c77c8251afe")),
				Satoshis:      1000000,
			},
		}
		expectedOutputs["9c1599ff3e2ba140c9df526fdb239db236227840093916e90244835d0780a053"] = []*bt.Output{
			{
				LockingScript: bscript.NewFromBytes([]byte("9c1599ff3e2ba140c9df526fdb239db236227840093916e90244835d0780a053")),
				Satoshis:      2000000,
			},
		}
		expectedOutputs["928ed84cd4c48beb0d3494ccc17cc1e06b1473f9dc118db9bb56972395ede461"] = []*bt.Output{
			{
				LockingScript: bscript.NewFromBytes([]byte("928ed84cd4c48beb0d3494ccc17cc1e06b1473f9dc118db9bb56972395ede461")),
				Satoshis:      3000000,
			},
		}

		mockUtxoStore.On("GetBlockState").Return(utxostore.BlockState{Height: 1000, MedianTime: 1000000000})

		hashes := []string{
			"10031ea0997a461d4e09157c6f9d15ff09e61f73aebd9e7f821e4c77c8251afe",
			"9c1599ff3e2ba140c9df526fdb239db236227840093916e90244835d0780a053",
			"928ed84cd4c48beb0d3494ccc17cc1e06b1473f9dc118db9bb56972395ede461",
		}
		heights := []uint32{125, 0, 768}
		answers := make([]utxostore.ParentOutput, len(hashes))
		for i, h := range hashes {
			answers[i] = utxostore.ParentOutput{
				Status:        utxostore.ParentOutputMined,
				Height:        heights[i],
				Satoshis:      expectedOutputs[h][0].Satoshis,
				LockingScript: expectedOutputs[h][0].LockingScript,
			}
		}
		answers[1].Status = utxostore.ParentOutputNotMined
		mockUtxoStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(answers, nil).Once()

		utxoHashes, err := v.getUtxoBlockHeightsAndExtendTx(ctx, txNonExtended, txNonExtended.TxID(), nil)
		require.NoError(t, err)

		// Middle slot is the unconfirmed-parent fallback: writes the sentinel
		// rather than blockState.Height+1.
		expected := []uint32{125, unconfirmedParentHeight, 768}

		if !reflect.DeepEqual(utxoHashes, expected) {
			t.Errorf("getUtxoBlockHeightsAndExtendTx() got = %v, want %v", utxoHashes, expected)
		}

		for i, input := range txNonExtended.Inputs {
			if input.PreviousTxSatoshis != expectedOutputs[txNonExtended.Inputs[i].PreviousTxIDChainHash().String()][0].Satoshis {
				t.Errorf("Expected PreviousTxSatoshis %d, got %d", expectedOutputs[txNonExtended.Inputs[i].PreviousTxIDChainHash().String()][0].Satoshis, input.PreviousTxSatoshis)
			}

			if !bytes.Equal(input.PreviousTxScript.Bytes(), expectedOutputs[txNonExtended.Inputs[i].PreviousTxIDChainHash().String()][0].LockingScript.Bytes()) {
				t.Errorf("Expected PreviousTxScript %s, got %s", expectedOutputs[txNonExtended.Inputs[i].PreviousTxIDChainHash().String()][0].LockingScript, input.PreviousTxScript)
			}
		}
	})
}

var tx, _ = bt.NewTxFromString("010000000000000000ef01c2945d5f275f6eee3a4e0c98382f0851a670e839e7e56453fbe6c78ddc093ab7000000006a4730440220633afe2995ed52b7f67c8c01efc2e4db73490de57e9a619319987e8f850c661b022032f59a4987b5ecee94f1f7c1e0411bea8c7709cdcf358499bc92dffad5646523412103184f5441e86260412485efa64e31b7a6f9f7c078078abe685ca53db35701471effffffff00f2052a010000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acfdf40180969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac80969800000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac00000000")

func TestFalseOrEmptyTopStackElementScriptError(t *testing.T) {
	tSettings := settings.NewSettings("operator.teratestnet")
	// tSettings.ChainCfgParams = &chaincfg.TeraTestNetParams
	tSettings.Policy.MinMiningTxFee = 0

	var height uint32 = 0

	v := &Validator{
		txValidator: NewTxValidator(ulogger.TestLogger{}, tSettings),
	}

	ctx := context.Background()

	ctx, _, endSpan := tracing.Tracer("validator").Start(ctx, "Test")
	defer endSpan()

	err := v.validateTransaction(ctx, tx, height, []uint32{}, &Options{SkipPolicyChecks: true})
	require.Error(t, err)
}

func TestValidator_TwoPhaseCommitTransaction(t *testing.T) {
	tracing.SetupMockTracer()

	tx, err := bt.NewTxFromString("010000000000000000ef01b136c673a9b815af2bfdeccc9479deec3273ee98a188c26d3c14b5e6bfcbca0b010000006b48304502200241ac9536c536f21e522dec152e69674094b371b14c26edf706e1db0e6487190221008ee66bdafc7d39ee041e1425a7b2df780702e9b066c3a1e9715b03b23fbd99be41210373c9cb2feaa59dd208ad90dc4c8f32dac7a30a65e590fa16e2a421637927ae63feffffff4004fb0b000000001976a91471902a65346b0d951358ec9a1b306ecd36d284ae88ac0280969800000000001976a914dd37ee4ce93278fbc398abcda001d1d855841e0788ac3cd35d0b000000001976a914d04ad25d93764cf83aca0ca0c7cbb7ba8850f75888ac00000000")
	require.NoError(t, err)

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	_, err = utxoStore.Create(ctx, tx, 100, utxostore.WithLocked(true))
	require.NoError(t, err)

	metaData := &meta.Data{}
	err = utxoStore.GetMeta(ctx, tx.TxIDChainHash(), metaData)
	require.NoError(t, err)
	require.True(t, metaData.Locked)

	v := &Validator{
		logger:      ulogger.TestLogger{},
		utxoStore:   utxoStore,
		settings:    test.CreateBaseTestSettings(t),
		txValidator: NewTxValidator(ulogger.TestLogger{}, test.CreateBaseTestSettings(t)),
		stats:       gocore.NewStat("validator"),
	}

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	err = v.twoPhaseCommitTransaction(ctx, tx, tx.TxID())
	require.NoError(t, err)

	metaData = &meta.Data{}
	err = utxoStore.GetMeta(ctx, tx.TxIDChainHash(), metaData)
	require.NoError(t, err)
	assert.False(t, metaData.Locked)
}

func TestValidator_TwoPhaseCommitTransaction_AlreadySpendable(t *testing.T) {
	tracing.SetupMockTracer()

	ctx := context.Background()

	tx, err := bt.NewTxFromString("010000000000000000ef01b136c673a9b815af2bfdeccc9479deec3273ee98a188c26d3c14b5e6bfcbca0b010000006b48304502200241ac9536c536f21e522dec152e69674094b371b14c26edf706e1db0e6487190221008ee66bdafc7d39ee041e1425a7b2df780702e9b066c3a1e9715b03b23fbd99be41210373c9cb2feaa59dd208ad90dc4c8f32dac7a30a65e590fa16e2a421637927ae63feffffff4004fb0b000000001976a91471902a65346b0d951358ec9a1b306ecd36d284ae88ac0280969800000000001976a914dd37ee4ce93278fbc398abcda001d1d855841e0788ac3cd35d0b000000001976a914d04ad25d93764cf83aca0ca0c7cbb7ba8850f75888ac00000000")
	require.NoError(t, err)

	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	// Add the tx as spendable (Locked == false)
	_, err = utxoStore.Create(ctx, tx, 100, utxostore.WithLocked(false))
	require.NoError(t, err)

	metaData := &meta.Data{}
	err = utxoStore.GetMeta(ctx, tx.TxIDChainHash(), metaData)
	require.NoError(t, err)
	assert.False(t, metaData.Locked, "TX should be spendable before 2-phase commit")

	v := &Validator{
		logger:      ulogger.TestLogger{},
		utxoStore:   utxoStore,
		settings:    test.CreateBaseTestSettings(t),
		txValidator: NewTxValidator(ulogger.TestLogger{}, test.CreateBaseTestSettings(t)),
		stats:       gocore.NewStat("validator"),
	}

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	err = v.twoPhaseCommitTransaction(ctx, tx, tx.TxID())
	assert.NoError(t, err)

	metaData = &meta.Data{}
	err = utxoStore.GetMeta(ctx, tx.TxIDChainHash(), metaData)
	require.NoError(t, err)
	assert.False(t, metaData.Locked, "TX should remain spendable after 2-phase commit")
}

// TestValidator_UnlockLockedTxOnExit_KeepsLockOnError is the direct, white-box
// test for the mechanism validateInternal defers immediately after a tx is
// durably persisted+spent+Locked (see the two error returns in the
// addToBlockAssembly block: building tx inpoints via subtree.NewTxInpointsFromTx,
// and sendToBlockAssembler). On both paths the tx never reaches block assembly,
// so the 2PC lock must NOT be released: an unlocked-but-undelivered parent lets a
// child enter the mining template without it. Staying locked is the documented
// safe failure mode, and the block assembler's unmined-transaction loader heals
// it in the correct order (add to subtree processor, then unlock).
//
// subtree.NewTxInpointsFromTx cannot currently be made to return an error (its
// implementation is infallible in the pinned go-subtree version), so that
// specific call site cannot be forced end-to-end without changing production
// code paths outside validateInternal's control. This test instead calls the
// shared cleanup function directly with an already-set error, which is exactly
// the state validateInternal is in on both of those return paths: it proves the
// record stays locked and the original, more informative error is preserved.
func TestValidator_UnlockLockedTxOnExit_KeepsLockOnError(t *testing.T) {
	tracing.SetupMockTracer()

	tx, err := bt.NewTxFromString("010000000000000000ef01b136c673a9b815af2bfdeccc9479deec3273ee98a188c26d3c14b5e6bfcbca0b010000006b48304502200241ac9536c536f21e522dec152e69674094b371b14c26edf706e1db0e6487190221008ee66bdafc7d39ee041e1425a7b2df780702e9b066c3a1e9715b03b23fbd99be41210373c9cb2feaa59dd208ad90dc4c8f32dac7a30a65e590fa16e2a421637927ae63feffffff4004fb0b000000001976a91471902a65346b0d951358ec9a1b306ecd36d284ae88ac0280969800000000001976a914dd37ee4ce93278fbc398abcda001d1d855841e0788ac3cd35d0b000000001976a914d04ad25d93764cf83aca0ca0c7cbb7ba8850f75888ac00000000")
	require.NoError(t, err)

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test_unlock_on_exit_clears_lock")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	// Mirrors what spendAndCreateInUtxoStore leaves behind on the addToBlockAssembly
	// path: the tx durably persisted, spent, and Locked.
	txMetaData, err := utxoStore.Create(ctx, tx, 100, utxostore.WithLocked(true))
	require.NoError(t, err)
	require.True(t, txMetaData.Locked)

	v := &Validator{
		logger:      ulogger.TestLogger{},
		utxoStore:   utxoStore,
		settings:    tSettings,
		txValidator: NewTxValidator(ulogger.TestLogger{}, tSettings),
		stats:       gocore.NewStat("validator"),
	}

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	// Simulate validateInternal already holding an error (e.g. the tx-inpoints or
	// sendToBlockAssembler failure) when the deferred cleanup runs.
	originalErr := errors.NewProcessingError("[Validate][%s] error getting tx inpoints", tx.TxID())
	deferredErr := error(originalErr)
	delivered := false
	shedInBlock := false

	v.unlockLockedTxOnExit(ctx, tx, tx.TxID(), txMetaData, &deferredErr, &delivered, &shedInBlock)

	require.True(t, txMetaData.Locked, "an undelivered tx must stay locked, or a child can be mined without its parent")
	require.Same(t, originalErr, deferredErr, "the original, more informative error must be preserved")

	storedMeta := &meta.Data{}
	err = utxoStore.GetMeta(ctx, tx.TxIDChainHash(), storedMeta)
	require.NoError(t, err)
	require.True(t, storedMeta.Locked, "the store record must stay locked until the unmined-transaction loader delivers it to block assembly")
}

// TestValidator_UnlockLockedTxOnExit_ClearsLockOnSuccess is the counterpart: when
// validateInternal is returning success the tx has reached block assembly, so the
// 2PC lock is released - in memory and in the store.
func TestValidator_UnlockLockedTxOnExit_ClearsLockOnSuccess(t *testing.T) {
	tracing.SetupMockTracer()

	tx, err := bt.NewTxFromString("010000000000000000ef01b136c673a9b815af2bfdeccc9479deec3273ee98a188c26d3c14b5e6bfcbca0b010000006b48304502200241ac9536c536f21e522dec152e69674094b371b14c26edf706e1db0e6487190221008ee66bdafc7d39ee041e1425a7b2df780702e9b066c3a1e9715b03b23fbd99be41210373c9cb2feaa59dd208ad90dc4c8f32dac7a30a65e590fa16e2a421637927ae63feffffff4004fb0b000000001976a91471902a65346b0d951358ec9a1b306ecd36d284ae88ac0280969800000000001976a914dd37ee4ce93278fbc398abcda001d1d855841e0788ac3cd35d0b000000001976a914d04ad25d93764cf83aca0ca0c7cbb7ba8850f75888ac00000000")
	require.NoError(t, err)

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test_unlock_on_exit_clears_lock_on_success")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	txMetaData, err := utxoStore.Create(ctx, tx, 100, utxostore.WithLocked(true))
	require.NoError(t, err)
	require.True(t, txMetaData.Locked)

	v := &Validator{
		logger:      ulogger.TestLogger{},
		utxoStore:   utxoStore,
		settings:    tSettings,
		txValidator: NewTxValidator(ulogger.TestLogger{}, tSettings),
		stats:       gocore.NewStat("validator"),
	}

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	var deferredErr error

	delivered := true
	shedInBlock := false

	v.unlockLockedTxOnExit(ctx, tx, tx.TxID(), txMetaData, &deferredErr, &delivered, &shedInBlock)

	require.NoError(t, deferredErr)
	require.False(t, txMetaData.Locked, "a delivered tx must be unlocked on the success path")

	storedMeta := &meta.Data{}
	err = utxoStore.GetMeta(ctx, tx.TxIDChainHash(), storedMeta)
	require.NoError(t, err)
	require.False(t, storedMeta.Locked, "the store record must be unlocked on the success path")
}

// TestValidator_UnlockLockedTxOnExit_NoopWhenNotLocked covers the case where the
// tx was never Locked to begin with: unlockLockedTxOnExit must be a no-op
// (SetLocked must not be called at all). This is the SkipUtxoCreation /
// not-added-to-block-assembly case.
func TestValidator_UnlockLockedTxOnExit_NoopWhenNotLocked(t *testing.T) {
	tracing.SetupMockTracer()

	tx, err := bt.NewTxFromString("010000000000000000ef01b136c673a9b815af2bfdeccc9479deec3273ee98a188c26d3c14b5e6bfcbca0b010000006b48304502200241ac9536c536f21e522dec152e69674094b371b14c26edf706e1db0e6487190221008ee66bdafc7d39ee041e1425a7b2df780702e9b066c3a1e9715b03b23fbd99be41210373c9cb2feaa59dd208ad90dc4c8f32dac7a30a65e590fa16e2a421637927ae63feffffff4004fb0b000000001976a91471902a65346b0d951358ec9a1b306ecd36d284ae88ac0280969800000000001976a914dd37ee4ce93278fbc398abcda001d1d855841e0788ac3cd35d0b000000001976a914d04ad25d93764cf83aca0ca0c7cbb7ba8850f75888ac00000000")
	require.NoError(t, err)

	utxoStore := NewFailingUtxoStore(t) // any SetLocked call would error here, proving it was never called

	v := &Validator{
		logger:      ulogger.TestLogger{},
		utxoStore:   utxoStore,
		settings:    test.CreateBaseTestSettings(t),
		txValidator: NewTxValidator(ulogger.TestLogger{}, test.CreateBaseTestSettings(t)),
		stats:       gocore.NewStat("validator"),
	}

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	txMetaData := &meta.Data{Locked: false}
	var deferredErr error

	delivered := true
	shedInBlock := false

	v.unlockLockedTxOnExit(ctx, tx, tx.TxID(), txMetaData, &deferredErr, &delivered, &shedInBlock)

	require.NoError(t, deferredErr)
}

// TestValidator_UnlockLockedTxOnExit_SetsErrOnUnlockFailure covers the
// success-path-so-far case: the tx was Locked and delivered to block assembly
// (incoming deferred error is nil), but the unlock (SetLocked(false) via the
// two-phase commit) itself fails. unlockLockedTxOnExit must surface that
// failure by setting the deferred error to the unlock error, and must leave
// the in-memory Locked flag untouched (it stays true) since the store record
// was never actually unlocked.
func TestValidator_UnlockLockedTxOnExit_SetsErrOnUnlockFailure(t *testing.T) {
	initPrometheusMetrics()
	tracing.SetupMockTracer()

	tx, err := bt.NewTxFromString("010000000000000000ef01b136c673a9b815af2bfdeccc9479deec3273ee98a188c26d3c14b5e6bfcbca0b010000006b48304502200241ac9536c536f21e522dec152e69674094b371b14c26edf706e1db0e6487190221008ee66bdafc7d39ee041e1425a7b2df780702e9b066c3a1e9715b03b23fbd99be41210373c9cb2feaa59dd208ad90dc4c8f32dac7a30a65e590fa16e2a421637927ae63feffffff4004fb0b000000001976a91471902a65346b0d951358ec9a1b306ecd36d284ae88ac0280969800000000001976a914dd37ee4ce93278fbc398abcda001d1d855841e0788ac3cd35d0b000000001976a914d04ad25d93764cf83aca0ca0c7cbb7ba8850f75888ac00000000")
	require.NoError(t, err)

	utxoStore := NewFailingUtxoStore(t) // SetLocked always errors here
	_, err = utxoStore.Create(context.Background(), tx, 100, utxostore.WithLocked(true))
	require.NoError(t, err)

	v := &Validator{
		logger:      ulogger.TestLogger{},
		utxoStore:   utxoStore,
		settings:    test.CreateBaseTestSettings(t),
		txValidator: NewTxValidator(ulogger.TestLogger{}, test.CreateBaseTestSettings(t)),
		stats:       gocore.NewStat("validator"),
	}

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	txMetaData := &meta.Data{Locked: true}
	var deferredErr error

	delivered := true
	shedInBlock := false

	v.unlockLockedTxOnExit(ctx, tx, tx.TxID(), txMetaData, &deferredErr, &delivered, &shedInBlock)

	require.Error(t, deferredErr, "the unlock failure must be surfaced via the deferred error")
	require.ErrorIs(t, deferredErr, errors.ErrTxUnlockFailed)
	require.True(t, txMetaData.Locked, "the in-memory Locked flag must not be cleared when the unlock itself fails")
}

// FailingUtxoStore provides a test double that simulates UTXO store failures.
type FailingUtxoStore struct {
	*sql.Store
}

func (f *FailingUtxoStore) SetLocked(ctx context.Context, hashes []chainhash.Hash, locked bool) error {
	return errors.NewProcessingError("throws error")
}

func NewFailingUtxoStore(t *testing.T) *FailingUtxoStore {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	if err != nil {
		panic(err)
	}

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	if err != nil {
		panic(err)
	}

	return &FailingUtxoStore{
		Store: utxoStore,
	}
}

func TestValidator_TwoPhaseCommitTransaction_SetLockedFails(t *testing.T) {
	initPrometheusMetrics()
	tracing.SetupMockTracer()

	ctx := t.Context()

	tx, err := bt.NewTxFromString("010000000000000000ef01b136c673a9b815af2bfdeccc9479deec3273ee98a188c26d3c14b5e6bfcbca0b010000006b48304502200241ac9536c536f21e522dec152e69674094b371b14c26edf706e1db0e6487190221008ee66bdafc7d39ee041e1425a7b2df780702e9b066c3a1e9715b03b23fbd99be41210373c9cb2feaa59dd208ad90dc4c8f32dac7a30a65e590fa16e2a421637927ae63feffffff4004fb0b000000001976a91471902a65346b0d951358ec9a1b306ecd36d284ae88ac0280969800000000001976a914dd37ee4ce93278fbc398abcda001d1d855841e0788ac3cd35d0b000000001976a914d04ad25d93764cf83aca0ca0c7cbb7ba8850f75888ac00000000")
	require.NoError(t, err)

	utxoStore := NewFailingUtxoStore(t)
	_, _ = utxoStore.Create(ctx, tx, 100, utxostore.WithLocked(true))

	v := &Validator{
		logger:      ulogger.TestLogger{},
		utxoStore:   utxoStore,
		settings:    test.CreateBaseTestSettings(t),
		txValidator: NewTxValidator(ulogger.TestLogger{}, test.CreateBaseTestSettings(t)),
		stats:       gocore.NewStat("validator"),
	}

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	err = v.twoPhaseCommitTransaction(ctx, tx, tx.TxID())
	assert.Error(t, err)

	metaData := &meta.Data{}
	err = utxoStore.GetMeta(ctx, tx.TxIDChainHash(), metaData)
	require.NoError(t, err)
	require.True(t, metaData.Locked)
}

func TestValidator_LockedFlagChangedIfBlockAssemblyStoreSucceeds(t *testing.T) {
	tracing.SetupMockTracer()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	txs := transactions.CreateTestTransactionChainWithCount(t, 3)

	_, err = utxoStore.Create(
		ctx,
		txs[0],
		1,
		utxostore.WithLocked(false),
	)
	require.NoError(t, err)

	blockAsmMock := blockassembly.NewMock()

	settings := test.CreateBaseTestSettings(t)
	settings.BlockAssembly.Disabled = false

	v := &Validator{
		logger:         ulogger.TestLogger{},
		utxoStore:      utxoStore,
		blockAssembler: blockAsmMock,
		settings:       settings,
		txValidator:    NewTxValidator(ulogger.TestLogger{}, test.CreateBaseTestSettings(t)),
		stats:          gocore.NewStat("validator"),
	}

	blockAsmMock.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(true, nil).Times(1)

	err = utxoStore.SetBlockHeight(2)
	require.NoError(t, err)
	err = utxoStore.SetMedianBlockTime(1700000000)
	require.NoError(t, err)

	opts := &Options{AddTXToBlockAssembly: true}

	_, err = v.ValidateWithOptions(ctx, txs[1], 2, opts)
	require.NoError(t, err)

	metaData := &meta.Data{}
	err = utxoStore.GetMeta(ctx, txs[1].TxIDChainHash(), metaData)
	require.NoError(t, err)
	assert.False(t, metaData.Locked, "Flag should be unset after successful block assembly")
}

// TestValidator_ValidateWithOptions_ReturnsUnlockFailureError drives the real
// ValidateWithOptions entry point end-to-end with a store whose SetLocked fails,
// and asserts the RETURNED error reflects the unlock failure - rather than
// invoking unlockLockedTxOnExit directly, as the other unlock tests do. This
// exercises the named-return/defer mechanism itself (err is a named return at
// validateInternal's signature, and the deferred call writes to it through the
// *error argument): a test that only calls the helper directly would still pass
// even if that plumbing were broken (e.g. the signature changed to unnamed
// returns), which would silently swallow unlock failures on the success path.
func TestValidator_ValidateWithOptions_ReturnsUnlockFailureError(t *testing.T) {
	initPrometheusMetrics()
	tracing.SetupMockTracer()

	ctx := context.Background()

	utxoStore := NewFailingUtxoStore(t) // SetLocked always errors here

	txs := transactions.CreateTestTransactionChainWithCount(t, 3)

	_, err := utxoStore.Create(
		ctx,
		txs[0],
		1,
		utxostore.WithLocked(false),
	)
	require.NoError(t, err)

	blockAsmMock := blockassembly.NewMock()

	settings := test.CreateBaseTestSettings(t)
	settings.BlockAssembly.Disabled = false

	v := &Validator{
		logger:         ulogger.TestLogger{},
		utxoStore:      utxoStore,
		blockAssembler: blockAsmMock,
		settings:       settings,
		txValidator:    NewTxValidator(ulogger.TestLogger{}, test.CreateBaseTestSettings(t)),
		stats:          gocore.NewStat("validator"),
	}

	blockAsmMock.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(true, nil).Times(1)

	require.NoError(t, utxoStore.SetBlockHeight(2))
	require.NoError(t, utxoStore.SetMedianBlockTime(1700000000))

	opts := &Options{AddTXToBlockAssembly: true}

	_, err = v.ValidateWithOptions(ctx, txs[1], 2, opts)
	require.Error(t, err, "the unlock failure must be surfaced through the real named-return/defer path, not swallowed")
	require.ErrorIs(t, err, errors.ErrTxUnlockFailed, "the unlock failure must be typed so callers can tell accepted-but-locked from a real failure")

	metaData := &meta.Data{}
	err = utxoStore.GetMeta(ctx, txs[1].TxIDChainHash(), metaData)
	require.NoError(t, err)
	require.True(t, metaData.Locked, "the tx was delivered to block assembly but the unlock itself failed, so it must stay locked in the store")
}

func TestValidator_LockedFlagNotChangedIfBlockAssemblyDidNotStoreTx(t *testing.T) {
	tracing.SetupMockTracer()

	ctx := context.Background()

	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	txs := transactions.CreateTestTransactionChainWithCount(t, 3)

	_, err = utxoStore.Create(
		ctx,
		txs[0],
		1,
		utxostore.WithLocked(false),
	)
	require.NoError(t, err)

	_, err = utxoStore.Create(ctx, txs[1], 2, utxostore.WithLocked(true))
	require.NoError(t, err)

	blockAsmMock := blockassembly.NewMock()

	settings := test.CreateBaseTestSettings(t)
	settings.BlockAssembly.Disabled = false

	v := &Validator{
		logger:         ulogger.TestLogger{},
		utxoStore:      utxoStore,
		blockAssembler: blockAsmMock,
		settings:       settings,
		txValidator:    NewTxValidator(ulogger.TestLogger{}, test.CreateBaseTestSettings(t)),
		stats:          gocore.NewStat("validator"),
	}

	opts := &Options{AddTXToBlockAssembly: true}

	err = utxoStore.SetBlockHeight(2) // We need to set this for the SQL implementation
	require.NoError(t, err)
	err = utxoStore.SetMedianBlockTime(1700000000)
	require.NoError(t, err)

	// Idempotent-resubmit contract: a resubmit of an already-existing (Locked,
	// unmined, non-conflicting) transaction returns success without re-driving
	// the block-assembly handoff or mutating lock state. Propagation maps
	// ErrTxExists to HTTP 200, so a resubmit must not surface as a failure for a
	// transaction that is already durably accepted; a first-submission shed
	// self-recovers via the in-place Kafka-ingest retry, not on resubmit. The
	// titular invariant still holds: the tx stays Locked (its 2PC never re-ran).
	_, err = v.ValidateWithOptions(ctx, txs[1], 2, opts)
	require.NoError(t, err, "an idempotent resubmit of an existing tx returns success")

	blockAsmMock.AssertNotCalled(t, "Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)

	metaData := &meta.Data{}
	err = utxoStore.GetMeta(ctx, txs[1].TxIDChainHash(), metaData)
	require.NoError(t, err)
	assert.True(t, metaData.Locked, "Flag should remain set if block assembly did not store tx")
}

func Test_serializeTxMetaBatch(t *testing.T) {
	tests := []struct {
		name     string
		batch    []*txmetaBatchItem
		expected func(*testing.T, []byte)
	}{
		{
			name:  "empty batch",
			batch: []*txmetaBatchItem{},
			expected: func(t *testing.T, data []byte) {
				require.Equal(t, 4, len(data), "empty batch should have 4 bytes for entry count")
				count := binary.LittleEndian.Uint32(data[0:4])
				assert.Equal(t, uint32(0), count, "entry count should be 0")
			},
		},
		{
			name: "single ADD entry",
			batch: []*txmetaBatchItem{
				{
					hash:      &chainhash.Hash{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32},
					metaBytes: []byte("test content"),
					isDelete:  false,
				},
			},
			expected: func(t *testing.T, data []byte) {
				// 4 (count) + 32 (hash) + 1 (action) + 4 (len) + 12 (content) = 53
				require.Equal(t, 53, len(data))

				count := binary.LittleEndian.Uint32(data[0:4])
				assert.Equal(t, uint32(1), count)

				var hash chainhash.Hash
				copy(hash[:], data[4:36])
				assert.Equal(t, byte(1), hash[0])
				assert.Equal(t, byte(32), hash[31])

				action := data[36]
				assert.Equal(t, txmetacache.WireActionADD, action)

				contentLen := binary.LittleEndian.Uint32(data[37:41])
				assert.Equal(t, uint32(12), contentLen)

				content := string(data[41:53])
				assert.Equal(t, "test content", content)
			},
		},
		{
			name: "single DELETE entry",
			batch: []*txmetaBatchItem{
				{
					hash:     &chainhash.Hash{0xAB, 0xCD},
					isDelete: true,
				},
			},
			expected: func(t *testing.T, data []byte) {
				// 4 (count) + 32 (hash) + 1 (action) + 4 (len) = 41
				require.Equal(t, 41, len(data))

				count := binary.LittleEndian.Uint32(data[0:4])
				assert.Equal(t, uint32(1), count)

				action := data[36]
				assert.Equal(t, txmetacache.WireActionDELETE, action)

				contentLen := binary.LittleEndian.Uint32(data[37:41])
				assert.Equal(t, uint32(0), contentLen)
			},
		},
		{
			name: "multiple entries",
			batch: []*txmetaBatchItem{
				{
					hash:      &chainhash.Hash{1},
					metaBytes: []byte("one"),
					isDelete:  false,
				},
				{
					hash:     &chainhash.Hash{2},
					isDelete: true,
				},
				{
					hash:      &chainhash.Hash{3},
					metaBytes: []byte("three"),
					isDelete:  false,
				},
			},
			expected: func(t *testing.T, data []byte) {
				count := binary.LittleEndian.Uint32(data[0:4])
				assert.Equal(t, uint32(3), count)

				// First entry: ADD with "one" (3 bytes)
				// offset 4: hash (32), then action (1), then length (4), then content (3)
				offset := 4
				assert.Equal(t, byte(1), data[offset], "first entry hash[0]")
				assert.Equal(t, txmetacache.WireActionADD, data[offset+32], "first entry action")
				len1 := binary.LittleEndian.Uint32(data[offset+33 : offset+37])
				assert.Equal(t, uint32(3), len1, "first entry content length")
				assert.Equal(t, "one", string(data[offset+37:offset+40]), "first entry content")

				// Second entry: DELETE (starts at offset 4 + 32 + 1 + 4 + 3 = 44)
				offset = 44
				assert.Equal(t, byte(2), data[offset], "second entry hash[0]")
				assert.Equal(t, txmetacache.WireActionDELETE, data[offset+32], "second entry action")
				len2 := binary.LittleEndian.Uint32(data[offset+33 : offset+37])
				assert.Equal(t, uint32(0), len2, "second entry content length")

				// Third entry: ADD with "three" (starts at offset 44 + 32 + 1 + 4 + 0 = 81)
				offset = 81
				assert.Equal(t, byte(3), data[offset], "third entry hash[0]")
				assert.Equal(t, txmetacache.WireActionADD, data[offset+32], "third entry action")
				len3 := binary.LittleEndian.Uint32(data[offset+33 : offset+37])
				assert.Equal(t, uint32(5), len3, "third entry content length")
				assert.Equal(t, "three", string(data[offset+37:offset+42]), "third entry content")
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := serializeTxMetaBatch(tt.batch)
			tt.expected(t, result)
		})
	}
}

func Test_serializeTxMetaBatch_RoundTrip(t *testing.T) {
	// Create a batch with multiple entries
	hash1 := chainhash.Hash{}
	copy(hash1[:], bytes.Repeat([]byte{0xAA}, 32))
	hash2 := chainhash.Hash{}
	copy(hash2[:], bytes.Repeat([]byte{0xBB}, 32))
	hash3 := chainhash.Hash{}
	copy(hash3[:], bytes.Repeat([]byte{0xCC}, 32))

	batch := []*txmetaBatchItem{
		{hash: &hash1, metaBytes: []byte("metadata for tx1"), isDelete: false},
		{hash: &hash2, isDelete: true},
		{hash: &hash3, metaBytes: []byte("metadata for tx3 which is longer"), isDelete: false},
	}

	// Serialize
	data := serializeTxMetaBatch(batch)

	// Manually parse and verify round-trip
	offset := 0
	count := binary.LittleEndian.Uint32(data[offset:])
	offset += 4
	require.Equal(t, uint32(3), count)

	for i := uint32(0); i < count; i++ {
		var parsedHash chainhash.Hash
		copy(parsedHash[:], data[offset:offset+32])
		offset += 32

		action := data[offset]
		offset++

		contentLen := binary.LittleEndian.Uint32(data[offset:])
		offset += 4

		var content []byte
		if contentLen > 0 {
			content = data[offset : offset+int(contentLen)]
			offset += int(contentLen)
		}

		// Verify against original batch
		assert.Equal(t, batch[i].hash[:], parsedHash[:], "hash mismatch at entry %d", i)
		if batch[i].isDelete {
			assert.Equal(t, txmetacache.WireActionDELETE, action, "action mismatch at entry %d", i)
			assert.Equal(t, uint32(0), contentLen, "delete should have 0 content length")
		} else {
			assert.Equal(t, txmetacache.WireActionADD, action, "action mismatch at entry %d", i)
			assert.Equal(t, batch[i].metaBytes, content, "content mismatch at entry %d", i)
		}
	}
}

// Test_serializeTxMetaBatchV2 verifies the byte layout of the v2 wire format
// against the spec documented on serializeTxMetaBatchV2 and the symmetric
// parser in services/subtreevalidation/txmetaHandler.go.
func Test_serializeTxMetaBatchV2(t *testing.T) {
	h1 := chainhash.Hash{}
	copy(h1[:], bytes.Repeat([]byte{0xAA}, 32))
	h2 := chainhash.Hash{}
	copy(h2[:], bytes.Repeat([]byte{0xBB}, 32))

	items := []txmetaItemWithHash{
		{item: &txmetaBatchItem{hash: &h1, metaBytes: []byte("meta-1"), isDelete: false}, h: 0xDEADBEEFCAFEBABE},
		{item: &txmetaBatchItem{hash: &h2, isDelete: true}, h: 0x0102030405060708},
	}

	data := serializeTxMetaBatchV2(items, txmetacache.BucketsCount)

	assert.Equal(t, byte(0xFF), data[0], "magic byte")
	assert.Equal(t, byte(0x02), data[1], "version byte")
	assert.Equal(t, uint16(txmetacache.BucketsCount), binary.LittleEndian.Uint16(data[2:4]),
		"producer BucketsCount in the header")
	assert.Equal(t, uint32(2), binary.LittleEndian.Uint32(data[4:]), "entry count")

	// Entry 1 (ADD).
	off := 8
	assert.Equal(t, uint64(0xDEADBEEFCAFEBABE), binary.LittleEndian.Uint64(data[off:]), "entry 1 xxhash")
	off += 8
	assert.Equal(t, h1[:], data[off:off+32], "entry 1 hash")
	off += 32
	assert.Equal(t, txmetacache.WireActionADD, data[off], "entry 1 action")
	off++
	assert.Equal(t, uint32(6), binary.LittleEndian.Uint32(data[off:]), "entry 1 content length")
	off += 4
	assert.Equal(t, []byte("meta-1"), data[off:off+6], "entry 1 content")
	off += 6

	// Entry 2 (DELETE).
	assert.Equal(t, uint64(0x0102030405060708), binary.LittleEndian.Uint64(data[off:]), "entry 2 xxhash")
	off += 8
	assert.Equal(t, h2[:], data[off:off+32], "entry 2 hash")
	off += 32
	assert.Equal(t, txmetacache.WireActionDELETE, data[off], "entry 2 action")
	off++
	assert.Equal(t, uint32(0), binary.LittleEndian.Uint32(data[off:]), "entry 2 content length (DELETE => 0)")
	off += 4

	assert.Equal(t, len(data), off, "no trailing bytes")
}

// Test_sendTxMetaBatchV2_PartitionRouting verifies items are placed on the
// partition derived from xxhash(hash) according to the documented rule:
//
//	partition = (xxhash(hash) % BucketsCount) / (BucketsCount / NumPartitions)
//
// Items whose hashes land in the same partition's bucket range must share a
// single Kafka record; items in different ranges must be split.
func Test_sendTxMetaBatchV2_PartitionRouting(t *testing.T) {
	// Pick a numPartitions that divides BucketsCount under every build tag.
	// Production builds run BucketsCount=8192 so 32 partitions is realistic;
	// the testtxmetacache build tag uses BucketsCount=8 so we cap at that to
	// keep bucketsPerPartition >= 1 and avoid divide-by-zero in the routing
	// math. Cap value is 2 (the minimum needed to verify two-record output).
	numPartitions := 32
	if numPartitions > txmetacache.BucketsCount {
		numPartitions = txmetacache.BucketsCount
	}
	if numPartitions < 2 {
		t.Skipf("BucketsCount=%d too small to verify partition routing", txmetacache.BucketsCount)
	}
	bucketsPerPartition := txmetacache.BucketsCount / numPartitions

	// Find two hashes whose xxhash lands in different partitions.
	var h1, h2 chainhash.Hash
	var p1, p2 = -1, -1
	for seed := uint64(0); ; seed++ {
		var h chainhash.Hash
		binary.LittleEndian.PutUint64(h[:], seed)
		bucket := int(xxhash.Sum64(h[:]) % uint64(txmetacache.BucketsCount))
		p := bucket / bucketsPerPartition
		if p1 < 0 {
			h1 = h
			p1 = p
			continue
		}
		if p != p1 {
			h2 = h
			p2 = p
			break
		}
	}

	captured := make(map[int32]*kafka.Message)
	publish := func(m *kafka.Message) {
		captured[m.Partition] = m
	}

	v := &Validator{
		settings: &settings.Settings{
			Validator: settings.ValidatorSettings{
				TxMetaWireFormat:    "v2",
				TxMetaNumPartitions: numPartitions,
			},
		},
		txmetaKafkaProducerClient: &fakeAsyncProducer{publish: publish},
	}

	batch := []*txmetaBatchItem{
		{hash: &h1, metaBytes: []byte("a"), isDelete: false},
		{hash: &h2, metaBytes: []byte("b"), isDelete: false},
	}
	v.sendTxMetaBatchV2(batch)

	require.Len(t, captured, 2, "expected one Kafka record per non-empty partition")
	assert.Contains(t, captured, int32(p1))                                            //nolint:gosec // p1<NumPartitions
	assert.Contains(t, captured, int32(p2))                                            //nolint:gosec // p2<NumPartitions
	assert.Equal(t, byte(0xFF), captured[int32(p1)].Value[0], "v2 magic byte present") //nolint:gosec
	assert.Equal(t, byte(0xFF), captured[int32(p2)].Value[0], "v2 magic byte present") //nolint:gosec
}

// fakeAsyncProducer is a no-op KafkaAsyncProducerI used by the partition
// routing test to capture published messages without spinning up a real
// producer or broker. Only Publish is exercised.
type fakeAsyncProducer struct {
	kafka.KafkaAsyncProducerI
	publish func(*kafka.Message)
}

func (f *fakeAsyncProducer) Publish(m *kafka.Message) { f.publish(m) }

func (f *fakeAsyncProducer) TryPublish(m *kafka.Message) bool { f.publish(m); return true }

// parentLockingScript is the P2PKH script the height-lookup fixtures below fund
// their input from.
var parentLockingScript = func() []byte {
	b, err := hex.DecodeString("76a914000000000000000000000000000000000000000088ac")
	if err != nil {
		panic(err)
	}

	return b
}()

func TestGetUtxoBlockHeightAndExtendForParentTx_RecordedHeightFromStore(t *testing.T) {
	ctx := context.Background()

	// Create test transaction
	tx := bt.NewTx()
	require.NoError(t, tx.From("0000000000000000000000000000000000000000000000000000000000000000", 0, "76a914000000000000000000000000000000000000000088ac", 1000))
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 900))

	parentTxHash := *tx.Inputs[0].PreviousTxIDChainHash()

	// Create mock UTXO store
	mockUtxoStore := utxostore.MockUtxostore{}
	mockUtxoStore.On("GetBlockState").Return(utxostore.BlockState{Height: 1000, MedianTime: 1000000000})
	mockUtxoStore.On("ParentOutputsForValidation", mock.Anything, []utxostore.Outpoint{{TxID: parentTxHash, Vout: 0}}).Return([]utxostore.ParentOutput{{
		Status: utxostore.ParentOutputMined,
		Height: 999,
		// The parent read carries outputs because re-extension is unconditional
		// (GHSA-v76m-6vc7-g7c7); this mirrors the fixture's own input.
		Satoshis:      1000,
		LockingScript: bscript.NewFromBytes(parentLockingScript),
	}}, nil)

	v := &Validator{
		utxoStore: &mockUtxoStore,
	}

	// A parent with recorded BlockHeights resolves to its real stored height.
	utxoHeights, err := v.getUtxoBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), nil)

	require.NoError(t, err)
	assert.Equal(t, uint32(999), utxoHeights[0])
}

// The fallback path writes the unconfirmedParentHeight sentinel when the
// parent transaction is found in the UTXO store but has no block heights
// recorded — i.e. the parent UTXO is not yet confirmed. The BDK adapter
// (ScriptVerifierGoBDK.go) translates this sentinel outward —
// MEMPOOL_HEIGHT in consensus mode (BDK rejects with
// bad-txns-unconfirmed-input-in-block), or the candidate height in policy
// mode (matching svnode's GetInputScriptBlockHeight).
func TestGetUtxoBlockHeightAndExtendForParentTx_FallbackWritesUnconfirmedSentinel(t *testing.T) {
	ctx := context.Background()

	tx := bt.NewTx()
	require.NoError(t, tx.From("0000000000000000000000000000000000000000000000000000000000000000", 0, "76a914000000000000000000000000000000000000000088ac", 1000))
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 900))

	parentTxHash := *tx.Inputs[0].PreviousTxIDChainHash()

	// UTXO store returns a metadata record with empty BlockHeights — the
	// "parent exists but not yet confirmed" case that triggers the fallback.
	mockUtxoStore := utxostore.MockUtxostore{}
	mockUtxoStore.On("ParentOutputsForValidation", mock.Anything, []utxostore.Outpoint{{TxID: parentTxHash, Vout: 0}}).Return([]utxostore.ParentOutput{{
		Status: utxostore.ParentOutputNotMined,
		// The parent read carries outputs because re-extension is unconditional
		// (GHSA-v76m-6vc7-g7c7); this mirrors the fixture's own input.
		Satoshis:      1000,
		LockingScript: bscript.NewFromBytes(parentLockingScript),
	}}, nil)

	v := &Validator{
		utxoStore: &mockUtxoStore,
	}

	utxoHeights, err := v.getUtxoBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), nil)
	require.NoError(t, err)
	require.Equal(t, unconfirmedParentHeight, utxoHeights[0],
		"fallback must write the teranode-internal sentinel, not blockState.Height+1")

	// Regression pin: with the sentinel approach, GetBlockState is no longer
	// consulted on the fallback path — the adapter substitutes from blockHeight.
	mockUtxoStore.AssertNotCalled(t, "GetBlockState")
}

// CorruptMetaUtxoStore wraps a real UTXO store but corrupts the meta.Data returned
// by Create() so that MetaBytes() fails during serialization. This simulates a
// txmeta serialization error in the sendTxMetaToKafka path.
type CorruptMetaUtxoStore struct {
	*sql.Store
}

func (c *CorruptMetaUtxoStore) SupportsOutpointOnlySpend() bool { return false }

func (c *CorruptMetaUtxoStore) Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxostore.CreateOption) (*meta.Data, error) {
	metaData, err := c.Store.Create(ctx, tx, blockHeight, opts...)
	if err != nil {
		return nil, err
	}

	// Corrupt TxInpoints: append extra parent hashes so that ParentTxHashes is
	// strictly longer than the internal packed vout layout (one count + per-parent
	// vouts). go-subtree v1.4.1's Serialize fails fast with ErrParentTxHashesMismatch
	// when len(voutIdxs) < len(ParentTxHashes); v1.3.x checked an exact equality,
	// so a single appended hash used to suffice. Adding three keeps the test
	// portable across both checks.
	metaData.TxInpoints.ParentTxHashes = append(
		metaData.TxInpoints.ParentTxHashes,
		chainhash.Hash{0xDE, 0xAD},
		chainhash.Hash{0xBE, 0xEF},
		chainhash.Hash{0xCA, 0xFE},
	)

	return metaData, nil
}

func TestValidator_TwoPhaseCommitCompletesAfterTxMetaSerializationFailure(t *testing.T) {
	tracing.SetupMockTracer()
	// sendTxMetaToKafka records to prometheusValidatorSendToBlockValidationKafka,
	// which is registered lazily via sync.Once in initPrometheusMetrics. Without
	// this call the histogram is nil and .Observe panics when the test is the
	// first (or only) Validator test in the run.
	initPrometheusMetrics()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)

	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	realStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	corruptStore := &CorruptMetaUtxoStore{Store: realStore}

	txs := transactions.CreateTestTransactionChainWithCount(t, 3)

	// Seed parent tx (coinbase) as spendable
	_, err = realStore.Create(ctx, txs[0], 1, utxostore.WithLocked(false))
	require.NoError(t, err)

	blockAsmMock := blockassembly.NewMock()
	kafkaMock := kafka.NewKafkaAsyncProducerMock()

	testSettings := test.CreateBaseTestSettings(t)
	testSettings.BlockAssembly.Disabled = false
	testSettings.Validator.TxLockedMaxRetries = 0

	v := &Validator{
		logger:                    ulogger.TestLogger{},
		utxoStore:                 corruptStore,
		blockAssembler:            blockAsmMock,
		settings:                  testSettings,
		txValidator:               NewTxValidator(ulogger.TestLogger{}, test.CreateBaseTestSettings(t)),
		stats:                     gocore.NewStat("validator"),
		txmetaKafkaProducerClient: kafkaMock,
	}

	blockAsmMock.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(true, nil).Times(1)

	err = realStore.SetBlockHeight(2)
	require.NoError(t, err)
	err = realStore.SetMedianBlockTime(1700000000)
	require.NoError(t, err)

	opts := &Options{AddTXToBlockAssembly: true}

	// ValidateWithOptions should succeed despite the txmeta serialization failure
	// because the 2PC must still complete to unlock the transaction.
	txMetaData, err := v.ValidateWithOptions(ctx, txs[1], 2, opts)
	require.NoError(t, err, "ValidateWithOptions should return nil even when txmeta serialization fails")
	require.NotNil(t, txMetaData)

	// Verify the transaction was unlocked by 2PC
	storedMeta := &meta.Data{}
	err = realStore.GetMeta(ctx, txs[1].TxIDChainHash(), storedMeta)
	require.NoError(t, err)
	assert.False(t, storedMeta.Locked, "tx should be unlocked after 2PC completes despite txmeta serialization failure")
}

// TestEnsureMTPLoaded_ConcurrentCallsNeitherHangsNorRaces verifies that two concurrent
// EnsureMTPLoaded callers at the same blockHeight do not race on mtpStore.
//
// Prior to the mutex fix, the race detector reported a data race here because both
// goroutines simultaneously read len(v.mtpStore)==0 and then both appended to it.
// The test must be run with -race to catch the regression.
func TestEnsureMTPLoaded_ConcurrentCallsNeitherHangsNorRaces(t *testing.T) {
	const blockHeight = uint32(2_000) // above RegressionNet CSVHeight=576

	// The second concurrent caller must fast-path out under the mutex without loading again,
	// which is the production failure mode this test guards against.
	client := &idChainClient{Mock: &blockchain.Mock{}, tip: blockHeight - 1}

	tSettings := test.CreateBaseTestSettings(t)
	// Keep the load height inside the BIP68 range: regtest's Genesis height (100) is
	// below its CSV height (576), so EnsureMTPLoaded would otherwise load nothing.
	params := *tSettings.ChainCfgParams
	params.GenesisActivationHeight = ^uint32(0)
	tSettings.ChainCfgParams = &params

	v := &Validator{
		logger:           ulogger.TestLogger{},
		settings:         tSettings,
		blockchainClient: client,
		stats:            gocore.NewStat("validator_test"),
	}

	ctx := context.Background()
	var wg sync.WaitGroup
	errs := make([]error, 2)

	// Launch two concurrent EnsureMTPLoaded calls, mirroring the production scenario
	// where two CheckSubtreeFromBlock RPCs arrive before the first has populated mtpStore.
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			errs[idx] = v.EnsureMTPLoaded(ctx, blockHeight)
		}(i)
	}
	wg.Wait()

	require.NoError(t, errs[0])
	require.NoError(t, errs[1])

	// After both calls complete the store must be fully populated.
	require.Equal(t, int(blockHeight+1), len(v.mtpStore),
		"mtpStore must have exactly blockHeight+1 entries after concurrent load")

	// Spot-check a few values to confirm correct data (not a corrupted merge). Each entry is the
	// median of the timestamps below it; near genesis there are fewer than 11 of them.
	require.Zero(t, v.mtpStore[0])
	require.Equal(t, uint32(1_700_000_006+2), v.mtpStore[4], "an even count takes the upper middle, as SV Node does")
	require.Equal(t, uint32(1_700_000_006+2), v.mtpStore[5])
	require.Equal(t, uint32(1_700_000_000+100), v.mtpStore[100])
	require.Equal(t, uint32(1_700_000_000+blockHeight), v.mtpStore[blockHeight])
	require.Equal(t, blockHeight, v.mtpIDs[blockHeight])

	require.Equal(t, int32(1), client.loads.Load(), "the second caller must not load again")
}

// TestEnsureMTPLoaded_CrossBlockReadersAndWritersDoNotRace verifies that
// readers using the same pattern as validateTransaction (RLock + indexing)
// can run concurrently with an EnsureMTPLoaded extension for a later block
// without the race detector firing. The append in EnsureMTPLoaded may
// re-allocate the backing array and the overlap patch mutates entries
// in-place, so unsynchronised readers would race on slice-header / cell
// reads.
//
// This guards the cross-block scenario raised in PR review: block N's
// per-transaction goroutines are still reading mtpStore when block N+1's
// EnsureMTPLoaded runs.
func TestEnsureMTPLoaded_CrossBlockReadersAndWritersDoNotRace(t *testing.T) {
	const (
		initialHeight  = uint32(2_000)
		extendedHeight = uint32(2_500)
	)

	client := &idChainClient{Mock: &blockchain.Mock{}, tip: extendedHeight - 1}

	tSettings := test.CreateBaseTestSettings(t)
	// Keep the load height inside the BIP68 range: regtest's Genesis height (100) is
	// below its CSV height (576), so EnsureMTPLoaded would otherwise load nothing.
	params := *tSettings.ChainCfgParams
	params.GenesisActivationHeight = ^uint32(0)
	tSettings.ChainCfgParams = &params

	v := &Validator{
		logger:           ulogger.TestLogger{},
		settings:         tSettings,
		blockchainClient: client,
		stats:            gocore.NewStat("validator_test"),
	}

	ctx := context.Background()

	// Prime the store at the initial height so the second EnsureMTPLoaded
	// hits the extension path (overlap patch + append).
	require.NoError(t, v.EnsureMTPLoaded(ctx, initialHeight))

	const readers = 8
	const readsPerGoroutine = 200

	stop := make(chan struct{})
	var wg sync.WaitGroup

	for r := 0; r < readers; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < readsPerGoroutine; i++ {
				select {
				case <-stop:
					return
				default:
				}
				// Read through validateTransaction's own reader, so the test
				// fails under -race if readMTPsLocked stops taking the lock.
				// The extension reassigns v.mtpStore while the readers run.
				_, _, _ = v.readMTPsLocked(initialHeight, 1, 0, nil, nil, []uint32{0, initialHeight / 2, initialHeight - 1})
			}
		}()
	}

	// Concurrently extend the store to a later block height. Without the
	// reader-side RLock this append/patch races with the readers.
	var extendErr error

	wg.Add(1)
	go func() {
		defer wg.Done()
		// require.* uses runtime.Goexit which only stops the goroutine it runs
		// in; capture and assert from the main test goroutine after wg.Wait.
		extendErr = v.EnsureMTPLoaded(ctx, extendedHeight)
	}()

	wg.Wait()
	close(stop)

	require.NoError(t, extendErr)
	require.GreaterOrEqual(t, len(v.mtpStore), int(extendedHeight+1))

	// The initial load and the extension each loaded exactly once.
	require.Equal(t, int32(2), client.loads.Load())
}

// TestReadMTPsLocked_HappyPath verifies the reader returns each input's MTP from the
// store when mtpStore is fully populated and no base is named.
func TestReadMTPsLocked_HappyPath(t *testing.T) {
	v := &Validator{
		logger: ulogger.TestLogger{},
		mtpStore: []uint32{
			1_700_000_000, // height 0
			1_700_000_010, // height 1
			1_700_000_020, // height 2
			1_700_000_030, // height 3
			1_700_000_040, // height 4
		},
	}

	utxoMTPs, _, err := v.readMTPsLocked(4, 1_800_000_000, 0, nil, nil, []uint32{0, 2, 3})
	require.NoError(t, err)
	require.Equal(t, []uint32{1_700_000_000, 1_700_000_020, 1_700_000_030}, utxoMTPs)
}

// TestReadMTPsLocked_ClampsOutOfRangeUTXOs verifies that coins at or above the block height (a
// same-block parent, or the unconfirmed sentinel) take the caller's blockMTP, the candidate's
// parent MTP; mtpStore[blockHeight] is never read.
func TestReadMTPsLocked_ClampsOutOfRangeUTXOs(t *testing.T) {
	v := &Validator{
		logger: ulogger.TestLogger{},
		mtpStore: []uint32{
			1_700_000_000,
			1_700_000_010,
			1_700_000_020,
		},
	}

	utxoMTPs, _, err := v.readMTPsLocked(2, 1_800_000_000, 0, nil, nil, []uint32{0, 99, 1, 2})
	require.NoError(t, err)
	require.Equal(t, []uint32{1_700_000_000, 1_800_000_000, 1_700_000_010, 1_800_000_000}, utxoMTPs)
}

// bip68ForkValidator builds a validator whose mtpStore holds the main chain's medians,
// MTP(h) = 1_700_000_000 + h for every h up to blockHeight, with mainnet parameters so
// blockHeight is inside the BIP68 range.
func bip68ForkValidator(t *testing.T, blockHeight uint32) *Validator {
	t.Helper()
	initPrometheusMetrics()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.ChainCfgParams, _ = chaincfg.GetChainParams("mainnet")

	mtpStore := make([]uint32, blockHeight+1)
	for i := range mtpStore {
		mtpStore[i] = uint32(1_700_000_000 + i)
	}

	v := &Validator{
		logger:           ulogger.TestLogger{},
		settings:         tSettings,
		txValidator:      NewTxValidator(ulogger.TestLogger{}, tSettings),
		blockchainClient: &blockchain.Mock{},
		stats:            gocore.NewStat("validator_test"),
		mtpStore:         mtpStore,
	}
	v.txValidator.(*TxValidator).bdk = noopBDKValidator{}

	return v
}

// bip68Tx returns an extended version 1 tx with one input and no relative lock.
func bip68Tx(t *testing.T) *bt.Tx {
	t.Helper()

	tx, err := bt.NewTxFromString("010000000000000000ef01f80f63b70d76242a60f6a222e536f1383b6ac11ff69bb0b026871dfe8255ae5e010000006a47304402204dcc5d16184a0f5b73a56a9984de0156e60f486af4b9feb304c1e7a0bebeba50022029d2c4f7614438a3bb33b90ea6251aa760a2e6645068338faab2e65f7a54ca700121033ce8391ba0f2ffa4b39947920a28958b14569c382dab826e3e86253d6f2d6be6ffffffff906ca312000000001976a9143a570d7cd342bb8cf54193d2919d12f1b85f03cc88ac022000fc09000000001976a914dc1b13bfce97785162b14dc583947bc2e379eaa288ac501ea708000000001976a9144e70c86128dc5d236d7d79bd9e011e25ce9295aa88ac00000000")
	require.NoError(t, err)
	require.True(t, tx.IsExtended())

	return tx
}

// bip68TimeLockedTx returns a version 2 tx whose only input carries a time-based relative
// lock of one 512-second unit.
func bip68TimeLockedTx(t *testing.T) *bt.Tx {
	t.Helper()

	tx := bip68Tx(t)
	tx.Version = 2
	tx.Inputs[0].SequenceNumber = SequenceLockTimeTypeFlag | 1

	return tx
}

// TestValidateTransaction_BIP68BlockTimeFollowsCandidateBranch checks that a one-unit time lock
// on a coin at H-1 is judged against Options.CandidateParentMedianTime, not mtpStore[H]: each
// case puts the two on opposite sides of the lock.
func TestValidateTransaction_BIP68BlockTimeFollowsCandidateBranch(t *testing.T) {
	const blockHeight = uint32(500_000)

	coinTime := uint32(1_700_000_000) + blockHeight - 1

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	t.Run("candidate branch meets the lock the main chain does not", func(t *testing.T) {
		v := bip68ForkValidator(t, blockHeight)
		// main chain: MTP(H) = coin time + 1, short of the 512 seconds the lock needs

		err := v.validateTransaction(ctx, bip68TimeLockedTx(t), blockHeight, []uint32{blockHeight - 1},
			&Options{SkipPolicyChecks: true, CandidateParentMedianTime: coinTime + 10_000})
		require.NoError(t, err)
	})

	t.Run("candidate branch misses the lock the main chain meets", func(t *testing.T) {
		v := bip68ForkValidator(t, blockHeight)
		v.mtpStore[blockHeight] = coinTime + 10_000

		err := v.validateTransaction(ctx, bip68TimeLockedTx(t), blockHeight, []uint32{blockHeight - 1},
			&Options{SkipPolicyChecks: true, CandidateParentMedianTime: coinTime + 1})
		require.Error(t, err)
		require.Contains(t, err.Error(), "transaction sequence lock time not satisfied")
	})

	t.Run("same-block parent takes the candidate parent median as its coin time", func(t *testing.T) {
		v := bip68ForkValidator(t, blockHeight)
		// A coin at the candidate's own height has the candidate's parent as its ancestor, so
		// its coin time equals the block time and a one-unit lock cannot be met in this block.
		// A coin time of zero would meet it.

		err := v.validateTransaction(ctx, bip68TimeLockedTx(t), blockHeight, []uint32{blockHeight},
			&Options{SkipPolicyChecks: true, CandidateParentMedianTime: coinTime + 10_000})
		require.Error(t, err)
		require.Contains(t, err.Error(), "transaction sequence lock time not satisfied")
	})
}

// TestValidateTransaction_BIP68ForkCoinReadsItsOwnBranch checks that a coin at H-5 on the
// candidate's branch (overlay H-8 to H-1) takes its coin time from Options.CandidateForkMTPs:
// the branch and main-chain medians fall on opposite sides of a one-unit lock.
func TestValidateTransaction_BIP68ForkCoinReadsItsOwnBranch(t *testing.T) {
	const (
		blockHeight = uint32(500_000)
		forkStart   = blockHeight - 8
		coinHeight  = blockHeight - 5
	)

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	forkMTPs := func(coinTime uint32) []uint32 {
		mtps := make([]uint32, blockHeight-forkStart)
		for i := range mtps {
			mtps[i] = uint32(1_700_000_000) + forkStart + uint32(i) + 7_200
		}

		mtps[coinHeight-forkStart] = coinTime

		return mtps
	}

	t.Run("lock not met on the candidate branch", func(t *testing.T) {
		v := bip68ForkValidator(t, blockHeight)
		branchCoinTime := v.mtpStore[coinHeight] + 7_200

		err := v.validateTransaction(ctx, bip68TimeLockedTx(t), blockHeight, []uint32{coinHeight}, &Options{
			SkipPolicyChecks:          true,
			CandidateParentMedianTime: branchCoinTime + 100,
			CandidateForkStartHeight:  forkStart,
			CandidateForkMTPs:         forkMTPs(branchCoinTime),
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "transaction sequence lock time not satisfied")
	})

	t.Run("lock met on the candidate branch", func(t *testing.T) {
		v := bip68ForkValidator(t, blockHeight)
		// the branch coin time is earlier than the main chain's, and the block time is 100
		// seconds after the main-chain coin time
		branchCoinTime := v.mtpStore[coinHeight] - 1_000

		err := v.validateTransaction(ctx, bip68TimeLockedTx(t), blockHeight, []uint32{coinHeight}, &Options{
			SkipPolicyChecks:          true,
			CandidateParentMedianTime: v.mtpStore[coinHeight] + 100,
			CandidateForkStartHeight:  forkStart,
			CandidateForkMTPs:         forkMTPs(branchCoinTime),
		})
		require.NoError(t, err)
	})
}

// TestReadMTPsLocked_ForkMTPs checks which source each coin height reads with a branch overlay
// (store below the fork, overlay up to the parent, block time at the candidate's height), and
// that an overlay not ending at the candidate's parent is refused.
func TestReadMTPsLocked_ForkMTPs(t *testing.T) {
	v := &Validator{mtpStore: []uint32{100, 101, 102, 103, 104, 105}}

	tests := []struct {
		name      string
		forkStart uint32
		want      []uint32
		wantErr   bool
	}{
		{name: "overlay ends at the parent", forkStart: 3, want: []uint32{102, 203, 204, 999}},
		{name: "overlay ends below the parent", forkStart: 2, wantErr: true},
		{name: "overlay runs past the parent", forkStart: 4, wantErr: true},
	}

	t.Run("store does not hold the base", func(t *testing.T) {
		v := &Validator{mtpStore: []uint32{100, 101, 102, 103, 104, 105}, mtpIDs: []uint32{0, 1, 2, 3, 4, 5}}

		_, held, err := v.readMTPsLocked(5, 999, 3, []uint32{203, 204}, &mtpBase{entry: 3, id: 9}, []uint32{2})
		require.NoError(t, err)
		require.False(t, held)

		utxoMTPs, held, err := v.readMTPsLocked(5, 999, 3, []uint32{203, 204}, &mtpBase{entry: 3, id: 3}, []uint32{2})
		require.NoError(t, err)
		require.True(t, held)
		require.Equal(t, []uint32{102}, utxoMTPs)

		short := &Validator{mtpStore: v.mtpStore, mtpIDs: []uint32{0, 1, 2}}
		_, held, err = short.readMTPsLocked(5, 999, 3, []uint32{203, 204}, &mtpBase{entry: 3, id: 3}, []uint32{2})
		require.NoError(t, err)
		require.False(t, held, "a base past the recorded IDs is not held")
	})

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			utxoMTPs, _, err := v.readMTPsLocked(5, 999, tc.forkStart, []uint32{203, 204}, nil, []uint32{2, 3, 4, 5})
			if tc.wantErr {
				require.ErrorContains(t, err, "must end at the candidate's parent")
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, utxoMTPs)
		})
	}
}

// TestValidateTransaction_BIP68PathReadsMTPStore drives validateTransaction
// through the SkipPolicyChecks BIP68 branch with a populated mtpStore. The
// goal is coverage on the MTP-reading code path (`readMTPsLocked` call,
// error wiring, ValidateBIP68 invocation) — the actual BIP68 lock-time
// arithmetic is exercised by the dedicated TxValidator_bip68 tests.
func TestValidateTransaction_BIP68PathReadsMTPStore(t *testing.T) {
	// Mainnet sets CSVHeight = 419328 and Genesis = 620538; 500,000 is inside that range.
	const blockHeight = uint32(500_000)

	v := bip68ForkValidator(t, blockHeight)

	ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
	defer endSpan()

	// utxoHeight at blockHeight-1 is well within the populated range so the
	// per-input MTP lookup uses mtpStore[h] (the in-range branch).
	err := v.validateTransaction(ctx, bip68Tx(t), blockHeight, []uint32{blockHeight - 1}, &Options{SkipPolicyChecks: true, CandidateParentMedianTime: 1_700_000_000 + blockHeight})
	require.NoError(t, err)
}

// TestValidateTransaction_BIP68FailsWithoutItsMTPs checks that a block in the BIP68 range fails,
// rather than judging locks against zero, without a loaded mtpStore or a candidate-parent MTP.
func TestValidateTransaction_BIP68FailsWithoutItsMTPs(t *testing.T) {
	const blockHeight = uint32(500_000)

	tests := []struct {
		name                      string
		emptyStore                bool
		candidateParentMedianTime uint32
		wantErr                   string
	}{
		{name: "store not loaded", emptyStore: true, candidateParentMedianTime: 1_700_000_000, wantErr: "MTP store not loaded up to height"},
		{name: "no candidate-parent MTP", candidateParentMedianTime: 0, wantErr: "BIP68 requires Options.CandidateParentMedianTime"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			v := bip68ForkValidator(t, blockHeight)
			if tc.emptyStore {
				v.mtpStore = nil
			}

			ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")
			defer endSpan()

			err := v.validateTransaction(ctx, bip68TimeLockedTx(t), blockHeight, []uint32{blockHeight - 1},
				&Options{SkipPolicyChecks: true, CandidateParentMedianTime: tc.candidateParentMedianTime})
			require.Error(t, err)
			require.Contains(t, err.Error(), tc.wantErr)
		})
	}
}

// TestValidateTransaction_OutsideBIP68RangeSkipsMTPReads checks that a block below CSVHeight,
// or at or above GenesisActivationHeight, reads no MTPs: BIP68 is a no-op there, so an empty
// mtpStore and a missing candidate-parent MTP must not fail the transaction.
func TestValidateTransaction_OutsideBIP68RangeSkipsMTPReads(t *testing.T) {
	v := bip68ForkValidator(t, 0)
	v.mtpStore = nil

	params := v.settings.ChainCfgParams

	for _, blockHeight := range []uint32{params.CSVHeight - 1, params.GenesisActivationHeight} {
		ctx, _, endSpan := tracing.Tracer("validator").Start(context.Background(), "Test")

		err := v.validateTransaction(ctx, bip68TimeLockedTx(t), blockHeight, []uint32{blockHeight - 1}, &Options{SkipPolicyChecks: true})
		endSpan()
		require.NoError(t, err, "height %d", blockHeight)
	}
}

// TestEnsureMTPLoaded_OutsideBIP68RangeFetchesNothing checks that the MTP pre-warm is a no-op
// below CSVHeight and at or above GenesisActivationHeight. The blockchain mock has no
// expectations, so any fetch would panic.
func TestEnsureMTPLoaded_OutsideBIP68RangeFetchesNothing(t *testing.T) {
	v := bip68ForkValidator(t, 0)
	v.mtpStore = nil

	genesis := v.settings.ChainCfgParams.GenesisActivationHeight

	require.NoError(t, v.EnsureMTPLoaded(context.Background(), v.settings.ChainCfgParams.CSVHeight-1))
	require.NoError(t, v.EnsureMTPLoaded(context.Background(), genesis))
	require.NoError(t, v.EnsureMTPLoaded(context.Background(), genesis+100_000))
	require.Empty(t, v.mtpStore)
}

// TestReadMTPsLocked_GuardFiresOnUnpopulatedStore verifies the reader returns a processing
// error when the store is not loaded up to blockHeight and no base is named.
func TestReadMTPsLocked_GuardFiresOnUnpopulatedStore(t *testing.T) {
	// Length 5 is the boundary: the store must hold entry 5 itself.
	for _, length := range []int{2, 5} {
		v := &Validator{logger: ulogger.TestLogger{}, mtpStore: make([]uint32, length)}

		utxoMTPs, _, err := v.readMTPsLocked(5, 1_800_000_000, 0, nil, nil, []uint32{0})
		require.ErrorContains(t, err, "MTP store not loaded up to height 5", "length %d", length)
		require.Nil(t, utxoMTPs)
	}
}

// laneShadowValidator is parentOutputsValidator at utxostore_laneMigration shadow.
func laneShadowValidator(t *testing.T, store utxostore.Store) *Validator {
	t.Helper()

	return laneValidatorAt(t, store, settings.LaneMigrationShadow)
}

// laneValidatorAt is parentOutputsValidator at the utxostore_laneMigration step; at lanes it logs
// to a test logger.
func laneValidatorAt(t *testing.T, store utxostore.Store, step settings.LaneMigration) *Validator {
	t.Helper()

	v := parentOutputsValidator(t, store)
	v.settings.UtxoStore.LaneMigration = step

	if step == settings.LaneMigrationLanes {
		v.logger = ulogger.TestLogger{}
	}

	return v
}

// At shadow the parents' lane positions come from the one parent read the validator already makes,
// whether the store answers it or the caller prefetched the parent.
func TestParentLanePositionsComeFromTheParentRead(t *testing.T) {
	ctx := context.Background()
	base := parentOutputsStore(t)

	s0 := bscript.NewFromBytes([]byte{0x76, 0xa9, 0x00})
	first := storedParent(t, base, 1, 120, s0, s0)
	second := storedParent(t, base, 2, 0, s0)

	positions := map[chainhash.Hash]uint64{
		*first.TxIDChainHash():  lane.Pack(7, 100),
		*second.TxIDChainHash(): lane.Pack(8, 200),
	}

	store := &countingParentStore{Store: base}
	store.override = func(answers []utxostore.ParentOutput) ([]utxostore.ParentOutput, error) {
		for i := range answers {
			answers[i].LanePosition = positions[store.outpoints[len(store.outpoints)-len(answers)+i].TxID]
		}

		return answers, nil
	}

	tx := parentOutputsChild(t, []chainhash.Hash{*second.TxIDChainHash(), *first.TxIDChainHash(), *first.TxIDChainHash()}, []uint32{0, 0, 1})

	_, parentLanes, _, _, _, err := laneShadowValidator(t, store).getTransactionInputBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), &Options{})
	require.NoError(t, err)
	require.Equal(t, []uint64{lane.Pack(8, 200), lane.Pack(7, 100)}, parentLanes)
	require.Equal(t, 1, store.calls, "no read is added for the positions")

	t.Run("prefetched", func(t *testing.T) {
		prefetched := map[chainhash.Hash]*meta.Data{
			*first.TxIDChainHash(): {Tx: first, BlockHeights: []uint32{120}, LanePosition: lane.Pack(9, 1)},
		}

		calls := store.calls

		_, parentLanes, _, _, _, err := laneShadowValidator(t, store).getTransactionInputBlockHeightsAndExtendTx(ctx, tx, tx.TxID(),
			&Options{PrefetchedOutputs: prefetchedOutputs(tx, prefetched)})
		require.NoError(t, err)
		require.Equal(t, []uint64{lane.Pack(8, 200), lane.Pack(9, 1)}, parentLanes)
		require.Equal(t, calls+1, store.calls, "only the parent not prefetched is read")
	})

	t.Run("off", func(t *testing.T) {
		_, parentLanes, _, _, _, err := parentOutputsValidator(t, store).getTransactionInputBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), &Options{})
		require.NoError(t, err)
		require.Nil(t, parentLanes)
	})

	// Under strict lane input a parent answered without a valid position is a processing error, not
	// a verdict on the transaction, whichever route answered it; lenient shadow lets it through.
	strictCases := []struct {
		name       string
		strict     bool
		prefetched bool
		position   uint64
		wantErr    bool
	}{
		{"strict, store answer without a position", true, false, lane.None, true},
		{"strict, prefetched parent without a position", true, true, lane.None, true},
		{"strict, store answer with a position", true, false, lane.Pack(4, 4), false},
		{"strict, prefetched parent with a position", true, true, lane.Pack(4, 4), false},
		{"lenient shadow, store answer without a position", false, false, lane.None, false},
		{"lenient shadow, prefetched parent without a position", false, true, lane.None, false},
	}

	for _, c := range strictCases {
		t.Run(c.name, func(t *testing.T) {
			strictStore := &countingParentStore{Store: base}
			strictStore.override = func(answers []utxostore.ParentOutput) ([]utxostore.ParentOutput, error) {
				for i := range answers {
					answers[i].LanePosition = lane.Pack(8, 200)
					if !c.prefetched {
						answers[i].LanePosition = c.position
					}
				}

				return answers, nil
			}

			v := laneShadowValidator(t, strictStore)
			v.settings.UtxoStore.SetLaneConversionFinished(c.strict)
			require.Equal(t, c.strict, v.settings.UtxoStore.LaneStrict())

			opts := &Options{}
			if c.prefetched {
				opts.PrefetchedOutputs = prefetchedOutputs(tx, map[chainhash.Hash]*meta.Data{
					*first.TxIDChainHash(): {Tx: first, BlockHeights: []uint32{120}, LanePosition: c.position},
				})
			}

			_, parentLanes, _, _, _, err := v.getTransactionInputBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), opts)
			if c.wantErr {
				require.Error(t, err)
				require.ErrorIs(t, err, errors.ErrProcessing)
				require.False(t, errors.Is(err, errors.ErrTxInvalid), "a missing position says nothing about the transaction")

				return
			}

			require.NoError(t, err)
			require.Len(t, parentLanes, 2)
		})
	}
}

// MissingParentTxID reads the parent from the rejection's message, so it finds
// it under wrappers and across the gRPC and HTTP boundaries, which drop error data.
func TestMissingParentTxID(t *testing.T) {
	parent := chainhash.Hash{0xbe, 0xef}
	rejection := errors.NewTxMissingParentError("[Validate][%s] "+missingParentMarker+"%s", "child", parent)

	// The verdict header the validator's /tx sets, rebuilt the way propagation's
	// large-transaction fallback rebuilds it.
	header := http.Header{}
	errors.AttachHTTPError(header, rejection)
	verdict := errors.HTTPErrorFrom(header)
	require.NotNil(t, verdict)

	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"the rejection", rejection, parent.String()},
		{"under a wrapper", errors.NewProcessingError("[ProcessTransaction][child] failed to validate transaction", rejection), parent.String()},
		{"after the gRPC round trip", errors.UnwrapGRPC(errors.WrapGRPC(rejection)), parent.String()},
		{"after the HTTP verdict header", errors.New(verdict.Code(), "[ProcessTransaction][child] %s", verdict.Message()), parent.String()},
		{"another code with the same text", errors.NewProcessingError("[Validate][child] "+missingParentMarker+"%s", parent), ""},
		{"no txid after the marker", errors.NewTxMissingParentError("[Validate][child] " + missingParentMarker + "unknown"), ""},
		{"not hex after the marker", errors.NewTxMissingParentError("[Validate][child] " + missingParentMarker + strings.Repeat("z", chainhash.MaxHashStringSize)), ""},
		{"no error", nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, MissingParentTxID(tc.err))
		})
	}
}

// Under strict lane input a parent without a lane position never hides a verdict that parent
// resolution reaches: an input spending an output its parent lacks, or a missing parent, wins in
// either input order, whether the store answered each parent or the caller prefetched it.
func TestStrictLaneRefusalNeverHidesAParentVerdict(t *testing.T) {
	ctx := context.Background()
	base := parentOutputsStore(t)

	s0 := bscript.NewFromBytes([]byte{0x76, 0xa9, 0x00})
	noPosition := storedParent(t, base, 21, 120, s0, s0)
	withPosition := storedParent(t, base, 22, 120, s0)
	noPositionToo := storedParent(t, base, 23, 120, s0)

	store := &countingParentStore{Store: base}
	store.override = func(answers []utxostore.ParentOutput) ([]utxostore.ParentOutput, error) {
		for i := range answers {
			if store.outpoints[len(store.outpoints)-len(answers)+i].TxID == *withPosition.TxIDChainHash() {
				answers[i].LanePosition = lane.Pack(3, 3)
			}
		}

		return answers, nil
	}

	type input struct {
		parent chainhash.Hash
		vout   uint32
	}

	refused := input{*noPosition.TxIDChainHash(), 0}
	invalid := input{*withPosition.TxIDChainHash(), 5}
	absent := input{chainhash.Hash{0xde, 0xad}, 0}
	secondRefused := input{*noPositionToo.TxIDChainHash(), 0}

	prefetchedEntry := map[chainhash.Hash]*meta.Data{
		refused.parent: {Tx: noPosition, BlockHeights: []uint32{120}},
		invalid.parent: {Tx: withPosition, BlockHeights: []uint32{120}, LanePosition: lane.Pack(3, 3)},
	}

	type verdictCase struct {
		name       string
		inputs     []input
		prefetched []chainhash.Hash
		want       error
	}

	cases := make([]verdictCase, 0, 11)

	for _, refusedPrefetched := range []bool{false, true} {
		for _, invalidPrefetched := range []bool{false, true} {
			var prefetched []chainhash.Hash
			if refusedPrefetched {
				prefetched = append(prefetched, refused.parent)
			}

			if invalidPrefetched {
				prefetched = append(prefetched, invalid.parent)
			}

			name := fmt.Sprintf("refusal prefetched %t, invalid prefetched %t", refusedPrefetched, invalidPrefetched)
			cases = append(cases,
				verdictCase{name + ", refusal first", []input{refused, invalid}, prefetched, errors.ErrTxInvalid},
				verdictCase{name + ", invalid first", []input{invalid, refused}, prefetched, errors.ErrTxInvalid},
			)
		}
	}

	cases = append(cases,
		verdictCase{"refusal first, then a missing parent", []input{refused, absent}, nil, errors.ErrTxMissingParent},
		verdictCase{"missing parent first, then the refusal", []input{absent, refused}, nil, errors.ErrTxMissingParent},
		verdictCase{"prefetched refusal, then a missing parent", []input{refused, absent}, []chainhash.Hash{refused.parent}, errors.ErrTxMissingParent},
	)

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			v := laneShadowValidator(t, store)
			v.settings.UtxoStore.SetLaneConversionFinished(true)

			prefetched := map[chainhash.Hash]*meta.Data{}
			for _, p := range c.prefetched {
				prefetched[p] = prefetchedEntry[p]
			}

			parents := make([]chainhash.Hash, len(c.inputs))
			vouts := make([]uint32, len(c.inputs))

			for i, in := range c.inputs {
				parents[i], vouts[i] = in.parent, in.vout
			}

			tx := parentOutputsChild(t, parents, vouts)
			opts := &Options{PrefetchedOutputs: prefetchedOutputs(tx, prefetched)}
			before := lane.StrictRefusals("validator", lane.StrictStoreRead, lane.StrictReasonParentMissing)

			_, _, _, _, _, err := v.getTransactionInputBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), opts)
			require.ErrorIs(t, err, c.want)
			require.InDelta(t, before, lane.StrictRefusals("validator", lane.StrictStoreRead, lane.StrictReasonParentMissing), 0, "a refusal the verdict outranks is not counted")

			if c.want == errors.ErrTxMissingParent {
				// The absent parent, wherever it sits among the inputs: propagation logs it.
				require.Equal(t, absent.parent.String(), MissingParentTxID(err))
			}
		})
	}

	// With no verdict the refusal is returned, counted once however many parents lack a position,
	// including when every parent was prefetched and the store is not read at all.
	for _, c := range []struct {
		name       string
		prefetched map[chainhash.Hash]*meta.Data
		parents    []chainhash.Hash
		vouts      []uint32
	}{
		{"store answers", nil, []chainhash.Hash{refused.parent, *withPosition.TxIDChainHash(), refused.parent}, []uint32{0, 0, 1}},
		{"one parent prefetched", map[chainhash.Hash]*meta.Data{refused.parent: prefetchedEntry[refused.parent]}, []chainhash.Hash{refused.parent, *withPosition.TxIDChainHash(), refused.parent}, []uint32{0, 0, 1}},
		{"every parent prefetched", map[chainhash.Hash]*meta.Data{refused.parent: prefetchedEntry[refused.parent]}, []chainhash.Hash{refused.parent, refused.parent}, []uint32{0, 1}},
		{"two prefetched parents without positions", map[chainhash.Hash]*meta.Data{refused.parent: prefetchedEntry[refused.parent], secondRefused.parent: {Tx: noPositionToo, BlockHeights: []uint32{120}}}, []chainhash.Hash{refused.parent, secondRefused.parent}, []uint32{0, 0}},
		{"two parents without positions, store answers", nil, []chainhash.Hash{refused.parent, secondRefused.parent}, []uint32{0, 0}},
	} {
		t.Run("no verdict, "+c.name, func(t *testing.T) {
			v := laneShadowValidator(t, store)
			v.settings.UtxoStore.SetLaneConversionFinished(true)

			tx := parentOutputsChild(t, c.parents, c.vouts)
			opts := &Options{PrefetchedOutputs: prefetchedOutputs(tx, c.prefetched)}
			before := lane.StrictRefusals("validator", lane.StrictStoreRead, lane.StrictReasonParentMissing)

			_, _, _, _, _, err := v.getTransactionInputBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), opts)
			require.ErrorIs(t, err, errors.ErrProcessing)
			require.False(t, errors.Is(err, errors.ErrTxInvalid))
			require.ErrorContains(t, err, "no valid lane position")
			require.ErrorContains(t, err, refused.parent.String(), "the first refusal met is the one named")
			require.InDelta(t, before+1, lane.StrictRefusals("validator", lane.StrictStoreRead, lane.StrictReasonParentMissing), 0)
		})
	}
}

// existingTxMeta reads the position the stored record holds, the one that won, only at shadow; off
// it makes no second read and the position stays 0.
func TestExistingTxMetaReadsTheStoredLanePosition(t *testing.T) {
	ctx := context.Background()
	base := parentOutputsStore(t)
	base.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(6, 1)))

	s0 := bscript.NewFromBytes([]byte{0x76, 0xa9, 0x00})
	stored := storedParent(t, base, 5, 0, s0)

	got, err := base.Get(ctx, stored.TxIDChainHash(), fields.LanePosition)
	require.NoError(t, err)
	require.Equal(t, lane.Pack(6, 1), got.LanePosition, "the fixture stored a position")

	var plain meta.Data
	require.NoError(t, base.GetMeta(ctx, stored.TxIDChainHash(), &plain))

	cases := []struct {
		name         string
		validator    func(utxostore.Store) *Validator
		wantGets     int
		wantGetMetas int
		want         uint64
	}{
		{"shadow", func(s utxostore.Store) *Validator { return laneShadowValidator(t, s) }, 1, 0, lane.Pack(6, 1)},
		{"off", func(s utxostore.Store) *Validator { return parentOutputsValidator(t, s) }, 0, 1, lane.None},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			store := &countingGetStore{Store: base}

			data, err := c.validator(store).existingTxMeta(ctx, stored.TxIDChainHash())
			require.NoError(t, err)
			require.Equal(t, c.want, data.LanePosition)
			require.Equal(t, c.wantGets, store.gets, "at shadow the position comes in the one read")
			require.Equal(t, c.wantGetMetas, store.getMetas, "off reads as GetMeta, as before lane positions")

			// The fields the resubmission answer reads are those GetMeta gives.
			require.Equal(t, plain.Locked, data.Locked)
			require.Equal(t, plain.Conflicting, data.Conflicting)
			require.Equal(t, plain.BlockIDs, data.BlockIDs)
			require.Equal(t, plain.Fee, data.Fee)
			require.Equal(t, plain.TxInpoints, data.TxInpoints)
		})
	}

	missing := laneShadowValidator(t, base)
	missing.logger = ulogger.TestLogger{}

	_, err = missing.existingTxMeta(ctx, &chainhash.Hash{0xff})
	require.Error(t, err, "a record the store does not hold is an error, not empty metadata")

	// The read is bounded by the store's per-operation timeout, 5 s when unset: the caller may hold
	// the transaction's lock on a context that never ends.
	for _, timeout := range []time.Duration{50 * time.Millisecond, 0} {
		t.Run(fmt.Sprintf("bounded, store timeout %s", timeout), func(t *testing.T) {
			stalling := &stallingGetStore{Store: base, stall: timeout > 0}
			v := laneShadowValidator(t, stalling)
			v.settings.UtxoStore.DBTimeout = timeout
			v.settings.UtxoStore.SetLaneConversionFinished(true)

			bound := timeout
			if bound == 0 {
				bound = 5 * time.Second
			}

			before := lane.StrictRefusals("validator", lane.StrictStoreRead, lane.StrictReasonOwnMissing)

			_, err := v.existingTxMeta(ctx, stored.TxIDChainHash())
			require.Error(t, err)
			require.InDelta(t, before, lane.StrictRefusals("validator", lane.StrictStoreRead, lane.StrictReasonOwnMissing), 0, "a failed read is an error, not a refusal")
			require.LessOrEqual(t, stalling.window, bound)
			require.Greater(t, stalling.window, bound/2)

			if stalling.stall {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
		})
	}

	// Before strict input a failed or empty read is answered as before lane positions, by GetMeta and
	// without the position.
	for name, store := range map[string]utxostore.Store{"read fails": &stallingGetStore{Store: base}, "read empty": &nilGetStore{Store: base}} {
		t.Run("lenient, "+name, func(t *testing.T) {
			v := laneShadowValidator(t, store)
			captured := &warnCapture{}
			v.logger = captured
			before := lane.StrictRefusals("validator", lane.StrictStoreRead, lane.StrictReasonOwnMissing)

			data, err := v.existingTxMeta(ctx, stored.TxIDChainHash())
			require.NoError(t, err)
			require.Contains(t, strings.Join(captured.warnings, "\n"), "without its lane position", "the fallback warns")
			require.InDelta(t, before, lane.StrictRefusals("validator", lane.StrictStoreRead, lane.StrictReasonOwnMissing), 0, "and is no strict refusal")
			require.Equal(t, lane.None, data.LanePosition)
			require.Equal(t, plain.TxInpoints, data.TxInpoints)
		})
	}

	// A first read that runs out of time leaves the fallback a fresh bound of its own.
	t.Run("lenient, the first read times out", func(t *testing.T) {
		v := laneShadowValidator(t, &stallingGetStore{Store: base, stall: true})
		v.logger = ulogger.TestLogger{}
		v.settings.UtxoStore.DBTimeout = 50 * time.Millisecond

		data, err := v.existingTxMeta(ctx, stored.TxIDChainHash())
		require.NoError(t, err)
		require.Equal(t, plain.TxInpoints, data.TxInpoints)
	})

	// Under strict input an empty read is refused and counted like the position read's.
	t.Run("strict, read empty", func(t *testing.T) {
		v := laneShadowValidator(t, &nilGetStore{Store: base})
		v.settings.UtxoStore.SetLaneConversionFinished(true)
		before := lane.StrictRefusals("validator", lane.StrictStoreRead, lane.StrictReasonOwnMissing)

		_, err := v.existingTxMeta(ctx, stored.TxIDChainHash())
		require.ErrorContains(t, err, "returned no record")
		require.InDelta(t, before+1, lane.StrictRefusals("validator", lane.StrictStoreRead, lane.StrictReasonOwnMissing), 0)
	})

	// The fallback read is bounded too: it runs under the same lock.
	t.Run("lenient, the fallback read stalls", func(t *testing.T) {
		stalling := &stallingGetStore{Store: base, stallMeta: true}
		v := laneShadowValidator(t, stalling)
		v.logger = ulogger.TestLogger{}
		v.settings.UtxoStore.DBTimeout = 50 * time.Millisecond

		_, err := v.existingTxMeta(ctx, stored.TxIDChainHash())
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.LessOrEqual(t, stalling.metaWindow, v.settings.UtxoStore.DBTimeout)
		require.Greater(t, stalling.metaWindow, v.settings.UtxoStore.DBTimeout/2)
	})

	// Under strict lane input a record without a position is refused as that, not as a failed read.
	storeURL, err := url.Parse("sqlitememory:///" + t.Name() + "_unpositioned")
	require.NoError(t, err)

	strictStore, err := sql.New(ctx, ulogger.NewErrorTestLogger(t), test.CreateBaseTestSettings(t), storeURL)
	require.NoError(t, err)

	unpositioned := storedParent(t, strictStore, 7, 0, s0)

	strict := laneShadowValidator(t, strictStore)
	strict.settings.UtxoStore.SetLaneConversionFinished(true)

	_, err = strict.existingTxMeta(ctx, unpositioned.TxIDChainHash())
	require.ErrorContains(t, err, "has no valid lane position")
	require.NotContains(t, err.Error(), "failed to get tx meta data")
}

// A read that comes back with no record and no error confirms no position: under strict lane input
// it is refused even when the caller's metadata already carries one, and lenient shadow answers on.
func TestExistingLanePositionRefusesAnEmptyReadUnderStrict(t *testing.T) {
	ctx := context.Background()
	store := &nilGetStore{Store: parentOutputsStore(t)}
	hash := &chainhash.Hash{0x51}

	for _, strict := range []bool{true, false} {
		t.Run(fmt.Sprintf("strict %t", strict), func(t *testing.T) {
			v := laneShadowValidator(t, store)
			v.logger = ulogger.TestLogger{}
			v.settings.UtxoStore.SetLaneConversionFinished(strict)

			stale := lane.Pack(2, 7)
			data := &meta.Data{LanePosition: stale}
			before := lane.StrictRefusals("validator", lane.StrictStoreRead, lane.StrictReasonOwnMissing)

			err := v.existingLanePosition(ctx, hash, data)
			if !strict {
				require.NoError(t, err)
				require.Equal(t, stale, data.LanePosition)

				return
			}

			require.ErrorIs(t, err, errors.ErrProcessing)
			require.ErrorContains(t, err, "no record")
			require.InDelta(t, before+1, lane.StrictRefusals("validator", lane.StrictStoreRead, lane.StrictReasonOwnMissing), 0)
		})
	}
}

// nilGetStore answers every Get with no record and no error.
type nilGetStore struct {
	utxostore.Store
}

func (nilGetStore) Get(context.Context, *chainhash.Hash, ...fields.FieldName) (*meta.Data, error) {
	return nil, nil
}

// stallingGetStore records how long each Get's context had left when it was asked. With stall set
// it then waits for that context to end; without, it fails at once. With stallMeta set GetMeta
// records its window too and waits for its context to end.
type stallingGetStore struct {
	utxostore.Store
	stall      bool
	stallMeta  bool
	window     time.Duration
	metaWindow time.Duration
}

// warnCapture records only the lines logged at warning level.
type warnCapture struct {
	ulogger.TestLogger
	warnings []string
}

func (l *warnCapture) Warnf(format string, args ...interface{}) {
	l.warnings = append(l.warnings, fmt.Sprintf(format, args...))
}

func (s *stallingGetStore) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	if !s.stallMeta {
		return s.Store.GetMeta(ctx, hash, data)
	}

	if deadline, ok := ctx.Deadline(); ok {
		s.metaWindow = time.Until(deadline)
	}

	<-ctx.Done()

	return ctx.Err()
}

func (s *stallingGetStore) Get(ctx context.Context, _ *chainhash.Hash, _ ...fields.FieldName) (*meta.Data, error) {
	if deadline, ok := ctx.Deadline(); ok {
		s.window = time.Until(deadline)
	}

	if !s.stall {
		return nil, errors.NewStorageError("not answered")
	}

	<-ctx.Done()

	return nil, ctx.Err()
}

// countingGetStore counts Get and GetMeta calls.
type countingGetStore struct {
	utxostore.Store

	gets, getMetas int
}

func (c *countingGetStore) Get(ctx context.Context, hash *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	c.gets++

	return c.Store.Get(ctx, hash, f...)
}

func (c *countingGetStore) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	c.getMetas++

	return c.Store.GetMeta(ctx, hash, data)
}

// At shadow the txmeta entry carries the lane positions when every one is valid, and is the legacy
// entry otherwise, counted with its reason; off, it is always the legacy entry.
func TestTxMetaPayloadCarriesLanePositionsAtShadow(t *testing.T) {
	parents := []chainhash.Hash{{1}, {2}}
	tx := parentOutputsChild(t, parents, []uint32{0, 0})

	inpoints, err := subtree.NewTxInpointsFromTx(tx)
	require.NoError(t, err)

	data := func(own uint64) *meta.Data {
		return &meta.Data{TxInpoints: inpoints, Fee: 500, SizeInBytes: 250, LanePosition: own}
	}

	legacy, err := data(lane.Pack(1, 1)).MetaBytes()
	require.NoError(t, err)

	shadow := laneShadowValidator(t, nil)
	good := []uint64{lane.Pack(2, 1), lane.Pack(3, 1)}

	t.Run("off", func(t *testing.T) {
		b, action, err := parentOutputsValidator(t, nil).txMetaPayload(data(lane.Pack(1, 1)), good, false)
		require.NoError(t, err)
		require.Equal(t, txmetacache.WireActionADD, action)
		require.Equal(t, legacy, b)
	})

	t.Run("every position valid", func(t *testing.T) {
		b, action, err := shadow.txMetaPayload(data(lane.Pack(1, 1)), good, false)
		require.NoError(t, err)
		require.Equal(t, txmetacache.WireActionADDLane, action)

		var back meta.Data
		gotParents, err := meta.NewDataFromLaneMetaBytes(b, &back)
		require.NoError(t, err)
		require.Equal(t, lane.Pack(1, 1), back.LanePosition)
		require.Equal(t, good, gotParents)
	})

	for _, c := range []struct {
		name    string
		own     uint64
		parents []uint64
		reason  string
	}{
		{"no own position", lane.None, good, txmetacache.LaneMissOwn},
		{"one more position than parents", lane.Pack(1, 1), []uint64{lane.Pack(2, 1), lane.Pack(3, 1), lane.Pack(4, 1)}, txmetacache.LaneMissParentsNotRead},
		{"parents not read", lane.Pack(1, 1), nil, txmetacache.LaneMissParentsNotRead},
		{"a parent without a position", lane.Pack(1, 1), []uint64{lane.Pack(2, 1), lane.None}, txmetacache.LaneMissParent},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.reason, laneTxMetaMiss(data(c.own), c.parents))

			b, action, err := shadow.txMetaPayload(data(c.own), c.parents, false)
			require.NoError(t, err, "a miss is counted, never an error")

			if c.own == lane.None {
				require.Equal(t, txmetacache.WireActionADD, action, "with no own position the entry is MetaBytes")

				want, err := data(c.own).MetaBytes()
				require.NoError(t, err)
				require.Equal(t, want, b)

				return
			}

			// The own position still goes, after MetaBytes: the cache form subtree validation
			// keeps for the subtree's lane bitmaps.
			require.Equal(t, txmetacache.WireActionADDOwn, action)

			want, err := data(c.own).CacheBytes()
			require.NoError(t, err)
			require.Equal(t, want, b)

			legacyPart, own, err := meta.OwnCacheBytesView(b)
			require.NoError(t, err)
			require.Equal(t, c.own, own)
			require.Equal(t, legacy, legacyPart)
		})
	}

	t.Run("no parents", func(t *testing.T) {
		require.Empty(t, laneTxMetaMiss(&meta.Data{LanePosition: lane.Pack(1, 1), IsCoinbase: true}, nil))
	})

	// Under strict lane input an entry short of any position is not sent at all, and only the full
	// lane encoding goes out. An entry this caller cannot carry positions for by design (parents not
	// read, no record) is skipped without an error; any other is refused with one.
	strict := laneShadowValidator(t, nil)
	strict.settings.UtxoStore.SetLaneConversionFinished(true)
	require.True(t, strict.settings.UtxoStore.LaneStrict())

	for _, c := range []struct {
		name     string
		own      uint64
		parents  []uint64
		noRecord bool
		// refused is the reason the refusal is counted under; empty when the entry goes out.
		refused string
		// skipped: refused without an error, as a caller that read no parents or made no record.
		skipped bool
	}{
		{"strict, every position valid", lane.Pack(1, 1), good, false, "", false},
		{"strict, no record created", lane.None, good, true, lane.StrictReasonOwnMissing, true},
		{"strict, a created record without its own position", lane.None, good, false, lane.StrictReasonOwnMissing, false},
		{"strict, a parent missing", lane.Pack(1, 1), []uint64{lane.Pack(2, 1), lane.None}, false, lane.StrictReasonParentMissing, false},
		{"strict, parents not read", lane.Pack(1, 1), nil, false, lane.StrictReasonParentsNotRead, true},
		{"strict, one more position than parents", lane.Pack(1, 1), []uint64{lane.Pack(2, 1), lane.Pack(3, 1), lane.Pack(4, 1)}, false, lane.StrictReasonParentMissing, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			before := lane.StrictRefusals("validator", lane.StrictTxMetaSent, c.refused)

			b, action, err := strict.txMetaPayload(data(c.own), c.parents, c.noRecord)
			if c.skipped {
				require.NoError(t, err)
				require.Nil(t, b, "nothing is sent")
				require.Zero(t, action)
				require.InDelta(t, before+1, lane.StrictRefusals("validator", lane.StrictTxMetaSent, c.refused), 0)

				return
			}

			if c.refused != "" {
				require.Error(t, err)
				require.ErrorIs(t, err, errors.ErrProcessing)
				require.Nil(t, b)
				require.Zero(t, action)
				require.InDelta(t, before+1, lane.StrictRefusals("validator", lane.StrictTxMetaSent, c.refused), 0)

				return
			}

			require.NoError(t, err)
			require.Equal(t, txmetacache.WireActionADDLane, action)
			require.NotEmpty(t, b)
		})
	}

	t.Run("strict, the lane encoding fails", func(t *testing.T) {
		// Two parents and a single vout word: the inpoints cannot serialize.
		broken := &meta.Data{LanePosition: lane.Pack(1, 1), TxInpoints: subtree.NewTxInpointsFromPacked(parents, []uint32{0})}
		before := lane.StrictRefusals("validator", lane.StrictTxMetaSent, lane.StrictReasonMalformed)

		_, _, err := strict.txMetaPayload(broken, good, false)
		require.ErrorIs(t, err, errors.ErrProcessing)
		require.InDelta(t, before+1, lane.StrictRefusals("validator", lane.StrictTxMetaSent, lane.StrictReasonMalformed), 0, "counted as malformed, not as a parent missing")
	})

	t.Run("strict, a skipped entry is not published and is no error", func(t *testing.T) {
		initPrometheusMetrics()

		producer := kafka.NewKafkaAsyncProducerMock()
		strict.txmetaKafkaProducerClient = producer

		hash := tx.TxIDChainHash()
		require.NoError(t, strict.sendTxMetaToKafka(data(lane.Pack(1, 1)), hash, nil, false))
		require.Empty(t, producer.PublishChannel(), "nothing goes on the topic")

		// PublishTxMeta without parent positions is skipped the same way. With no txmeta producer
		// nothing would be sent anyway, so nothing is counted.
		before := lane.StrictRefusals("validator", lane.StrictTxMetaSent, lane.StrictReasonParentsNotRead)

		strict.txmetaKafkaProducerClient = nil
		strict.PublishTxMeta(data(lane.Pack(1, 1)), hash, true, nil)
		require.InDelta(t, before, lane.StrictRefusals("validator", lane.StrictTxMetaSent, lane.StrictReasonParentsNotRead), 0)

		strict.txmetaKafkaProducerClient = producer
		strict.PublishTxMeta(data(lane.Pack(1, 1)), hash, true, nil)
		require.InDelta(t, before+1, lane.StrictRefusals("validator", lane.StrictTxMetaSent, lane.StrictReasonParentsNotRead), 0)
		require.Empty(t, producer.PublishChannel())

		// With every parent's position, as subtree validation's block-list path passes them, it goes out.
		strict.PublishTxMeta(data(lane.Pack(1, 1)), hash, true, good)
		require.Len(t, producer.PublishChannel(), 1)
		<-producer.PublishChannel()

		// A created record without its own position is a fault there, logged, not a skip.
		captured := &capturingLogger{}
		logger := strict.logger
		strict.logger = captured

		t.Cleanup(func() { strict.logger = logger })
		strict.PublishTxMeta(data(lane.None), hash, true, good)
		require.Contains(t, captured.joined(), "failed to serialize/enqueue txmeta")
		require.Empty(t, producer.PublishChannel())

		// So is a list with a parent the block-list path found no position for.
		missingBefore := lane.StrictRefusals("validator", lane.StrictTxMetaSent, lane.StrictReasonParentMissing)
		captured.lines = nil

		strict.PublishTxMeta(data(lane.Pack(1, 1)), hash, true, []uint64{good[0], lane.None})
		require.Contains(t, captured.joined(), "failed to serialize/enqueue txmeta")
		require.InDelta(t, missingBefore+1, lane.StrictRefusals("validator", lane.StrictTxMetaSent, lane.StrictReasonParentMissing), 0)
		require.Empty(t, producer.PublishChannel())
	})
}

// A lane entry goes on the wire with the ADDLane action, in both wire formats.
func TestSerializeTxMetaBatchMarksLaneEntries(t *testing.T) {
	h1, h2, h3 := chainhash.Hash{1}, chainhash.Hash{2}, chainhash.Hash{3}
	batch := []*txmetaBatchItem{
		{hash: &h1, metaBytes: []byte("legacy")},
		{hash: &h2, metaBytes: []byte("lane"), action: txmetacache.WireActionADDLane},
		{hash: &h3, metaBytes: []byte("own"), action: txmetacache.WireActionADDOwn},
	}

	v1 := serializeTxMetaBatch(batch)
	off := 4
	require.Equal(t, txmetacache.WireActionADD, v1[off+32])
	off += 32 + 1 + 4 + len("legacy")
	require.Equal(t, txmetacache.WireActionADDLane, v1[off+32])
	off += 32 + 1 + 4 + len("lane")
	require.Equal(t, txmetacache.WireActionADDOwn, v1[off+32])

	v2 := serializeTxMetaBatchV2([]txmetaItemWithHash{{item: batch[0]}, {item: batch[1]}, {item: batch[2]}}, txmetacache.BucketsCount)
	off = txmetacache.WireV2HeaderLen
	require.Equal(t, txmetacache.WireActionADD, v2[off+8+32])
	off += 8 + 32 + 1 + 4 + len("legacy")
	require.Equal(t, txmetacache.WireActionADDLane, v2[off+8+32])
	off += 8 + 32 + 1 + 4 + len("lane")
	require.Equal(t, txmetacache.WireActionADDOwn, v2[off+8+32])
}

// From the parent read to the record and the txmeta entry, on a real utxoset store at
// utxostore_laneMigration shadow with the lane schema installed: the parent's position comes back
// with the read, the create writes it beside the child's inpoints, and the child's txmeta entry
// carries the child's own position and its parent's.
func TestLanePositionsFlowThroughAUtxosetStore(t *testing.T) {
	ctx := context.Background()

	dsn, cleanup, err := tpostgres.SetupTestPostgresContainer()
	if err != nil {
		test.SkipIfContainerUnavailable(t, err)
		t.Fatalf("postgres container unavailable: %v", err)
	}

	t.Cleanup(func() { _ = cleanup() })

	u, err := url.Parse(dsn)
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	first, err := utxoset.New(ctx, ulogger.TestLogger{}, tSettings, u)
	require.NoError(t, err)
	require.NoError(t, first.PrepareLaneSchema(ctx))
	require.NoError(t, first.Close(ctx))

	store, err := utxoset.New(ctx, ulogger.TestLogger{}, tSettings, u)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close(ctx) })
	require.NoError(t, store.SetBlockHeight(200))

	parentPosition, childPosition := lane.Pack(12, 1), lane.Pack(12, 2)
	store.SetLanePositionSource(tests.NewScriptedLanePositions(parentPosition, childPosition))

	parent := storedParent(t, store, 0x61, 0, bscript.NewFromBytes([]byte{0x76, 0xa9, 0x61}))
	child := parentOutputsChild(t, []chainhash.Hash{*parent.TxIDChainHash()}, []uint32{0})

	v := laneShadowValidator(t, store)

	_, parentLanes, _, _, _, err := v.getTransactionInputBlockHeightsAndExtendTx(ctx, child, child.TxID(), &Options{})
	require.NoError(t, err)
	require.Equal(t, []uint64{parentPosition}, parentLanes, "the parent read gives the parent's position")

	md, _, err := v.spendAndCreateInUtxoStore(ctx, child, 201, false, &Options{}, parentLanes, 0)
	require.NoError(t, err)
	require.Equal(t, childPosition, md.LanePosition, "the create returns the position it wrote")

	b, action, err := v.txMetaPayload(md, parentLanes, false)
	require.NoError(t, err)
	require.Equal(t, txmetacache.WireActionADDLane, action)

	var back meta.Data
	gotParents, err := meta.NewDataFromLaneMetaBytes(b, &back)
	require.NoError(t, err)
	require.Equal(t, childPosition, back.LanePosition)
	require.Equal(t, []uint64{parentPosition}, gotParents)

	pool, err := pgxpool.New(ctx, dsn)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	var stored []byte
	require.NoError(t, pool.QueryRow(ctx, `SELECT parent_lane_positions FROM tx_ident WHERE txid = $1`,
		child.TxIDChainHash()[:]).Scan(&stored))
	require.Equal(t, lane.AppendPositions(nil, []uint64{parentPosition}), stored, "the record keeps its parent's position")
}

func TestCreateCaller(t *testing.T) {
	require.Equal(t, utxostore.CallerValidator, createCaller(nil))
	require.Equal(t, utxostore.CallerValidator, createCaller(&Options{}))
	require.Equal(t, utxostore.CallerSubtreeValidation, createCaller(&Options{InBlock: true}))

	// WithCaller sets the caller and nothing else: it changes nothing about validation.
	named := ProcessOptions(WithCaller(utxostore.CallerBlockValidation))
	require.Equal(t, utxostore.CallerBlockValidation, named.Caller)

	named.Caller = utxostore.CallerUnknown
	require.Equal(t, ProcessOptions(), named, "WithCaller must leave every other option as it was")

	// A caller the options name wins, with or without InBlock.
	require.Equal(t, utxostore.CallerSubtreeValidation, createCaller(&Options{Caller: utxostore.CallerSubtreeValidation}))
	require.Equal(t, utxostore.CallerBlockValidation, createCaller(&Options{Caller: utxostore.CallerBlockValidation, InBlock: true}))
}

// A validator create names its caller on the store's burned lane position counter: its own for a
// mempool submission, subtree validation's for a request marked InBlock.
func TestSpendAndCreateInUtxoStoreNamesItsCaller(t *testing.T) {
	tracing.SetupMockTracer()

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	storeURL, err := url.Parse("sqlitememory:///validator_burn_caller")
	require.NoError(t, err)

	store, err := sql.New(ctx, logger, tSettings, storeURL)
	require.NoError(t, err)

	v := &Validator{logger: logger, utxoStore: store, settings: tSettings}

	for _, c := range []struct {
		name    string
		inBlock bool
		named   utxostore.Caller
		caller  string
		seed    byte
	}{
		{"mempool submission", false, utxostore.CallerUnknown, "validator", 0xce},
		{"in a block or subtree", true, utxostore.CallerUnknown, "subtree_validation", 0xcf},
		{"a peer subtree, named without InBlock", false, utxostore.CallerSubtreeValidation, "subtree_validation", 0xd9},
		{"a named caller wins over InBlock", true, utxostore.CallerBlockValidation, "block_validation", 0xda},
	} {
		t.Run(c.name, func(t *testing.T) {
			// A transaction whose parent the store does not hold: the spend fails, and the
			// position the call took burns.
			tx := tests.BuildMultiWorkload(t, c.seed, 1, 1).Roots[0]

			store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(40, 1)))
			t.Cleanup(func() { store.SetLanePositionSource(nil) })

			before := tests.ReadLaneBurns(t, "sql")

			_, _, err := v.spendAndCreateInUtxoStore(ctx, tx, 940, false, &Options{InBlock: c.inBlock, Caller: c.named}, nil, 0)
			require.Error(t, err)

			burns := tests.ReadLaneBurns(t, "sql").Since(before)
			require.Len(t, burns, 1, "one position burned: %v", burns)

			for key, n := range burns {
				require.Equal(t, float64(1), n)
				require.Truef(t, strings.HasSuffix(key, "/"+c.caller), "burn %q is labelled %s", key, c.caller)
			}
		})
	}
}

// createCallerRecorder remembers the caller each create-only SpendAndCreate names, by transaction,
// then forwards the call to the real store.
type createCallerRecorder struct {
	utxostore.Store

	mu      sync.Mutex
	callers map[chainhash.Hash][]utxostore.Caller
}

func (r *createCallerRecorder) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32,
	opts ...utxostore.CreateOption) (*meta.Data, []*utxostore.Spend, error) {
	if options, err := utxostore.ParseCreateOptions(opts...); err == nil && options.CreateOnly {
		r.mu.Lock()
		if r.callers == nil {
			r.callers = map[chainhash.Hash][]utxostore.Caller{}
		}

		r.callers[*tx.TxIDChainHash()] = append(r.callers[*tx.TxIDChainHash()], options.Caller)
		r.mu.Unlock()
	}

	return r.Store.SpendAndCreate(ctx, tx, blockHeight, opts...)
}

// createOnly returns the callers the create-only calls for txid named.
func (r *createCallerRecorder) createOnly(txid chainhash.Hash) []utxostore.Caller {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]utxostore.Caller(nil), r.callers[txid]...)
}

// laneTxMetaCounter reads one series of a teranode_lane counter from the default registry.
func laneTxMetaCounter(t *testing.T, name string, labels map[string]string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != name {
			continue
		}

	metrics:
		for _, m := range family.GetMetric() {
			got := map[string]string{}
			for _, l := range m.GetLabel() {
				got[l.GetName()] = l.GetValue()
			}

			for k, v := range labels {
				if got[k] != v {
					continue metrics
				}
			}

			return m.GetCounter().GetValue()
		}
	}

	return 0
}

func laneSentCount(t *testing.T, format string) float64 {
	return laneTxMetaCounter(t, "teranode_lane_txmeta_messages_total", map[string]string{"side": "sent", "format": format})
}

func laneMissCount(t *testing.T, reason string) float64 {
	return laneTxMetaCounter(t, "teranode_lane_txmeta_position_misses_total", map[string]string{"reason": reason})
}

// The validator counts every entry it sends at shadow, lane or legacy, with the reason for a legacy
// one. An entry that passes the position checks but does not encode, here because its inpoints name
// a parent twice, goes out legacy and is counted as encode_failed.
func TestTxMetaPayloadCountsWhatItSends(t *testing.T) {
	parents := []chainhash.Hash{{1}, {2}}
	tx := parentOutputsChild(t, parents, []uint32{0, 0})

	inpoints, err := subtree.NewTxInpointsFromTx(tx)
	require.NoError(t, err)

	shadow := laneShadowValidator(t, nil)
	good := []uint64{lane.Pack(2, 1), lane.Pack(3, 1)}

	t.Run("lane", func(t *testing.T) {
		lanes := laneSentCount(t, "lane")

		_, action, err := shadow.txMetaPayload(&meta.Data{TxInpoints: inpoints, LanePosition: lane.Pack(1, 1)}, good, false)
		require.NoError(t, err)
		require.Equal(t, txmetacache.WireActionADDLane, action)
		require.InDelta(t, lanes+1, laneSentCount(t, "lane"), 0)
	})

	t.Run("a parent miss", func(t *testing.T) {
		own, legacy, misses := laneSentCount(t, "own"), laneSentCount(t, "legacy"), laneMissCount(t, txmetacache.LaneMissParent)

		_, action, err := shadow.txMetaPayload(&meta.Data{TxInpoints: inpoints, LanePosition: lane.Pack(1, 1)}, []uint64{lane.Pack(2, 1), lane.None}, false)
		require.NoError(t, err)
		require.Equal(t, txmetacache.WireActionADDOwn, action)
		require.InDelta(t, own+1, laneSentCount(t, "own"), 0)
		require.InDelta(t, legacy, laneSentCount(t, "legacy"), 0)
		require.InDelta(t, misses+1, laneMissCount(t, txmetacache.LaneMissParent), 0)
	})

	t.Run("an own entry that cannot serialize", func(t *testing.T) {
		// Two parents and a single vout word: the inpoints cannot serialize, so neither can the
		// own entry, and the error goes back rather than an entry with no content.
		broken := &meta.Data{TxInpoints: subtree.NewTxInpointsFromPacked([]chainhash.Hash{{1}, {2}}, []uint32{0}), LanePosition: lane.Pack(1, 1)}

		_, wantErr := broken.MetaBytes()
		require.Error(t, wantErr, "the fixture really fails to serialize")

		_, _, err := shadow.txMetaPayload(broken, nil, false)
		require.Error(t, err)
	})

	t.Run("no own position", func(t *testing.T) {
		own, legacy, misses := laneSentCount(t, "own"), laneSentCount(t, "legacy"), laneMissCount(t, txmetacache.LaneMissOwn)

		_, action, err := shadow.txMetaPayload(&meta.Data{TxInpoints: inpoints}, good, false)
		require.NoError(t, err)
		require.Equal(t, txmetacache.WireActionADD, action)
		require.InDelta(t, own, laneSentCount(t, "own"), 0)
		require.InDelta(t, legacy+1, laneSentCount(t, "legacy"), 0)
		require.InDelta(t, misses+1, laneMissCount(t, txmetacache.LaneMissOwn), 0)
	})

	t.Run("an encode failure", func(t *testing.T) {
		twice := subtree.NewTxInpointsFromPacked([]chainhash.Hash{{1}, {1}}, []uint32{1, 0, 1, 1})
		data := &meta.Data{TxInpoints: twice, Fee: 500, SizeInBytes: 250, LanePosition: lane.Pack(1, 1)}
		require.Empty(t, laneTxMetaMiss(data, good), "the position checks pass")

		own, misses := laneSentCount(t, "own"), laneMissCount(t, txmetacache.LaneMissEncode)

		b, action, err := shadow.txMetaPayload(data, good, false)
		require.NoError(t, err, "a miss is counted, never an error")
		require.Equal(t, txmetacache.WireActionADDOwn, action, "the own position still goes")

		want, err := data.CacheBytes()
		require.NoError(t, err)
		require.Equal(t, want, b)
		require.InDelta(t, own+1, laneSentCount(t, "own"), 0)
		require.InDelta(t, misses+1, laneMissCount(t, txmetacache.LaneMissEncode), 0)
	})
}

// laneCaptureStore gives each parent read a lane position per parent, keeps the options of the
// create, and gives the created record its own position, so a test can follow the positions through
// Validate without a lane position source. It also overrides each parent's CreatedAt from
// parentCreatedAt (0 when the map has no entry), so a test must not rely on the base store's
// real createdAt through it.
type laneCaptureStore struct {
	utxostore.Store

	parentPositions map[chainhash.Hash]uint64
	parentCreatedAt map[chainhash.Hash]int64
	parentsUnmined  bool
	own             uint64
	created         *utxostore.CreateOptions
}

func (s *laneCaptureStore) ParentOutputsForValidation(ctx context.Context, outpoints []utxostore.Outpoint, opts ...utxostore.ParentOutputOption) ([]utxostore.ParentOutput, error) {
	answers, err := s.Store.ParentOutputsForValidation(ctx, outpoints, opts...)
	if err != nil {
		return nil, err
	}

	for i := range answers {
		answers[i].LanePosition = s.parentPositions[outpoints[i].TxID]
		answers[i].Unmined = s.parentsUnmined
		answers[i].CreatedAt = s.parentCreatedAt[outpoints[i].TxID]
	}

	return answers, nil
}

func (s *laneCaptureStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxostore.CreateOption) (*meta.Data, []*utxostore.Spend, error) {
	created, err := utxostore.ParseCreateOptions(opts...)
	if err != nil {
		return nil, nil, err
	}

	s.created = created

	md, spends, err := s.Store.SpendAndCreate(ctx, tx, blockHeight, opts...)
	if md != nil {
		md.LanePosition = s.own
	}

	return md, spends, err
}

// laneHandoffParent stores a parent with the given number of spendable outputs at height 150, mined at lane 14
// position 1 as the store wrapping it reports.
func laneHandoffParent(t *testing.T, marker byte, outputs int) (utxostore.Store, *bt.Tx, *laneCaptureStore) {
	t.Helper()

	base := parentOutputsStore(t)
	scripts := make([]*bscript.Script, outputs)

	for i := range scripts {
		scripts[i] = bscript.NewFromBytes([]byte{0x76, 0xa9, 0x00})
	}

	parent := storedParent(t, base, marker, 150, scripts...)

	return base, parent, &laneCaptureStore{Store: base, parentPositions: map[chainhash.Hash]uint64{*parent.TxIDChainHash(): lane.Pack(14, 1)}}
}

// readyForHandoff gives v what Validate needs to hand a transaction to block assembly, and returns
// the block assembly it hands to.
func readyForHandoff(v *Validator) *MockBlockAssemblyStore {
	v.logger = ulogger.TestLogger{}
	v.txValidator = NewTxValidator(v.logger, v.settings)
	v.stats = gocore.NewStat("validator")
	blockAssembly := &MockBlockAssemblyStore{}
	v.blockAssembler = blockAssembly

	return blockAssembly
}

// The create is told the latest createdAt among the parents the validator read, so the store can
// stamp the child after every parent whatever the clock of the pod that stamped the parent.
func TestValidateCreatesTheChildAfterItsParents(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	base := parentOutputsStore(t)
	s0 := bscript.NewFromBytes([]byte{0x76, 0xa9, 0x00})
	first := storedParent(t, base, 0x81, 150, s0)
	second := storedParent(t, base, 0x82, 150, s0)

	store := &laneCaptureStore{Store: base, parentCreatedAt: map[chainhash.Hash]int64{
		*first.TxIDChainHash():  1_797_423_572_100,
		*second.TxIDChainHash(): 1_797_423_572_366,
	}}

	v := parentOutputsValidator(t, store)
	v.logger = ulogger.TestLogger{}
	v.txValidator = NewTxValidator(ulogger.TestLogger{}, v.settings)
	v.stats = gocore.NewStat("validator")

	child := parentOutputsChild(t, []chainhash.Hash{*first.TxIDChainHash(), *second.TxIDChainHash()}, []uint32{0, 0})
	_, err := v.Validate(context.Background(), child, 201, WithSkipPolicyChecks(true), WithSkipScriptValidation(true), WithAddTXToBlockAssembly(false))
	require.NoError(t, err)

	require.NotNil(t, store.created)
	require.Equal(t, int64(1_797_423_572_366), store.created.CreatedAfter)

	// a double spend of the same outputs is saved through the conflicting fallback create, stamped
	// after the parents too
	store.created = nil
	double := parentOutputsChild(t, []chainhash.Hash{*first.TxIDChainHash(), *second.TxIDChainHash()}, []uint32{0, 0})
	require.NoError(t, double.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 2))
	_, err = v.Validate(context.Background(), double, 201, WithSkipPolicyChecks(true), WithSkipScriptValidation(true), WithAddTXToBlockAssembly(false), WithCreateConflicting(true))
	require.ErrorIs(t, err, errors.ErrTxConflicting)
	require.NotNil(t, store.created)
	require.True(t, store.created.Conflicting, "the last create is the conflicting fallback")
	require.Equal(t, int64(1_797_423_572_366), store.created.CreatedAfter)
}

// TestValidateHandsTheLanePositionToBlockAssembly: at shadow the validator hands block assembly
// the lane position the create returned, and 0 for a record without one; at off it hands over 0
// even when the store returns a position. The store under laneCaptureStore is SQL, which returns
// no position from its create (lanes Phase 1 leaves it out), so laneCaptureStore sets the returned
// position as utxoset and Aerospike do; the test pins the validator's copy, not a store.
func TestValidateHandsTheLanePositionToBlockAssembly(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	ctx := context.Background()
	_, parent, store := laneHandoffParent(t, 0x72, 6)

	for _, tc := range []struct {
		name   string
		shadow bool
		strict bool
		// unmined is whether the parent read reports the parent unmined on the longest chain
		unmined       bool
		vout          uint32
		own           uint64
		handed        uint64
		handedParents []uint64
	}{
		{name: "shadow", shadow: true, vout: 0, own: lane.Pack(14, 3), handed: lane.Pack(14, 3)},
		{name: "shadow, a record without a position", shadow: true, vout: 1, own: lane.None, handed: lane.None},
		{name: "off", shadow: false, vout: 2, own: lane.Pack(14, 4), handed: lane.None},
		{name: "shadow, an unmined parent", shadow: true, unmined: true, vout: 3, own: lane.Pack(14, 5), handed: lane.Pack(14, 5)},
		{name: "strict, a mined parent", shadow: true, strict: true, vout: 4, own: lane.Pack(14, 6), handed: lane.Pack(14, 6)},
		{name: "strict, an unmined parent", shadow: true, strict: true, unmined: true, vout: 5, own: lane.Pack(14, 7), handed: lane.Pack(14, 7),
			handedParents: []uint64{lane.Pack(14, 1)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := parentOutputsValidator(t, store)
			if tc.shadow {
				v = laneShadowValidator(t, store)
				v.settings.UtxoStore.SetLaneConversionFinished(tc.strict)
			}

			store.parentsUnmined = tc.unmined
			blockAssembly := readyForHandoff(v)
			store.own = tc.own

			child := parentOutputsChild(t, []chainhash.Hash{*parent.TxIDChainHash()}, []uint32{tc.vout})
			_, err := v.Validate(ctx, child, 201, WithSkipPolicyChecks(true), WithSkipScriptValidation(true), WithAddTXToBlockAssembly(true))
			require.NoError(t, err)

			require.Len(t, blockAssembly.storedTxs, 1)
			require.Equal(t, tc.handed, blockAssembly.storedTxs[0].lanePosition)
			require.Equal(t, tc.handedParents, blockAssembly.storedTxs[0].unminedParents, "unmined parents' positions, under strict lane input only")
		})
	}
}

// A spend-only validation is refused before it spends when its handoff would meet strict lane input;
// with block assembly off, or at shadow before the conversion finishes, it spends as before.
func TestValidateRejectsSpendOnlyBlockAssemblyAtStrictLanes(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	cases := []struct {
		name       string
		migration  settings.LaneMigration
		converted  bool
		baDisabled bool
		notToBA    bool
		refused    bool
	}{
		{name: "shadow, converted", migration: settings.LaneMigrationShadow, converted: true, refused: true},
		{name: "lanes", migration: settings.LaneMigrationLanes, converted: true, refused: true},
		{name: "shadow, converted, block assembly off", migration: settings.LaneMigrationShadow, converted: true, baDisabled: true},
		{name: "shadow, not yet converted", migration: settings.LaneMigrationShadow},
		{name: "shadow, converted, not sent to block assembly", migration: settings.LaneMigrationShadow, converted: true, notToBA: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			base, parent, store := laneHandoffParent(t, 0x73, 1)
			v := parentOutputsValidator(t, store)
			v.settings.UtxoStore.LaneMigration = tc.migration
			v.settings.UtxoStore.SetLaneConversionFinished(tc.converted)
			v.settings.BlockAssembly.Disabled = tc.baDisabled
			readyForHandoff(v)

			child := parentOutputsChild(t, []chainhash.Hash{*parent.TxIDChainHash()}, []uint32{0})
			_, err := v.Validate(ctx, child, 201, WithSkipUtxoCreation(true), WithSkipPolicyChecks(true), WithSkipScriptValidation(true), WithAddTXToBlockAssembly(!tc.notToBA))

			if !tc.refused {
				require.NoError(t, err)
				require.True(t, parentOutpointSpent(t, base, parent), "the spend-only call spends the parent's output")

				return
			}

			require.ErrorIs(t, err, errors.ErrProcessing)
			require.ErrorContains(t, err, "SkipUtxoCreation cannot be combined with block assembly under strict lane input")
			require.Nil(t, store.created, "the spend-only write must not run")
			require.False(t, parentOutpointSpent(t, base, parent), "the parent's output must remain unspent")
			_, err = base.Get(ctx, child.TxIDChainHash(), fields.Fee)
			require.ErrorIs(t, err, errors.ErrTxNotFound, "the child must not be created")
		})
	}
}

// laneEntry reads the one entry of a v1 txmeta message: its action and its content.
func laneEntry(t *testing.T, value []byte) (byte, []byte) {
	t.Helper()

	require.Equal(t, uint32(1), binary.LittleEndian.Uint32(value))

	off := 4 + 32
	action := value[off]
	off++

	n := int(binary.LittleEndian.Uint32(value[off:]))
	off += 4
	require.Len(t, value, off+n)

	return action, value[off:]
}

// Through Validate at shadow, the parents' positions the parent read returned go to the create and
// into the published txmeta entry, which carries the ADDLane action and the child's and parent's
// positions, on the direct publish and through the batcher. A record without its own position goes
// out as a plain ADD entry holding MetaBytes, on both paths.
func TestValidateCarriesLanePositionsToTheCreateAndTheTxMeta(t *testing.T) {
	tracing.SetupMockTracer()
	initPrometheusMetrics()

	ctx := context.Background()
	base := parentOutputsStore(t)

	s0 := bscript.NewFromBytes([]byte{0x76, 0xa9, 0x00})
	parent := storedParent(t, base, 0x71, 150, s0, s0, s0, s0)
	parentPosition := lane.Pack(14, 1)

	store := &laneCaptureStore{Store: base, parentPositions: map[chainhash.Hash]uint64{*parent.TxIDChainHash(): parentPosition}}

	validate := func(t *testing.T, v *Validator, vout uint32, own uint64) {
		t.Helper()

		store.own = own

		child := parentOutputsChild(t, []chainhash.Hash{*parent.TxIDChainHash()}, []uint32{vout})
		_, err := v.Validate(ctx, child, 201, WithSkipPolicyChecks(true), WithSkipScriptValidation(true), WithAddTXToBlockAssembly(false))
		require.NoError(t, err)

		require.NotNil(t, store.created)
		require.Equal(t, []uint64{parentPosition}, store.created.ParentLanePositions, "the create gets the parent's position")
	}

	newValidator := func(t *testing.T) *Validator {
		v := laneShadowValidator(t, store)
		v.logger = ulogger.TestLogger{}
		v.txValidator = NewTxValidator(ulogger.TestLogger{}, v.settings)
		v.stats = gocore.NewStat("validator")

		return v
	}

	// checkEntry checks one published entry: ADDLane with the child's and parent's positions when
	// the child has its own position, a plain ADD holding MetaBytes when it has none.
	checkEntry := func(t *testing.T, action byte, content []byte, own uint64) {
		t.Helper()

		if own == lane.None {
			require.Equal(t, txmetacache.WireActionADD, action, "an entry without positions is a plain ADD")

			var back meta.Data
			require.NoError(t, meta.NewMetaDataFromBytes(content, &back), "and holds MetaBytes")

			return
		}

		require.Equal(t, txmetacache.WireActionADDLane, action)

		var back meta.Data
		gotParents, err := meta.NewDataFromLaneMetaBytes(content, &back)
		require.NoError(t, err)
		require.Equal(t, own, back.LanePosition)
		require.Equal(t, []uint64{parentPosition}, gotParents)
	}

	for _, tc := range []struct {
		name string
		vout uint32
		own  uint64
	}{
		{name: "lane entry", vout: 0, own: lane.Pack(14, 2)},
		{name: "plain entry", vout: 1, own: lane.None},
	} {
		t.Run("direct publish: "+tc.name, func(t *testing.T) {
			producer := kafka.NewKafkaAsyncProducerMock()

			v := newValidator(t)
			v.txmetaKafkaProducerClient = producer

			validate(t, v, tc.vout, tc.own)

			require.Len(t, producer.PublishChannel(), 1)
			msg := <-producer.PublishChannel()

			action, content := laneEntry(t, msg.Value)
			checkEntry(t, action, content, tc.own)
		})

		t.Run("batcher: "+tc.name, func(t *testing.T) {
			var (
				mu    sync.Mutex
				items []*txmetaBatchItem
			)

			v := newValidator(t)
			v.txmetaKafkaProducerClient = kafka.NewKafkaAsyncProducerMock()
			v.txmetaKafkaBatcher = batcher.New[txmetaBatchItem](1, 10*time.Millisecond, func(batch []*txmetaBatchItem) {
				mu.Lock()
				items = append(items, batch...)
				mu.Unlock()
			}, true)

			validate(t, v, tc.vout+2, tc.own)

			require.Eventually(t, func() bool {
				mu.Lock()
				defer mu.Unlock()

				return len(items) == 1
			}, 2*time.Second, 10*time.Millisecond)

			mu.Lock()
			defer mu.Unlock()

			checkEntry(t, items[0].wireAction(), items[0].metaBytes, tc.own)
		})
	}
}

// idChainClient serves a straight synthetic chain of blocks 0 to tip: block h has nonce h, ID
// h+1, stored median 1_700_000_000+h and a timestamp six seconds later, so the median of the 11
// timestamps below any height h is also 1_700_000_000+h. It counts the loads (one main-chain
// read of the top block each).
type idChainClient struct {
	*blockchain.Mock

	tip     uint32
	once    sync.Once
	headers []*model.BlockHeader
	loads   atomic.Int32
}

func (c *idChainClient) chain() []*model.BlockHeader {
	c.once.Do(func() {
		c.headers = make([]*model.BlockHeader, c.tip+1)
		prev := &chainhash.Hash{}

		for h := uint32(0); h <= c.tip; h++ {
			c.headers[h] = &model.BlockHeader{Nonce: h, Timestamp: 1_700_000_006 + h, HashPrevBlock: prev, HashMerkleRoot: &chainhash.Hash{}}
			prev = c.headers[h].Hash()
		}
	})

	return c.headers
}

func idChainMeta(h uint32) *model.BlockHeaderMeta {
	return &model.BlockHeaderMeta{Height: h, ID: h + 1}
}

func (c *idChainClient) GetBlockHeadersByHeight(_ context.Context, start, _ uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	c.loads.Add(1)

	if start > c.tip {
		return nil, nil, nil
	}

	return []*model.BlockHeader{c.chain()[start]}, []*model.BlockHeaderMeta{idChainMeta(start)}, nil
}

func (c *idChainClient) GetBestBlockHeader(_ context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return c.chain()[c.tip], idChainMeta(c.tip), nil
}

func (c *idChainClient) GetBlockHeadersByParentLinks(_ context.Context, hash *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	headers := c.chain()

	for h := int(c.tip); h >= 0; h-- {
		if !headers[h].Hash().IsEqual(hash) {
			continue
		}

		var (
			out   []*model.BlockHeader
			metas []*model.BlockHeaderMeta
		)

		for x := h; x >= 0 && uint64(len(out)) < n; x-- {
			out = append(out, headers[x])
			metas = append(metas, idChainMeta(uint32(x))) //nolint:gosec // x >= 0
		}

		return out, metas, nil
	}

	return nil, nil, nil
}

// brokenLinkClient is idChainClient whose parent-link walk, on its call-th page, swaps the header
// at index at for one that does not link to its neighbours, at the right height.
type brokenLinkClient struct {
	*idChainClient

	call, at int
	calls    int
}

func (c *brokenLinkClient) GetBlockHeadersByParentLinks(ctx context.Context, hash *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	headers, metas, err := c.idChainClient.GetBlockHeadersByParentLinks(ctx, hash, n)

	c.calls++
	if c.calls == c.call && len(headers) > c.at {
		headers = append([]*model.BlockHeader{}, headers...)
		headers[c.at] = &model.BlockHeader{Nonce: 999_999, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}
	}

	return headers, metas, err
}

// TestEnsureMTPLoaded_RefusesAChainThatDoesNotLink checks that a load whose parent-link read does
// not form one chain fails rather than storing medians from more than one chain.
func TestEnsureMTPLoaded_RefusesAChainThatDoesNotLink(t *testing.T) {
	tests := []struct {
		name                string
		pageLimit, call, at int
	}{
		{name: "inside a page", call: 1, at: 3},
		{name: "first header of a later page", pageLimit: 100, call: 2, at: 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			params := *tSettings.ChainCfgParams
			params.GenesisActivationHeight = ^uint32(0)
			tSettings.ChainCfgParams = &params
			tSettings.BlockChain.MaxBlockHeadersPerRequest = tc.pageLimit

			v := &Validator{
				logger:           ulogger.TestLogger{},
				settings:         tSettings,
				blockchainClient: &brokenLinkClient{idChainClient: &idChainClient{Mock: &blockchain.Mock{}, tip: 999}, call: tc.call, at: tc.at},
				stats:            gocore.NewStat("validator_test"),
			}

			require.ErrorContains(t, v.EnsureMTPLoaded(context.Background(), 1_000), "does not link")
			require.Empty(t, v.mtpStore)
		})
	}
}

// TestEnsureMTPLoaded_PlaceholderIDsDoNotJoin checks that entries above the tip, whose ID 0 names
// no block, do not count as the fetched and stored chains agreeing: a store holding another
// chain below them must still be reached and repaired.
func TestEnsureMTPLoaded_PlaceholderIDsDoNotJoin(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	params := *tSettings.ChainCfgParams
	params.CSVHeight = 0
	params.GenesisActivationHeight = ^uint32(0)
	tSettings.ChainCfgParams = &params

	// The store reaches 30 along another chain (IDs 1000+h) whose entries above 11 are
	// placeholders; the current chain ends at 10.
	store := make([]uint32, 31)
	ids := make([]uint32, 31)

	for h := uint32(1); h <= 11; h++ {
		ids[h] = 1_000 + h
	}

	v := &Validator{
		logger:           ulogger.TestLogger{},
		settings:         tSettings,
		blockchainClient: &idChainClient{Mock: &blockchain.Mock{}, tip: 10},
		stats:            gocore.NewStat("validator_test"),
		mtpStore:         store,
		mtpIDs:           ids,
	}

	base := &mtpBase{entry: 11, id: 11} // the current chain's block at 10
	require.NoError(t, v.ensureMTPLoaded(context.Background(), 30, base))
	require.True(t, v.holdsBaseLocked(base))
	require.Equal(t, uint32(2), v.mtpIDs[2], "entries below the placeholders must be the current chain's (block 1, ID 2)")
}

// reorgTestBlocks builds n blocks on top of parentHash, the first at height firstHeight, with
// block times 600 seconds apart plus skew.
func reorgTestBlocks(t *testing.T, parentHash *chainhash.Hash, firstHeight uint32, n int, skew uint32) []*model.Block {
	t.Helper()

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	tree, err := subtree.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, tree.AddNode(*coinbase.TxIDChainHash(), 0, 0))

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	blocks := make([]*model.Block, 0, n)
	prev := parentHash

	for i := 0; i < n; i++ {
		block := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				Timestamp:      1_600_000_000 + 600*(firstHeight+uint32(i)) + skew, //nolint:gosec // test sizes are small
				Nonce:          2573394689,
				HashPrevBlock:  prev,
				HashMerkleRoot: tree.RootHash(),
				Bits:           *nBits,
			},
			CoinbaseTx:       coinbase,
			TransactionCount: 1,
			Subtrees:         []*chainhash.Hash{tree.RootHash()},
		}

		blocks = append(blocks, block)
		prev = block.Hash()
	}

	return blocks
}

// medianBelow is the median of the 11 timestamps below height h, read from timeAt.
func medianBelow(h uint32, timeAt func(uint32) uint32) uint32 {
	window := make([]uint32, 0, 11)
	for x := h - 11; x < h; x++ {
		window = append(window, timeAt(x))
	}

	slices.Sort(window)

	return window[len(window)/2]
}

// reorgFixture is a sqlitememory blockchain store with chain A (heights 1 to 60) and chain B
// (leaving A after height 20, block times two hours ahead, heights 21 to 60), A current, and a
// validator whose MTP store is loaded along A through height 60. makeBCurrent stores B's block
// at 61, making B the current chain.
type reorgFixture struct {
	v              *Validator
	client         blockchain.ClientI
	loads          *loadCounter
	chainA, chainB []*model.Block
	makeBCurrent   func()
}

// sqlChainSettings enforces BIP68 from csvHeight up to Genesis activation at 1,000.
func sqlChainSettings(t *testing.T, csvHeight uint32) *settings.Settings {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	params := *tSettings.ChainCfgParams
	params.CSVHeight = csvHeight
	params.GenesisActivationHeight = 1_000
	tSettings.ChainCfgParams = &params

	return tSettings
}

// newSQLChainValidator stores blocks, in order, in a sqlitememory blockchain store and returns a
// validator reading it through a loadCounter, the client and the store.
func newSQLChainValidator(t *testing.T, tSettings *settings.Settings, blocks []*model.Block) (*Validator, *loadCounter, blockchain.ClientI, *blockchainsql.SQL) {
	t.Helper()

	storeURL, err := url.Parse("sqlitememory:///" + t.Name())
	require.NoError(t, err)

	store, err := blockchainsql.New(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)

	for _, block := range blocks {
		_, _, err = store.StoreBlock(context.Background(), block, "")
		require.NoError(t, err)
	}

	client, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, store, nil, nil)
	require.NoError(t, err)

	loads := &loadCounter{ClientI: client}

	v := &Validator{
		logger:           ulogger.TestLogger{},
		settings:         tSettings,
		txValidator:      NewTxValidator(ulogger.TestLogger{}, tSettings),
		blockchainClient: loads,
		stats:            gocore.NewStat("validator_test"),
	}
	v.txValidator.(*TxValidator).bdk = noopBDKValidator{}

	return v, loads, client, store
}

func newReorgFixture(t *testing.T) *reorgFixture {
	t.Helper()

	ctx := context.Background()
	tSettings := sqlChainSettings(t, 0)

	chainA := reorgTestBlocks(t, tSettings.ChainCfgParams.GenesisHash, 1, 60, 0)
	chainB := reorgTestBlocks(t, chainA[19].Hash(), 21, 41, 7_200)

	v, loads, client, store := newSQLChainValidator(t, tSettings, append(slices.Clone(chainA), chainB[:40]...))

	best, _, err := client.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	require.Equal(t, chainA[59].Hash().String(), best.Hash().String(), "chain A must be current while the store loads")
	require.NoError(t, v.EnsureMTPLoaded(ctx, 60))

	return &reorgFixture{v: v, client: client, loads: loads, chainA: chainA, chainB: chainB, makeBCurrent: func() {
		_, _, storeErr := store.StoreBlock(ctx, chainB[40], "")
		require.NoError(t, storeErr)

		best, _, bestErr := client.GetBestBlockHeader(ctx)
		require.NoError(t, bestErr)
		require.Equal(t, chainB[40].Hash().String(), best.Hash().String(), "chain B must be current")
	}}
}

func (f *reorgFixture) timeOnA(h uint32) uint32 { return f.chainA[h-1].Header.Timestamp }

func (f *reorgFixture) timeOnB(h uint32) uint32 {
	if h > 20 {
		return f.chainB[h-21].Header.Timestamp
	}

	return f.chainA[h-1].Header.Timestamp
}

func (f *reorgFixture) blockID(t *testing.T, block *model.Block) uint32 {
	t.Helper()

	_, meta, err := f.client.GetBlockHeader(context.Background(), block.Hash())
	require.NoError(t, err)

	return meta.ID
}

// loadCounter counts the main-chain reads of a load's top block, one per store load.
type loadCounter struct {
	blockchain.ClientI

	calls atomic.Int32
}

func (c *loadCounter) GetBlockHeadersByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	c.calls.Add(1)

	return c.ClientI.GetBlockHeadersByHeight(ctx, startHeight, endHeight)
}

// timeLockedFor40Units is a v2 tx whose input carries a 40-unit (20,480 second) time lock.
func timeLockedFor40Units(t *testing.T) *bt.Tx {
	t.Helper()

	tx := bip68Tx(t)
	tx.Version = 2
	tx.Inputs[0].SequenceNumber = SequenceLockTimeTypeFlag | 40

	return tx
}

// TestValidateTransaction_BIP68AfterReorgReadsTheNewChain checks a block at 60 on B, whose parent
// is on the current chain, with a coin at 30: 18,000 seconds old on B, short of a 40-unit lock,
// but past it measured from A's cached median. The store must reload along B first.
func TestValidateTransaction_BIP68AfterReorgReadsTheNewChain(t *testing.T) {
	f := newReorgFixture(t)
	require.NoError(t, f.v.EnsureMTPLoaded(context.Background(), 61)) // one entry past the candidate, on A
	f.makeBCurrent()

	const coinHeight = uint32(30)

	blockMTP := medianBelow(60, f.timeOnB)
	require.Less(t, blockMTP-medianBelow(coinHeight, f.timeOnB), uint32(40*512))
	require.GreaterOrEqual(t, blockMTP-medianBelow(coinHeight, f.timeOnA), uint32(40*512))

	opts := &Options{SkipPolicyChecks: true, CandidateParentMedianTime: blockMTP, CandidateBaseID: f.blockID(t, f.chainB[38]), CandidateBaseSet: true}

	err := f.v.validateTransaction(context.Background(), timeLockedFor40Units(t), 60, []uint32{coinHeight}, opts)
	require.ErrorContains(t, err, "transaction sequence lock time not satisfied")
	require.Equal(t, medianBelow(coinHeight, f.timeOnB), f.v.mtpStore[coinHeight])
	require.Len(t, f.v.mtpStore, 61, "the entry above the reload belonged to A and must be cut")
}

// TestValidateTransaction_BIP68ForkCandidateChecksTheForkPoint checks a block at 60 on B while A
// is current: its coins above the fork come from the overlay and its base is the fork point, A's
// block at 20, which the store loaded along A holds, so no reload runs and B's medians decide.
func TestValidateTransaction_BIP68ForkCandidateChecksTheForkPoint(t *testing.T) {
	f := newReorgFixture(t)

	const coinHeight = uint32(30)

	overlay := make([]uint32, 0, 39)
	for h := uint32(21); h < 60; h++ {
		overlay = append(overlay, medianBelow(h, f.timeOnB))
	}

	opts := &Options{
		SkipPolicyChecks:          true,
		CandidateParentMedianTime: medianBelow(60, f.timeOnB),
		CandidateForkStartHeight:  21,
		CandidateForkMTPs:         overlay,
		CandidateBaseID:           f.blockID(t, f.chainA[19]),
		CandidateBaseSet:          true,
	}

	before := f.loads.calls.Load()

	err := f.v.validateTransaction(context.Background(), timeLockedFor40Units(t), 60, []uint32{coinHeight}, opts)
	require.ErrorContains(t, err, "transaction sequence lock time not satisfied")
	require.NoError(t, f.v.validateTransaction(context.Background(), timeLockedFor40Units(t), 60, []uint32{10}, opts))
	require.Equal(t, before, f.loads.calls.Load(), "the store holds the fork point, so nothing reloads")
}

// TestEnsureMTPLoaded_PagedWalkMatchesOnePage checks that a load read in pages of 7 headers,
// joined by parent links across page boundaries, stores what a single-page load does.
func TestEnsureMTPLoaded_PagedWalkMatchesOnePage(t *testing.T) {
	f := newReorgFixture(t)

	paged := *f.v.settings
	paged.BlockChain.MaxBlockHeadersPerRequest = 7

	v := &Validator{logger: ulogger.TestLogger{}, settings: &paged, blockchainClient: f.client, stats: gocore.NewStat("validator_test")}
	require.NoError(t, v.EnsureMTPLoaded(context.Background(), 60))

	require.Equal(t, f.v.mtpStore, v.mtpStore)
	require.Equal(t, f.v.mtpIDs, v.mtpIDs)
}

// TestValidateTransaction_BIP68FailsWhenTheStoreCannotHoldTheBase checks that once the store has
// moved to B, a candidate naming a base on A (its block at 59) fails with a ProcessingError rather
// than being judged on B's medians. While the store still held A, it would read A's, correctly.
func TestValidateTransaction_BIP68FailsWhenTheStoreCannotHoldTheBase(t *testing.T) {
	f := newReorgFixture(t)
	f.makeBCurrent()
	require.NoError(t, f.v.EnsureMTPLoaded(context.Background(), 61))

	opts := &Options{SkipPolicyChecks: true, CandidateParentMedianTime: medianBelow(60, f.timeOnA), CandidateBaseID: f.blockID(t, f.chainA[58]), CandidateBaseSet: true}

	before := f.loads.calls.Load()

	for range 5 {
		err := f.v.validateTransaction(context.Background(), timeLockedFor40Units(t), 60, []uint32{30}, opts)
		require.ErrorIs(t, err, errors.ErrProcessing)
		require.ErrorContains(t, err, "does not hold block ID")
	}

	require.Equal(t, int32(1), f.loads.calls.Load()-before, "the block's other transactions must not reload again")

	// Once the memory lapses, a retried block reloads.
	f.v.mtpUnheldAt = time.Now().Add(-2 * mtpUnheldMemory)

	err := f.v.validateTransaction(context.Background(), timeLockedFor40Units(t), 60, []uint32{30}, opts)
	require.ErrorIs(t, err, errors.ErrProcessing)
	require.Equal(t, int32(2), f.loads.calls.Load()-before)
}

// TestValidateTransaction_BIP68ReloadsAShortStore checks that a candidate above what the store
// covers, as after another candidate's reload cut it back, reloads instead of failing.
func TestValidateTransaction_BIP68ReloadsAShortStore(t *testing.T) {
	f := newReorgFixture(t)
	f.makeBCurrent()

	opts := &Options{SkipPolicyChecks: true, CandidateParentMedianTime: medianBelow(62, f.timeOnB), CandidateBaseID: f.blockID(t, f.chainB[40]), CandidateBaseSet: true}

	require.NoError(t, f.v.validateTransaction(context.Background(), bip68Tx(t), 62, []uint32{30}, opts))
	require.Len(t, f.v.mtpStore, 63)
}

// TestEnsureMTPLoaded_ExtensionRepairsADeepReorg checks that extending the store after a reorg
// 40 blocks deep (B leaves A after 20) replaces every entry above the fork, not only the last 12.
func TestEnsureMTPLoaded_ExtensionRepairsADeepReorg(t *testing.T) {
	f := newReorgFixture(t)
	f.makeBCurrent()

	// GetBlockHeaders answers from chain A, as a cache the reorg left stale would; the loader
	// must read by parent links and never see it.
	f.v.blockchainClient = &staleHeadersClient{ClientI: f.v.blockchainClient, chainA: f.chainA}

	require.NoError(t, f.v.EnsureMTPLoaded(context.Background(), 61))

	for h := uint32(12); h <= 61; h++ {
		require.Equal(t, medianBelow(h, f.timeOnB), f.v.mtpStore[h], "height %d", h)
	}

	require.Equal(t, f.blockID(t, f.chainB[39]), f.v.mtpIDs[61])
}

// staleHeadersClient answers GetBlockHeaders with chain A's run at the same heights.
type staleHeadersClient struct {
	blockchain.ClientI
	chainA []*model.Block
}

func (c *staleHeadersClient) GetBlockHeaders(ctx context.Context, hash *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	_, meta, err := c.ClientI.GetBlockHeader(ctx, hash)
	if err != nil {
		return nil, nil, err
	}

	h := min(int(meta.Height), len(c.chainA))

	return c.ClientI.GetBlockHeaders(ctx, c.chainA[h-1].Hash(), n)
}

// widenGateClient holds the first parent-link read made while a load window covers height,
// which only a widened window does, until release is closed.
type widenGateClient struct {
	blockchain.ClientI
	v       *Validator
	height  uint32
	once    sync.Once
	gated   chan struct{}
	release chan struct{}
}

func (c *widenGateClient) GetBlockHeadersByParentLinks(ctx context.Context, hash *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	c.v.mtpMu.RLock()
	covering := slices.ContainsFunc(c.v.mtpLoadWindows, func(w mtpLoadWindow) bool { return c.height >= w.From && c.height < w.To })
	c.v.mtpMu.RUnlock()

	if covering {
		c.once.Do(func() {
			close(c.gated)
			<-c.release
		})
	}

	return c.ClientI.GetBlockHeadersByParentLinks(ctx, hash, n)
}

// TestEnsureMTPLoaded_WaitsInsideTheWidenedWindow checks that while a load reaches back past
// its first window after a deep reorg, a caller for a height only the widened window covers
// waits for the repair instead of returning on the old chain's entry.
func TestEnsureMTPLoaded_WaitsInsideTheWidenedWindow(t *testing.T) {
	f := newReorgFixture(t)
	f.makeBCurrent()

	// The extension to 61 first patches [49, 61), then reaches back to 37 and 13.
	gate := &widenGateClient{ClientI: f.v.blockchainClient, v: f.v, height: 40, gated: make(chan struct{}), release: make(chan struct{})}
	f.v.blockchainClient = gate

	loaded := make(chan error, 1)
	go func() { loaded <- f.v.EnsureMTPLoaded(context.Background(), 61) }()

	select {
	case <-gate.gated:
	case err := <-loaded:
		t.Fatalf("the load finished without widening its window over height 40: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("the load never widened its window over height 40")
	}

	type reading struct {
		err error
		mtp uint32
	}

	seen := make(chan reading, 1)
	go func() {
		err := f.v.EnsureMTPLoaded(context.Background(), 40)
		f.v.mtpMu.RLock()
		seen <- reading{err: err, mtp: f.v.mtpStore[40]}
		f.v.mtpMu.RUnlock()
	}()

	select {
	case got := <-seen:
		t.Fatalf("EnsureMTPLoaded(40) returned during the repair, reading %d (err %v)", got.mtp, got.err)
	case <-time.After(300 * time.Millisecond):
	}

	close(gate.release)
	require.NoError(t, <-loaded)

	got := <-seen
	require.NoError(t, got.err)
	require.Equal(t, medianBelow(40, f.timeOnB), got.mtp)
}

// TestEnsureMTPLoaded_ComputesMediansFromTheWalkedChain checks that coin medians come from the
// walked chain's own timestamps, not the stored column: that is 0 below CSVHeight, and a side
// block stored at height 25, between A's blocks 25 and 26, puts its time into A's stored medians.
func TestEnsureMTPLoaded_ComputesMediansFromTheWalkedChain(t *testing.T) {
	tSettings := sqlChainSettings(t, 30)

	chainA := reorgTestBlocks(t, tSettings.ChainCfgParams.GenesisHash, 1, 40, 0)
	template := reorgTestBlocks(t, chainA[23].Hash(), 25, 1, 0)[0]
	sideHeader := *template.Header
	sideHeader.Timestamp = 1_000_000_000 // older than every block on A
	side := &model.Block{Header: &sideHeader, CoinbaseTx: template.CoinbaseTx, TransactionCount: 1, Subtrees: template.Subtrees}
	require.NotEqual(t, chainA[24].Hash(), side.Hash())

	v, _, _, _ := newSQLChainValidator(t, tSettings, append(append(slices.Clone(chainA[:25]), side), chainA[25:]...))
	require.NoError(t, v.EnsureMTPLoaded(context.Background(), 40))

	timeAt := func(h uint32) uint32 { return chainA[h-1].Header.Timestamp }

	for h := uint32(12); h <= 40; h++ {
		require.Equal(t, medianBelow(h, timeAt), v.mtpStore[h], "height %d", h)
	}
}

// Before the lane follower publishes its first snapshot, as on every restart, a validation against a
// candidate block at lanes answers not ready, never panics on the judge cache it has not made yet.
func TestLaneJudgeBeforeTheFirstSnapshot(t *testing.T) {
	r := lanereader.InstallIndex(ulogger.TestLogger{}, lane.NewIndex(100))
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, &settings.Settings{}, nil) })
	require.Nil(t, r.Snapshot(), "an index with no tip has no snapshot")

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	v := &Validator{settings: tSettings, logger: ulogger.TestLogger{}}

	txs := transactions.CreateTestTransactionChainWithCount(t, 3)
	child := txs[1]
	spent := txs[0].Outputs[child.Inputs[0].PreviousTxOutIndex]
	prefetched := map[utxostore.Outpoint]utxostore.ParentOutput{
		{TxID: *child.Inputs[0].PreviousTxIDChainHash(), Vout: child.Inputs[0].PreviousTxOutIndex}: {
			Status: utxostore.ParentOutputNotMined, LanePosition: lanetest.RowPos, Satoshis: spent.Satoshis, LockingScript: spent.LockingScript,
		},
	}

	candidate := lanetest.Hash(lanetest.Tip)

	for range 2 {
		_, _, err := v.resolveParentOutputs(context.Background(), child, "tx", prefetched, nil, nil, &candidate, nil)
		require.ErrorIs(t, err, errors.ErrProcessing)
		require.ErrorContains(t, err, lanereader.KindNotReady)
	}
}

// A judge of a side-index candidate that refused a parent for want of the script rules is not kept,
// so the next validation asks the side index again under the same main index snapshot.
func TestLaneJudgeWithoutEraFloorsIsNotKept(t *testing.T) {
	const genesisEra, chronicleEra uint32 = 3, 8

	ctx := t.Context()
	tSettings := lanetest.DepthCase{Retention: 8, Lowered: true}.Apply(test.CreateBaseTestSettings(t))
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	params := *tSettings.ChainCfgParams
	params.GenesisActivationHeight, params.ChronicleActivationHeight = genesisEra+1, chronicleEra+1
	tSettings.ChainCfgParams = &params

	// The fork leaves the main chain at height 1, below the main index's anchor, so it is judged on a
	// side index, and its block at the Genesis era height is its own.
	mainChain := reorgTestBlocks(t, params.GenesisHash, 1, 20, 0)
	fork := reorgTestBlocks(t, mainChain[0].Hash(), 2, 12, 7_200)
	v, _, _, store := newSQLChainValidator(t, tSettings, append(slices.Clone(mainChain), fork...))

	blockID := func(b *model.Block) uint32 {
		_, meta, err := store.GetBlockHeader(ctx, b.Hash())
		require.NoError(t, err)

		return meta.ID
	}

	for _, b := range append(slices.Clone(mainChain), fork...) {
		require.NoError(t, store.SetBlockMinedSet(ctx, b.Hash(), nil))
	}

	rows, err := lane.BuildMapRows(7, roaring64.BitmapOf(1))
	require.NoError(t, err)
	require.NoError(t, store.InsertLaneMapRows(ctx, blockID(mainChain[0]), rows))

	readerCtx, cancel := context.WithCancel(ctx)
	r := lanereader.Start(readerCtx, ulogger.TestLogger{}, tSettings, store)

	t.Cleanup(func() {
		cancel()
		lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
	})

	require.Eventually(t, func() bool { return r.Snapshot() != nil && r.Snapshot().TipHeight() == 20 }, 10*time.Second, 10*time.Millisecond)

	txs := transactions.CreateTestTransactionChainWithCount(t, 3)
	child := txs[1]
	spent := txs[0].Outputs[child.Inputs[0].PreviousTxOutIndex]
	prefetched := map[utxostore.Outpoint]utxostore.ParentOutput{
		{TxID: *child.Inputs[0].PreviousTxIDChainHash(), Vout: child.Inputs[0].PreviousTxOutIndex}: {
			Status: utxostore.ParentOutputNotMined, LanePosition: lane.Pack(7, 1), Satoshis: spent.Satoshis, LockingScript: spent.LockingScript,
		},
	}
	candidate := *fork[len(fork)-1].Hash()

	resolve := func() ([]uint32, error) {
		heights, _, err := v.resolveParentOutputs(ctx, child, "tx", prefetched, nil, nil, &candidate, nil)

		return heights, err
	}

	// The first call loads the fork into the main index, which publishes a new snapshot; the second
	// makes its judge under the snapshot that then stays.
	for range 2 {
		_, err = resolve()
		require.ErrorContains(t, err, "cannot say which script rules")
	}

	snapshot := r.Snapshot()

	next := v.laneJudge(ctx, candidate)
	require.False(t, next.RulesUnknown(), "the judge that refused is gone")

	// A recorded height answers without the era floors, so its judge is kept.
	for outpoint, answer := range prefetched {
		answer.Status, answer.Height = utxostore.ParentOutputMined, 1
		prefetched[outpoint] = answer
	}

	heights, err := resolve()
	require.NoError(t, err)
	require.Equal(t, []uint32{1}, heights)
	require.True(t, next.RulesUnknown())
	require.Same(t, next, v.laneJudge(ctx, candidate))
	require.Same(t, snapshot, r.Snapshot())
}

// A coin with no stored height is judged at lanes by the rules of the era its floor puts it in: a
// P2SH redeem script that matches the hash but is false spends a coin mined after Genesis only.
func TestLaneScriptRulesFollowTheEraFloor(t *testing.T) {
	const genesisEra, chronicleEra, candidate uint32 = 160, 180, 400

	for _, tc := range []struct {
		name     string
		position uint64
		refused  bool
	}{
		{"mined before Genesis", lanetest.FloorPos, true},
		{"mined after Genesis", lane.Pack(lanetest.Lane, 170), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			lanetest.Install(t, lanetest.Options{Eras: []lanetest.Era{{Height: genesisEra}, {Height: chronicleEra}}})

			tSettings := test.CreateBaseTestSettings(t)
			params := *tSettings.ChainCfgParams
			params.GenesisActivationHeight, params.ChronicleActivationHeight = genesisEra+1, chronicleEra+1
			tSettings.ChainCfgParams = &params
			tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

			storeURL, err := url.Parse("sqlitememory:///" + t.Name())
			require.NoError(t, err)

			store, err := sql.New(ctx, ulogger.TestLogger{}, tSettings, storeURL)
			require.NoError(t, err)
			require.NoError(t, store.SetBlockHeight(candidate-1))
			require.NoError(t, store.SetMedianBlockTime(uint32(time.Now().Unix()))) //nolint:gosec // until 2106
			store.SetLanePositionSource(tests.NewScriptedLanePositions(tc.position, lanetest.UnminedPos+1))

			// The parent holds no height: only its lane position says where it was mined.
			spend := p2shSpend(t, []byte{bscript.OpFALSE})
			parent := bt.NewTx()
			in := &bt.Input{UnlockingScript: bscript.NewFromBytes([]byte{0x00}), SequenceNumber: 0xffffffff}
			require.NoError(t, in.PreviousTxIDAdd(&chainhash.Hash{0xaa}))
			parent.Inputs = append(parent.Inputs, in)
			parent.AddOutput(&bt.Output{Satoshis: 100_000, LockingScript: spend.Inputs[0].PreviousTxScript})

			_, _, err = store.SpendAndCreate(ctx, parent, 0, utxostore.WithCreateOnly(), utxostore.WithSkipExtendedInputs(true))
			require.NoError(t, err)

			child := bt.NewTx()
			require.NoError(t, child.From(parent.TxIDChainHash().String(), 0, spend.Inputs[0].PreviousTxScript.String(), 100_000))
			require.NoError(t, child.PayToAddress("1BvBMSEYstWetqTFn5Au4m4GFg7xJaNVN2", 90_000))
			child.Inputs[0].UnlockingScript = spend.Inputs[0].UnlockingScript

			v, err := New(ctx, ulogger.TestLogger{}, tSettings, store, kafka.NewKafkaAsyncProducerMock(), kafka.NewKafkaAsyncProducerMock(), nil, nil, nil)
			require.NoError(t, err)

			_, err = v.Validate(ctx, child, candidate, WithAddTXToBlockAssembly(false))
			if !tc.refused {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, errors.ErrTxInvalid)
			require.ErrorContains(t, err, "false/empty top stack element")
		})
	}
}

// At utxostore_laneMigration lanes a parent's height and a locked record's mined state come from its
// own lane position on the main chain's rows. A floor answer stands in the anchor height only past
// Genesis, and a position the index cannot judge is never read as unconfirmed.
func TestLaneParentHeightAndLockedUnmined(t *testing.T) {
	lanetest.Install(t, lanetest.Options{})

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	v := &Validator{settings: tSettings, logger: ulogger.TestLogger{}}

	unloadedTip := lanetest.Hash(9_999)

	preGenesis := test.CreateBaseTestSettings(t)
	params := *preGenesis.ChainCfgParams
	params.GenesisActivationHeight = lanetest.Anchor + 1
	preGenesis.ChainCfgParams = &params
	vPreGenesis := &Validator{settings: preGenesis}

	parent := chainhash.Hash{1}
	mined := func(pos uint64, height uint32) utxostore.ParentOutput {
		return utxostore.ParentOutput{Status: utxostore.ParentOutputMined, Height: height, LanePosition: pos}
	}
	unmined := func(pos uint64) utxostore.ParentOutput {
		return utxostore.ParentOutput{Status: utxostore.ParentOutputNotMined, LanePosition: pos}
	}

	forkTip := lanetest.Hash(lanetest.ForkBlock)

	const genesisEra, chronicleEra uint32 = 160, 180
	eras := []lanetest.Era{{Height: genesisEra}, {Height: chronicleEra}}

	for _, tc := range []struct {
		name      string
		v         *Validator
		answer    utxostore.ParentOutput
		want      uint32
		wantErr   bool
		candidate *chainhash.Hash
		eras      []lanetest.Era
	}{
		{name: "a row gives its block's height", v: v, answer: unmined(lanetest.RowPos), want: lanetest.RowHeight},
		{name: "a lower recorded height wins over the row, as at off", v: v, answer: mined(lanetest.RowPos, 7), want: 7},
		{name: "a higher recorded height loses to the row", v: v, answer: mined(lanetest.RowPos, lanetest.Tip), want: lanetest.RowHeight},
		{name: "a fork block on the candidate's chain gives its height", v: v, answer: unmined(lanetest.ForkPos), want: lanetest.ForkHeight, candidate: &forkTip},
		{name: "a fork block's position recorded before the switch keeps the record", v: v, answer: mined(lanetest.ForkPos, 7), want: 7},
		{name: "the candidate's chain cannot be loaded is an error", v: v, answer: unmined(lanetest.RowPos), wantErr: true, candidate: &unloadedTip},
		{name: "a floor keeps the record's height", v: v, answer: mined(lanetest.FloorPos, lanetest.FloorHeight), want: lanetest.FloorHeight},
		{name: "a floor with no recorded height stands in the anchor", v: v, answer: unmined(lanetest.FloorPos), want: lanetest.Anchor},
		{name: "a floor with no recorded height before Genesis is an error", v: vPreGenesis, answer: unmined(lanetest.FloorPos), wantErr: true},
		{name: "not mined keeps the record's height, as at off", v: v, answer: mined(lanetest.UnminedPos, 7), want: 7},
		{name: "not mined with no record is the unconfirmed sentinel", v: v, answer: unmined(lanetest.UnminedPos), want: unconfirmedParentHeight},
		{name: "a fork block's position is unconfirmed on main", v: v, answer: unmined(lanetest.ForkPos), want: unconfirmedParentHeight},
		{name: "a position the index cannot judge is an error", v: v, answer: unmined(lanetest.UnloadedPos), wantErr: true},
		{name: "a coinbase outside the coinbase lane keeps its record", v: v, answer: utxostore.ParentOutput{Status: utxostore.ParentOutputMined, Height: 9, IsCoinbase: true}, want: 9},
		{name: "under the Genesis era floor", v: v, answer: unmined(lanetest.FloorPos), want: genesisEra, eras: eras},
		{name: "under only the Chronicle era floor", v: v, answer: unmined(lane.Pack(lanetest.Lane, 170)), want: chronicleEra, eras: eras},
		{name: "under neither era floor", v: v, answer: unmined(lane.Pack(lanetest.Lane, 190)), want: lanetest.Anchor, eras: eras},
		{name: "a recorded height wins over the era floor", v: v, answer: mined(lanetest.FloorPos, lanetest.FloorHeight), want: lanetest.FloorHeight, eras: eras},
		{name: "an era floor not loaded is an error", v: v, answer: unmined(lanetest.FloorPos), wantErr: true, eras: []lanetest.Era{{Height: genesisEra, Unloaded: true}, {Height: chronicleEra}}},
		{name: "a recorded height needs no era floor", v: v, answer: mined(lanetest.FloorPos, lanetest.FloorHeight), want: lanetest.FloorHeight, eras: []lanetest.Era{{Height: genesisEra, Unloaded: true}}},
		{name: "the lane's era floor missing is an error", v: v, answer: unmined(lanetest.FloorPos), wantErr: true, eras: []lanetest.Era{{Height: genesisEra, LaneMissing: true}, {Height: chronicleEra}}},
		{name: "a position the Genesis floor settles needs no Chronicle floor", v: v, answer: unmined(lanetest.FloorPos), want: genesisEra, eras: []lanetest.Era{{Height: genesisEra}, {Height: chronicleEra, Unloaded: true}}},
		{name: "an anchor before Genesis is an error, era floor or not", v: vPreGenesis, answer: unmined(lanetest.FloorPos), wantErr: true, eras: eras},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lanetest.Install(t, lanetest.Options{Eras: tc.eras})

			var judge *lanereader.ParentJudge
			if tc.candidate != nil {
				judge = tc.v.laneJudge(context.Background(), *tc.candidate)
			}

			got, err := tc.v.laneParentHeight("tx", parent, tc.answer, judge)
			if tc.wantErr {
				require.ErrorIs(t, err, errors.ErrProcessing)

				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}

	lanetest.Install(t, lanetest.Options{})

	// Validations against one candidate share one lane judge while the index snapshot holds, unless
	// its load failed: that judge is dropped, so the next validation tries the load again.
	require.Same(t, v.laneJudge(context.Background(), forkTip), v.laneJudge(context.Background(), forkTip))

	neverLoaded := lanetest.Hash(9_998)
	failed := v.laneJudge(context.Background(), neverLoaded)
	require.False(t, failed.LoadFailed(), "a judge never tried has not failed")

	// The resolution itself takes those heights at lanes, and the record's at off.
	txs := transactions.CreateTestTransactionChainWithCount(t, 3)
	child := txs[1]
	spent := txs[0].Outputs[child.Inputs[0].PreviousTxOutIndex]
	prefetched := map[utxostore.Outpoint]utxostore.ParentOutput{
		{TxID: *child.Inputs[0].PreviousTxIDChainHash(), Vout: child.Inputs[0].PreviousTxOutIndex}: {
			Status: utxostore.ParentOutputMined, Height: lanetest.Tip, LanePosition: lanetest.RowPos, Satoshis: spent.Satoshis, LockingScript: spent.LockingScript,
		},
	}

	off := &Validator{settings: test.CreateBaseTestSettings(t), logger: ulogger.TestLogger{}}
	v.logger = ulogger.TestLogger{}

	for _, tc := range []struct {
		v    *Validator
		want uint32
	}{{v, lanetest.RowHeight}, {off, lanetest.Tip}} {
		heights, _, err := tc.v.resolveParentOutputs(context.Background(), child, "tx", prefetched, nil, nil, nil, nil)
		require.NoError(t, err)
		require.Equal(t, []uint32{tc.want}, heights)
	}

	// A candidate chain the index cannot load fails the resolution, and its judge, shared by every
	// input of it, is then dropped so the next validation tries the load again.
	_, _, resolveErr := v.resolveParentOutputs(context.Background(), child, "tx", prefetched, nil, nil, &neverLoaded, nil)
	require.ErrorIs(t, resolveErr, errors.ErrProcessing)
	require.True(t, failed.LoadFailed())
	require.NotSame(t, failed, v.laneJudge(context.Background(), neverLoaded))

	// A coinbase's height source: the lane index's block at lanes, the chain for a block it does not
	// hold, and none at off.
	require.Nil(t, LaneCoinbaseHeights(off.settings, nil))

	chainMock := &blockchain.Mock{}
	chainMock.On("GetBlockByID", mock.Anything, uint64(9_999)).Return(&model.Block{Height: 4_242}, nil)

	coinbaseHeight := LaneCoinbaseHeights(tSettings, chainMock)
	height, err := coinbaseHeight(context.Background(), lanetest.RowHeight)
	require.NoError(t, err)
	require.Equal(t, lanetest.RowHeight, height)

	height, err = coinbaseHeight(context.Background(), 9_999)
	require.NoError(t, err)
	require.Equal(t, uint32(4_242), height)
	chainMock.AssertExpectations(t)

	// A chain call that never answers is cut off, on every try, so no caller holds its lock forever.
	restore := coinbaseHeightTimeout
	coinbaseHeightTimeout = 50 * time.Millisecond
	t.Cleanup(func() { coinbaseHeightTimeout = restore })

	stalled := &blockchain.Mock{}
	stalled.On("GetBlockByID", mock.Anything, uint64(9_998)).Run(func(args mock.Arguments) {
		<-args.Get(0).(context.Context).Done()
	}).Return(nil, context.DeadlineExceeded)

	for range 2 {
		_, err = LaneCoinbaseHeights(tSettings, stalled)(context.Background(), 9_998)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	}

	for _, tc := range []struct {
		name   string
		v      *Validator
		record *meta.Data
		want   bool
	}{
		{"off: locked with no block is unmined", off, &meta.Data{Locked: true, LanePosition: lanetest.RowPos}, true},
		{"off: locked with a block is mined", off, &meta.Data{Locked: true, BlockIDs: []uint32{1}}, false},
		{"lanes: locked, a row took it", v, &meta.Data{Locked: true, LanePosition: lanetest.RowPos}, false},
		{"lanes: locked, the floor took it", v, &meta.Data{Locked: true, LanePosition: lanetest.FloorPos}, false},
		{"lanes: locked, a stale list, not mined", v, &meta.Data{Locked: true, BlockIDs: []uint32{1}, LanePosition: lanetest.UnminedPos}, true},
		{"lanes: locked, the index cannot judge it, counts unmined", v, &meta.Data{Locked: true, LanePosition: lanetest.UnloadedPos}, true},
		{"lanes: locked, the index cannot judge it, its list names a block, counts unmined", v, &meta.Data{Locked: true, BlockIDs: []uint32{1}, LanePosition: lanetest.UnloadedPos}, true},
		{"lanes: not locked", v, &meta.Data{LanePosition: lanetest.UnminedPos}, false},
		{"lanes: conflicting", v, &meta.Data{Locked: true, Conflicting: true, LanePosition: lanetest.UnminedPos}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, tc.v.lockedUnmined(context.Background(), &parent, tc.record))
		})
	}

	// A record without its position whose position read fails counts unmined, whatever its list says.
	storeURL, err := url.Parse("sqlitememory:///locked_unmined_read")
	require.NoError(t, err)
	store, err := sql.New(context.Background(), ulogger.TestLogger{}, tSettings, storeURL)
	require.NoError(t, err)
	unread := &Validator{settings: tSettings, logger: ulogger.TestLogger{}, utxoStore: store}
	require.True(t, unread.lockedUnmined(context.Background(), &chainhash.Hash{0xEE}, &meta.Data{Locked: true, BlockIDs: []uint32{1}}))
}
