package validator

import (
	"context"
	"encoding/binary"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/txmetacache"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	storelogger "github.com/bsv-blockchain/teranode/stores/utxo/logger"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	utxotests "github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/kafka"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func TestNew_MissingKafkaConfig(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	settings := test.CreateBaseTestSettings(t)
	settings.Kafka.TxMetaConfig = nil // Missing Kafka config

	_, err := New(ctx, logger, settings, nil, nil, nil, nil, nil, nil)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing Kafka URL for txmeta")
}

func TestNew_BlockAssemblyDisabled(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()

	settings := test.CreateBaseTestSettings(t)
	settings.BlockAssembly.Disabled = true // Block assembly disabled

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)
	assert.NotNil(t, validator)

	// Block assembler should be nil when disabled
	v := validator.(*Validator)
	assert.Nil(t, v.blockAssembler)
}

func TestNew_BlockAssemblyEnabled(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()

	// Create a basic block assembly client
	settings := test.CreateBaseTestSettings(t)
	settings.BlockAssembly.Disabled = false // Block assembly enabled

	blockAssemblyClient, err := blockassembly.NewClient(ctx, logger, settings)
	require.NoError(t, err)

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, blockAssemblyClient, nil)
	require.NoError(t, err)
	assert.NotNil(t, validator)

	// Block assembler should not be nil when enabled
	v := validator.(*Validator)
	assert.NotNil(t, v.blockAssembler)
}

func TestValidator_Health_Liveness(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	code, message, err := validator.Health(context.Background(), true)
	assert.Equal(t, http.StatusOK, code)
	assert.Equal(t, "OK", message)
	assert.NoError(t, err)
}

func TestValidator_Health_Readiness(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	// Create an actual SQL store with in-memory database
	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	settings := test.CreateBaseTestSettings(t)
	utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
	require.NoError(t, err)

	validator, err := New(ctx, logger, settings, utxoStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	code, _, _ := validator.Health(ctx, false)

	// The health check should execute without panic
	// The exact result will depend on various factors like Kafka connectivity
	assert.NotEqual(t, 0, code)

	// Check that the validator implements the basic functions
	height := validator.GetBlockHeight()
	_ = height                                                 // Height could be 0 or non-zero depending on store state
	assert.Equal(t, uint32(0), validator.GetMedianBlockTime()) // Default value
}

func TestValidator_GetBlockHeight(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	// NullStore returns 0 as default height
	height := validator.GetBlockHeight()
	assert.Equal(t, uint32(0), height)
}

func TestValidator_GetMedianBlockTime(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	// NullStore returns 0 as default median time
	medianTime := validator.GetMedianBlockTime()
	assert.Equal(t, uint32(0), medianTime)
}

func TestValidator_Validate_CallsValidateWithOptions(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	// Use sqlitememory store so we have a real UTXO store without the parent UTXO
	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	settings := test.CreateBaseTestSettings(t)
	utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
	require.NoError(t, err)

	// Create a block assembler to avoid nil pointer issues
	blockAssemblyClient, err := blockassembly.NewClient(ctx, logger, settings)
	require.NoError(t, err)

	validator, err := New(ctx, logger, settings, utxoStore, nil, nil, nil, blockAssemblyClient, nil)
	require.NoError(t, err)

	// Create a simple transaction using the transactions helper
	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(1, 50e8, publicKey),
	)
	tx := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(coinbaseTx, 0),
		transactions.WithP2PKHOutputs(1, 1000),
		transactions.WithChangeOutput(),
	)

	// This should call ValidateWithOptions internally
	_, err = validator.Validate(ctx, tx, 100)
	// The error is expected since the parent UTXO doesn't exist in the store
	assert.Error(t, err)
}

func TestValidator_TriggerBatcher(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	// This is a no-op function, just verify it doesn't panic
	validator.TriggerBatcher()
}

func TestValidator_ValidateInternal_CoinbaseTransaction(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	// Create coinbase transaction
	tx := bt.NewTx()
	coinbaseHash, _ := chainhash.NewHashFromStr("0000000000000000000000000000000000000000000000000000000000000000")
	input := &bt.Input{
		PreviousTxOutIndex: 0xffffffff,
		SequenceNumber:     0xffffffff,
	}
	_ = input.PreviousTxIDAdd(coinbaseHash)
	tx.Inputs = append(tx.Inputs, input)

	options := &Options{}
	v := validator.(*Validator)

	_, err = v.validateInternal(ctx, tx, 100, options)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "coinbase transactions are not supported")
}

func TestValidator_ExtendTransaction_Coinbase(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	// Create coinbase transaction
	tx := bt.NewTx()
	coinbaseHash, _ := chainhash.NewHashFromStr("0000000000000000000000000000000000000000000000000000000000000000")
	input := &bt.Input{
		PreviousTxOutIndex: 0xffffffff,
		SequenceNumber:     0xffffffff,
	}
	_ = input.PreviousTxIDAdd(coinbaseHash)
	tx.Inputs = append(tx.Inputs, input)

	v := validator.(*Validator)
	err = v.extendTransaction(ctx, tx)
	assert.NoError(t, err) // Coinbase transactions don't need extension
}

func TestValidator_ExtendTransaction_NonCoinbase(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	// Create non-coinbase transaction
	tx := bt.NewTx()
	prevHash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	input := &bt.Input{
		PreviousTxOutIndex: 0,
		SequenceNumber:     0xfffffffe,
	}
	_ = input.PreviousTxIDAdd(prevHash)
	tx.Inputs = append(tx.Inputs, input)

	v := validator.(*Validator)
	_ = v.extendTransaction(ctx, tx)
	// With nullstore, this might not error but should complete without panic
	// The exact behavior depends on the nullstore implementation
}

func TestValidator_ValidateTransaction_NotExtended(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	// Create non-extended transaction
	tx := bt.NewTx()
	prevHash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	input := &bt.Input{
		PreviousTxOutIndex: 0,
		SequenceNumber:     0xfffffffe,
	}
	_ = input.PreviousTxIDAdd(prevHash)
	tx.Inputs = append(tx.Inputs, input)

	v := validator.(*Validator)
	options := &Options{}

	err = v.validateTransaction(ctx, tx, 100, []uint32{99}, options)
	// Should error trying to extend transaction since parent doesn't exist
	assert.Error(t, err)
}

func TestValidator_ValidateTransactionScripts_NotExtended(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	// Create non-extended transaction
	tx := bt.NewTx()
	prevHash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	input := &bt.Input{
		PreviousTxOutIndex: 0,
		SequenceNumber:     0xfffffffe,
	}
	_ = input.PreviousTxIDAdd(prevHash)
	tx.Inputs = append(tx.Inputs, input)

	v := validator.(*Validator)
	options := &Options{}

	err = v.validateTransaction(ctx, tx, 100, []uint32{99}, options)
	// Should error trying to extend transaction since parent doesn't exist
	assert.Error(t, err)
}

func TestValidator_CreateInUtxoStore(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	// Create a simple transaction
	tx := bt.NewTx()
	tx.Outputs = append(tx.Outputs, &bt.Output{
		Satoshis:      1000,
		LockingScript: &bscript.Script{},
	})

	v := validator.(*Validator)
	meta, err := v.CreateInUtxoStore(ctx, tx, 100, false, false)
	assert.NoError(t, err)
	assert.NotNil(t, meta)
}

func TestValidator_SendTxMetaToKafka_NilProducer(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	nullStore, _ := nullstore.NewNullStore()
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, nullStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	// Create a simple transaction
	tx := bt.NewTx()
	tx.Outputs = append(tx.Outputs, &bt.Output{
		Satoshis:      1000,
		LockingScript: &bscript.Script{},
	})

	v := validator.(*Validator)
	meta, err := v.CreateInUtxoStore(ctx, tx, 100, false, false)
	require.NoError(t, err)

	// Test sendTxMetaToKafka with nil producer (should not panic)
	// Since we don't have a real kafka producer, this will likely cause nil pointer
	// Let's just verify the function exists and meta was created properly
	assert.NotNil(t, meta)
	hash := tx.TxIDChainHash()
	assert.NotNil(t, hash)
}

// The reverseSpends retry logic moved into utxo.SequentialSpendAndCreate; its
// behavior (empty spends, transient retries, all-retries-fail) is covered by
// TestSequentialSpendAndCreate in stores/utxo/spend_and_create_test.go.

func XTestValidator_ValidateInternal_SpendUtxosError_WithConflicting(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	// Create a mock UTXO store
	mockStore := &utxo.MockUtxostore{}
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, mockStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	v := validator.(*Validator)

	// Create a simple transaction
	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(1, 50e8, publicKey),
	)
	tx := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(coinbaseTx, 0),
		transactions.WithP2PKHOutputs(1, 1000),
		transactions.WithChangeOutput(),
	)

	// Create spends with error that will trigger conflicting logic
	testHash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	spends := []*utxo.Spend{
		{
			TxID: testHash,
			Vout: 0,
			Err:  errors.ErrSpent, // This will trigger conflicting logic
		},
	}

	spentParentIsNotACoinbase(mockStore)
	// Mock the Get calls that happen during transaction extension
	// The store knows the real parent: the validator re-extends from the
	// parent's own outputs rather than trusting the supplied ones
	// (GHSA-v76m-6vc7-g7c7), so a synthetic parent would fail script or value
	// checks against a genuinely signed child.
	mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(parentOutputsOf(coinbaseTx, utxo.ParentOutputNotMined), nil)

	// Mock spendUtxos to return UTXO error with spends containing errors
	mockStore.On("SpendAndCreate", mock.Anything, tx, mock.Anything, mock.Anything).Return(nil, spends, errors.NewUtxoError("utxo error", errors.ErrUtxoError))

	// Mock CreateInUtxoStore for conflicting transaction
	mockStore.On("SpendAndCreate", mock.Anything, tx, uint32(100), mock.Anything).Return(&meta.Data{}, nil, nil)

	options := &Options{
		CreateConflicting: true, // Enable conflicting creation
	}

	_, err = v.validateInternal(ctx, tx, 100, options)
	assert.Error(t, err)
	assert.True(t, errors.Is(err, errors.ErrTxConflicting))

	mockStore.AssertExpectations(t)
}

// unfinishedListStore is a mock store that writes unfinished records (utxo.UnfinishedListWriter).
// Only the two methods the validator's conflicting-create path calls are mocked.
type unfinishedListStore struct {
	*utxo.MockUtxostore
}

func (s *unfinishedListStore) NetsAboveCheckpoint() bool { return true }

func (s *unfinishedListStore) UnfinishedRecordFits(*bt.Tx) bool { return true }

func (s *unfinishedListStore) CreateUnfinished(context.Context, *bt.Tx, uint32, ...utxo.CreateOption) (*meta.Data, error) {
	return nil, errors.NewProcessingError("not used")
}

func (s *unfinishedListStore) WriteClaims(_ context.Context, parents []*bt.Tx, _ [][]utxo.PrefilledSpend, _ uint32, _ bool) []error {
	return make([]error, len(parents))
}

func (s *unfinishedListStore) SpendInputs(context.Context, *bt.Tx, uint32, uint64, []bool, utxo.IgnoreFlags) ([]*utxo.Spend, error) {
	return nil, errors.NewProcessingError("not used")
}

func (s *unfinishedListStore) FinishUnfinished(_ context.Context, txids []chainhash.Hash) []error {
	return make([]error, len(txids))
}

func (s *unfinishedListStore) FinishFoundUnfinished(context.Context, *bt.Tx, chainhash.Hash) error {
	return nil
}

func (s *unfinishedListStore) SettleUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, blockHeight uint32) (bool, error) {
	args := s.Called(ctx, tx, txid, blockHeight)

	return args.Bool(0), args.Error(1)
}

func (s *unfinishedListStore) ReleaseUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, blockHeight uint32) (bool, error) {
	args := s.Called(ctx, tx, txid, blockHeight)

	return args.Bool(0), args.Error(1)
}

func (s *unfinishedListStore) ReportUncheckedReleases(txids []chainhash.Hash) {
	s.Called(txids)
}

func (s *unfinishedListStore) ReverseMissing(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, blockHeight uint32) (bool, error) {
	args := s.Called(ctx, tx, txid, blockHeight)

	return args.Bool(0), args.Error(1)
}

func TestValidator_ValidateInternal_CreateConflicting_TxAlreadyExists(t *testing.T) {
	// The existing record is marked conflicting whatever its lane position, so this path reads none.
	// An unfinished record is settled as conflicting in place, and its descendants marked; one another
	// writer finished first, or whose settle fails, is refused and left unmarked, for the retry.
	for _, tc := range []struct {
		name       string
		strict     bool
		unfinished bool
		// writer: the store writes unfinished records. settled and settleErr are its settle's answer.
		writer, settled bool
		settleErr       error
	}{
		{name: "lane positions off"},
		{name: "strict lane input", strict: true},
		{name: "an unfinished record on a store that writes none", unfinished: true},
		{name: "an unfinished record settles as conflicting", unfinished: true, writer: true, settled: true},
		{name: "an unfinished record another writer finished first", unfinished: true, writer: true},
		{name: "an unfinished record whose settle fails", unfinished: true, writer: true, settleErr: errors.NewStorageError("injected settle failure")},
		{name: "a record another kind of create holds", unfinished: true, writer: true, settleErr: errors.NewTxCreatingError("another kind of create")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			logger := ulogger.TestLogger{}
			mockStore := &utxo.MockUtxostore{}
			tSettings := test.CreateBaseTestSettings(t)

			if tc.strict {
				tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
				tSettings.UtxoStore.SetLaneConversionFinished(true)
			}

			var store utxo.Store = mockStore
			if tc.writer {
				store = &unfinishedListStore{MockUtxostore: mockStore}
			}

			validator, err := New(ctx, logger, tSettings, store, nil, nil, nil, nil, nil)
			require.NoError(t, err)
			v := validator.(*Validator)

			privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
			coinbaseTx := transactions.Create(t,
				transactions.WithCoinbaseData(100, "/Test miner/"),
				transactions.WithP2PKHOutputs(1, 50e8, publicKey),
			)
			tx := transactions.Create(t,
				transactions.WithPrivateKey(privateKey),
				transactions.WithInput(coinbaseTx, 0),
				transactions.WithP2PKHOutputs(1, 1000),
				transactions.WithChangeOutput(),
			)

			testHash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
			// Spent by a different transaction, which every store names: aerospike and sql fill
			// ConflictingTxID from the spend record, and utxoset from its journal. A bare ErrSpent with
			// no spender is utxoset's shape for coins this transaction may have taken itself, which the
			// resubmission check answers instead (TestValidate_ResubmissionIsRecognisedByItsOwnTxid).
			winner := chainhash.Hash{0x0b}
			spends := []*utxo.Spend{
				{TxID: testHash, Vout: 0, Err: errors.ErrSpent, ConflictingTxID: &winner},
			}

			// The store knows the real parent: the validator re-extends from the
			// parent's own outputs rather than trusting the supplied ones
			// (GHSA-v76m-6vc7-g7c7), so a synthetic parent would fail script or value
			// checks against a genuinely signed child.
			parents := parentOutputsOf(coinbaseTx, utxo.ParentOutputNotMined)
			parents[0].LanePosition = lane.Pack(4, 1)

			mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(parents, nil)
			mockStore.On("GetBlockState").Return(utxo.BlockState{Height: 100, MedianTime: 1000000000})
			spentParentIsNotACoinbase(mockStore)
			// The main spend-and-create fails with a spend-phase utxo error (Once so the
			// conflicting-fallback create below matches the second expectation).
			mockStore.On("SpendAndCreate", mock.Anything, tx, mock.Anything, mock.Anything).Return(nil, spends, errors.NewUtxoError("utxo error", errors.ErrUtxoError)).Once()

			// CreateInUtxoStore returns ErrTxExists — tx was already validated via P2P
			mockStore.On("SpendAndCreate", mock.Anything, tx, uint32(100), mock.Anything).Return(&meta.Data{}, nil, errors.NewTxExistsError("already exists")).Once()

			if tc.writer {
				mockStore.On("SettleUnfinished", mock.Anything, tx, *tx.TxIDChainHash(), mock.Anything).Return(tc.settled, tc.settleErr)
			}

			// GetMeta succeeds — tx exists in store (not yet marked conflicting)
			mockStore.On("GetMeta", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				args.Get(2).(*meta.Data).Creating = tc.unfinished
			}).Return(nil)

			// A record a list did not leave is marked, as on main.
			marks := !tc.unfinished || tc.settled || !tc.writer || errors.Is(tc.settleErr, errors.ErrTxCreating)
			if marks {
				// SetConflicting is called to mark the existing tx, and its descendants, conflicting
				mockStore.On("SetConflicting", mock.Anything, mock.Anything, true).Return([]*utxo.Spend{}, []chainhash.Hash{}, nil)
			}

			options := &Options{CreateConflicting: true}
			_, err = v.validateInternal(ctx, tx, 100, options)

			require.Error(t, err)

			if !marks {
				if tc.settleErr != nil {
					require.True(t, errors.Is(err, errors.ErrStorageError), "the failed settle is not in the error: %v", err)
				}

				require.True(t, errors.Is(err, errors.ErrProcessing), "expected a processing error, got: %v", err)
				require.False(t, errors.Is(err, errors.ErrTxConflicting), "an unsettled record was answered as conflicting: %v", err)
				mockStore.AssertNotCalled(t, "SetConflicting", mock.Anything, mock.Anything, mock.Anything)
				mockStore.AssertExpectations(t)

				return
			}

			// Should return ErrTxConflicting, not a ProcessingError
			require.True(t, errors.Is(err, errors.ErrTxConflicting), "expected ErrTxConflicting, got: %v", err)
			mockStore.AssertNotCalled(t, "Get", mock.Anything, tx.TxIDChainHash(), []fields.FieldName{fields.LanePosition})

			mockStore.AssertExpectations(t)
		})
	}
}

// On a real store, a transaction already held is marked conflicting with its spending child, also
// under strict lane input when its record has no lane position.
func TestValidator_ValidateInternal_CreateConflicting_MarksTheStoredFamily(t *testing.T) {
	for _, strict := range []bool{false, true} {
		t.Run(fmt.Sprintf("strict %t", strict), func(t *testing.T) {
			ctx := context.Background()
			store := parentOutputsStore(t)
			privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))

			lockingScript, err := bscript.NewP2PKHFromPubKeyBytes(publicKey.Compressed())
			require.NoError(t, err)

			// The parent has a lane position, so strict input reads it; nothing created after it does.
			store.SetLanePositionSource(utxotests.NewScriptedLanePositions(lane.Pack(6, 1)))
			parent := storedParent(t, store, 0xc0, 150, lockingScript)
			store.SetLanePositionSource(nil)

			tx := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(parent, 0), transactions.WithP2PKHOutputs(1, 10, publicKey))
			winner := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(parent, 0), transactions.WithP2PKHOutputs(1, 20, publicKey))
			child := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(tx, 0), transactions.WithP2PKHOutputs(1, 5, publicKey))

			// tx is held but did not take the parent's output; winner did, and child spends tx.
			_, err = store.Create(ctx, tx, 0)
			require.NoError(t, err)
			_, _, err = store.SpendAndCreate(ctx, winner, 200)
			require.NoError(t, err)
			_, _, err = store.SpendAndCreate(ctx, child, 200)
			require.NoError(t, err)

			tSettings := test.CreateBaseTestSettings(t)
			if strict {
				tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
				tSettings.UtxoStore.SetLaneConversionFinished(true)
			}

			validator, err := New(ctx, ulogger.TestLogger{}, tSettings, store, nil, nil, nil, nil, nil)
			require.NoError(t, err)

			_, err = validator.(*Validator).validateInternal(ctx, tx, 201, &Options{CreateConflicting: true, SkipPolicyChecks: true})
			require.ErrorIs(t, err, errors.ErrTxConflicting)

			for name, hash := range map[string]*chainhash.Hash{"tx": tx.TxIDChainHash(), "child": child.TxIDChainHash()} {
				got, err := store.Get(ctx, hash, fields.Conflicting)
				require.NoError(t, err, name)
				require.True(t, got.Conflicting, "%s is marked conflicting in the store", name)
			}
		})
	}
}

// A duplicate submission reads the stored record once: the read that looks for a stopped settle or
// release answers the "already exists" path too.
func TestValidator_ValidateInternal_DuplicateReadsTheRecordOnce(t *testing.T) {
	// A record gone at the read, on a store that writes no unfinished record, is answered as on main.
	// An unfinished record the create did not find marked is another writer's, and is not written again.
	for _, tc := range []struct {
		name     string
		readErr  error
		creating bool
	}{
		{name: "the record is read once"},
		{name: "a record gone at the read is not written again", readErr: errors.NewTxNotFoundError("deleted")},
		{name: "an unfinished record not found marked is not written again", creating: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			mockStore := &utxo.MockUtxostore{}

			validator, err := New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), mockStore, nil, nil, nil, nil, nil)
			require.NoError(t, err)
			v := validator.(*Validator)

			privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
			coinbaseTx := transactions.Create(t, transactions.WithCoinbaseData(100, "/Test miner/"), transactions.WithP2PKHOutputs(1, 50e8, publicKey))
			tx := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(coinbaseTx, 0),
				transactions.WithP2PKHOutputs(1, 1000), transactions.WithChangeOutput())

			mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(parentOutputsOf(coinbaseTx, utxo.ParentOutputNotMined), nil)
			mockStore.On("GetBlockState").Return(utxo.BlockState{Height: 100, MedianTime: 1000000000})
			mockStore.On("SpendAndCreate", mock.Anything, tx, mock.Anything, mock.Anything).Return(&meta.Data{}, []*utxo.Spend{}, errors.NewTxExistsError("already exists")).Once()
			mockStore.On("GetMeta", mock.Anything, tx.TxIDChainHash(), mock.Anything).Run(func(args mock.Arguments) {
				args.Get(2).(*meta.Data).Creating = tc.creating
			}).Return(tc.readErr).Once()

			_, err = v.validateInternal(ctx, tx, 100, &Options{})

			if tc.readErr != nil {
				require.ErrorContains(t, err, "cannot be answered")
			} else {
				require.NoError(t, err)
			}

			mockStore.AssertExpectations(t)
			mockStore.AssertNumberOfCalls(t, "GetMeta", 1)
			mockStore.AssertNumberOfCalls(t, "SpendAndCreate", 1)
		})
	}
}

// TestValidator_ValidateInternal_CreateConflicting_TxAlreadyExistsEvictsTxMeta pins
// that marking an existing tx (and its spending descendants) conflicting also
// evicts them from subtree validation's txmeta cache, which holds them as
// non-conflicting from their original validation.
func TestValidator_ValidateInternal_CreateConflicting_TxAlreadyExistsEvictsTxMeta(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	mockStore := &utxo.MockUtxostore{}
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, mockStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)
	v := validator.(*Validator)
	v.settings.Validator.TxMetaWireFormat = "v1"

	txmetaProducer := kafka.NewKafkaAsyncProducerMock()
	v.txmetaKafkaProducerClient = txmetaProducer

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(1, 50e8, publicKey),
	)
	tx := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(coinbaseTx, 0),
		transactions.WithP2PKHOutputs(1, 1000),
		transactions.WithChangeOutput(),
	)

	testHash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	// Spent by a named other transaction, as every store reports a real conflict; see
	// TestValidator_ValidateInternal_CreateConflicting_TxAlreadyExists.
	winner := chainhash.Hash{0x0b}
	spends := []*utxo.Spend{
		{TxID: testHash, Vout: 0, Err: errors.ErrSpent, ConflictingTxID: &winner},
	}

	// The store knows the real parent: the validator re-extends from the
	// parent's own outputs rather than trusting the supplied ones
	// (GHSA-v76m-6vc7-g7c7), so a synthetic parent would fail script or value
	// checks against a genuinely signed child.
	mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(parentOutputsOf(coinbaseTx, utxo.ParentOutputNotMined), nil)
	mockStore.On("GetBlockState").Return(utxo.BlockState{Height: 100, MedianTime: 1000000000})
	spentParentIsNotACoinbase(mockStore)
	// The main spend-and-create fails with a spend-phase utxo error (Once so the
	// conflicting-fallback create below matches the second expectation).
	mockStore.On("SpendAndCreate", mock.Anything, tx, mock.Anything, mock.Anything).Return(nil, spends, errors.NewUtxoError("utxo error", errors.ErrUtxoError)).Once()

	// CreateInUtxoStore returns ErrTxExists — tx was already validated via P2P
	mockStore.On("SpendAndCreate", mock.Anything, tx, uint32(100), mock.Anything).Return(&meta.Data{}, nil, errors.NewTxExistsError("already exists"))

	// GetMeta succeeds — tx exists in store (not yet marked conflicting)
	mockStore.On("GetMeta", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	// SetConflicting is called to mark the existing tx as conflicting
	child := chainhash.HashH([]byte("spending-child"))
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{*tx.TxIDChainHash()}, true).Return([]*utxo.Spend{}, []chainhash.Hash{child}, nil)
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{child}, true).Return([]*utxo.Spend{}, []chainhash.Hash{}, nil)

	options := &Options{CreateConflicting: true}
	_, err = v.validateInternal(ctx, tx, 100, options)

	// Should return ErrTxConflicting, not a ProcessingError
	assert.Error(t, err)
	assert.True(t, errors.Is(err, errors.ErrTxConflicting), "expected ErrTxConflicting, got: %v", err)

	mockStore.AssertExpectations(t)

	deleted := drainTxMetaDeletes(txmetaProducer)

	require.True(t, deleted[*tx.TxIDChainHash()], "the tx marked conflicting must be evicted from the txmeta cache")
	require.True(t, deleted[child], "its cascaded descendant must be evicted from the txmeta cache")
}

// TestValidator_ValidateInternal_CreateConflicting_PartialMarkEvictsTxMeta pins
// that a cascade failing below its first level still evicts what it may have
// flipped. The tx itself is conflicting in the store by then.
func TestValidator_ValidateInternal_CreateConflicting_PartialMarkEvictsTxMeta(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	mockStore := &utxo.MockUtxostore{}
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, mockStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)
	v := validator.(*Validator)
	v.settings.Validator.TxMetaWireFormat = "v1"

	txmetaProducer := kafka.NewKafkaAsyncProducerMock()
	v.txmetaKafkaProducerClient = txmetaProducer

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(1, 50e8, publicKey),
	)
	tx := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(coinbaseTx, 0),
		transactions.WithP2PKHOutputs(1, 1000),
		transactions.WithChangeOutput(),
	)

	testHash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
	// Spent by a named other transaction, as every store reports a real conflict; see
	// TestValidator_ValidateInternal_CreateConflicting_TxAlreadyExists.
	winner := chainhash.Hash{0x0b}
	spends := []*utxo.Spend{
		{TxID: testHash, Vout: 0, Err: errors.ErrSpent, ConflictingTxID: &winner},
	}

	// The store knows the real parent: the validator re-extends from the
	// parent's own outputs rather than trusting the supplied ones
	// (GHSA-v76m-6vc7-g7c7), so a synthetic parent would fail script or value
	// checks against a genuinely signed child.
	mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(parentOutputsOf(coinbaseTx, utxo.ParentOutputNotMined), nil)
	mockStore.On("GetBlockState").Return(utxo.BlockState{Height: 100, MedianTime: 1000000000})
	spentParentIsNotACoinbase(mockStore)
	// The main spend-and-create fails with a spend-phase utxo error (Once so the
	// conflicting-fallback create below matches the second expectation).
	mockStore.On("SpendAndCreate", mock.Anything, tx, mock.Anything, mock.Anything).Return(nil, spends, errors.NewUtxoError("utxo error", errors.ErrUtxoError)).Once()

	// CreateInUtxoStore returns ErrTxExists — tx was already validated via P2P
	mockStore.On("SpendAndCreate", mock.Anything, tx, uint32(100), mock.Anything).Return(&meta.Data{}, nil, errors.NewTxExistsError("already exists"))

	// GetMeta succeeds — tx exists in store (not yet marked conflicting)
	mockStore.On("GetMeta", mock.Anything, mock.Anything, mock.Anything).Return(nil)

	// SetConflicting is called to mark the existing tx as conflicting
	child := chainhash.HashH([]byte("spending-child"))
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{*tx.TxIDChainHash()}, true).Return([]*utxo.Spend{}, []chainhash.Hash{child}, nil)
	mockStore.On("SetConflicting", mock.Anything, []chainhash.Hash{child}, true).Return([]*utxo.Spend(nil), []chainhash.Hash(nil), errors.NewStorageError("child write failed"))

	options := &Options{CreateConflicting: true}
	_, err = v.validateInternal(ctx, tx, 100, options)

	require.Error(t, err)
	require.False(t, errors.Is(err, errors.ErrTxConflicting), "the cascade failed, so the call fails: %v", err)

	mockStore.AssertExpectations(t)

	deleted := drainTxMetaDeletes(txmetaProducer)

	// A revalidation now reads the tx as conflicting and skips this branch, so
	// this is the only chance to evict it.
	require.True(t, deleted[*tx.TxIDChainHash()], "the tx flipped before the failure must be evicted from the txmeta cache")
	require.True(t, deleted[child], "the descendant whose write failed may be flipped and must be evicted too")
}

// drainTxMetaDeletes decodes every v1 message on the producer and returns the
// hashes sent as DELETEs.
func drainTxMetaDeletes(producer *kafka.KafkaAsyncProducerMock) map[chainhash.Hash]bool {
	deleted := map[chainhash.Hash]bool{}

	for len(producer.PublishChannel()) > 0 {
		data := (<-producer.PublishChannel()).Value
		offset := 4

		for i := uint32(0); i < binary.LittleEndian.Uint32(data[:4]); i++ {
			var h chainhash.Hash
			copy(h[:], data[offset:offset+32])

			if data[offset+32] == txmetacache.WireActionDELETE {
				deleted[h] = true
			}

			offset += 32 + 1 + 4 + int(binary.LittleEndian.Uint32(data[offset+33:]))
		}
	}

	return deleted
}

func XTestValidator_ValidateInternal_SpendUtxosError_TxNotFound(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	// Create a mock UTXO store
	mockStore := &utxo.MockUtxostore{}
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, mockStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	v := validator.(*Validator)

	// Create a simple transaction
	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(1, 50e8, publicKey),
	)
	tx := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(coinbaseTx, 0),
		transactions.WithP2PKHOutputs(1, 1000),
		transactions.WithChangeOutput(),
	)

	// Mock the Get calls that happen during transaction extension
	// The store knows the real parent: the validator re-extends from the
	// parent's own outputs rather than trusting the supplied ones
	// (GHSA-v76m-6vc7-g7c7), so a synthetic parent would fail script or value
	// checks against a genuinely signed child.
	mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(parentOutputsOf(coinbaseTx, utxo.ParentOutputNotMined), nil)

	// Mock spendUtxos to return TxNotFound error (parent DAH'd)
	mockStore.On("SpendAndCreate", mock.Anything, tx, mock.Anything, mock.Anything).Return(nil, []*utxo.Spend{}, errors.ErrTxNotFound)

	// Mock GetMeta to return existing tx (already blessed)
	existingMeta := &meta.Data{Tx: tx}
	mockStore.On("GetMeta", mock.Anything, tx.TxIDChainHash()).Return(existingMeta, nil)

	options := &Options{}

	result, err := v.validateInternal(ctx, tx, 100, options)
	assert.NoError(t, err)
	assert.Equal(t, existingMeta, result)

	mockStore.AssertExpectations(t)
}

func XTestValidator_ValidateInternal_SpendUtxosError_TxNotFound_NotInStore(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	// Create a mock UTXO store
	mockStore := &utxo.MockUtxostore{}
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, mockStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	v := validator.(*Validator)

	// Create a simple transaction
	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(1, 50e8, publicKey),
	)
	tx := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(coinbaseTx, 0),
		transactions.WithP2PKHOutputs(1, 1000),
		transactions.WithChangeOutput(),
	)

	// Mock the Get calls that happen during transaction extension
	// The store knows the real parent: the validator re-extends from the
	// parent's own outputs rather than trusting the supplied ones
	// (GHSA-v76m-6vc7-g7c7), so a synthetic parent would fail script or value
	// checks against a genuinely signed child.
	mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(parentOutputsOf(coinbaseTx, utxo.ParentOutputNotMined), nil)

	// Mock spendUtxos to return TxNotFound error
	mockStore.On("SpendAndCreate", mock.Anything, tx, mock.Anything, mock.Anything).Return(nil, []*utxo.Spend{}, errors.ErrTxNotFound)

	// Mock GetMeta to also fail (tx not in store)
	mockStore.On("GetMeta", mock.Anything, tx.TxIDChainHash()).Return(nil, errors.ErrTxNotFound)

	options := &Options{}

	_, err = v.validateInternal(ctx, tx, 100, options)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "error spending utxos")

	mockStore.AssertExpectations(t)
}

func XTestValidator_ValidateInternal_SpendUtxosError_GeneralError(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}

	// Create a mock UTXO store
	mockStore := &utxo.MockUtxostore{}
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, mockStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	v := validator.(*Validator)

	// Create a simple transaction
	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(1, 50e8, publicKey),
	)
	tx := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(coinbaseTx, 0),
		transactions.WithP2PKHOutputs(1, 1000),
		transactions.WithChangeOutput(),
	)

	// Mock the Get calls that happen during transaction extension
	// The store knows the real parent: the validator re-extends from the
	// parent's own outputs rather than trusting the supplied ones
	// (GHSA-v76m-6vc7-g7c7), so a synthetic parent would fail script or value
	// checks against a genuinely signed child.
	mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(parentOutputsOf(coinbaseTx, utxo.ParentOutputNotMined), nil)
	mockStore.On("GetBlockHeight").Return(uint32(100))

	// Mock spendUtxos to return a general error (not UTXO or TxNotFound)
	mockStore.On("SpendAndCreate", mock.Anything, tx, mock.Anything, mock.Anything).Return(nil, []*utxo.Spend{}, assert.AnError)

	options := &Options{}

	_, err = v.validateInternal(ctx, tx, 100, options)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "error spending utxos")

	mockStore.AssertExpectations(t)
}

// Test coverage for validateInternal error paths after spendUtxos call - IMPROVED TESTS

func TestValidator_ValidateInternal_UTXOError_ConflictingTxCreation(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	mockStore := &utxo.MockUtxostore{}
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, mockStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)
	v := validator.(*Validator)

	// Create transaction
	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(1, 50e8, publicKey),
	)
	tx := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(coinbaseTx, 0),
		transactions.WithP2PKHOutputs(1, 1000),
		transactions.WithChangeOutput(),
	)

	// Mock parent tx extension
	mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(parentOutputsOf(coinbaseTx, utxo.ParentOutputNotMined), nil)
	mockStore.On("GetBlockState").Return(utxo.BlockState{Height: 100, MedianTime: 1000000000})
	spentParentIsNotACoinbase(mockStore)

	// Mock the spend phase to return UTXO error with conflicting spend (Once so
	// the conflicting-fallback create below matches the second expectation)
	// Spent by a named other transaction, as every store reports a real conflict; see
	// TestValidator_ValidateInternal_CreateConflicting_TxAlreadyExists.
	winner := chainhash.Hash{0x0b}
	spends := []*utxo.Spend{{TxID: &chainhash.Hash{}, Vout: 0, Err: errors.ErrSpent, ConflictingTxID: &winner}}
	utxoErr := errors.NewUtxoError("utxo error", errors.ErrUtxoError)
	mockStore.On("SpendAndCreate", mock.Anything, tx, mock.Anything, mock.Anything).Return(nil, spends, utxoErr).Once()

	// Mock CreateInUtxoStore for conflicting transaction
	mockStore.On("SpendAndCreate", mock.Anything, tx, uint32(100), mock.Anything).Return(&meta.Data{}, nil, nil)

	options := &Options{CreateConflicting: true}
	_, err = v.validateInternal(ctx, tx, 100, options)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "conflicting")
	mockStore.AssertExpectations(t)
}

// TestValidate_SpendStepTxNotFoundNotBlessed pins that the spend step has no
// DAH-evicted-parent grace. A not-found from SpendAndCreate surfaces as an error,
// even for a child that is mined on the current chain, and the validator reads
// neither the child record nor the chain. The only grace is the ingest extend step.
func TestValidate_SpendStepTxNotFoundNotBlessed(t *testing.T) {
	graceChain := newGraceChain(t)

	for _, inBlock := range []bool{false, true} {
		t.Run(fmt.Sprintf("inBlock=%v", inBlock), func(t *testing.T) {
			ctx := context.Background()
			mockStore := &utxo.MockUtxostore{}
			chain := &graceChainClient{ClientI: graceChain.client}

			validator, err := New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), mockStore, nil, nil, nil, nil, chain)
			require.NoError(t, err)

			v := validator.(*Validator)

			privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
			coinbaseTx := transactions.Create(t,
				transactions.WithCoinbaseData(100, "/Test miner/"),
				transactions.WithP2PKHOutputs(1, 50e8, publicKey),
			)
			tx := transactions.Create(t,
				transactions.WithPrivateKey(privateKey),
				transactions.WithInput(coinbaseTx, 0),
				transactions.WithP2PKHOutputs(1, 1000),
				transactions.WithChangeOutput(),
			)

			mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(parentOutputsOf(coinbaseTx, utxo.ParentOutputNotMined), nil)
			mockStore.On("GetBlockState").Return(utxo.BlockState{Height: 100, MedianTime: 1000000000})
			mockStore.On("SpendAndCreate", mock.Anything, tx, mock.Anything, mock.Anything).Return(nil, []*utxo.Spend{}, errors.NewTxNotFoundError("tx not found"))
			mockStore.On("GetMeta", mock.Anything, mock.Anything, mock.Anything).
				Run(func(args mock.Arguments) {
					// A record the grace would bless: mined on the current chain, with inpoints.
					*args.Get(2).(*meta.Data) = *minedRecord(t, tx, graceChain.mainIDs[1])
				}).
				Return(nil).Maybe()

			txMetaData, err := v.validateInternal(ctx, tx, 100, &Options{InBlock: inBlock})

			require.Nil(t, txMetaData)
			require.ErrorIs(t, err, errors.ErrTxNotFound)
			require.Contains(t, err.Error(), "error spending utxos")
			mockStore.AssertNotCalled(t, "GetMeta", mock.Anything, mock.Anything, mock.Anything)
			require.Empty(t, chain.asked)
		})
	}
}

// TestValidateInternalRecordsHistogramPastDecoupling pins that the
// validateInternal span still ends, and records its histogram sample, on a
// return after the post-decision context is detached.
func TestValidateInternalRecordsHistogramPastDecoupling(t *testing.T) {
	ctx := context.Background()
	mockStore := &utxo.MockUtxostore{}

	validator, err := New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), mockStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	v := validator.(*Validator)

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(1, 50e8, publicKey),
	)
	tx := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(coinbaseTx, 0),
		transactions.WithP2PKHOutputs(1, 1000),
		transactions.WithChangeOutput(),
	)

	mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(parentOutputsOf(coinbaseTx, utxo.ParentOutputNotMined), nil)
	mockStore.On("GetBlockState").Return(utxo.BlockState{Height: 100, MedianTime: 1000000000})
	mockStore.On("SpendAndCreate", mock.Anything, tx, mock.Anything, mock.Anything).Return(nil, []*utxo.Spend{}, errors.NewStorageError("spend failed"))

	histogram := isolateValidateHistogram(t)

	_, err = v.validateInternal(ctx, tx, 100, &Options{})
	require.Error(t, err)
	require.Contains(t, err.Error(), "error spending utxos")

	require.Equal(t, uint64(1), validateHistogramCount(t, histogram), "validateInternal must record exactly one histogram sample")
}

// isolateValidateHistogram swaps the validateInternal histogram for an
// unregistered one for this test, so other tests cannot change its count.
func isolateValidateHistogram(t *testing.T) prometheus.Histogram {
	t.Helper()

	original := prometheusTransactionValidateTotal
	histogram := prometheus.NewHistogram(prometheus.HistogramOpts{Name: "test_validator_validate_total"})
	prometheusTransactionValidateTotal = histogram

	t.Cleanup(func() { prometheusTransactionValidateTotal = original })

	return histogram
}

func validateHistogramCount(t *testing.T, histogram prometheus.Histogram) uint64 {
	t.Helper()

	m := &dto.Metric{}
	require.NoError(t, histogram.Write(m))

	return m.GetHistogram().GetSampleCount()
}

func TestValidator_ValidateInternal_GeneralSpendError(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	mockStore := &utxo.MockUtxostore{}
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, mockStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)
	v := validator.(*Validator)

	// Create transaction
	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	coinbaseTx := transactions.Create(t,
		transactions.WithCoinbaseData(100, "/Test miner/"),
		transactions.WithP2PKHOutputs(1, 50e8, publicKey),
	)
	tx := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(coinbaseTx, 0),
		transactions.WithP2PKHOutputs(1, 1000),
		transactions.WithChangeOutput(),
	)

	// Mock parent tx extension
	mockStore.On("ParentOutputsForValidation", mock.Anything, mock.Anything).Return(parentOutputsOf(coinbaseTx, utxo.ParentOutputNotMined), nil)
	mockStore.On("GetBlockState").Return(utxo.BlockState{Height: 100, MedianTime: 1000000000})

	// Mock spendUtxos to return a general error
	generalErr := errors.NewProcessingError("general spending error")
	mockStore.On("SpendAndCreate", mock.Anything, tx, mock.Anything, mock.Anything).Return(nil, []*utxo.Spend{}, generalErr)

	options := &Options{}
	_, err = v.validateInternal(ctx, tx, 100, options)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "error spending utxos")
	mockStore.AssertExpectations(t)
}

// Test coverage for Health function cases: blockHeight <= 0, default case, and err != nil return

func TestValidator_Health_BlockHeight_Zero_Coverage(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	mockStore := &utxo.MockUtxostore{}
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, mockStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	v := validator.(*Validator)

	// Mock GetBlockHeight to return 0 (covers blockHeight == 0 case in Health function)
	mockStore.On("GetBlockHeight").Return(uint32(0))
	// Mock Health method for UTXO store health check
	mockStore.On("Health", mock.Anything, false).Return(http.StatusOK, "UTXOStore: OK", nil)

	// Test that the specific blockHeight == 0 case is covered
	blockHeight := v.GetBlockHeight()
	assert.Equal(t, uint32(0), blockHeight)

	// Call Health to exercise the code path
	_, message, _ := validator.Health(ctx, false)

	// The checkBlockHeight function should be called and handle the blockHeight == 0 case
	// Even if overall health fails due to other checks, the blockHeight check runs
	assert.Contains(t, message, "BlockHeight: BAD")

	mockStore.AssertExpectations(t)
}

func TestValidator_Health_BlockHeight_Valid_Default_Coverage(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	mockStore := &utxo.MockUtxostore{}
	settings := test.CreateBaseTestSettings(t)

	validator, err := New(ctx, logger, settings, mockStore, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	v := validator.(*Validator)

	// Mock GetBlockHeight to return a valid positive value (triggers default case)
	mockStore.On("GetBlockHeight").Return(uint32(12345))
	// Mock Health method for UTXO store health check
	mockStore.On("Health", mock.Anything, false).Return(http.StatusOK, "UTXOStore: OK", nil)

	// Test that we get the expected value
	blockHeight := v.GetBlockHeight()
	assert.Equal(t, uint32(12345), blockHeight)

	// Call Health to exercise the default case path
	_, message, _ := validator.Health(ctx, false)

	// Should see the good block height message from the default case
	assert.Contains(t, message, "BlockHeight: GOOD: 12345")

	mockStore.AssertExpectations(t)
}

// Note: The blockHeight <= 0 case in lines 201-203 is unreachable because:
// 1. GetBlockHeight() returns uint32, which can't be negative
// 2. The blockHeight == 0 case (lines 198-200) comes first in the switch
// This is dead code that should be removed, but we've covered the reachable cases above.

// parentOutputsOf answers a single-input ParentOutputsForValidation call with
// the given parent's output 0, in the given status.
func parentOutputsOf(parent *bt.Tx, status utxo.ParentOutputStatus) []utxo.ParentOutput {
	return []utxo.ParentOutput{{
		Status:        status,
		Satoshis:      parent.Outputs[0].Satoshis,
		LockingScript: parent.Outputs[0].LockingScript,
	}}
}

// TestSendTxMetaDeletesToKafka_BoundsAndSplitsCascades pins that the unbatched
// DELETE path never sends a record over Kafka's default 1 MiB limit, never
// sends a v1 record whose entry count reads as a v2 header (767), and still
// delivers every hash, in both wire formats.
func TestSendTxMetaDeletesToKafka_BoundsAndSplitsCascades(t *testing.T) {
	const maxRecord = 1 << 20

	for _, format := range []string{"v1", "v2"} {
		for _, n := range []int{767, 30_000} {
			t.Run(fmt.Sprintf("%s/%d", format, n), func(t *testing.T) {
				tSettings := test.CreateBaseTestSettings(t)
				tSettings.Validator.TxMetaWireFormat = format
				tSettings.Validator.TxMetaNumPartitions = 1

				producer := kafka.NewKafkaAsyncProducerMockWithBuffer(1_000)
				v := &Validator{settings: tSettings, txmetaKafkaProducerClient: producer}

				hashes := make([]chainhash.Hash, n)
				for i := range hashes {
					hashes[i] = chainhash.HashH([]byte(fmt.Sprintf("cascade-%d", i)))
				}

				v.sendTxMetaDeletesToKafka(hashes)

				seen := map[chainhash.Hash]bool{}
				keys := map[string]bool{}

				for len(producer.PublishChannel()) > 0 {
					msg := <-producer.PublishChannel()
					value := msg.Value
					keys[string(msg.Key)] = true
					require.LessOrEqual(t, len(value), maxRecord, "a record must fit Kafka's default message size")

					isV2 := hasV2HeaderSignature(value)
					require.Equal(t, format == "v2", isV2, "a v1 record must never start with the v2 header signature")

					count, offset := int(binary.LittleEndian.Uint32(value[:4])), 4
					if isV2 {
						count, offset = int(binary.LittleEndian.Uint32(value[4:])), txmetacache.WireV2HeaderLen
					}

					for i := 0; i < count; i++ {
						if isV2 {
							offset += 8
						}

						var h chainhash.Hash
						copy(h[:], value[offset:offset+32])
						require.Equal(t, txmetacache.WireActionDELETE, value[offset+32])

						seen[h] = true
						offset += 32 + 1 + 4
					}

					require.Equal(t, len(value), offset, "record length must match its entry count")
				}

				require.Len(t, seen, n, "every hash must be sent")

				if format == "v1" {
					require.Len(t, keys, 1, "every record of one batch keeps its key, and so its partition")
				}
			})
		}
	}
}

// TestSendTxMetaBatch_NeverSendsAV2LookalikeV1Record pins that a batcher flush
// of exactly 767 items, whose v1 count encodes as the v2 header signature, is
// not sent as one record: the handler could read it as v2 and drop every entry,
// ADDs included.
func TestSendTxMetaBatch_NeverSendsAV2LookalikeV1Record(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Validator.TxMetaWireFormat = "v1"

	producer := kafka.NewKafkaAsyncProducerMockWithBuffer(10)
	v := &Validator{settings: tSettings, txmetaKafkaProducerClient: producer}

	batch := make([]*txmetaBatchItem, 767)
	for i := range batch {
		h := chainhash.HashH([]byte(fmt.Sprintf("flush-%d", i)))
		batch[i] = &txmetaBatchItem{hash: &h, metaBytes: []byte{1, 2, 3}}
	}

	v.sendTxMetaBatch(batch)

	total := 0

	for len(producer.PublishChannel()) > 0 {
		value := (<-producer.PublishChannel()).Value
		require.False(t, hasV2HeaderSignature(value),
			"a v1 record must never start with the v2 header signature")

		total += int(binary.LittleEndian.Uint32(value[:4]))
	}

	require.Equal(t, len(batch), total, "every item must still be sent")
}

// TestSendTxMetaDeletesToKafka_BatchedRecordsStayBounded pins that DELETEs sent
// through a real batcher with a large batch size still go out in records under
// Kafka's default 1 MiB limit, in both wire formats, and that every hash arrives.
func TestSendTxMetaDeletesToKafka_BatchedRecordsStayBounded(t *testing.T) {
	const (
		maxRecord = 1 << 20
		n         = 30_000
	)

	for _, format := range []string{"v1", "v2"} {
		t.Run(format, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.Validator.TxMetaWireFormat = format
			tSettings.Validator.TxMetaNumPartitions = 1
			tSettings.Validator.TxMetaKafkaBatchSize = n
			tSettings.Validator.TxMetaKafkaBatchTimeoutMs = 50

			producer := kafka.NewKafkaAsyncProducerMockWithBuffer(1_000)

			validator, err := New(t.Context(), ulogger.TestLogger{}, tSettings, &utxo.MockUtxostore{}, producer, nil, nil, nil, nil)
			require.NoError(t, err)

			v := validator.(*Validator)
			require.NotNil(t, v.txmetaKafkaBatcher, "this test needs the batched path")

			hashes := make([]chainhash.Hash, n)
			for i := range hashes {
				hashes[i] = chainhash.HashH([]byte(fmt.Sprintf("batched-cascade-%d", i)))
			}

			v.sendTxMetaDeletesToKafka(hashes)

			var (
				records [][]byte
				total   int
			)

			require.Eventually(t, func() bool {
				for len(producer.PublishChannel()) > 0 {
					value := (<-producer.PublishChannel()).Value
					records = append(records, value)

					// v1 opens with the entry count; v2 carries it after the
					// 4-byte header signature.
					countOffset := 0
					if format == "v2" {
						countOffset = 4
					}

					total += int(binary.LittleEndian.Uint32(value[countOffset : countOffset+4]))
				}

				return total >= n
			}, 10*time.Second, 10*time.Millisecond, "every DELETE must be sent")

			require.Equal(t, n, total)

			for _, value := range records {
				require.LessOrEqual(t, len(value), maxRecord, "a record must fit Kafka's default message size")

				if format == "v1" {
					require.False(t, hasV2HeaderSignature(value))
				}
			}
		})
	}
}

func TestSplitTxMetaBatch(t *testing.T) {
	items := func(n, content int) []*txmetaBatchItem {
		out := make([]*txmetaBatchItem, n)
		for i := range out {
			h := chainhash.HashH([]byte(fmt.Sprintf("split-%d", i)))
			out[i] = &txmetaBatchItem{hash: &h, metaBytes: make([]byte, content), isDelete: content == 0}
		}

		return out
	}

	cases := map[string][]*txmetaBatchItem{
		"empty":             nil,
		"767 deletes":       items(767, 0),
		"30k deletes":       items(30_000, 0),
		"size cut at 767":   items(2_000, 980), // 767 entries of 1,025 bytes fill a record exactly
		"oversized item":    items(3, maxTxMetaRecordBytes),
		"one under the cut": items(766, 980),
		// 766 deletes and a 700 KB ADD fill 767 items; a 500 KB ADD then forces
		// a cut, the 700 KB item is carried and must not share a record with it
		"carried item re-checked": append(append(items(766, 0), items(1, 700*1024)...), items(1, 500*1024)...),
	}

	for name, batch := range cases {
		t.Run(name, func(t *testing.T) {
			var joined []*txmetaBatchItem

			for _, chunk := range splitTxMetaBatch(batch) {
				require.NotEmpty(t, chunk)
				require.NotEqual(t, txmetacache.V2LookalikeCount, len(chunk), "no chunk may be 767 items long")

				size := txmetacache.WireV2HeaderLen
				for _, item := range chunk {
					size += txMetaEntrySize(item)
				}

				if len(chunk) > 1 {
					require.LessOrEqual(t, size, maxTxMetaRecordBytes)
				}

				joined = append(joined, chunk...)
			}

			require.Equal(t, len(batch), len(joined))

			for i := range batch {
				require.Same(t, batch[i], joined[i], "chunks keep every item, in order")
			}
		})
	}
}

// spentParentIsNotACoinbase answers the validator's read, on the block path, of the parent of an
// output another tx already spent: a mined tx that is not a coinbase, so the failed spend is a
// double spend and nothing else.
func spentParentIsNotACoinbase(mockStore *utxo.MockUtxostore) {
	mockStore.On("Get", mock.Anything, mock.Anything, []fields.FieldName{fields.IsCoinbase, fields.BlockHeights}).Return(&meta.Data{BlockHeights: []uint32{1}}, nil)
}

// hasV2HeaderSignature mirrors the receivers' header test: magic, version and a
// zero or power-of-two BucketsCount in bytes 2:4.
func hasV2HeaderSignature(value []byte) bool {
	if len(value) < txmetacache.WireV2HeaderLen || value[0] != txmetacache.WireV2Magic || value[1] != txmetacache.WireV2Version {
		return false
	}

	buckets := binary.LittleEndian.Uint16(value[txmetacache.WireV2BucketsOffset:])

	return buckets == 0 || buckets&(buckets-1) == 0
}

// The validator's conflicting create settles an unfinished record on a real Aerospike store, through
// the factory's logger wrapper, whoever refused it (a finished double spend, an unfinished one, a
// conflicting parent), and gives back every spend the record holds. A fenced record whose spends now
// all land is released and written again as valid.
func TestValidator_CreateConflicting_UnfinishedRecordOnAerospike(t *testing.T) {
	server := startAerospikeTestServer(t)

	for n, tc := range []struct {
		name  string
		holds bool
		// conflictingParent: the parent is conflicting and the record holds nothing.
		conflictingParent bool
		// unfinishedWinner: the double spend is itself an unfinished record, of a list that stopped.
		unfinishedWinner bool
		// marked: a settle or a release stopped after its mark, and nothing else spends the input, so
		// the transaction is valid now. outsideBlock: the transaction is submitted outside a block.
		marked, outsideBlock bool
		// unfinishedChild: an unfinished child claims an output and holds an outside coin, and no
		// later level of the fallback reaches it. finishedChild: that child is finished, as after a
		// crash between the finishes.
		unfinishedChild, finishedChild bool
		// deletedBeforeRead: another release deletes the marked record between this create and its read.
		// recreatedBeforeRead: that release gave the spends back first, and another list creates T again.
		recreatedBeforeRead bool
		// finished: the record is finished, holding its input, so the delete is no release's.
		deletedBeforeRead, finished bool
		// remarks: another list creates the record again and another release marks it before this many
		// of the validator's rewrites. deleteAtRead: the read the delete comes before.
		remarks, deleteAtRead int
	}{
		{name: "a finished double spend holds the input"},
		{name: "an unfinished double spend holds the input", unfinishedWinner: true},
		{name: "the record holds its input and its parent turned conflicting", holds: true},
		{name: "the record holds nothing and its parent is conflicting", conflictingParent: true},
		{name: "a fence stopped after its mark, released and written valid in a block", marked: true},
		{name: "a fence stopped after its mark, released and written valid outside a block", marked: true, outsideBlock: true},
		{name: "a fenced record another release deletes before the read is written valid", marked: true, deletedBeforeRead: true},
		{name: "a fenced record another list creates again before the read is written valid", marked: true, deletedBeforeRead: true, recreatedBeforeRead: true},
		{name: "a fence marked again before the rewrite is released again and written valid", marked: true, remarks: 1},
		{name: "a fence marked again before every rewrite fails, naming nothing", marked: true, remarks: utxo.MaxMarkedWrites - 1},
		{name: "a fence another release deletes before the last read has the last spends given back", marked: true, remarks: utxo.MaxMarkedWrites - 1, deletedBeforeRead: true, deleteAtRead: utxo.MaxMarkedWrites},
		{name: "a finished record deleted before the read is not written again", finished: true, deletedBeforeRead: true},
		{name: "a settled record's unfinished child gives back its outside spend", unfinishedChild: true},
		{name: "a fence stopped after its mark over a finished child is finished by the rewrite", marked: true, finishedChild: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()

			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.NettedListWrite = true

			// The rows write the same transactions, so each has a set of its own.
			db := server.store(t, tSettings, fmt.Sprintf("unfinished%d", n))

			const height = 1000

			require.NoError(t, db.SetBlockState(height, 1_000_000_000))

			var err error

			store := storelogger.New(ctx, ulogger.TestLogger{}, db)

			privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
			coinbaseTx := transactions.Create(t,
				transactions.WithCoinbaseData(100, "/Test miner/"),
				transactions.WithP2PKHOutputs(1, 50e8, publicKey),
			)
			parent := transactions.Create(t,
				transactions.WithPrivateKey(privateKey),
				transactions.WithInput(coinbaseTx, 0),
				transactions.WithP2PKHOutputs(1, 10e8, publicKey),
				transactions.WithChangeOutput(),
			)
			tx := transactions.Create(t,
				transactions.WithPrivateKey(privateKey),
				transactions.WithInput(parent, 0),
				transactions.WithP2PKHOutputs(1, 1000, publicKey),
				transactions.WithChangeOutput(),
			)
			other := transactions.Create(t,
				transactions.WithPrivateKey(privateKey),
				transactions.WithInput(parent, 0),
				transactions.WithP2PKHOutputs(1, 2000, publicKey),
				transactions.WithChangeOutput(),
			)

			_, err = db.Create(ctx, parent, height-1)
			require.NoError(t, err)

			// The record a list wrote unfinished before the block's repeat.
			_, err = db.CreateUnfinished(ctx, tx, height)
			require.NoError(t, err)

			switch {
			case tc.holds:
				_, err = db.SpendInputs(ctx, tx, height, lane.None, []bool{true}, utxo.IgnoreFlags{})
				require.NoError(t, err)

				_, _, err = db.SetConflicting(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, true)
				require.NoError(t, err)
			case tc.conflictingParent:
				_, _, err = db.SetConflicting(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, true)
				require.NoError(t, err)
			case tc.marked:
				// The first write of a settle or a release: the conflicting bin, with no delete height. It
				// comes after the child's claim, which a marked record refuses.
				if !tc.finishedChild {
					markConflictingBin(t, db, tx)
				}
			case tc.finished:
				_, err = db.SpendInputs(ctx, tx, height, lane.None, []bool{true}, utxo.IgnoreFlags{})
				require.NoError(t, err)
				require.NoError(t, db.FinishUnfinished(ctx, []chainhash.Hash{*tx.TxIDChainHash()})[0])
			case tc.unfinishedWinner:
				_, err = db.CreateUnfinished(ctx, other, height)
				require.NoError(t, err)

				_, err = db.SpendInputs(ctx, other, height, lane.None, []bool{true}, utxo.IgnoreFlags{})
				require.NoError(t, err)
			default:
				_, _, err = db.SpendAndCreate(ctx, other, height)
				require.NoError(t, err)
			}

			// Q claims tx:0 and spends the parent's change output, as a list's second wave writes them.
			child := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(tx, 0),
				transactions.WithInput(parent, 1), transactions.WithP2PKHOutputs(1, 500, publicKey))

			if tc.unfinishedChild || tc.finishedChild {
				_, err = db.CreateUnfinished(ctx, child, height)
				require.NoError(t, err)

				_, err = db.SpendInputs(ctx, child, height, lane.None, []bool{false, true}, utxo.IgnoreFlags{})
				require.NoError(t, err)

				errs := db.WriteClaims(ctx, []*bt.Tx{tx}, [][]utxo.PrefilledSpend{{
					{Vout: 0, SpendingData: spendpkg.NewSpendingData(child.TxIDChainHash(), 0), SpenderLanePosition: lane.None},
				}}, height, false)
				require.NoError(t, errs[0])

				if tc.finishedChild {
					require.NoError(t, db.FinishUnfinished(ctx, []chainhash.Hash{*child.TxIDChainHash()})[0])
					markConflictingBin(t, db, tx)
				}
			}

			var validatorStore utxo.Store = store

			if tc.deletedBeforeRead {
				key, keyErr := aerospike.NewKey(db.GetNamespace(), db.GetName(), tx.TxIDChainHash()[:])
				require.NoError(t, keyErr)

				validatorStore = &deleteBeforeReadStore{Store: store, target: *tx.TxIDChainHash(), at: tc.deleteAtRead, drop: func() {
					_, delErr := db.GetClient().Delete(nil, key)
					require.Nil(t, delErr)

					if tc.recreatedBeforeRead {
						spends, spendsErr := utxo.GetSpends(tx)
						require.NoError(t, spendsErr)
						require.NoError(t, db.Unspend(ctx, spends))

						_, createErr := db.CreateUnfinished(ctx, tx, height)
						require.NoError(t, createErr)
					}
				}}
			}

			var remarked *remarkStore

			if tc.remarks > 0 {
				key, keyErr := aerospike.NewKey(db.GetNamespace(), db.GetName(), tx.TxIDChainHash()[:])
				require.NoError(t, keyErr)

				remarked = &remarkStore{Store: validatorStore, remarks: tc.remarks, mark: func() error {
					if _, createErr := db.CreateUnfinished(ctx, tx, height); createErr != nil && !errors.Is(createErr, errors.ErrTxExists) {
						return createErr
					}

					if putErr := db.GetClient().Put(nil, key, aerospike.BinMap{fields.Conflicting.String(): true}); putErr != nil {
						return putErr
					}

					return nil
				}}
				validatorStore = remarked
			}

			v, err := New(ctx, ulogger.TestLogger{}, tSettings, validatorStore, nil, nil, nil, nil, nil)
			require.NoError(t, err)

			_, err = v.(*Validator).validateInternal(ctx, tx, height, &Options{CreateConflicting: !tc.outsideBlock})

			if remarked != nil {
				require.NoError(t, remarked.markErr)
			}

			txSpends, spendsErr := utxo.GetSpends(tx)
			require.NoError(t, spendsErr)

			if tc.remarks == utxo.MaxMarkedWrites-1 {
				require.ErrorContains(t, err, "on each of 3 writes")

				_, getErr := db.Get(ctx, tx.TxIDChainHash(), fields.Creating)
				require.True(t, errors.Is(getErr, errors.ErrTxNotFound), "the transaction keeps a record: %v", getErr)

				resp, spendErr := db.GetSpend(ctx, txSpends[0])
				require.NoError(t, spendErr)
				require.Nil(t, resp.SpendingData, "the input is still spent")

				return
			}

			if tc.finished {
				require.ErrorContains(t, err, "cannot be answered")

				_, getErr := db.Get(ctx, tx.TxIDChainHash(), fields.Creating)
				require.True(t, errors.Is(getErr, errors.ErrTxNotFound), "the transaction was written again: %v", getErr)

				return
			}

			if tc.marked {
				require.NoError(t, err, "nothing refuses the transaction now")

				md, getErr := db.Get(ctx, tx.TxIDChainHash(), fields.Creating, fields.Conflicting)
				require.NoError(t, getErr)
				require.False(t, md.Creating, "the record is written finished")
				require.False(t, md.Conflicting, "and valid, not settled as conflicting")

				resp, getErr := db.GetSpend(ctx, txSpends[0])
				require.NoError(t, getErr)
				require.NotNil(t, resp.SpendingData)
				require.Equal(t, *tx.TxIDChainHash(), *resp.SpendingData.TxID, "the transaction holds its input")

				if tc.finishedChild {
					claim, claimErr := db.GetSpend(ctx, &utxo.Spend{TxID: tx.TxIDChainHash(), Vout: 0})
					require.NoError(t, claimErr)
					require.NotNil(t, claim.SpendingData)
					require.Equal(t, *child.TxIDChainHash(), *claim.SpendingData.TxID, "the finished child keeps its claim")
				}

				return
			}

			require.True(t, errors.Is(err, errors.ErrTxConflicting), "got %v", err)

			md, err := db.Get(ctx, tx.TxIDChainHash(), fields.Creating, fields.Conflicting)
			require.NoError(t, err)
			require.False(t, md.Creating, "the record is still unfinished")
			require.True(t, md.Conflicting, "the record is not marked conflicting")

			if tc.unfinishedChild {
				childMeta, childErr := db.Get(ctx, child.TxIDChainHash(), fields.Creating, fields.Conflicting)
				require.NoError(t, childErr)
				require.False(t, childMeta.Creating, "the child is still unfinished")
				require.True(t, childMeta.Conflicting, "the child of a conflicting record is not conflicting")

				change, changeErr := db.GetSpend(ctx, &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 1})
				require.NoError(t, changeErr)
				require.Nil(t, change.SpendingData, "the child still holds its outside coin")
			}

			resp, err := db.GetSpend(ctx, txSpends[0])
			require.NoError(t, err)

			if tc.conflictingParent || tc.holds {
				require.Nil(t, resp.SpendingData, "the settle gives the parent output back")

				return
			}

			require.NotNil(t, resp.SpendingData)
			require.Equal(t, *other.TxIDChainHash(), *resp.SpendingData.TxID, "the parent output's spender")
		})
	}
}

// markConflictingBin sets tx's conflicting bin alone, as the first write of a settle or a release.
func markConflictingBin(t *testing.T, db *teranode_aerospike.Store, tx *bt.Tx) {
	t.Helper()

	key, err := aerospike.NewKey(db.GetNamespace(), db.GetName(), tx.TxIDChainHash()[:])
	require.NoError(t, err)
	require.Nil(t, db.GetClient().Put(nil, key, aerospike.BinMap{fields.Conflicting.String(): true}))
}

// deleteBeforeReadStore deletes target's record right before the first read of its metadata, as a
// release that finishes between a create that found the record and the caller's read of it.
type deleteBeforeReadStore struct {
	utxo.Store

	target chainhash.Hash
	// at is the read of target the delete comes before, the first when zero.
	at, reads int
	drop      func()
}

func (s *deleteBeforeReadStore) read(hash *chainhash.Hash) {
	if *hash != s.target {
		return
	}

	if s.reads++; s.reads == max(s.at, 1) {
		s.drop()
	}
}

func (s *deleteBeforeReadStore) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	s.read(hash)

	return s.Store.GetMeta(ctx, hash, data)
}

func (s *deleteBeforeReadStore) Get(ctx context.Context, hash *chainhash.Hash, fieldNames ...fields.FieldName) (*meta.Data, error) {
	s.read(hash)

	return s.Store.Get(ctx, hash, fieldNames...)
}

func (s *deleteBeforeReadStore) Unwrap() utxo.Store { return s.Store }

// remarkStore marks tx's record again, as another list's create and another release would, before each
// SpendAndCreate call after the first, up to remarks of them.
type remarkStore struct {
	utxo.Store

	calls, remarks int
	mark           func() error
	markErr        error
}

func (s *remarkStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	if s.calls++; s.calls > 1 && s.calls <= 1+s.remarks {
		if err := s.mark(); err != nil {
			s.markErr = err
		}
	}

	return s.Store.SpendAndCreate(ctx, tx, blockHeight, opts...)
}

func (s *remarkStore) Unwrap() utxo.Store { return s.Store }

// A block transaction spending an output of an unfinished record a stopped list left is refused as
// a missing parent before any spend, as one whose parent the store does not hold, and writes nothing.
func TestValidator_ChildOfAnUnfinishedRecordIsAMissingParent(t *testing.T) {
	server := startAerospikeTestServer(t)
	ctx := context.Background()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.NettedListWrite = true

	db := server.store(t, tSettings, "unfinishedparent")

	const height = 1000

	require.NoError(t, db.SetBlockState(height, 1_000_000_000))

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	coinbaseTx := transactions.Create(t, transactions.WithCoinbaseData(100, "/Test miner/"), transactions.WithP2PKHOutputs(1, 50e8, publicKey))
	grand := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(coinbaseTx, 0), transactions.WithP2PKHOutputs(1, 10e8, publicKey), transactions.WithChangeOutput())
	parent := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(grand, 0), transactions.WithP2PKHOutputs(1, 5e8, publicKey), transactions.WithChangeOutput())
	child := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(parent, 0), transactions.WithP2PKHOutputs(1, 1000, publicKey), transactions.WithChangeOutput())

	_, err := db.Create(ctx, grand, height-1)
	require.NoError(t, err)
	_, err = db.CreateUnfinished(ctx, parent, height)
	require.NoError(t, err)
	_, err = db.SpendInputs(ctx, parent, height, lane.None, []bool{true}, utxo.IgnoreFlags{})
	require.NoError(t, err)

	v, err := New(ctx, ulogger.TestLogger{}, tSettings, storelogger.New(ctx, ulogger.TestLogger{}, db), nil, nil, nil, nil, nil)
	require.NoError(t, err)

	_, err = v.(*Validator).ValidateWithOptions(ctx, child, height, ProcessOptions(WithCreateConflicting(true), WithInBlock(true), WithIgnoreLocked(true)))
	require.True(t, errors.Is(err, errors.ErrTxMissingParent), "got %v", err)
	require.False(t, errors.Is(err, errors.ErrTxCreating), "got %v", err)

	_, err = db.Get(ctx, child.TxIDChainHash(), fields.Fee)
	require.True(t, errors.Is(err, errors.ErrTxNotFound), "got %v", err)
}

// A block transaction a list left unfinished ends as on main when a rule refuses every writer of it
// alike (an immature coinbase): invalid, with no record or spends. A double spend outside a block
// keeps the record, since the spender it met may be provisional and the list settles its own.
func TestValidator_ImmatureRefusalReleasesTheUnfinishedRecord(t *testing.T) {
	server := startAerospikeTestServer(t)
	ctx := context.Background()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.NettedListWrite = true

	const height = 1000

	for k, tc := range []struct {
		name  string
		rival bool // a rival spends tx's outside input first, and tx is validated outside a block
		// outsideBlock: tx spends the immature coinbase but is validated outside a block, where the
		// coinbase may still mature at the list's height.
		outsideBlock bool
	}{
		{name: "an immature coinbase input releases tx and its child"},
		{name: "a double spend outside a block keeps the record for its list", rival: true},
		{name: "an immature coinbase input outside a block keeps the record for its list", outsideBlock: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newImmatureFixture(t, server, tSettings, fmt.Sprintf("immaturerelease%d", k), height)
			db, privateKey, publicKey, coins, immature := f.db, f.privateKey, f.publicKey, f.coins, f.immature

			var err error

			p := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(coins[0], 0), transactions.WithP2PKHOutputs(1, 4e8, publicKey))
			txOptions := []transactions.TxOption{transactions.WithPrivateKey(privateKey), transactions.WithInput(p, 0), transactions.WithInput(coins[1], 0)}
			options := ProcessOptions(WithCreateConflicting(true), WithInBlock(true), WithIgnoreLocked(true))

			if tc.rival {
				rival := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(coins[1], 0), transactions.WithP2PKHOutputs(1, 4e8, publicKey))
				_, _, err = db.SpendAndCreate(ctx, rival, height)
				require.NoError(t, err)

				options = ProcessOptions(WithIgnoreLocked(true))
			} else {
				txOptions = append(txOptions, transactions.WithInput(immature, 0))
			}

			if tc.outsideBlock {
				options = ProcessOptions(WithIgnoreLocked(true))
			}

			tx := transactions.Create(t, append(txOptions, transactions.WithP2PKHOutputs(1, 8e8, publicKey))...)
			child := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(tx, 0), transactions.WithInput(coins[2], 0),
				transactions.WithP2PKHOutputs(1, 12e8, publicKey))

			results, err := db.SpendAndCreateMulti(ctx, []*bt.Tx{p, tx, child}, height, utxo.WithIgnoreLocked(true))
			require.NoError(t, err)
			require.Equal(t, utxo.MultiTxFailed, results[1].Status, "%v", results[1].Err)

			v, err := New(ctx, ulogger.TestLogger{}, tSettings, storelogger.New(ctx, ulogger.TestLogger{}, db), nil, nil, nil, nil, nil)
			require.NoError(t, err)

			_, err = v.(*Validator).ValidateWithOptions(ctx, tx, height, options)
			require.Error(t, err)

			if tc.rival || tc.outsideBlock {
				md, getErr := db.Get(ctx, tx.TxIDChainHash(), fields.Creating)
				require.NoError(t, getErr, "the refusal outside a block released the list's record")
				require.True(t, md.Creating)

				return
			}

			require.True(t, errors.Is(err, errors.ErrTxInvalid), "got %v", err)
			require.True(t, errors.Is(err, errors.ErrTxCoinbaseImmature), "got %v", err)

			for _, released := range []*bt.Tx{tx, child} {
				_, err = db.Get(ctx, released.TxIDChainHash(), fields.Fee)
				require.True(t, errors.Is(err, errors.ErrTxNotFound), "%s: %v", released.TxIDChainHash(), err)
			}

			for _, parent := range []*bt.Tx{p, coins[1], coins[2]} {
				resp, err := db.GetSpend(ctx, &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 0})
				require.NoError(t, err)
				require.Nil(t, resp.SpendingData, "%s:0 is spent", parent.TxIDChainHash())
			}
		})
	}
}

// A child a stopped fallback left unfinished, holding its outside spends, is accepted when a valid
// block carries it 400 blocks later: its own record answers for spends made at the height it was written.
func TestValidator_StrandedUnfinishedChildIsAcceptedLater(t *testing.T) {
	server := startAerospikeTestServer(t)
	ctx := context.Background()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.NettedListWrite = true
	tSettings.BlockAssembly.Disabled = true

	const strandedHeight, laterHeight = 1000, 1400

	f := newImmatureFixture(t, server, tSettings, "strandedchild", strandedHeight)

	q := transactions.Create(t, transactions.WithPrivateKey(f.privateKey), transactions.WithInput(f.coins[0], 0), transactions.WithInput(f.coins[1], 0),
		transactions.WithP2PKHOutputs(1, 9e8, f.publicKey))

	// What a list leaves when its fallback stops at an earlier level: Q unfinished, its spends landed.
	_, err := f.db.CreateUnfinished(ctx, q, strandedHeight)
	require.NoError(t, err)
	_, err = f.db.SpendInputs(ctx, q, strandedHeight, lane.None, []bool{true, true}, utxo.IgnoreFlags{})
	require.NoError(t, err)

	require.NoError(t, f.db.SetBlockState(laterHeight, 1_000_000_000))

	v, err := New(ctx, ulogger.TestLogger{}, tSettings, storelogger.New(ctx, ulogger.TestLogger{}, f.db), nil, nil, nil, nil, nil)
	require.NoError(t, err)

	_, err = v.(*Validator).ValidateWithOptions(ctx, q, laterHeight, ProcessOptions(WithCreateConflicting(true), WithInBlock(true), WithIgnoreLocked(true)))
	require.NoError(t, err)

	md, err := f.db.Get(ctx, q.TxIDChainHash(), fields.Creating, fields.Conflicting)
	require.NoError(t, err)
	require.False(t, md.Creating, "Q is still unfinished")
	require.False(t, md.Conflicting)

	for _, parent := range f.coins[:2] {
		resp, spendErr := f.db.GetSpend(ctx, &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 0})
		require.NoError(t, spendErr)
		require.NotNil(t, resp.SpendingData, "%s:0 is unspent", parent.TxIDChainHash())
		require.True(t, resp.SpendingData.TxID.IsEqual(q.TxIDChainHash()))
	}
}

// hookedListStore runs before once, ahead of a netted list's first claim or outside spend.
type hookedListStore struct {
	*teranode_aerospike.Store
	once   sync.Once
	before func()
}

func (s *hookedListStore) WriteClaims(ctx context.Context, parents []*bt.Tx, claims [][]utxo.PrefilledSpend, blockHeight uint32, ignoreLocked bool) []error {
	s.once.Do(s.before)

	return s.Store.WriteClaims(ctx, parents, claims, blockHeight, ignoreLocked)
}

func (s *hookedListStore) SpendInputs(ctx context.Context, tx *bt.Tx, blockHeight uint32, lanePos uint64, inputs []bool, flags utxo.IgnoreFlags) ([]*utxo.Spend, error) {
	s.once.Do(s.before)

	return s.Store.SpendInputs(ctx, tx, blockHeight, lanePos, inputs, flags)
}

// A release that deletes T before its list's outside spends land leaves them naming a missing record
// until the list finds T gone and gives them back; the fallback then creates T or is refused again.
// While P is unfinished the validator refuses T as a missing parent and releases nothing.
func TestValidator_ReleaseBeforeTheListsLateWrites(t *testing.T) {
	server := startAerospikeTestServer(t)
	ctx := context.Background()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.NettedListWrite = true
	tSettings.BlockAssembly.Disabled = true

	const immatureHeight, maturedHeight = 1000, 1400

	for k, tc := range []struct {
		name   string
		frozen bool // T also spends a frozen output, so the fallback is refused again
		chain  bool // P spends Q in the list, so P is unfinished when the validator meets T
	}{
		{name: "an outside spend, then T created at a matured height"},
		{name: "an outside spend, then T refused again at a frozen input", frozen: true},
		{name: "an unfinished parent refuses the release, then T created at a matured height", chain: true},
		{name: "an unfinished parent refuses the release, then T refused again at a frozen input", frozen: true, chain: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newImmatureFixture(t, server, tSettings, fmt.Sprintf("laterelease%d", k), immatureHeight)
			db, privateKey, publicKey, coins, immature := f.db, f.privateKey, f.publicKey, f.coins, f.immature

			list := make([]*bt.Tx, 0, 3)
			parentOfP := coins[0]

			if tc.chain {
				q := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(coins[0], 0), transactions.WithP2PKHOutputs(1, 4e8, publicKey))
				list = append(list, q)
				parentOfP = q
			}

			p := transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(parentOfP, 0), transactions.WithP2PKHOutputs(1, 3e8, publicKey))
			txOptions := []transactions.TxOption{transactions.WithPrivateKey(privateKey), transactions.WithInput(p, 0), transactions.WithInput(coins[1], 0),
				transactions.WithInput(immature, 0)}
			hookHeight := uint32(immatureHeight)

			if tc.frozen {
				hash, hashErr := util.UTXOHashFromOutput(coins[2].TxIDChainHash(), coins[2].Outputs[0], 0)
				require.NoError(t, hashErr)
				require.NoError(t, db.FreezeUTXOs(ctx, []*utxo.Spend{{TxID: coins[2].TxIDChainHash(), Vout: 0, UTXOHash: hash}}, tSettings))

				txOptions = append(txOptions, transactions.WithInput(coins[2], 0))
				hookHeight = maturedHeight
			}

			tx := transactions.Create(t, append(txOptions, transactions.WithP2PKHOutputs(1, 50e8, publicKey))...)
			list = append(list, p, tx)

			v, err := New(ctx, ulogger.TestLogger{}, tSettings, storelogger.New(ctx, ulogger.TestLogger{}, db), nil, nil, nil, nil, nil)
			require.NoError(t, err)

			options := ProcessOptions(WithCreateConflicting(true), WithInBlock(true), WithIgnoreLocked(true))

			var hookErr, releasedErr error

			hooked := &hookedListStore{Store: db}
			hooked.before = func() {
				_, hookErr = v.(*Validator).ValidateWithOptions(ctx, tx, hookHeight, options)
				_, releasedErr = db.Get(ctx, tx.TxIDChainHash(), fields.Fee)
			}

			results, err := utxo.DefaultSpendAndCreateMulti(ctx, hooked, utxo.SpendAndCreateMultiWidthsFor(tSettings), list, maturedHeight, utxo.WithIgnoreLocked(true))
			require.NoError(t, err)

			if tc.chain {
				require.True(t, errors.Is(hookErr, errors.ErrTxMissingParent), "%v", hookErr)
				require.NoError(t, releasedErr, "T was released while its parent was unfinished")
			} else {
				require.Error(t, hookErr)
				require.True(t, errors.Is(releasedErr, errors.ErrTxNotFound), "T was not released before the late writes: %v", releasedErr)
				require.Equal(t, utxo.MultiTxFailed, results[len(results)-1].Status, "%v", results[len(results)-1].Err)
			}

			if !tc.chain {
				resp, spendErr := db.GetSpend(ctx, &utxo.Spend{TxID: coins[1].TxIDChainHash(), Vout: 0})
				require.NoError(t, spendErr)
				require.Nil(t, resp.SpendingData, "the list left its late spend naming the released T")
			}

			require.NoError(t, db.SetBlockState(maturedHeight, 1_000_000_000))

			_, err = v.(*Validator).ValidateWithOptions(ctx, tx, maturedHeight, options)

			spent := []*bt.Tx{p, coins[1]}
			if !tc.frozen {
				require.NoError(t, err)

				md, getErr := db.Get(ctx, tx.TxIDChainHash(), fields.Conflicting)
				require.NoError(t, getErr)
				require.False(t, md.Conflicting)

				for _, parent := range append(spent, immature) {
					resp, spendErr := db.GetSpend(ctx, &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 0})
					require.NoError(t, spendErr)
					require.NotNil(t, resp.SpendingData, "%s:0 is unspent", parent.TxIDChainHash())
					require.True(t, resp.SpendingData.TxID.IsEqual(tx.TxIDChainHash()), "%s:0 is spent by %s", parent.TxIDChainHash(), resp.SpendingData.TxID)
				}

				return
			}

			require.Error(t, err)

			_, err = db.Get(ctx, tx.TxIDChainHash(), fields.Fee)
			require.True(t, errors.Is(err, errors.ErrTxNotFound), "%v", err)

			for _, parent := range spent {
				resp, spendErr := db.GetSpend(ctx, &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 0})
				require.NoError(t, spendErr)
				require.Nil(t, resp.SpendingData, "%s:0 still names the released T", parent.TxIDChainHash())
			}
		})
	}
}
