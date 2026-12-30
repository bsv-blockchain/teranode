package factory

import (
	"context"
	"fmt"
	"net/url"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	utxotests "github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// A factory caller such as seeder has no daemon to install its allocator. Enabling
// lanes must reject its creates, rather than treating a missing source as off.
func TestNewStoreRequiresLaneSourceForEnabledCreates(t *testing.T) {
	for _, mode := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationShadow} {
		for _, logging := range []string{"false", "true"} {
			t.Run(string(mode)+"/logging="+logging, func(t *testing.T) {
				ctx := context.Background()
				s := test.CreateBaseTestSettings(t)
				s.UtxoStore.LaneMigration = mode
				var err error
				s.UtxoStore.UtxoStore, err = url.Parse("sqlitememory://?logging=" + logging)
				require.NoError(t, err)
				store, err := NewStore(ctx, ulogger.TestLogger{}, s, "seeder", false)
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, store.Close(ctx)) })
				tx := utxotests.BuildMultiWorkload(t, 0xaa, 1, 1).Roots[0]
				_, _, err = store.SpendAndCreate(ctx, tx, 930, utxo.WithCreateOnly())
				if mode == settings.LaneMigrationOff {
					require.NoError(t, err)
					data, getErr := store.Get(ctx, tx.TxIDChainHash(), fields.LanePosition)
					require.NoError(t, getErr)
					require.Zero(t, data.LanePosition)
					return
				}
				require.ErrorIs(t, err, errors.ErrConfiguration)
				_, err = store.Get(ctx, tx.TxIDChainHash())
				require.ErrorIs(t, err, errors.ErrTxNotFound)
				taker, ok := utxo.As[utxo.LanePositionTaker](store)
				require.True(t, ok)
				holder, ok := utxo.As[utxo.LanePositionHolder](store)
				require.True(t, ok)
				require.ErrorIs(t, holder.StartLanePositions(ctx), errors.ErrConfiguration)
				require.ErrorIs(t, holder.LanePositionsReady(), errors.ErrConfiguration)
				taker.SetLanePositionSource(utxotests.NewScriptedLanePositions(1))
				_, _, err = store.SpendAndCreate(ctx, tx, 930, utxo.WithCreateOnly())
				require.NoError(t, err, "the daemon can install the real source before use")
				data, err := store.Get(ctx, tx.TxIDChainHash(), fields.LanePosition)
				require.NoError(t, err)
				require.Equal(t, uint64(1), data.LanePosition)
			})
		}
	}
}

// A store that cannot write lane positions is refused at shadow. lanes runs on Aerospike and utxoset
// only, so every other store, and either one with create-first on, is refused before it is opened.
// The netted list write is not refused at lanes.
func TestNewStoreRefusesUnsupportedLaneStore(t *testing.T) {
	availableDatabases["null-lane-test"] = func(context.Context, ulogger.Logger, *settings.Settings, *url.URL) (utxo.Store, error) {
		return nullstore.NewNullStore()
	}
	t.Cleanup(func() { delete(availableDatabases, "null-lane-test") })

	// utxoset's opener is replaced by one that only records the call, so a case can show the checks
	// before it let the store through.
	realUtxoset, hadUtxoset := availableDatabases["utxoset"]
	utxosetOpened := false
	availableDatabases["utxoset"] = func(context.Context, ulogger.Logger, *settings.Settings, *url.URL) (utxo.Store, error) {
		utxosetOpened = true
		return nil, errors.NewConfigurationError("utxoset opener reached")
	}
	t.Cleanup(func() {
		if hadUtxoset {
			availableDatabases["utxoset"] = realUtxoset
		} else {
			delete(availableDatabases, "utxoset")
		}
	})

	// An "aerospike" store that opens without a server, so a row can pass the lanes checks; it takes no
	// lane positions, so the next check refuses it.
	aerospikeInit := availableDatabases["aerospike"]
	availableDatabases["aerospike"] = availableDatabases["null-lane-test"]
	t.Cleanup(func() { availableDatabases["aerospike"] = aerospikeInit })

	tests := []struct {
		name        string
		scheme      string
		step        settings.LaneMigration
		createFirst bool
		netted      bool
		message     string
	}{
		{name: "no lane positions, shadow", scheme: "null-lane-test", step: settings.LaneMigrationShadow, message: "can write lane positions"},
		{name: "no lane positions, lanes", scheme: "null-lane-test", step: settings.LaneMigrationLanes, message: "Aerospike"},
		{name: "SQL, lanes", scheme: "sqlitememory", step: settings.LaneMigrationLanes, message: "Aerospike"},
		{name: "Aerospike with create-first, lanes", scheme: "aerospike", step: settings.LaneMigrationLanes, createFirst: true, message: "utxostore_useCreateFirstOrder"},
		{name: "utxoset with create-first, lanes", scheme: "utxoset", step: settings.LaneMigrationLanes, createFirst: true, message: "utxostore_useCreateFirstOrder"},
		{name: "utxoset, lanes", scheme: "utxoset", step: settings.LaneMigrationLanes, message: "utxoset opener reached"},
		{name: "netted list write, lanes: only the store is refused", scheme: "null-lane-test", step: settings.LaneMigrationLanes, netted: true, message: "Aerospike"},
		{name: "Aerospike with the netted list write, lanes: past both lanes checks", scheme: "aerospike", step: settings.LaneMigrationLanes, netted: true, message: "can write lane positions"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			utxosetOpened = false
			s := test.CreateBaseTestSettings(t)
			s.UtxoStore.UtxoStore = &url.URL{Scheme: tt.scheme}
			s.UtxoStore.LaneMigration = tt.step
			s.UtxoStore.UseCreateFirstOrder = tt.createFirst
			s.UtxoStore.NettedListWrite = tt.netted
			store, err := NewStore(context.Background(), ulogger.TestLogger{}, s, "direct-tool", false)
			require.ErrorIs(t, err, errors.ErrConfiguration)
			require.ErrorContains(t, err, tt.message)
			require.Nil(t, store)
			require.Equal(t, tt.message == "utxoset opener reached", utxosetOpened, "the utxoset opener is reached only when every check passes")
		})
	}
}

// MockUTXOStore implements the utxo.Store interface for testing
type MockUTXOStore struct {
	mock.Mock
}

func (m *MockUTXOStore) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	args := m.Called(ctx, checkLiveness)
	return args.Int(0), args.String(1), args.Error(2)
}

func (m *MockUTXOStore) Close(ctx context.Context) error {
	args := m.Called(ctx)
	return args.Error(0)
}

func (m *MockUTXOStore) SetBlockHeight(height uint32) error {
	args := m.Called(height)
	return args.Error(0)
}

func (m *MockUTXOStore) SetMedianBlockTime(time uint32) error {
	args := m.Called(time)
	return args.Error(0)
}

func (m *MockUTXOStore) SetBlockState(height, medianTime uint32) error {
	args := m.Called(height, medianTime)
	return args.Error(0)
}

func (m *MockUTXOStore) GetBlockHeight() uint32 {
	args := m.Called()
	return args.Get(0).(uint32)
}

func (m *MockUTXOStore) GetMedianBlockTime() uint32 {
	args := m.Called()
	return args.Get(0).(uint32)
}

func (m *MockUTXOStore) GetBlockState() utxo.BlockState {
	return utxo.BlockState{
		Height:     m.GetBlockHeight(),
		MedianTime: m.GetMedianBlockTime(),
	}
}

func (m *MockUTXOStore) Stamper() pruner.Stamper { return pruner.NoStamp }

// Implement remaining interface methods as no-ops for testing
func (m *MockUTXOStore) SupportsOutpointOnlySpend() bool { return false }
func (m *MockUTXOStore) SupportsCreateFirst() bool       { return false }
func (m *MockUTXOStore) FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error {
	return nil
}
func (m *MockUTXOStore) QueryStaleCreatingTxs(ctx context.Context, unminedSinceBefore uint32, limit int) ([]chainhash.Hash, error) {
	return nil, nil
}
func (m *MockUTXOStore) QueryCreatingTxsInRange(ctx context.Context, from, before uint32) ([]utxo.CreatingTx, error) {
	return nil, nil
}

func (m *MockUTXOStore) Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, error) {
	return nil, nil
}

func (m *MockUTXOStore) Get(ctx context.Context, hash *chainhash.Hash, fields ...fields.FieldName) (*meta.Data, error) {
	return nil, nil
}

func (m *MockUTXOStore) Delete(ctx context.Context, hash *chainhash.Hash) error {
	return nil
}

func (m *MockUTXOStore) DeleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	return nil
}

func (m *MockUTXOStore) DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend, created bool) error {
	return nil
}

func (m *MockUTXOStore) EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	return nil
}

func (m *MockUTXOStore) TakeRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return false, nil
}

func (m *MockUTXOStore) ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	return nil
}

func (m *MockUTXOStore) ClearCreateFirstHold(ctx context.Context, hash *chainhash.Hash, adopt bool) (bool, error) {
	return false, nil
}

func (m *MockUTXOStore) MarkBlockSeen(ctx context.Context, hashes []chainhash.Hash) ([]bool, error) {
	return make([]bool, len(hashes)), nil
}

func (m *MockUTXOStore) FinishShedRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte, spends []*utxo.Spend) (utxo.ShedRollbackStep, error) {
	return utxo.ShedRollbackBusy, nil
}

func (m *MockUTXOStore) BeginCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return false, nil
}

func (m *MockUTXOStore) TakeSpendLease(ctx context.Context, hash *chainhash.Hash, attempt []byte) ([]byte, bool, error) {
	return nil, false, nil
}

func (m *MockUTXOStore) ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error {
	return nil
}

func (m *MockUTXOStore) SpendLeasesLive(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return false, nil
}

func (m *MockUTXOStore) GetSpend(ctx context.Context, spend *utxo.Spend) (*utxo.SpendResponse, error) {
	return nil, nil
}

func (m *MockUTXOStore) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	return nil
}

func (m *MockUTXOStore) Spend(ctx context.Context, tx *bt.Tx, blockHeight uint32, ignoreFlags ...utxo.IgnoreFlags) ([]*utxo.Spend, error) {
	return nil, nil
}

func (m *MockUTXOStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	return nil, nil, nil
}

func (m *MockUTXOStore) Unspend(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) error {
	return nil
}

func (m *MockUTXOStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	return nil, nil
}

func (m *MockUTXOStore) GetUnminedTxIterator() (utxo.UnminedTxIterator, error) {
	return nil, nil
}

func (m *MockUTXOStore) ScanInconsistentUnminedTxs() (utxo.ConsistencyScanIterator, error) {
	return nil, nil
}

func (m *MockUTXOStore) GetPrunableUnminedTxIterator(cutoffBlockHeight uint32) (utxo.UnminedTxIterator, error) {
	return nil, nil
}

func (m *MockUTXOStore) GetConflictingTxIterator() (utxo.UnminedTxIterator, error) {
	return nil, nil
}
func (m *MockUTXOStore) ConflictingTxHashes(_ context.Context) ([]chainhash.Hash, bool, error) {
	return nil, true, nil
}

func (m *MockUTXOStore) RemoveFromConflictingChildren(ctx context.Context, removals []utxo.ConflictingChildRemoval) error {
	return nil
}

func (m *MockUTXOStore) RemoveBlockIDs(ctx context.Context, removals []utxo.BlockIDsRemoval) error {
	return nil
}

func (m *MockUTXOStore) QueryOldUnminedTransactions(ctx context.Context, cutoffBlockHeight uint32) ([]chainhash.Hash, error) {
	return nil, nil
}

func (m *MockUTXOStore) PreserveTransactions(ctx context.Context, txIDs []chainhash.Hash, preserveUntilHeight uint32) error {
	return nil
}

func (m *MockUTXOStore) ProcessExpiredPreservations(ctx context.Context, currentHeight uint32) error {
	return nil
}

func (m *MockUTXOStore) BatchDecorate(ctx context.Context, unresolvedMetaDataSlice []*utxo.UnresolvedMetaData, fields ...fields.FieldName) error {
	return nil
}

func (m *MockUTXOStore) PreviousOutputsDecorate(ctx context.Context, tx *bt.Tx) error {
	return nil
}

func (m *MockUTXOStore) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	return nil, nil
}

func (m *MockUTXOStore) ParentOutputsForValidation(ctx context.Context, outpoints []utxo.Outpoint, opts ...utxo.ParentOutputOption) ([]utxo.ParentOutput, error) {
	return nil, nil
}

func (m *MockUTXOStore) BatchPreviousOutputsDecorate(ctx context.Context, txs []*bt.Tx) error {
	return nil
}

func (m *MockUTXOStore) FreezeUTXOs(ctx context.Context, spends []*utxo.Spend, tSettings *settings.Settings) error {
	return nil
}

func (m *MockUTXOStore) UnFreezeUTXOs(ctx context.Context, spends []*utxo.Spend, tSettings *settings.Settings) error {
	return nil
}

func (m *MockUTXOStore) ReAssignUTXO(ctx context.Context, utxo *utxo.Spend, newUtxo *utxo.Spend, tSettings *settings.Settings) error {
	return nil
}

func (m *MockUTXOStore) GetCounterConflicting(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	return nil, nil
}

func (m *MockUTXOStore) GetConflictingChildren(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	return nil, nil
}

func (m *MockUTXOStore) SetConflicting(ctx context.Context, txHashes []chainhash.Hash, value bool) ([]*utxo.Spend, []chainhash.Hash, error) {
	return nil, nil, nil
}

func (m *MockUTXOStore) SetLocked(ctx context.Context, txHashes []chainhash.Hash, value bool) error {
	return nil
}

func (m *MockUTXOStore) LockUnmined(ctx context.Context, txHashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	return txHashes, nil, nil
}

func (m *MockUTXOStore) BeginConflictIntent(ctx context.Context, intent utxo.ConflictIntent) error {
	return nil
}

func (m *MockUTXOStore) CompleteConflictIntent(ctx context.Context, intentID chainhash.Hash) error {
	return nil
}

func (m *MockUTXOStore) PendingConflictIntents(ctx context.Context) ([]utxo.ConflictIntent, error) {
	return nil, nil
}

func (m *MockUTXOStore) MarkTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) error {
	args := m.Called(ctx, txHashes, onLongestChain)
	return args.Error(0)
}

// TestNewStore_UnknownScheme tests handling of unknown database scheme
func TestNewStore_UnknownScheme(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	// Set unknown scheme
	unknownURL, err := url.Parse("unknown://localhost:3000/test")
	require.NoError(t, err)
	tSettings.UtxoStore.UtxoStore = unknownURL

	store, err := NewStore(ctx, logger, tSettings, "test-source")

	assert.Nil(t, store)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "utxostore: unknown scheme: unknown")
}

// TestNewStore_NoPortSpecified tests URL without port (empty port case)
func TestNewStore_NoPortSpecified(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	// Register mock database initializer
	mockStore := &MockUTXOStore{}
	availableDatabases["memory"] = func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, url *url.URL) (utxo.Store, error) {
		return mockStore, nil
	}
	defer delete(availableDatabases, "memory") // Clean up after test

	// Create URL without port - this should succeed
	noPortURL, err := url.Parse("memory://localhost/test")
	require.NoError(t, err)
	require.Equal(t, "", noPortURL.Port(), "Expected no port")
	tSettings.UtxoStore.UtxoStore = noPortURL

	store, err := NewStore(ctx, logger, tSettings, "test-source", false)

	assert.NotNil(t, store)
	assert.NoError(t, err)
}

// TestNewStore_WithMemoryScheme tests memory database creation
func TestNewStore_WithMemoryScheme(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	// Register mock database initializer
	mockStore := &MockUTXOStore{}
	availableDatabases["memory"] = func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, url *url.URL) (utxo.Store, error) {
		return mockStore, nil
	}
	defer delete(availableDatabases, "memory") // Clean up after test

	// Set memory scheme
	memoryURL, err := url.Parse("memory://localhost:3000/test")
	require.NoError(t, err)
	tSettings.UtxoStore.UtxoStore = memoryURL

	// Disable blockchain listener for this test
	store, err := NewStore(ctx, logger, tSettings, "test-source", false)

	assert.NotNil(t, store)
	assert.NoError(t, err)
	assert.Equal(t, mockStore, store)
}

// TestNewStore_WithLogging tests store creation with logging enabled
func TestNewStore_WithLogging(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	// Register mock database initializer
	mockStore := &MockUTXOStore{}
	availableDatabases["memory"] = func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, url *url.URL) (utxo.Store, error) {
		return mockStore, nil
	}
	defer delete(availableDatabases, "memory") // Clean up after test

	// Set memory scheme with logging
	memoryURL, err := url.Parse("memory://localhost:3000/test?logging=true")
	require.NoError(t, err)
	tSettings.UtxoStore.UtxoStore = memoryURL

	// Disable blockchain listener for this test
	store, err := NewStore(ctx, logger, tSettings, "test-source", false)

	assert.NotNil(t, store)
	assert.NoError(t, err)
	// Store should be wrapped with logger, so it won't be equal to mockStore directly
	assert.NotEqual(t, mockStore, store)
}

// TestNewStore_DatabaseInitError tests handling of database initialization errors
func TestNewStore_DatabaseInitError(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	// Register failing database initializer
	initError := errors.NewProcessingError("database connection failed")
	availableDatabases["failing"] = func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, url *url.URL) (utxo.Store, error) {
		return nil, initError
	}
	defer delete(availableDatabases, "failing") // Clean up after test

	// Set failing scheme
	failingURL, err := url.Parse("failing://localhost:3000/test")
	require.NoError(t, err)
	tSettings.UtxoStore.UtxoStore = failingURL

	store, err := NewStore(ctx, logger, tSettings, "test-source", false)

	assert.Nil(t, store)
	assert.Error(t, err)
	assert.Equal(t, initError, err)
}

// TestNewStore_EmptyPort tests handling of URL without port
func TestNewStore_EmptyPort(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	// Register mock database initializer
	mockStore := &MockUTXOStore{}
	availableDatabases["memory"] = func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, url *url.URL) (utxo.Store, error) {
		return mockStore, nil
	}
	defer delete(availableDatabases, "memory") // Clean up after test

	// Set memory scheme without port
	memoryURL, err := url.Parse("memory://localhost/test")
	require.NoError(t, err)
	tSettings.UtxoStore.UtxoStore = memoryURL

	// Disable blockchain listener for this test
	store, err := NewStore(ctx, logger, tSettings, "test-source", false)

	assert.NotNil(t, store)
	assert.NoError(t, err)
}

// TestNewStore_BlockchainClientError tests handling of blockchain client creation error
func TestNewStore_BlockchainClientError(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	// Register mock database initializer. No SetBlockState expectation: this
	// test makes blockchain-client creation fail, so NewStore returns before it
	// subscribes and the listener never runs.
	mockStore := &MockUTXOStore{}

	availableDatabases["memory"] = func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, url *url.URL) (utxo.Store, error) {
		return mockStore, nil
	}
	defer delete(availableDatabases, "memory") // Clean up after test

	// Set invalid blockchain settings to cause blockchain client creation error
	// blockchain.NewClient requires GRPCAddress to be set, so we clear it to trigger an error
	originalGRPCAddress := tSettings.BlockChain.GRPCAddress
	tSettings.BlockChain.GRPCAddress = ""
	defer func() { tSettings.BlockChain.GRPCAddress = originalGRPCAddress }()

	// Set memory scheme
	memoryURL, err := url.Parse("memory://localhost:3000/test")
	require.NoError(t, err)
	tSettings.UtxoStore.UtxoStore = memoryURL

	// Enable blockchain listener (default behavior)
	store, err := NewStore(ctx, logger, tSettings, "test-source")

	assert.Nil(t, store)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no blockchain_grpcAddress setting found")
}

// TestNewStore_DefaultBlockchainListenerBehavior tests default blockchain listener behavior
func TestNewStore_DefaultBlockchainListenerBehavior(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	// Register mock database initializer
	mockStore := &MockUTXOStore{}
	availableDatabases["memory"] = func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, url *url.URL) (utxo.Store, error) {
		return mockStore, nil
	}
	defer delete(availableDatabases, "memory") // Clean up after test

	// Set invalid blockchain settings to ensure we hit blockchain client creation
	// blockchain.NewClient requires GRPCAddress to be set, so we clear it to trigger an error
	originalGRPCAddress := tSettings.BlockChain.GRPCAddress
	tSettings.BlockChain.GRPCAddress = ""
	defer func() { tSettings.BlockChain.GRPCAddress = originalGRPCAddress }()

	// Set memory scheme
	memoryURL, err := url.Parse("memory://localhost:3000/test")
	require.NoError(t, err)
	tSettings.UtxoStore.UtxoStore = memoryURL

	// Test default behavior (should try to start blockchain listener)
	store, err := NewStore(ctx, logger, tSettings, "test-source")

	assert.Nil(t, store)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "no blockchain_grpcAddress setting found")
}

// TestNewStore_MultipleStartBlockchainListenerParams tests multiple parameters for blockchain listener
func TestNewStore_MultipleStartBlockchainListenerParams(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)

	// Register mock database initializer
	mockStore := &MockUTXOStore{}
	availableDatabases["memory"] = func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, url *url.URL) (utxo.Store, error) {
		return mockStore, nil
	}
	defer delete(availableDatabases, "memory") // Clean up after test

	// Set memory scheme
	memoryURL, err := url.Parse("memory://localhost:3000/test")
	require.NoError(t, err)
	tSettings.UtxoStore.UtxoStore = memoryURL

	// Test with multiple parameters - only first one should be used
	store, err := NewStore(ctx, logger, tSettings, "test-source", false, true, false)

	assert.NotNil(t, store)
	assert.NoError(t, err)
	assert.Equal(t, mockStore, store)
}

// TestAvailableDatabases_GlobalVariable tests the global availableDatabases variable
func TestAvailableDatabases_GlobalVariable(t *testing.T) {
	// Record initial state
	initialLen := len(availableDatabases)

	// Test that we can add to it
	testFunc := func(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, url *url.URL) (utxo.Store, error) {
		return nil, nil
	}

	availableDatabases["test"] = testFunc
	assert.Equal(t, initialLen+1, len(availableDatabases))
	assert.NotNil(t, availableDatabases["test"])

	// Clean up
	delete(availableDatabases, "test")
	assert.Equal(t, initialLen, len(availableDatabases))
}

// SpendsMadeBy returns nothing: no test here drives the conflict-undo path.
func (m *MockUTXOStore) SpendsMadeBy(ctx context.Context, txHash chainhash.Hash) ([]*utxo.Spend, error) {
	return nil, nil
}

func (m *MockUTXOStore) SaveConflictRecovery(ctx context.Context, id chainhash.Hash, r *utxo.ConflictRecovery) error {
	return nil
}
func (m *MockUTXOStore) LoadConflictRecovery(ctx context.Context, id chainhash.Hash) (*utxo.ConflictRecovery, error) {
	return nil, nil
}
func (m *MockUTXOStore) RestoreConflictSpends(ctx context.Context, spends []*utxo.Spend, height uint32) error {
	return nil
}

func (m *MockUTXOStore) SetConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash, locked bool) error {
	return nil
}

func (m *MockUTXOStore) ReleaseConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash) error {
	return nil
}

type warnCapturingLogger struct {
	ulogger.TestLogger
	warns *[]string
}

func (l warnCapturingLogger) Warnf(format string, args ...interface{}) {
	*l.warns = append(*l.warns, fmt.Sprintf(format, args...))
}

func TestNewStore_CreateFirstWarning(t *testing.T) {
	newSettings := func(t *testing.T, createFirst bool) *settings.Settings {
		tSettings := test.CreateBaseTestSettings(t)
		u, err := url.Parse("sqlitememory:///createfirstwarn")
		require.NoError(t, err)

		tSettings.UtxoStore.UtxoStore = u
		tSettings.UtxoStore.UseCreateFirstOrder = createFirst

		return tSettings
	}

	t.Run("warns when the store cannot honour the flag", func(t *testing.T) {
		var warns []string

		store, err := NewStore(context.Background(), warnCapturingLogger{warns: &warns}, newSettings(t, true), "test-source", false)
		require.NoError(t, err)
		require.False(t, store.SupportsCreateFirst())

		require.Len(t, warns, 1)
		require.Contains(t, warns[0], "utxostore_useCreateFirstOrder")
		require.Contains(t, warns[0], "sqlitememory")
		require.NotContains(t, warns[0], "\n")
	})

	t.Run("silent when the flag is off", func(t *testing.T) {
		var warns []string

		_, err := NewStore(context.Background(), warnCapturingLogger{warns: &warns}, newSettings(t, false), "test-source", false)
		require.NoError(t, err)
		require.Empty(t, warns)
	})
}
