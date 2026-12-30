package logger

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// MockStore implements utxo.Store interface for testing
type MockStore struct {
	mock.Mock

	// SupportsOutpointOnlySpendResult is returned by SupportsOutpointOnlySpend so a
	// delegation test can assert the logger decorator forwards the wrapped value.
	SupportsOutpointOnlySpendResult bool
}

type creatingConflictPublisherStore struct {
	*MockStore
	evicted []chainhash.Hash
}

func (s *creatingConflictPublisherStore) CreatingConflictEvictor() func([]chainhash.Hash) {
	return func(hashes []chainhash.Hash) { s.evicted = append(s.evicted, hashes...) }
}

func (m *MockStore) SetBlockHeight(blockHeight uint32) error {
	args := m.Called(blockHeight)
	return args.Error(0)
}

func (m *MockStore) GetBlockHeight() uint32 {
	args := m.Called()
	return args.Get(0).(uint32)
}

func (m *MockStore) SetMedianBlockTime(medianTime uint32) error {
	args := m.Called(medianTime)
	return args.Error(0)
}

func (m *MockStore) GetMedianBlockTime() uint32 {
	args := m.Called()
	return args.Get(0).(uint32)
}

func (m *MockStore) SetBlockState(height, medianTime uint32) error {
	args := m.Called(height, medianTime)
	return args.Error(0)
}

func (m *MockStore) GetBlockState() utxo.BlockState {
	return utxo.BlockState{
		Height:     m.GetBlockHeight(),
		MedianTime: m.GetMedianBlockTime(),
	}
}

func (m *MockStore) Stamper() pruner.Stamper { return pruner.NoStamp }

func (m *MockStore) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	args := m.Called(ctx, checkLiveness)
	return args.Int(0), args.String(1), args.Error(2)
}

func (m *MockStore) Close(ctx context.Context) error {
	args := m.Called(ctx)
	return args.Error(0)
}

func (m *MockStore) SupportsOutpointOnlySpend() bool { return m.SupportsOutpointOnlySpendResult }
func (m *MockStore) SupportsCreateFirst() bool       { return false }
func (m *MockStore) FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error {
	return nil
}
func (m *MockStore) QueryStaleCreatingTxs(ctx context.Context, unminedSinceBefore uint32, limit int) ([]chainhash.Hash, error) {
	return nil, nil
}
func (m *MockStore) QueryCreatingTxsInRange(ctx context.Context, from, before uint32) ([]utxo.CreatingTx, error) {
	return nil, nil
}

// TestSupportsOutpointOnlySpend_Delegates verifies the logger decorator forwards the
// wrapped store's fast-path capability in both directions (so a SQL store wrapped by the
// logger still reports true, and the gates that query through the decorator engage).
// TestConflictingTxHashes_Delegates pins that the logger decorator returns the
// wrapped store's answer unchanged, including indexed=false.
func TestConflictingTxHashes_Delegates(t *testing.T) {
	ctx := context.Background()
	want := []chainhash.Hash{{1}, {2}}

	inner := &MockStore{}
	inner.On("ConflictingTxHashes", ctx).Return(want, true, nil).Once()
	inner.On("ConflictingTxHashes", ctx).Return(nil, false, nil).Once()

	s := New(ctx, ulogger.TestLogger{}, inner)

	hashes, indexed, err := s.ConflictingTxHashes(ctx)
	require.NoError(t, err)
	require.True(t, indexed)
	require.Equal(t, want, hashes)

	hashes, indexed, err = s.ConflictingTxHashes(ctx)
	require.NoError(t, err)
	require.False(t, indexed)
	require.Nil(t, hashes)

	inner.AssertExpectations(t)
}

func TestSupportsOutpointOnlySpend_Delegates(t *testing.T) {
	for _, want := range []bool{true, false} {
		inner := &MockStore{SupportsOutpointOnlySpendResult: want}
		s := New(context.Background(), ulogger.TestLogger{}, inner)
		require.Equal(t, want, s.SupportsOutpointOnlySpend(), "logger must delegate SupportsOutpointOnlySpend to the wrapped store")
		require.Equal(t, want, utxo.OutpointOnlySpendReady(s))
	}

	// An Aerospike server that did not prove the skip keeps the gates closed through the logger.
	for _, ready := range []bool{true, false} {
		s := New(context.Background(), ulogger.TestLogger{}, &readinessMockStore{MockStore: MockStore{SupportsOutpointOnlySpendResult: true}, ready: ready})
		require.True(t, s.SupportsOutpointOnlySpend())
		require.Equal(t, ready, utxo.OutpointOnlySpendReady(s))
	}
}

// readinessMockStore is a store whose server answers the outpoint-only probe with ready.
type readinessMockStore struct {
	MockStore
	ready bool
}

func (s *readinessMockStore) OutpointOnlySpendReady() bool { return s.ready }

func (m *MockStore) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	args := m.Called(ctx, hash, data)
	if result := args.Get(0); result != nil {
		*data = *result.(*meta.Data)
	}
	return args.Error(1)
}

func (m *MockStore) Get(ctx context.Context, hash *chainhash.Hash, fieldsArg ...fields.FieldName) (*meta.Data, error) {
	args := m.Called(ctx, hash, fieldsArg)
	return args.Get(0).(*meta.Data), args.Error(1)
}

func (m *MockStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	args := m.Called(ctx, tx, blockHeight, opts)

	var md *meta.Data
	if args.Get(0) != nil {
		md = args.Get(0).(*meta.Data)
	}

	var spends []*utxo.Spend
	if args.Get(1) != nil {
		spends = args.Get(1).([]*utxo.Spend)
	}

	return md, spends, args.Error(2)
}

func (m *MockStore) Unspend(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) error {
	args := m.Called(ctx, spends, flagAsLocked)
	return args.Error(0)
}

func (m *MockStore) Delete(ctx context.Context, hash *chainhash.Hash) error {
	args := m.Called(ctx, hash)
	return args.Error(0)
}

func (m *MockStore) DeleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	args := m.Called(ctx, hash)
	return args.Error(0)
}

func (m *MockStore) DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend, created bool) error {
	args := m.Called(ctx, hash, spends, created)
	return args.Error(0)
}

func (m *MockStore) EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	args := m.Called(ctx, hash, attempt)
	return args.Error(0)
}

func (m *MockStore) TakeRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	args := m.Called(ctx, hash, attempt)
	return args.Bool(0), args.Error(1)
}

func (m *MockStore) ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	args := m.Called(ctx, hash, attempt)
	return args.Error(0)
}

func (m *MockStore) ClearCreateFirstHold(ctx context.Context, hash *chainhash.Hash, adopt bool) (bool, error) {
	args := m.Called(ctx, hash, adopt)
	return args.Bool(0), args.Error(1)
}

func (m *MockStore) MarkBlockSeen(ctx context.Context, hashes []chainhash.Hash) ([]bool, error) {
	args := m.Called(ctx, hashes)
	missing, _ := args.Get(0).([]bool)

	return missing, args.Error(1)
}

func (m *MockStore) FinishShedRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte, spends []*utxo.Spend) (utxo.ShedRollbackStep, error) {
	args := m.Called(ctx, hash, attempt, spends)
	step, _ := args.Get(0).(utxo.ShedRollbackStep)

	return step, args.Error(1)
}

func (m *MockStore) BeginCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	args := m.Called(ctx, hash, attempt)
	return args.Bool(0), args.Error(1)
}

func (m *MockStore) TakeSpendLease(ctx context.Context, hash *chainhash.Hash, attempt []byte) ([]byte, bool, error) {
	args := m.Called(ctx, hash, attempt)

	lease, _ := args.Get(0).([]byte)

	return lease, args.Bool(1), args.Error(2)
}

func (m *MockStore) ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error {
	args := m.Called(ctx, hash, attempt, lease)
	return args.Error(0)
}

func (m *MockStore) SpendLeasesLive(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	args := m.Called(ctx, hash, attempt)
	return args.Bool(0), args.Error(1)
}

func (m *MockStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	args := m.Called(ctx, hashes, minedBlockInfo)
	return args.Get(0).(map[chainhash.Hash][]uint32), args.Error(1)
}

func (m *MockStore) GetUnminedTxIterator() (utxo.UnminedTxIterator, error) {
	args := m.Called()
	return args.Get(0).(utxo.UnminedTxIterator), args.Error(1)
}

func (m *MockStore) ScanInconsistentUnminedTxs() (utxo.ConsistencyScanIterator, error) {
	args := m.Called()
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(utxo.ConsistencyScanIterator), args.Error(1)
}

func (m *MockStore) GetPrunableUnminedTxIterator(cutoffBlockHeight uint32) (utxo.UnminedTxIterator, error) {
	args := m.Called(cutoffBlockHeight)
	return args.Get(0).(utxo.UnminedTxIterator), args.Error(1)
}

func (m *MockStore) GetConflictingTxIterator() (utxo.UnminedTxIterator, error) {
	args := m.Called()
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(utxo.UnminedTxIterator), args.Error(1)
}

func (m *MockStore) ConflictingTxHashes(ctx context.Context) ([]chainhash.Hash, bool, error) {
	args := m.Called(ctx)
	if args.Get(0) == nil {
		return nil, args.Bool(1), args.Error(2)
	}
	return args.Get(0).([]chainhash.Hash), args.Bool(1), args.Error(2)
}

func (m *MockStore) RemoveFromConflictingChildren(ctx context.Context, removals []utxo.ConflictingChildRemoval) error {
	args := m.Called(ctx, removals)
	return args.Error(0)
}

func (m *MockStore) RemoveBlockIDs(ctx context.Context, removals []utxo.BlockIDsRemoval) error {
	args := m.Called(ctx, removals)
	return args.Error(0)
}

func (m *MockStore) GetSpend(ctx context.Context, spendArg *utxo.Spend) (*utxo.SpendResponse, error) {
	args := m.Called(ctx, spendArg)
	return args.Get(0).(*utxo.SpendResponse), args.Error(1)
}

func (m *MockStore) BatchDecorate(ctx context.Context, unresolvedMetaDataSlice []*utxo.UnresolvedMetaData, fieldsArg ...fields.FieldName) error {
	args := m.Called(ctx, unresolvedMetaDataSlice, fieldsArg)
	return args.Error(0)
}

func (m *MockStore) PreviousOutputsDecorate(ctx context.Context, tx *bt.Tx) error {
	args := m.Called(ctx, tx)
	return args.Error(0)
}

func (m *MockStore) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	args := m.Called(ctx, txs, blockHeight, opts)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}

	return args.Get(0).([]utxo.SpendAndCreateMultiResult), args.Error(1)
}

func (m *MockStore) ParentOutputsForValidation(ctx context.Context, outpoints []utxo.Outpoint, opts ...utxo.ParentOutputOption) ([]utxo.ParentOutput, error) {
	args := m.Called(ctx, outpoints)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}

	return args.Get(0).([]utxo.ParentOutput), args.Error(1)
}

func (m *MockStore) BatchPreviousOutputsDecorate(ctx context.Context, txs []*bt.Tx) error {
	args := m.Called(ctx, txs)
	return args.Error(0)
}

func (m *MockStore) FreezeUTXOs(ctx context.Context, spends []*utxo.Spend, tSettings *settings.Settings) error {
	args := m.Called(ctx, spends, tSettings)
	return args.Error(0)
}

func (m *MockStore) UnFreezeUTXOs(ctx context.Context, spends []*utxo.Spend, tSettings *settings.Settings) error {
	args := m.Called(ctx, spends, tSettings)
	return args.Error(0)
}

func (m *MockStore) ReAssignUTXO(ctx context.Context, utxoSpend *utxo.Spend, newUtxo *utxo.Spend, tSettings *settings.Settings) error {
	args := m.Called(ctx, utxoSpend, newUtxo, tSettings)
	return args.Error(0)
}

func (m *MockStore) GetCounterConflicting(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	args := m.Called(ctx, txHash)
	return args.Get(0).([]chainhash.Hash), args.Error(1)
}

func (m *MockStore) GetConflictingChildren(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	args := m.Called(ctx, txHash)
	return args.Get(0).([]chainhash.Hash), args.Error(1)
}

func (m *MockStore) SetConflicting(ctx context.Context, txHashes []chainhash.Hash, setValue bool) ([]*utxo.Spend, []chainhash.Hash, error) {
	args := m.Called(ctx, txHashes, setValue)
	return args.Get(0).([]*utxo.Spend), args.Get(1).([]chainhash.Hash), args.Error(2)
}

func (m *MockStore) SetLocked(ctx context.Context, txHashes []chainhash.Hash, setValue bool) error {
	args := m.Called(ctx, txHashes, setValue)
	return args.Error(0)
}

func (m *MockStore) LockUnmined(ctx context.Context, txHashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	args := m.Called(ctx, txHashes)
	locked, _ := args.Get(0).([]chainhash.Hash)
	forkMined, _ := args.Get(1).([]chainhash.Hash)

	return locked, forkMined, args.Error(2)
}

func (m *MockStore) BeginConflictIntent(ctx context.Context, intent utxo.ConflictIntent) error {
	args := m.Called(ctx, intent)
	return args.Error(0)
}

func (m *MockStore) CompleteConflictIntent(ctx context.Context, intentID chainhash.Hash) error {
	args := m.Called(ctx, intentID)
	return args.Error(0)
}

func (m *MockStore) PendingConflictIntents(ctx context.Context) ([]utxo.ConflictIntent, error) {
	args := m.Called(ctx)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]utxo.ConflictIntent), args.Error(1)
}

func (m *MockStore) MarkTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) error {
	args := m.Called(ctx, txHashes, onLongestChain)
	return args.Error(0)
}

func (m *MockStore) QueryOldUnminedTransactions(ctx context.Context, cutoffBlockHeight uint32) ([]chainhash.Hash, error) {
	args := m.Called(ctx, cutoffBlockHeight)
	return args.Get(0).([]chainhash.Hash), args.Error(1)
}

func (m *MockStore) PreserveTransactions(ctx context.Context, txIDs []chainhash.Hash, preserveUntilHeight uint32) error {
	args := m.Called(ctx, txIDs, preserveUntilHeight)
	return args.Error(0)
}

func (m *MockStore) ProcessExpiredPreservations(ctx context.Context, currentHeight uint32) error {
	args := m.Called(ctx, currentHeight)
	return args.Error(0)
}

// Helper functions for creating test data
func createTestHash(nonce byte) *chainhash.Hash {
	hash := &chainhash.Hash{}
	hash[0] = nonce
	return hash
}

func createTestTx(nonce byte) *bt.Tx {
	hash := createTestHash(nonce)
	tx := &bt.Tx{
		Version:  1,
		LockTime: 0,
	}

	// Add test inputs
	input := &bt.Input{
		PreviousTxOutIndex: 0,
		SequenceNumber:     0xffffffff,
	}
	// Set the previous transaction ID using the proper method
	_ = input.PreviousTxIDAdd(hash)
	tx.Inputs = []*bt.Input{input}

	// Add test outputs
	output := &bt.Output{
		Satoshis:      100000000, // 1 BTC
		LockingScript: &bscript.Script{},
	}
	tx.Outputs = []*bt.Output{output}

	return tx
}

func createTestMetaData() *meta.Data {
	return &meta.Data{
		Tx:           createTestTx(1),
		BlockHeights: []uint32{100},
		BlockIDs:     []uint32{1},
		Fee:          1000,
	}
}

func createTestSpend(nonce byte) *utxo.Spend {
	return &utxo.Spend{
		TxID: createTestHash(nonce),
		Vout: 0,
		SpendingData: &spend.SpendingData{
			TxID: createTestHash(nonce),
			Vin:  0,
		},
	}
}

func createTestSpendResponse() *utxo.SpendResponse {
	return &utxo.SpendResponse{
		SpendingData: &spend.SpendingData{
			TxID: createTestHash(1),
			Vin:  0,
		},
	}
}

func TestNew(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}

	store := New(ctx, logger, mockStore)

	require.NotNil(t, store)
	assert.IsType(t, &Store{}, store)

	// Verify the returned store implements utxo.Store interface
	var _ utxo.Store = store
}

func TestCaller(t *testing.T) {
	// Test the caller function by calling it directly
	result := caller()

	// Should return a non-empty string with caller information
	assert.NotEmpty(t, result)
	assert.Contains(t, result, "called from")

	// Should contain multiple callers due to depth = 5
	assert.Contains(t, result, ",")

	// Should contain testing framework functions in the call stack
	assert.Contains(t, result, "testing.tRunner")
}

func TestSetBlockHeight(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	blockHeight := uint32(12345)
	expectedErr := errors.NewError("test error")

	mockStore.On("SetBlockHeight", blockHeight).Return(expectedErr)

	err := store.SetBlockHeight(blockHeight)

	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestGetBlockHeight(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	expectedHeight := uint32(54321)

	mockStore.On("GetBlockHeight").Return(expectedHeight)

	height := store.GetBlockHeight()

	assert.Equal(t, expectedHeight, height)
	mockStore.AssertExpectations(t)
}

func TestSetMedianBlockTime(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	medianTime := uint32(1609459200) // 2021-01-01 00:00:00 UTC
	expectedErr := errors.NewError("median time error")

	mockStore.On("SetMedianBlockTime", medianTime).Return(expectedErr)

	err := store.SetMedianBlockTime(medianTime)

	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestGetMedianBlockTime(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	expectedTime := uint32(1609459200)

	mockStore.On("GetMedianBlockTime").Return(expectedTime)

	result := store.GetMedianBlockTime()

	assert.Equal(t, expectedTime, result)
	mockStore.AssertExpectations(t)
}

func TestHealth(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	checkLiveness := true
	expectedStatus := 200
	expectedMessage := "healthy"
	expectedErr := errors.NewError("health check error")

	mockStore.On("Health", ctx, checkLiveness).Return(expectedStatus, expectedMessage, expectedErr)

	status, message, err := store.Health(ctx, checkLiveness)

	assert.Equal(t, expectedStatus, status)
	assert.Equal(t, expectedMessage, message)
	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestSpendAndCreate(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	tx := createTestTx(1)
	blockHeight := uint32(100)
	expectedData := createTestMetaData()
	expectedSpends := []*utxo.Spend{createTestSpend(1), createTestSpend(2)}
	expectedErr := errors.NewError("spend and create error")

	mockStore.On("SpendAndCreate", ctx, tx, blockHeight, mock.Anything).Return(expectedData, expectedSpends, expectedErr)

	data, spends, err := store.SpendAndCreate(ctx, tx, blockHeight)

	assert.Equal(t, expectedData, data)
	assert.Equal(t, expectedSpends, spends)
	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestBeginCreateFirstRollback_Delegates(t *testing.T) {
	mockStore := &MockStore{}
	store := New(context.Background(), ulogger.TestLogger{}, mockStore).(*Store)

	ctx := context.Background()
	hash := createTestTx(1).TxIDChainHash()
	expectedErr := errors.NewError("begin error")

	mockStore.On("BeginCreateFirstRollback", ctx, hash, []byte{1}).Return(true, expectedErr)

	began, err := store.BeginCreateFirstRollback(ctx, hash, []byte{1})

	require.True(t, began)
	require.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestGetMeta(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	hash := createTestHash(1)
	expectedData := createTestMetaData()
	expectedErr := errors.NewError("get meta error")

	mockStore.On("GetMeta", ctx, hash, mock.Anything).Return(expectedData, expectedErr)

	data := &meta.Data{}
	err := store.GetMeta(ctx, hash, data)

	assert.Equal(t, expectedData, data)
	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestGet(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	hash := createTestHash(1)
	fieldsToGet := []fields.FieldName{fields.Tx, fields.BlockHeights}
	expectedData := createTestMetaData()
	expectedErr := errors.NewError("get error")

	mockStore.On("Get", ctx, hash, fieldsToGet).Return(expectedData, expectedErr)

	data, err := store.Get(ctx, hash, fieldsToGet...)

	assert.Equal(t, expectedData, data)
	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

// TestUnspend proves the decorator forwards flagAsLocked unchanged (#1154).
// Dropping it and hardcoding false defeats the SQL fix on the ?logging=true path
// (a no-flag rollback would still write locked=false) and inverts
// ProcessConflicting's Unspend(..., true) lock-set into a lock-clear.
func TestUnspend(t *testing.T) {
	ctx := context.Background()
	spends := []*utxo.Spend{createTestSpend(1), createTestSpend(2)}
	expectedErr := errors.NewError("unspend error")

	t.Run("no flag is forwarded as no flag", func(t *testing.T) {
		mockStore := &MockStore{}
		store := New(ctx, ulogger.TestLogger{}, mockStore).(*Store)

		mockStore.On("Unspend", ctx, spends, []bool(nil)).Return(expectedErr)

		err := store.Unspend(ctx, spends)

		assert.Equal(t, expectedErr, err)
		mockStore.AssertExpectations(t)
	})

	t.Run("explicit true is forwarded unchanged", func(t *testing.T) {
		mockStore := &MockStore{}
		store := New(ctx, ulogger.TestLogger{}, mockStore).(*Store)

		mockStore.On("Unspend", ctx, spends, []bool{true}).Return(expectedErr)

		err := store.Unspend(ctx, spends, true)

		assert.Equal(t, expectedErr, err)
		mockStore.AssertExpectations(t)
	})

	t.Run("explicit false is forwarded unchanged", func(t *testing.T) {
		mockStore := &MockStore{}
		store := New(ctx, ulogger.TestLogger{}, mockStore).(*Store)

		mockStore.On("Unspend", ctx, spends, []bool{false}).Return(expectedErr)

		err := store.Unspend(ctx, spends, false)

		assert.Equal(t, expectedErr, err)
		mockStore.AssertExpectations(t)
	})
}

func TestDelete(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	hash := createTestHash(1)
	expectedErr := errors.NewError("delete error")

	mockStore.On("Delete", ctx, hash).Return(expectedErr)

	err := store.Delete(ctx, hash)

	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestSetMinedMulti(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	hashes := []*chainhash.Hash{createTestHash(1), createTestHash(2)}
	minedBlockInfo := utxo.MinedBlockInfo{BlockID: 123, BlockHeight: 100}
	expectedMap := map[chainhash.Hash][]uint32{
		*createTestHash(1): {0, 1},
		*createTestHash(2): {2},
	}
	expectedErr := errors.NewError("set mined multi error")

	mockStore.On("SetMinedMulti", ctx, hashes, minedBlockInfo).Return(expectedMap, expectedErr)

	resultMap, err := store.SetMinedMulti(ctx, hashes, minedBlockInfo)

	assert.Equal(t, expectedMap, resultMap)
	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestGetUnminedTxIterator(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	mockIterator := &utxo.MockUnminedTxIterator{}
	expectedErr := errors.NewError("iterator error")

	mockStore.On("GetUnminedTxIterator").Return(mockIterator, expectedErr)

	iterator, err := store.GetUnminedTxIterator()

	assert.Equal(t, mockIterator, iterator)
	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestGetSpend(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	spendArg := createTestSpend(1)
	expectedResponse := createTestSpendResponse()
	expectedErr := errors.NewError("get spend error")

	mockStore.On("GetSpend", ctx, spendArg).Return(expectedResponse, expectedErr)

	response, err := store.GetSpend(ctx, spendArg)

	assert.Equal(t, expectedResponse, response)
	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestBatchDecorate(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	unresolvedData := []*utxo.UnresolvedMetaData{{Hash: *createTestHash(1), Idx: 0}}
	fieldsToDecorate := []fields.FieldName{fields.Tx}
	expectedErr := errors.NewError("batch decorate error")

	mockStore.On("BatchDecorate", ctx, unresolvedData, fieldsToDecorate).Return(expectedErr)

	err := store.BatchDecorate(ctx, unresolvedData, fieldsToDecorate...)

	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestPreviousOutputsDecorate(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	tx := createTestTx(1)
	expectedErr := errors.NewError("previous outputs decorate error")

	mockStore.On("PreviousOutputsDecorate", ctx, tx).Return(expectedErr)

	err := store.PreviousOutputsDecorate(ctx, tx)

	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestFreezeUTXOs(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	spends := []*utxo.Spend{createTestSpend(1)}
	tSettings := &settings.Settings{}
	expectedErr := errors.NewError("freeze utxos error")

	mockStore.On("FreezeUTXOs", ctx, spends, tSettings).Return(expectedErr)

	err := store.FreezeUTXOs(ctx, spends, tSettings)

	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestUnFreezeUTXOs(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	spends := []*utxo.Spend{createTestSpend(1)}
	tSettings := &settings.Settings{}
	expectedErr := errors.NewError("unfreeze utxos error")

	mockStore.On("UnFreezeUTXOs", ctx, spends, tSettings).Return(expectedErr)

	err := store.UnFreezeUTXOs(ctx, spends, tSettings)

	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestReAssignUTXO(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	oldUtxo := createTestSpend(1)
	newUtxo := createTestSpend(2)
	tSettings := &settings.Settings{}
	expectedErr := errors.NewError("reassign utxo error")

	mockStore.On("ReAssignUTXO", ctx, oldUtxo, newUtxo, tSettings).Return(expectedErr)

	err := store.ReAssignUTXO(ctx, oldUtxo, newUtxo, tSettings)

	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestGetCounterConflicting(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	txHash := *createTestHash(1)
	expectedHashes := []chainhash.Hash{*createTestHash(2), *createTestHash(3)}
	expectedErr := errors.NewError("get counter conflicting error")

	mockStore.On("GetCounterConflicting", ctx, txHash).Return(expectedHashes, expectedErr)

	hashes, err := store.GetCounterConflicting(ctx, txHash)

	assert.Equal(t, expectedHashes, hashes)
	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestGetConflictingChildren(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	txHash := *createTestHash(1)
	expectedHashes := []chainhash.Hash{*createTestHash(2), *createTestHash(3)}
	expectedErr := errors.NewError("get conflicting children error")

	mockStore.On("GetConflictingChildren", ctx, txHash).Return(expectedHashes, expectedErr)

	hashes, err := store.GetConflictingChildren(ctx, txHash)

	assert.Equal(t, expectedHashes, hashes)
	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestSetConflicting(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	txHashes := []chainhash.Hash{*createTestHash(1), *createTestHash(2)}
	setValue := true
	expectedSpends := []*utxo.Spend{createTestSpend(1)}
	expectedHashes := []chainhash.Hash{*createTestHash(3)}
	expectedErr := errors.NewError("set conflicting error")

	mockStore.On("SetConflicting", ctx, txHashes, setValue).Return(expectedSpends, expectedHashes, expectedErr)

	spends, hashes, err := store.SetConflicting(ctx, txHashes, setValue)

	assert.Equal(t, expectedSpends, spends)
	assert.Equal(t, expectedHashes, hashes)
	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestSetLocked(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	txHashes := []chainhash.Hash{*createTestHash(1), *createTestHash(2)}
	setValue := false
	expectedErr := errors.NewError("set locked error")

	mockStore.On("SetLocked", ctx, txHashes, setValue).Return(expectedErr)
	mockStore.On("LockUnmined", ctx, txHashes).Return(txHashes[:1], txHashes[1:], expectedErr)

	err := store.SetLocked(ctx, txHashes, setValue)

	assert.Equal(t, expectedErr, err)

	locked, forkMined, err := store.LockUnmined(ctx, txHashes)

	assert.Equal(t, txHashes[:1], locked)
	assert.Equal(t, txHashes[1:], forkMined)
	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestQueryOldUnminedTransactions(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	cutoffBlockHeight := uint32(50)
	expectedHashes := []chainhash.Hash{*createTestHash(1), *createTestHash(2)}
	expectedErr := errors.NewError("query old unmined error")

	mockStore.On("QueryOldUnminedTransactions", ctx, cutoffBlockHeight).Return(expectedHashes, expectedErr)

	hashes, err := store.QueryOldUnminedTransactions(ctx, cutoffBlockHeight)

	assert.Equal(t, expectedHashes, hashes)
	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestPreserveTransactions(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	txIDs := []chainhash.Hash{*createTestHash(1), *createTestHash(2)}
	preserveUntilHeight := uint32(200)
	expectedErr := errors.NewError("preserve transactions error")

	mockStore.On("PreserveTransactions", ctx, txIDs, preserveUntilHeight).Return(expectedErr)

	err := store.PreserveTransactions(ctx, txIDs, preserveUntilHeight)

	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestProcessExpiredPreservations(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	currentHeight := uint32(150)
	expectedErr := errors.NewError("process expired preservations error")

	mockStore.On("ProcessExpiredPreservations", ctx, currentHeight).Return(expectedErr)

	err := store.ProcessExpiredPreservations(ctx, currentHeight)

	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

// Integration tests
func TestLoggerIntegration(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()

	// Test a sequence of operations that would commonly occur together
	blockHeight := uint32(100)
	hash := createTestHash(1)
	tx := createTestTx(1)
	metaData := createTestMetaData()

	// Setup expectations
	mockStore.On("SetBlockHeight", blockHeight).Return(nil)
	mockStore.On("GetBlockHeight").Return(blockHeight)
	mockStore.On("SpendAndCreate", ctx, tx, blockHeight, mock.Anything).Return(metaData, nil, nil)
	mockStore.On("GetMeta", ctx, hash, mock.Anything).Return(metaData, nil)

	// Execute operations
	err := store.SetBlockHeight(blockHeight)
	require.NoError(t, err)

	retrievedHeight := store.GetBlockHeight()
	assert.Equal(t, blockHeight, retrievedHeight)

	createdData, _, err := store.SpendAndCreate(ctx, tx, blockHeight)
	require.NoError(t, err)
	assert.Equal(t, metaData, createdData)

	retrievedData := &meta.Data{}
	err = store.GetMeta(ctx, hash, retrievedData)
	require.NoError(t, err)
	assert.Equal(t, metaData, retrievedData)

	mockStore.AssertExpectations(t)
}

func TestLoggerErrorHandling(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	hash := createTestHash(1)
	expectedErr := errors.NewError("underlying store error")

	// Test that errors are properly propagated
	mockStore.On("Delete", ctx, hash).Return(expectedErr)

	err := store.Delete(ctx, hash)

	assert.Equal(t, expectedErr, err)
	mockStore.AssertExpectations(t)
}

func TestLoggerWithComplexData(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()

	// Create a transaction with multiple inputs and outputs
	tx := &bt.Tx{
		Version:  1,
		LockTime: 0,
	}

	// Add multiple inputs
	for i := 0; i < 3; i++ {
		hash := createTestHash(byte(i))
		input := &bt.Input{
			PreviousTxOutIndex: uint32(i),
			SequenceNumber:     0xffffffff,
		}
		_ = input.PreviousTxIDAdd(hash)
		tx.Inputs = append(tx.Inputs, input)
	}

	// Add multiple outputs
	for i := 0; i < 2; i++ {
		output := &bt.Output{
			Satoshis:      uint64(100000000 + i*50000000), // Different amounts
			LockingScript: &bscript.Script{},
		}
		tx.Outputs = append(tx.Outputs, output)
	}

	blockHeight := uint32(200)
	expectedData := createTestMetaData()

	mockStore.On("SpendAndCreate", ctx, tx, blockHeight, mock.Anything).Return(expectedData, nil, nil)

	data, _, err := store.SpendAndCreate(ctx, tx, blockHeight)

	require.NoError(t, err)
	assert.Equal(t, expectedData, data)
	mockStore.AssertExpectations(t)
}

func TestCallerFunctionEdgeCases(t *testing.T) {
	// Test caller function indirectly by calling a method that uses it
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	expectedHeight := uint32(999)
	mockStore.On("GetBlockHeight").Return(expectedHeight)

	// This should invoke caller() internally and log the stack trace
	height := store.GetBlockHeight()

	assert.Equal(t, expectedHeight, height)
	mockStore.AssertExpectations(t)
}

func TestStoreTypeAssertion(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}

	store := New(context.Background(), logger, mockStore)

	// Ensure the returned type can be cast back to *Store
	loggerStore, ok := store.(*Store)
	require.True(t, ok)
	require.NotNil(t, loggerStore)

	// Verify internal fields are set correctly
	assert.Equal(t, logger, loggerStore.logger)
	assert.Equal(t, mockStore, loggerStore.store)
}

func TestConcurrentAccess(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()
	hash := createTestHash(1)
	metaData := createTestMetaData()

	// Setup expectations for concurrent calls
	mockStore.On("GetMeta", ctx, hash, mock.Anything).Return(metaData, nil).Times(10)

	// Test concurrent access to ensure thread safety of logging
	done := make(chan bool, 10)
	for i := 0; i < 10; i++ {
		go func() {
			defer func() { done <- true }()

			data := &meta.Data{}
			err := store.GetMeta(ctx, hash, data)
			assert.NoError(t, err)
			assert.Equal(t, metaData, data)
		}()
	}

	// Wait for all goroutines to complete
	for i := 0; i < 10; i++ {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("Timeout waiting for concurrent operations to complete")
		}
	}

	mockStore.AssertExpectations(t)
}

// Test edge cases and error conditions
func TestCreateWithNilOutputs(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	ctx := context.Background()

	// Create a transaction with nil output to test skipLogging path
	tx := &bt.Tx{
		Version:  1,
		LockTime: 0,
		Inputs:   []*bt.Input{},
		Outputs:  []*bt.Output{nil}, // This will trigger skipLogging = true
	}

	blockHeight := uint32(100)
	expectedData := createTestMetaData()

	mockStore.On("SpendAndCreate", ctx, tx, blockHeight, mock.Anything).Return(expectedData, nil, nil)

	data, _, err := store.SpendAndCreate(ctx, tx, blockHeight)

	require.NoError(t, err)
	assert.Equal(t, expectedData, data)
	mockStore.AssertExpectations(t)
}

func TestMethodsWithNoLogging(t *testing.T) {
	// Test methods that don't add logging (just pass through)
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	blockHeight := uint32(123)
	mockStore.On("SetBlockHeight", blockHeight).Return(nil)

	err := store.SetBlockHeight(blockHeight)

	assert.NoError(t, err)
	mockStore.AssertExpectations(t)
}

func TestGetUnminedTxIteratorPassthrough(t *testing.T) {
	// Test that GetUnminedTxIterator properly passes through without logging
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore).(*Store)

	mockIterator := &utxo.MockUnminedTxIterator{}
	mockStore.On("GetUnminedTxIterator").Return(mockIterator, nil)

	iterator, err := store.GetUnminedTxIterator()

	assert.Equal(t, mockIterator, iterator)
	assert.NoError(t, err)
	mockStore.AssertExpectations(t)
}

// Test to ensure all interface methods are implemented
func TestInterfaceCompliance(t *testing.T) {
	logger := ulogger.TestLogger{}
	mockStore := &MockStore{}
	store := New(context.Background(), logger, mockStore)

	// This test will fail at compile time if Store doesn't implement utxo.Store
	var _ utxo.Store = store

	// Additionally verify the type assertion works
	loggerStore, ok := store.(*Store)
	require.True(t, ok)
	require.NotNil(t, loggerStore)
}

// SpendsMadeBy returns nothing: no test here drives the conflict-undo path.
func (m *MockStore) SpendsMadeBy(ctx context.Context, txHash chainhash.Hash) ([]*utxo.Spend, error) {
	return nil, nil
}

// newLoggedSQLiteStore wraps a sqlitememory UTXO store in the logger store.
func newLoggedSQLiteStore(t *testing.T) (utxo.Store, utxo.Store) {
	t.Helper()

	ctx := context.Background()
	tSettings := test.CreateBaseTestSettings(t)

	storeURL, err := url.Parse("sqlitememory:///" + t.Name())
	require.NoError(t, err)

	base, err := sql.New(ctx, ulogger.NewErrorTestLogger(t), tSettings, storeURL)
	require.NoError(t, err)

	return New(ctx, ulogger.TestLogger{}, base), base
}

// The logger store forwards Stamper to the inner store. A sql store has nothing to stamp, so
// what comes back is pruner.NoStamp, and the wrapper does not invent a stamp of its own.
func TestStamper_Forwards(t *testing.T) {
	s, base := newLoggedSQLiteStore(t)

	require.Equal(t, base.Stamper(), s.Stamper())
	require.Equal(t, pruner.NoStamp, s.Stamper())
}

// The logger store forwards a list to the inner store's SpendAndCreateMulti,
// which writes every record, and forwards parent reads, which return what the
// inner store holds.
func TestSpendAndCreateMulti_Forwards(t *testing.T) {
	ctx := context.Background()
	s, base := newLoggedSQLiteStore(t)

	w := tests.BuildMultiWorkload(t, 0x01, 2, 2)
	w.StoreRoots(t, base, 6)

	results, err := s.SpendAndCreateMulti(ctx, w.Txs, 7, utxo.WithIgnoreLocked(true))
	require.NoError(t, err)
	require.Len(t, results, len(w.Txs))

	for i, r := range results {
		require.Equal(t, utxo.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)

		_, err := base.Get(ctx, w.Txs[i].TxIDChainHash())
		require.NoError(t, err, "tx %d must be in the inner store", i)
	}
}

func TestParentOutputsForValidation_Forwards(t *testing.T) {
	ctx := context.Background()
	s, base := newLoggedSQLiteStore(t)

	w := tests.BuildMultiWorkload(t, 0x02, 0, 1)
	w.StoreRoots(t, base, 6)

	root := w.Roots[0]
	answers, err := s.ParentOutputsForValidation(ctx, []utxo.Outpoint{{TxID: *root.TxIDChainHash(), Vout: 1}, {TxID: chainhash.Hash{0x0e}, Vout: 0}})
	require.NoError(t, err)
	require.Len(t, answers, 2)
	require.Equal(t, utxo.ParentOutputNotMined, answers[0].Status)
	require.Equal(t, root.Outputs[1].Satoshis, answers[0].Satoshis)
	require.Equal(t, root.Outputs[1].LockingScript.Bytes(), answers[0].LockingScript.Bytes())
	require.Equal(t, utxo.ParentOutputTxNotFound, answers[1].Status)
}

// The pruner service finds a store's pruner with utxo.As, so a sql store
// wrapped in the logger must still hand back its own pruner service.
func TestAs_FindsPrunerBehindLogger(t *testing.T) {
	sql.ResetPrunerServiceForTests()
	t.Cleanup(sql.ResetPrunerServiceForTests)

	s, base := newLoggedSQLiteStore(t)

	_, plain := s.(pruner.PrunerServiceProvider)
	require.False(t, plain, "the logger does not implement the pruner provider itself")

	provider, ok := utxo.As[pruner.PrunerServiceProvider](s)
	require.True(t, ok)

	service, err := provider.GetPrunerService()
	require.NoError(t, err)
	require.NotNil(t, service)

	inner, err := base.(pruner.PrunerServiceProvider).GetPrunerService()
	require.NoError(t, err)
	require.Same(t, inner, service)
}

// A logged store whose wrapped store has no pruner reports no pruner provider.
func TestAs_NoPrunerBehindLogger(t *testing.T) {
	inner, err := nullstore.NewNullStore()
	require.NoError(t, err)

	s := New(context.Background(), ulogger.TestLogger{}, inner)

	_, ok := utxo.As[pruner.PrunerServiceProvider](s)
	require.False(t, ok)
}

// indexWaitingStore adds the optional WaitForIndexReady method to a real store,
// standing in for the aerospike store, which is the only store that has it.
type indexWaitingStore struct {
	utxo.Store
	waited []string
}

func (s *indexWaitingStore) WaitForIndexReady(_ context.Context, indexName string) error {
	s.waited = append(s.waited, indexName)
	return nil
}

type indexWaiter = interface {
	WaitForIndexReady(ctx context.Context, indexName string) error
}

// utxo.As looks through the logger, so a caller asking for the concrete store
// gets the wrapped one back.
func TestAs_FindsStoreBehindLogger(t *testing.T) {
	s, base := newLoggedSQLiteStore(t)

	_, isSQL := s.(*sql.Store)
	require.False(t, isSQL, "a plain type assertion cannot see through the logger")

	found, ok := utxo.As[*sql.Store](s)
	require.True(t, ok)
	require.Same(t, base, found)
}

// Block assembly waits for the unmined_since index when the store has
// WaitForIndexReady. With logging on, the wait must still reach the store.
func TestAs_FindsIndexWaiterBehindLogger(t *testing.T) {
	_, base := newLoggedSQLiteStore(t)

	inner := &indexWaitingStore{Store: base}
	s := New(context.Background(), ulogger.TestLogger{}, inner)

	waiter, ok := utxo.As[indexWaiter](s)
	require.True(t, ok)
	require.NoError(t, waiter.WaitForIndexReady(context.Background(), "unminedSinceIndex"))
	require.Equal(t, []string{"unminedSinceIndex"}, inner.waited)
}

// The logger does not add WaitForIndexReady itself, so a logged store without
// it still reports that it has none and block assembly records the wait as
// skipped rather than successful.
func TestAs_LoggedSQLStoreHasNoIndexWaiter(t *testing.T) {
	s, _ := newLoggedSQLiteStore(t)

	_, ok := utxo.As[indexWaiter](s)
	require.False(t, ok)
}

func TestAs_NilStore(t *testing.T) {
	_, ok := utxo.As[*sql.Store](nil)
	require.False(t, ok)
}

func (m *MockStore) SaveConflictRecovery(ctx context.Context, id chainhash.Hash, r *utxo.ConflictRecovery) error {
	return nil
}
func (m *MockStore) LoadConflictRecovery(ctx context.Context, id chainhash.Hash) (*utxo.ConflictRecovery, error) {
	return nil, nil
}
func (m *MockStore) RestoreConflictSpends(ctx context.Context, spends []*utxo.Spend, height uint32) error {
	return nil
}

func (m *MockStore) SetConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash, locked bool) error {
	return nil
}

func (m *MockStore) ReleaseConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash) error {
	return nil
}

// recoveryPassthrough records the conflict recovery calls that the logging store forwards.
type recoveryPassthrough struct {
	utxo.Store
	calls []string
}

func (s *recoveryPassthrough) SaveConflictRecovery(context.Context, chainhash.Hash, *utxo.ConflictRecovery) error {
	s.calls = append(s.calls, "save")
	return nil
}

func (s *recoveryPassthrough) LoadConflictRecovery(context.Context, chainhash.Hash) (*utxo.ConflictRecovery, error) {
	s.calls = append(s.calls, "load")
	return &utxo.ConflictRecovery{Version: 1, Phase: utxo.ConflictRecoveryFinished}, nil
}

func (s *recoveryPassthrough) RestoreConflictSpends(context.Context, []*utxo.Spend, uint32) error {
	s.calls = append(s.calls, "restore")
	return nil
}

func (s *recoveryPassthrough) SetConflictLocks(context.Context, chainhash.Hash, []chainhash.Hash, bool) error {
	s.calls = append(s.calls, "lock")
	return nil
}

func (s *recoveryPassthrough) ReleaseConflictLocks(context.Context, chainhash.Hash, []chainhash.Hash) error {
	s.calls = append(s.calls, "release")
	return nil
}

func TestLoggerStore_ForwardsConflictRecovery(t *testing.T) {
	inner := &recoveryPassthrough{}
	store := New(context.Background(), ulogger.TestLogger{}, inner)
	ctx := context.Background()
	id := chainhash.Hash{1}

	require.NoError(t, store.SaveConflictRecovery(ctx, id, nil))
	r, err := store.LoadConflictRecovery(ctx, id)
	require.NoError(t, err)
	require.Equal(t, utxo.ConflictRecoveryFinished, r.Phase)
	require.NoError(t, store.RestoreConflictSpends(ctx, nil, 1))
	require.NoError(t, store.SetConflictLocks(ctx, id, nil, true))
	require.NoError(t, store.ReleaseConflictLocks(ctx, id, nil))
	require.Equal(t, []string{"save", "load", "restore", "lock", "release"}, inner.calls)
}

func TestLoggerStore_CreateFirstDelegates(t *testing.T) {
	inner := &MockStore{}
	store := New(context.Background(), ulogger.TestLogger{}, inner).(*Store)
	ctx := context.Background()

	require.False(t, store.SupportsCreateFirst())
	require.NoError(t, store.FinalizeTransaction(ctx, &bt.Tx{}, nil, nil))

	hashes, err := store.QueryStaleCreatingTxs(ctx, 100, 0)
	require.NoError(t, err)
	require.Nil(t, hashes)

	publisher := &creatingConflictPublisherStore{MockStore: inner}
	wrapped := New(ctx, ulogger.TestLogger{}, publisher).(*Store)
	want := []chainhash.Hash{{1}, {2}}
	wrapped.CreatingConflictEvictor()(want)
	require.Equal(t, want, publisher.evicted)
}

func TestHoldMethods_Delegate(t *testing.T) {
	mockStore := &MockStore{}
	store := New(context.Background(), ulogger.TestLogger{}, mockStore).(*Store)

	ctx := context.Background()
	hash := createTestTx(1).TxIDChainHash()
	attempt := []byte{1, 2}
	expectedErr := errors.NewError("hold error")

	mockStore.On("EndCreateFirstRollback", ctx, hash, attempt).Return(expectedErr)
	mockStore.On("TakeRollbackHold", ctx, hash, attempt).Return(true, expectedErr)
	mockStore.On("ReleaseRollbackHold", ctx, hash, attempt).Return(expectedErr)
	mockStore.On("ClearCreateFirstHold", ctx, hash, true).Return(true, expectedErr)

	require.Equal(t, expectedErr, store.EndCreateFirstRollback(ctx, hash, attempt))

	took, err := store.TakeRollbackHold(ctx, hash, attempt)
	require.True(t, took)
	require.Equal(t, expectedErr, err)

	require.Equal(t, expectedErr, store.ReleaseRollbackHold(ctx, hash, attempt))

	cleared, err := store.ClearCreateFirstHold(ctx, hash, true)
	require.True(t, cleared)
	require.Equal(t, expectedErr, err)

	mockStore.AssertExpectations(t)
}

func TestSpendLeaseMethods_Delegate(t *testing.T) {
	mockStore := &MockStore{}
	store := New(context.Background(), ulogger.TestLogger{}, mockStore).(*Store)

	ctx := context.Background()
	hash := createTestTx(1).TxIDChainHash()
	attempt := []byte{1, 2}
	lease := []byte{3, 4}
	expectedErr := errors.NewError("lease error")

	mockStore.On("TakeSpendLease", ctx, hash, attempt).Return(lease, true, expectedErr)
	mockStore.On("ReleaseSpendLease", ctx, hash, attempt, lease).Return(expectedErr)
	mockStore.On("SpendLeasesLive", ctx, hash, attempt).Return(true, expectedErr)

	gotLease, took, err := store.TakeSpendLease(ctx, hash, attempt)
	require.Equal(t, lease, gotLease)
	require.True(t, took)
	require.Equal(t, expectedErr, err)

	require.Equal(t, expectedErr, store.ReleaseSpendLease(ctx, hash, attempt, lease))

	live, err := store.SpendLeasesLive(ctx, hash, attempt)
	require.True(t, live)
	require.Equal(t, expectedErr, err)

	mockStore.AssertExpectations(t)
}

// boundedMockStore is a wrapped store that names its own rollback bound.
type boundedMockStore struct {
	*MockStore

	bound time.Duration
}

func (b *boundedMockStore) SpendRollbackTimeout() time.Duration { return b.bound }

// TestSpendRollbackTimeout_ComesFromTheWrappedStore pins that the shared rollback and roll-forward
// see the bound of the store behind the wrapper, and zero, which selects the shared default, when
// that store names none.
func TestSpendRollbackTimeout_ComesFromTheWrappedStore(t *testing.T) {
	ctx := context.Background()

	bounded := New(ctx, ulogger.TestLogger{}, &boundedMockStore{MockStore: &MockStore{}, bound: 30 * time.Second}).(*Store)
	require.Equal(t, 30*time.Second, bounded.SpendRollbackTimeout())

	unbounded := New(ctx, ulogger.TestLogger{}, &MockStore{}).(*Store)
	require.Equal(t, time.Duration(0), unbounded.SpendRollbackTimeout())
}

// waitBoundedMockStore is a wrapped store that names its own spend wait.
type waitBoundedMockStore struct {
	*MockStore

	wait time.Duration
}

func (b *waitBoundedMockStore) SpendWaitTimeout() time.Duration { return b.wait }

// TestSpendWaitTimeout_ComesFromTheWrappedStore pins that a create-first rollback sees the spend
// wait of the store behind the wrapper, and zero, which selects the shared default, when that store
// names none.
func TestSpendWaitTimeout_ComesFromTheWrappedStore(t *testing.T) {
	ctx := context.Background()

	bounded := New(ctx, ulogger.TestLogger{}, &waitBoundedMockStore{MockStore: &MockStore{}, wait: 45 * time.Second}).(*Store)
	require.Equal(t, 45*time.Second, bounded.SpendWaitTimeout())

	unbounded := New(ctx, ulogger.TestLogger{}, &MockStore{}).(*Store)
	require.Equal(t, time.Duration(0), unbounded.SpendWaitTimeout())
}

// guardRecorder is a store whose Unspend records the reversal guard of its context.
type guardRecorder struct {
	*nullstore.NullStore

	guard utxo.ReversalGuard
	calls int
}

func (g *guardRecorder) Unspend(ctx context.Context, _ []*utxo.Spend, _ ...bool) error {
	g.guard, _ = utxo.ReversalGuardFrom(ctx)
	g.calls++

	return nil
}

// The logging store hands the context of Unspend on unchanged, so a create-first reversal still
// reaches the store that reverses the spends with the record it undoes and the call height.
func TestUnspendKeepsTheReversalGuard(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	inner := &guardRecorder{NullStore: ns}
	hash := chainhash.Hash{7}
	ctx := utxo.WithReversalCallHeight(utxo.WithReversedRecord(context.Background(), &hash), 321)

	require.NoError(t, New(ctx, ulogger.TestLogger{}, inner).Unspend(ctx, nil))
	require.Equal(t, 1, inner.calls)
	require.NotNil(t, inner.guard.Record)
	require.Equal(t, hash, *inner.guard.Record)
	require.Equal(t, uint32(321), inner.guard.CallHeight)
}
