// Package utxo provides mock implementations for testing UTXO store functionality.
// This file contains mock objects that implement the Store interface using testify/mock,
// enabling comprehensive unit testing of components that depend on UTXO storage.
package utxo

import (
	"context"
	"sync"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/stretchr/testify/mock"
)

// MockUtxostore provides a mock implementation of the Store interface for testing purposes.
//
// This mock allows tests to verify interactions with UTXO storage operations without
// requiring an actual database backend. It uses testify/mock to record method calls
// and return predefined responses, enabling comprehensive testing of business logic
// that depends on UTXO operations.
//
// Usage:
//
//	mockStore := &MockUtxostore{}
//	mockStore.On("Get", mock.Anything, mock.Anything).Return(expectedData, nil)
//	// Use mockStore in place of real Store implementation
//	mockStore.AssertExpectations(t)
type MockUtxostore struct {
	mock.Mock

	// SupportsOutpointOnlySpendResult is what SupportsOutpointOnlySpend returns.
	// Defaults to false; set true in tests that exercise the below-checkpoint fast path.
	SupportsOutpointOnlySpendResult bool

	// SupportsCreateFirstResult is what SupportsCreateFirst returns.
	SupportsCreateFirstResult bool

	// wal keeps the conflict WAL in memory, so ProcessConflicting sees the checklist that
	// BeginConflictIntent records, as it does on a real store.
	walMu sync.Mutex
	wal   map[chainhash.Hash]*mockConflictIntent
}

type mockConflictIntent struct {
	intent   ConflictIntent
	recovery []byte
}

// Health mocks the health check functionality of the UTXO store.
// Returns the configured mock response for health status checks.
func (m *MockUtxostore) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	args := m.Called(ctx, checkLiveness)
	return args.Int(0), args.String(1), args.Error(2)
}

// Close mocks store shutdown. Returns the configured mock error or nil.
func (m *MockUtxostore) Close(ctx context.Context) error {
	args := m.Called(ctx)
	return args.Error(0)
}

// SupportsOutpointOnlySpend returns the configurable SupportsOutpointOnlySpendResult
// (default false). Reading a field rather than m.Called() keeps the mock usable in
// tests that have not set an expectation for this capability query.
func (m *MockUtxostore) SupportsOutpointOnlySpend() bool { return m.SupportsOutpointOnlySpendResult }

// SupportsCreateFirst returns the configurable SupportsCreateFirstResult (default false).
func (m *MockUtxostore) SupportsCreateFirst() bool { return m.SupportsCreateFirstResult }

// FinalizeTransaction mocks clearing the tentative creating state.
func (m *MockUtxostore) FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error {
	return nil
}

// QueryStaleCreatingTxs mocks the stale-creating query.
func (m *MockUtxostore) QueryStaleCreatingTxs(ctx context.Context, unminedSinceBefore uint32, limit int) ([]chainhash.Hash, error) {
	return nil, nil
}

// QueryCreatingTxsInRange mocks the creating query over a height range.
func (m *MockUtxostore) QueryCreatingTxsInRange(ctx context.Context, from, before uint32) ([]CreatingTx, error) {
	return nil, nil
}

// Create mocks the creation of transaction metadata in the UTXO store.
// Returns the configured mock response for transaction creation operations.
func (m *MockUtxostore) Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, error) {
	args := m.Called(ctx, tx, blockHeight, opts)
	return args.Get(0).(*meta.Data), args.Error(1)
}

// Get mocks the retrieval of transaction metadata from the UTXO store.
// Returns the configured mock response for transaction lookup operations.
func (m *MockUtxostore) Get(ctx context.Context, hash *chainhash.Hash, fieldNames ...fields.FieldName) (*meta.Data, error) {
	args := m.Called(ctx, hash, fieldNames)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}

	data := args.Get(0).(*meta.Data)

	return withDerivedTxInpoints(data, fieldNames), args.Error(1)
}

// withDerivedTxInpoints makes the mock honour the part of the store contract that
// matters to callers asking for outpoints: every real store populates
// meta.Data.TxInpoints when fields.TxInpoints is requested. The SQL store builds
// it with subtree.NewTxInpointsFromInputs after reading the inputs table; the
// aerospike store builds it from the inputs bin, or streams it out of the
// external record without materialising scripts.
//
// Test fixtures overwhelmingly supply only Tx, because until recently every
// caller that wanted parent outpoints asked for fields.Tx and walked Tx.Inputs.
// Deriving here keeps those fixtures meaningful rather than forcing each one to
// restate what the store would have computed.
//
// The derivation is deliberately gated on the field actually being requested, so
// a caller that forgets to ask for fields.TxInpoints still sees an empty value
// and its test still fails. A fixture that sets TxInpoints explicitly wins.
//
// The derived value goes on a shallow copy, never on the fixture itself. Writing
// through the fixture pointer would make the gate hold only for the first call,
// and concurrent Gets on one hash would race on the shared struct. Only
// TxInpoints is protected by the copy: slice fields such as BlockIDs,
// SpendingDatas and ConflictingChildren still share their backing arrays with
// the fixture, so a caller must not write through them.
func withDerivedTxInpoints(data *meta.Data, fieldNames []fields.FieldName) *meta.Data {
	if data == nil || data.Tx == nil || len(data.Tx.Inputs) == 0 {
		return data
	}

	if len(data.TxInpoints.ParentTxHashes) > 0 {
		return data
	}

	requested := false

	for _, f := range fieldNames {
		if f == fields.TxInpoints {
			requested = true
			break
		}
	}

	if !requested {
		return data
	}

	txInpoints, err := subtree.NewTxInpointsFromInputs(data.Tx.Inputs)
	if err != nil {
		return data
	}

	derived := *data
	derived.TxInpoints = txInpoints

	return &derived
}

// Delete mocks the deletion of transaction metadata from the UTXO store.
// Returns the configured mock response for transaction deletion operations.
func (m *MockUtxostore) Delete(ctx context.Context, hash *chainhash.Hash) error {
	args := m.Called(ctx, hash)
	return args.Error(0)
}

// DeleteComplete mocks the complete deletion of a transaction (master record,
// pagination children and external blob(s)) from the UTXO store.
func (m *MockUtxostore) DeleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	args := m.Called(ctx, hash)
	return args.Error(0)
}

// DeleteCompleteAndUnspend mocks taking back one submission's record and spends.
func (m *MockUtxostore) DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*Spend, created bool) error {
	args := m.Called(ctx, hash, spends, created)
	return args.Error(0)
}

// EndCreateFirstRollback mocks ending the rollback of a record.
func (m *MockUtxostore) EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	args := m.Called(ctx, hash, attempt)
	return args.Error(0)
}

// TakeRollbackHold mocks taking the hold of a rolling back record.
func (m *MockUtxostore) TakeRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	args := m.Called(ctx, hash, attempt)
	return args.Bool(0), args.Error(1)
}

// ReleaseRollbackHold mocks releasing the hold of a rolling back record.
func (m *MockUtxostore) ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	args := m.Called(ctx, hash, attempt)
	return args.Error(0)
}

// ClearCreateFirstHold mocks clearing the hold of a rolled back record.
func (m *MockUtxostore) ClearCreateFirstHold(ctx context.Context, hash *chainhash.Hash, adopt bool) (bool, error) {
	args := m.Called(ctx, hash, adopt)
	return args.Bool(0), args.Error(1)
}

// MarkBlockSeen mocks marking the transactions a block relies on.
func (m *MockUtxostore) MarkBlockSeen(ctx context.Context, hashes []chainhash.Hash) ([]bool, error) {
	args := m.Called(ctx, hashes)
	missing, _ := args.Get(0).([]bool)

	return missing, args.Error(1)
}

// FinishShedRollback mocks continuing the rollback of a shed transaction.
func (m *MockUtxostore) FinishShedRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte, spends []*Spend) (ShedRollbackStep, error) {
	args := m.Called(ctx, hash, attempt, spends)
	step, _ := args.Get(0).(ShedRollbackStep)

	return step, args.Error(1)
}

// BeginCreateFirstRollback mocks marking a tentative record as rolling back.
func (m *MockUtxostore) BeginCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	args := m.Called(ctx, hash, attempt)
	return args.Bool(0), args.Error(1)
}

// GetSpend mocks the retrieval of spend information from the UTXO store.
// Returns the configured mock response for spend lookup operations.
func (m *MockUtxostore) GetSpend(ctx context.Context, spend *Spend) (*SpendResponse, error) {
	args := m.Called(ctx, spend)
	return args.Get(0).(*SpendResponse), args.Error(1)
}

// GetMeta mocks the retrieval of complete transaction metadata from the UTXO store.
// Returns the configured mock response for full metadata lookup operations.
//
// Accepts either Return(*meta.Data) for the success path (data populated, no error),
// Return(nil) for an empty metadata result, or Return(error) to surface a lookup failure.
func (m *MockUtxostore) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	args := m.Called(ctx, hash, data)
	if result := args.Get(0); result != nil {
		if md, ok := result.(*meta.Data); ok {
			*data = *md
			return nil
		}
	}
	return args.Error(0)
}

// Spend mocks the spending of transaction outputs in the UTXO store.
// Returns the configured mock response for transaction spending operations.
func (m *MockUtxostore) Spend(ctx context.Context, tx *bt.Tx, blockHeight uint32, ignoreFlags ...IgnoreFlags) ([]*Spend, error) {
	args := m.Called(ctx, tx, blockHeight, ignoreFlags)
	return args.Get(0).([]*Spend), args.Error(1)
}

// SpendAndCreate mocks the combined spend+create operation in the UTXO store.
// Returns the configured mock responses for metadata, spends and error.
func (m *MockUtxostore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, []*Spend, error) {
	args := m.Called(ctx, tx, blockHeight, opts)

	var md *meta.Data
	if args.Get(0) != nil {
		md = args.Get(0).(*meta.Data)
	}

	var spends []*Spend
	if args.Get(1) != nil {
		spends = args.Get(1).([]*Spend)
	}

	return md, spends, args.Error(2)
}

// Unspend mocks the reversal of transaction output spending in the UTXO store.
// Returns the configured mock response for transaction unspending operations.
func (m *MockUtxostore) Unspend(ctx context.Context, spends []*Spend, flagAsLocked ...bool) error {
	args := m.Called(ctx, spends, flagAsLocked)
	return args.Error(0)
}

// SetMinedMulti mocks the batch setting of mined status for multiple transactions.
// Accepts either a static map or a func that computes one from the call args (useful
// for tests that need a realistic blockIDsMap matching the submitted hashes).
func (m *MockUtxostore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	args := m.Called(ctx, hashes, minedBlockInfo)

	if fn, ok := args.Get(0).(func(context.Context, []*chainhash.Hash, MinedBlockInfo) map[chainhash.Hash][]uint32); ok {
		return fn(ctx, hashes, minedBlockInfo), args.Error(1)
	}
	return args.Get(0).(map[chainhash.Hash][]uint32), args.Error(1)
}

// GetUnminedTxIterator mocks the creation of an iterator for unmined transactions.
// Returns the configured mock response for unmined transaction iteration.
func (m *MockUtxostore) GetUnminedTxIterator() (UnminedTxIterator, error) {
	args := m.Called()
	return args.Get(0).(UnminedTxIterator), args.Error(1)
}

// ScanInconsistentUnminedTxs mocks the consistency scan iterator.
func (m *MockUtxostore) ScanInconsistentUnminedTxs() (ConsistencyScanIterator, error) {
	args := m.Called()
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(ConsistencyScanIterator), args.Error(1)
}

// GetPrunableUnminedTxIterator mocks the creation of a pruner-specific lightweight iterator.
func (m *MockUtxostore) GetPrunableUnminedTxIterator(cutoffBlockHeight uint32) (UnminedTxIterator, error) {
	args := m.Called(cutoffBlockHeight)
	return args.Get(0).(UnminedTxIterator), args.Error(1)
}

// GetConflictingTxIterator mocks the iterator over conflicting transactions.
func (m *MockUtxostore) GetConflictingTxIterator() (UnminedTxIterator, error) {
	args := m.Called()
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).(UnminedTxIterator), args.Error(1)
}

// ConflictingTxHashes mocks the index-backed lookup of conflicting transactions.
func (m *MockUtxostore) ConflictingTxHashes(ctx context.Context) ([]chainhash.Hash, bool, error) {
	args := m.Called(ctx)
	if args.Get(0) == nil {
		return nil, args.Bool(1), args.Error(2)
	}
	return args.Get(0).([]chainhash.Hash), args.Bool(1), args.Error(2)
}

// RemoveFromConflictingChildren mocks batched removal of conflicting-child entries.
func (m *MockUtxostore) RemoveFromConflictingChildren(ctx context.Context, removals []ConflictingChildRemoval) error {
	args := m.Called(ctx, removals)
	return args.Error(0)
}

// RemoveBlockIDs mocks batched trimming of block IDs across many transactions.
func (m *MockUtxostore) RemoveBlockIDs(ctx context.Context, removals []BlockIDsRemoval) error {
	args := m.Called(ctx, removals)
	return args.Error(0)
}

// BatchDecorate mocks the batch decoration of unresolved metadata with field data.
// Returns the configured mock response for batch metadata decoration operations.
func (m *MockUtxostore) BatchDecorate(ctx context.Context, unresolvedMetaDataSlice []*UnresolvedMetaData, fields ...fields.FieldName) error {
	args := m.Called(ctx, unresolvedMetaDataSlice, fields)
	return args.Error(0)
}

// PreviousOutputsDecorate mocks the decoration of transaction inputs with previous output data.
// Returns the configured mock response for previous output decoration operations.
func (m *MockUtxostore) PreviousOutputsDecorate(ctx context.Context, tx *bt.Tx) error {
	args := m.Called(ctx, tx)
	return args.Error(0)
}

// SpendAndCreateMulti mocks the list form of SpendAndCreate. A test that sets no expectation for
// it gets what the SQL and Aerospike stores do: the per-transaction default, one transaction at a
// time, through this mock's SpendAndCreate and whatever expectations the test set on that.
func (m *MockUtxostore) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...CreateOption) ([]SpendAndCreateMultiResult, error) {
	if !m.expects("SpendAndCreateMulti") {
		return DefaultSpendAndCreateMulti(ctx, m, UniformSpendAndCreateMultiWidths(1), txs, blockHeight, opts...)
	}

	args := m.Called(ctx, txs, blockHeight, opts)

	if args.Get(0) == nil {
		return nil, args.Error(1)
	}

	return args.Get(0).([]SpendAndCreateMultiResult), args.Error(1)
}

// ParentOutputsForValidation mocks the read of parent outputs for validation. The
// first return value may be a func([]Outpoint) []ParentOutput, which then answers
// each call from the outpoints it was given.
func (m *MockUtxostore) ParentOutputsForValidation(ctx context.Context, outpoints []Outpoint, opts ...ParentOutputOption) ([]ParentOutput, error) {
	args := m.Called(ctx, outpoints)

	if args.Get(0) == nil {
		return nil, args.Error(1)
	}

	if answer, ok := args.Get(0).(func([]Outpoint) []ParentOutput); ok {
		return answer(outpoints), args.Error(1)
	}

	return args.Get(0).([]ParentOutput), args.Error(1)
}

// BatchPreviousOutputsDecorate mocks batch decoration of transaction inputs with previous output data.
func (m *MockUtxostore) BatchPreviousOutputsDecorate(ctx context.Context, txs []*bt.Tx) error {
	args := m.Called(ctx, txs)
	return args.Error(0)
}

// FreezeUTXOs mocks the freezing of UTXOs to prevent their spending.
// Returns the configured mock response for UTXO freezing operations.
func (m *MockUtxostore) FreezeUTXOs(ctx context.Context, spends []*Spend, tSettings *settings.Settings) error {
	args := m.Called(ctx, spends, tSettings)
	return args.Error(0)
}

// UnFreezeUTXOs mocks the unfreezing of previously frozen UTXOs.
// Returns the configured mock response for UTXO unfreezing operations.
func (m *MockUtxostore) UnFreezeUTXOs(ctx context.Context, spends []*Spend, tSettings *settings.Settings) error {
	args := m.Called(ctx, spends, tSettings)
	return args.Error(0)
}

// ReAssignUTXO mocks the reassignment of a UTXO to a new transaction output.
// Returns the configured mock response for UTXO reassignment operations.
func (m *MockUtxostore) ReAssignUTXO(ctx context.Context, utxo *Spend, newUtxo *Spend, tSettings *settings.Settings) error {
	args := m.Called(ctx, utxo, newUtxo, tSettings)
	return args.Error(0)
}

// GetCounterConflicting mocks the retrieval of transactions that conflict with the given transaction.
// Returns the configured mock response for transaction conflict detection operations.
func (m *MockUtxostore) GetCounterConflicting(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	args := m.Called(ctx, txHash)
	return args.Get(0).([]chainhash.Hash), args.Error(1)
}

// GetConflictingChildren mocks the retrieval of child transactions that conflict with the given transaction.
// Returns the configured mock response for conflicting child transaction detection operations.
func (m *MockUtxostore) GetConflictingChildren(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	args := m.Called(ctx, txHash)
	return args.Get(0).([]chainhash.Hash), args.Error(1)
}

// SetConflicting mocks the setting of conflicting status for multiple transactions.
// Returns the configured mock response for transaction conflict status operations.
func (m *MockUtxostore) SetConflicting(ctx context.Context, txHashes []chainhash.Hash, value bool) ([]*Spend, []chainhash.Hash, error) {
	args := m.Called(ctx, txHashes, value)
	return args.Get(0).([]*Spend), args.Get(1).([]chainhash.Hash), args.Error(2)
}

// SetLocked mocks the setting of locked status for multiple transactions.
// Returns the configured mock response for transaction locking operations.
func (m *MockUtxostore) SetLocked(ctx context.Context, txHashes []chainhash.Hash, value bool) error {
	args := m.Called(ctx, txHashes, value)
	return args.Error(0)
}

// LockUnmined mocks locking the transactions not mined on the longest chain.
func (m *MockUtxostore) LockUnmined(ctx context.Context, txHashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	args := m.Called(ctx, txHashes)

	locked, _ := args.Get(0).([]chainhash.Hash)
	forkMined, _ := args.Get(1).([]chainhash.Hash)

	return locked, forkMined, args.Error(2)
}

// BeginConflictIntent records the intent in memory: the conflict-resolution WAL is
// exercised against a real store in dedicated tests, so the many mock-based
// ProcessConflicting/ReverseProcessConflicting tests need not set expectations
// for it. Like a real store it keeps an existing record as it is. (Does not call
// m.Called, so unset expectations do not panic.)
func (m *MockUtxostore) BeginConflictIntent(ctx context.Context, intent ConflictIntent) error {
	var recovery []byte

	if intent.Recovery != nil {
		var err error
		if recovery, err = EncodeConflictRecovery(intent.Recovery); err != nil {
			return err
		}
	}

	m.walMu.Lock()
	defer m.walMu.Unlock()

	if m.wal == nil {
		m.wal = make(map[chainhash.Hash]*mockConflictIntent)
	}

	id := intent.IntentID()
	if _, ok := m.wal[id]; !ok {
		intent.Recovery = nil
		m.wal[id] = &mockConflictIntent{intent: intent, recovery: recovery}
	}

	return nil
}

// CompleteConflictIntent removes the in-memory record (see BeginConflictIntent).
func (m *MockUtxostore) CompleteConflictIntent(ctx context.Context, intentID chainhash.Hash) error {
	m.walMu.Lock()
	defer m.walMu.Unlock()

	delete(m.wal, intentID)

	return nil
}

// PendingConflictIntents lists the in-memory records (see BeginConflictIntent).
func (m *MockUtxostore) PendingConflictIntents(ctx context.Context) ([]ConflictIntent, error) {
	m.walMu.Lock()
	defer m.walMu.Unlock()

	intents := make([]ConflictIntent, 0, len(m.wal))
	for _, entry := range m.wal {
		intents = append(intents, entry.intent)
	}

	return intents, nil
}

// MarkTransactionsOnLongestChain mocks the marking of transactions as being on the longest chain.
// Returns the configured mock response for longest chain marking operations.
func (m *MockUtxostore) MarkTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) error {
	args := m.Called(ctx, txHashes, onLongestChain)
	return args.Error(0)
}

// SetBlockHeight mocks the setting of the current block height in the UTXO store.
// Returns the configured mock response for block height update operations.
func (m *MockUtxostore) SetBlockHeight(height uint32) error {
	args := m.Called(height)
	return args.Error(0)
}

// GetBlockHeight mocks the retrieval of the current block height from the UTXO store.
// Returns the configured mock response for block height queries.
func (m *MockUtxostore) GetBlockHeight() uint32 {
	args := m.Called()
	return args.Get(0).(uint32)
}

// SetMedianBlockTime mocks the setting of median block time for the given height.
// Returns the configured mock response for median block time update operations.
func (m *MockUtxostore) SetMedianBlockTime(height uint32) error {
	args := m.Called(height)
	return args.Error(0)
}

// GetMedianBlockTime mocks the retrieval of the median block time from the UTXO store.
// Returns the configured mock response for median block time queries.
func (m *MockUtxostore) GetMedianBlockTime() uint32 {
	args := m.Called()
	return args.Get(0).(uint32)
}

// SetBlockState mocks publishing block height and median block time as one snapshot.
// Returns the configured mock response for block state update operations.
func (m *MockUtxostore) SetBlockState(height, medianTime uint32) error {
	args := m.Called(height, medianTime)
	return args.Error(0)
}

// GetBlockState mocks the retrieval of an atomic snapshot of both block height and median block time.
// Returns the configured mock response for block state queries.
func (m *MockUtxostore) GetBlockState() BlockState {
	args := m.Called()
	return args.Get(0).(BlockState)
}

// Stamper returns pruner.NoStamp without consulting the mock's expectations: the mock stands in
// for a store with nothing to stamp, and every test that holds one would otherwise have to set up
// a call it never cares about.
func (m *MockUtxostore) Stamper() pruner.Stamper {
	return pruner.NoStamp
}

// QueryOldUnminedTransactions mocks the querying of old unmined transactions before a cutoff height.
// Returns the configured mock response for old unmined transaction queries.
func (m *MockUtxostore) QueryOldUnminedTransactions(ctx context.Context, cutoffBlockHeight uint32) ([]chainhash.Hash, error) {
	args := m.Called(ctx, cutoffBlockHeight)
	return args.Get(0).([]chainhash.Hash), args.Error(1)
}

// PreserveTransactions mocks the preservation of transactions until a specified block height.
// Returns the configured mock response for transaction preservation operations.
func (m *MockUtxostore) PreserveTransactions(ctx context.Context, txIDs []chainhash.Hash, preserveUntilHeight uint32) error {
	args := m.Called(ctx, txIDs, preserveUntilHeight)
	return args.Error(0)
}

// ProcessExpiredPreservations mocks the processing of expired transaction preservations.
// Returns the configured mock response for expired preservation cleanup operations.
func (m *MockUtxostore) ProcessExpiredPreservations(ctx context.Context, currentHeight uint32) error {
	args := m.Called(ctx, currentHeight)
	return args.Error(0)
}

// MockUnminedTxIterator is a simple mock implementation of utxo.UnminedTxIterator for testing
type MockUnminedTxIterator struct {
	mock.Mock
}

func (m *MockUnminedTxIterator) Next(ctx context.Context) ([]*UnminedTransaction, error) {
	args := m.Called(ctx)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*UnminedTransaction), args.Error(1)
}

func (m *MockUnminedTxIterator) Err() error {
	args := m.Called()
	return args.Error(0)
}

func (m *MockUnminedTxIterator) Close() error {
	args := m.Called()
	return args.Error(0)
}

// MockConsistencyScanIterator is a mock implementation of utxo.ConsistencyScanIterator for testing
type MockConsistencyScanIterator struct {
	mock.Mock
}

func (m *MockConsistencyScanIterator) Next(ctx context.Context) ([]*InconsistentTxRecord, error) {
	args := m.Called(ctx)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}
	return args.Get(0).([]*InconsistentTxRecord), args.Error(1)
}

func (m *MockConsistencyScanIterator) TotalScanned() int64 {
	args := m.Called()
	return args.Get(0).(int64)
}

func (m *MockConsistencyScanIterator) Err() error {
	args := m.Called()
	return args.Error(0)
}

func (m *MockConsistencyScanIterator) Close() error {
	args := m.Called()
	return args.Error(0)
}

// SpendsMadeBy mocks the lookup of the coins a transaction consumed.
func (m *MockUtxostore) SpendsMadeBy(ctx context.Context, txHash chainhash.Hash) ([]*Spend, error) {
	args := m.Called(ctx, txHash)
	if args.Get(0) == nil {
		return nil, args.Error(1)
	}

	return args.Get(0).([]*Spend), args.Error(1)
}

// expects reports whether the test set an expectation for method.
func (m *MockUtxostore) expects(method string) bool {
	for _, c := range m.ExpectedCalls {
		if c.Method == method {
			return true
		}
	}

	return false
}

// SaveConflictRecovery stores the checklist of a begun intent (see BeginConflictIntent).
func (m *MockUtxostore) SaveConflictRecovery(ctx context.Context, id chainhash.Hash, r *ConflictRecovery) error {
	data, err := EncodeConflictRecovery(r)
	if err != nil {
		return err
	}

	m.walMu.Lock()
	defer m.walMu.Unlock()

	if entry, ok := m.wal[id]; ok {
		entry.recovery = data
	}

	return nil
}

// LoadConflictRecovery returns a copy of the stored checklist (see BeginConflictIntent).
func (m *MockUtxostore) LoadConflictRecovery(ctx context.Context, id chainhash.Hash) (*ConflictRecovery, error) {
	m.walMu.Lock()
	entry, ok := m.wal[id]
	var data []byte
	if ok {
		data = entry.recovery
	}
	m.walMu.Unlock()

	return DecodeConflictRecovery(data)
}
func (m *MockUtxostore) RestoreConflictSpends(ctx context.Context, spends []*Spend, height uint32) error {
	return nil
}

func (m *MockUtxostore) SetConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash, locked bool) error {
	return nil
}

func (m *MockUtxostore) ReleaseConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash) error {
	return nil
}

// TakeSpendLease mocks taking a spend lease on a creating record.
func (m *MockUtxostore) TakeSpendLease(ctx context.Context, hash *chainhash.Hash, attempt []byte) ([]byte, bool, error) {
	args := m.Called(ctx, hash, attempt)

	lease, _ := args.Get(0).([]byte)

	return lease, args.Bool(1), args.Error(2)
}

// ReleaseSpendLease mocks releasing a spend lease.
func (m *MockUtxostore) ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error {
	args := m.Called(ctx, hash, attempt, lease)
	return args.Error(0)
}

// SpendLeasesLive mocks reading whether a spend lease is live.
func (m *MockUtxostore) SpendLeasesLive(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	args := m.Called(ctx, hash, attempt)
	return args.Bool(0), args.Error(1)
}
