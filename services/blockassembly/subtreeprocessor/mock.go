// Package subtreeprocessor provides functionality for processing transaction subtrees in Teranode.
//
// This file contains mock implementations of the subtree processor interfaces for testing purposes.
// The mock implementations use the testify/mock framework to provide controllable behavior
// during unit tests, allowing developers to simulate various scenarios and verify
// interactions with the subtree processor without requiring actual processing dependencies.
package subtreeprocessor

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/model"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/mock"
)

// check that MockSubtreeProcessor implements Interface
var _ Interface = (*MockSubtreeProcessor)(nil)

// MockSubtreeProcessor implements a mock version of the Interface for testing.
// This mock provides controllable implementations of all Interface methods,
// allowing tests to define expected behavior, verify method calls, and
// simulate various success and failure scenarios. It uses the testify/mock
// framework to track method calls and return predefined values.
//
// The mock is particularly useful for:
//   - Unit testing components that depend on subtree processor functionality
//   - Integration testing without requiring a full subtree processor
//   - Simulating error conditions and edge cases
//   - Verifying correct interaction patterns with the subtree processor API
//   - Testing blockchain reorganization scenarios
//   - Validating transaction processing workflows
type MockSubtreeProcessor struct {
	mock.Mock

	// ResetRequested backs TakeResetRequested without testify expectations:
	// the BlockAssembler main loop polls TakeResetRequested every heartbeat,
	// so tests set it directly. TakeResetRequested reads and clears, like the
	// real code.
	ResetRequested atomic.Bool

	// DrainResetRequested backs TakeDrainResetRequested the same way.
	DrainResetRequested atomic.Bool

	// TxEraRecheckRequested backs TakeTxEraRecheckRequested the same way.
	TxEraRecheckRequested atomic.Bool

	// Verdicts backs TxEraVerdicts.
	Verdicts TxEraVerdicts

	// Era is what TxEra returns, lowest and highest height; nil means no era. SetTxEra leaves it.
	Era atomic.Pointer[[2]uint32]

	// reorgTipSeenAt is the WithTipSeenAt time the last Reorg call carried, nil before any call.
	reorgTipSeenAt atomic.Pointer[time.Time]
}

// ReorgTipSeenAt returns the WithTipSeenAt time the last Reorg call carried: ok is false before any
// Reorg call, and the time is zero when the call carried none.
func (m *MockSubtreeProcessor) ReorgTipSeenAt() (t time.Time, ok bool) {
	p := m.reorgTipSeenAt.Load()
	if p == nil {
		return time.Time{}, false
	}

	return *p, true
}

func (m *MockSubtreeProcessor) GetCurrentTxMap() TxInpointsMap {
	args := m.Called()
	return args.Get(0).(TxInpointsMap)
}

func (m *MockSubtreeProcessor) GetRemoveMap() txmap.TxMap {
	args := m.Called()
	return args.Get(0).(txmap.TxMap)
}

func (m *MockSubtreeProcessor) GetRemoveMapLength() int {
	args := m.Called()
	return args.Int(0)
}

func (m *MockSubtreeProcessor) GetCurrentRunningState() State {
	args := m.Called()
	return args.Get(0).(State)
}

func (m *MockSubtreeProcessor) GetCurrentLength() int {
	args := m.Called()
	return args.Int(0)
}

func (m *MockSubtreeProcessor) Start(ctx context.Context) {
	m.Called(ctx)
}

func (m *MockSubtreeProcessor) Reset(blockHeader *model.BlockHeader, moveBackBlocks []*model.Block, moveForwardBlocks []*model.Block, useFastForwardReset bool, postProcess func() error) ResetResponse {
	args := m.Called(blockHeader, moveBackBlocks, moveForwardBlocks, useFastForwardReset, postProcess)

	// A func return value computes each call's response.
	if fn, ok := args.Get(0).(func() ResetResponse); ok {
		return fn()
	}

	return args.Get(0).(ResetResponse)
}

// TakeResetRequested implements Interface.TakeResetRequested: read and clear
// ResetRequested.
func (m *MockSubtreeProcessor) TakeResetRequested() bool {
	return m.ResetRequested.Swap(false)
}

// TakeDrainResetRequested implements Interface.TakeDrainResetRequested.
func (m *MockSubtreeProcessor) TakeDrainResetRequested() bool {
	return m.DrainResetRequested.Swap(false)
}

// TxEraVerdicts implements Interface.TxEraVerdicts.
func (m *MockSubtreeProcessor) TxEraVerdicts() *TxEraVerdicts {
	return &m.Verdicts
}

// TakeTxEraRecheckRequested implements Interface.TakeTxEraRecheckRequested.
func (m *MockSubtreeProcessor) TakeTxEraRecheckRequested() bool {
	return m.TxEraRecheckRequested.Swap(false)
}

func (m *MockSubtreeProcessor) GetCurrentBlockHeader() *model.BlockHeader {
	args := m.Called()
	return args.Get(0).(*model.BlockHeader)
}

func (m *MockSubtreeProcessor) SetCurrentBlockHeader(blockHeader *model.BlockHeader) {
	m.Called(blockHeader)
}

func (m *MockSubtreeProcessor) GetCurrentSubtree() *subtree.Subtree {
	args := m.Called()
	if args.Get(0) == nil {
		return nil
	}
	return args.Get(0).(*subtree.Subtree)
}

func (m *MockSubtreeProcessor) GetCurrentSubtreeSize() int {
	args := m.Called()
	return args.Get(0).(int)
}

func (m *MockSubtreeProcessor) GetChainedSubtrees() []*subtree.Subtree {
	args := m.Called()
	if args.Get(0) == nil {
		return nil
	}
	return args.Get(0).([]*subtree.Subtree)
}

func (m *MockSubtreeProcessor) GetSubtreeHashes(ctx context.Context) []chainhash.Hash {
	args := m.Called(ctx)
	if args.Get(0) == nil {
		return nil
	}
	return args.Get(0).([]chainhash.Hash)
}

func (m *MockSubtreeProcessor) GetTransactionHashes(ctx context.Context) []chainhash.Hash {
	args := m.Called(ctx)
	if args.Get(0) == nil {
		return nil
	}
	return args.Get(0).([]chainhash.Hash)
}

func (m *MockSubtreeProcessor) GetUtxoStore() utxostore.Store {
	args := m.Called()
	return args.Get(0).(utxostore.Store)
}

func (m *MockSubtreeProcessor) SetCurrentItemsPerFile(v int) {
	m.Called(v)
}

func (m *MockSubtreeProcessor) TxCount() uint64 {
	args := m.Called()
	return args.Get(0).(uint64)
}

func (m *MockSubtreeProcessor) QueueLength() int64 {
	args := m.Called()
	return args.Get(0).(int64)
}

func (m *MockSubtreeProcessor) LastDequeueTime() time.Time {
	args := m.Called()
	return args.Get(0).(time.Time)
}

func (m *MockSubtreeProcessor) ConsumerStarted() bool {
	args := m.Called()
	return args.Bool(0)
}

func (m *MockSubtreeProcessor) ConsumerExited() bool {
	args := m.Called()
	return args.Bool(0)
}

func (m *MockSubtreeProcessor) QueueMaxItems() int64 {
	args := m.Called()
	return args.Get(0).(int64)
}

// MaxTransactionsInMemory implements Interface.MaxTransactionsInMemory. It reports no
// limit without consulting the mock expectations, so tests that stub only the queue
// values keep working.
func (m *MockSubtreeProcessor) MaxTransactionsInMemory() int64 {
	return 0
}

// QueueHeadAge implements Interface.QueueHeadAge
func (m *MockSubtreeProcessor) QueueHeadAge() time.Duration {
	args := m.Called()
	return args.Get(0).(time.Duration)
}

func (m *MockSubtreeProcessor) SubtreeCount() int {
	args := m.Called()
	return args.Int(0)
}

func (m *MockSubtreeProcessor) GetChainedSubtreesTotalSize() uint64 {
	args := m.Called()
	return args.Get(0).(uint64)
}

// GetPrecomputedMiningData implements Interface.GetPrecomputedMiningData
func (m *MockSubtreeProcessor) GetPrecomputedMiningData() *PrecomputedMiningData {
	args := m.Called()
	if args.Get(0) == nil {
		return nil
	}
	return args.Get(0).(*PrecomputedMiningData)
}

// GetIncompleteSubtreeMiningData implements Interface.GetIncompleteSubtreeMiningData
func (m *MockSubtreeProcessor) GetIncompleteSubtreeMiningData(_ context.Context) *PrecomputedMiningData {
	args := m.Called()
	if args.Get(0) == nil {
		return nil
	}
	return args.Get(0).(*PrecomputedMiningData)
}

// DrainingAfterBlock implements Interface.DrainingAfterBlock. The mock never
// defers a drain, so it is never draining.
func (m *MockSubtreeProcessor) DrainingAfterBlock() bool {
	return false
}

// AddBatch implements Interface.AddBatch
func (m *MockSubtreeProcessor) AddBatch(nodes []subtree.Node, txInpoints []*subtree.TxInpoints) {
	m.Called(nodes, txInpoints)
}

// SetTxEra implements Interface.SetTxEra. A no-op, so tests need no expectation for it.
func (m *MockSubtreeProcessor) SetTxEra(uint32) {}

// TxEra implements Interface.TxEra: the range in Era, or no era while it is nil, so nothing is
// reset for one.
func (m *MockSubtreeProcessor) TxEra() (lo, hi uint32, ok bool) {
	era := m.Era.Load()
	if era == nil {
		return 0, 0, false
	}

	return era[0], era[1], true
}

// NothingToReload implements Interface.NothingToReload: never, so a rules change reloads.
func (m *MockSubtreeProcessor) NothingToReload() bool { return false }

// RestartDroppedTxs implements Interface.RestartDroppedTxs: it takes TxEraRecheckRequested, and
// puts it back when the reload fails.
func (m *MockSubtreeProcessor) RestartDroppedTxs() func(bool) {
	requested := m.TxEraRecheckRequested.Swap(false)

	return func(reloaded bool) {
		if !reloaded && requested {
			m.TxEraRecheckRequested.Store(true)
		}
	}
}

// RecordReloadCap implements Interface.RecordReloadCap. A no-op.
func (m *MockSubtreeProcessor) RecordReloadCap(uint32, *lane.Cap, map[chainhash.Hash]*utxostore.UnminedTransaction, ...chainhash.Hash) {
}

// HoldChildrenOfCappedParents implements Interface.HoldChildrenOfCappedParents: holds nothing.
func (m *MockSubtreeProcessor) HoldChildrenOfCappedParents(_ context.Context, _ time.Duration, _ []subtree.Node, _ []*subtree.TxInpoints, _ []uint64, _ [][]uint64,
	admit func([]bool) bool) (bool, error) {
	return admit(nil), nil
}

// FilterUnminedTxEra implements Interface.FilterUnminedTxEra: admits everything.
func (m *MockSubtreeProcessor) FilterUnminedTxEra(txs []*utxostore.UnminedTransaction, _ []uint32) []*utxostore.UnminedTransaction {
	return txs
}

// AddBatchBounded implements Interface.AddBatchBounded
func (m *MockSubtreeProcessor) AddBatchBounded(nodes []subtree.Node, txInpoints []*subtree.TxInpoints, inBlock bool, _ []uint32) Admission {
	args := m.Called(nodes, txInpoints, inBlock)
	return args.Get(0).(Admission)
}

// AddPositionedBatchBounded implements Interface.AddPositionedBatchBounded
func (m *MockSubtreeProcessor) AddPositionedBatchBounded(nodes []subtree.Node, txInpoints []*subtree.TxInpoints, inBlock bool, _ []uint32, positions []uint64) Admission {
	args := m.Called(nodes, txInpoints, positions, inBlock)
	return args.Get(0).(Admission)
}

// HeldCount implements Interface.HeldCount. It reports nothing held without consulting the
// mock expectations, like MaxTransactionsInMemory.
func (m *MockSubtreeProcessor) HeldCount() int64 {
	return 0
}

// SetUnminedLoading implements Interface.SetUnminedLoading. It records nothing, like HeldCount.
func (m *MockSubtreeProcessor) SetUnminedLoading(_ bool) {}

// UnminedLoading implements Interface.UnminedLoading. It reports no hold, like HeldCount.
func (m *MockSubtreeProcessor) UnminedLoading() bool { return false }

func (m *MockSubtreeProcessor) AddDirectly(node *subtree.Node, txInpoints *subtree.TxInpoints, skipNotification bool) error {
	args := m.Called(node, txInpoints, skipNotification)

	if args.Get(0) == nil {
		return nil
	}

	return args.Error(0)
}

// AddDirectlyAt implements Interface.AddDirectlyAt
func (m *MockSubtreeProcessor) AddDirectlyAt(node *subtree.Node, txInpoints *subtree.TxInpoints, position uint64, skipNotification, reportOnly bool) error {
	args := m.Called(node, txInpoints, position, skipNotification, reportOnly)

	if args.Get(0) == nil {
		return nil
	}

	return args.Error(0)
}

// AddDirectlyReportOnly implements Interface.AddDirectlyReportOnly
func (m *MockSubtreeProcessor) AddDirectlyReportOnly(node *subtree.Node, txInpoints *subtree.TxInpoints, skipNotification bool) error {
	args := m.Called(node, txInpoints, skipNotification)

	if args.Get(0) == nil {
		return nil
	}

	return args.Error(0)
}

// AddNodesDirectly implements Interface.AddNodesDirectly
func (m *MockSubtreeProcessor) AddNodesDirectly(txs []*utxostore.UnminedTransaction, skipNotification bool) error {
	args := m.Called(txs, skipNotification)

	if args.Get(0) == nil {
		return nil
	}

	return args.Error(0)
}

// AddNodesDirectlyReportOnly implements Interface.AddNodesDirectlyReportOnly
func (m *MockSubtreeProcessor) AddNodesDirectlyReportOnly(txs []*utxostore.UnminedTransaction, skipNotification bool) error {
	args := m.Called(txs, skipNotification)

	if args.Get(0) == nil {
		return nil
	}

	return args.Error(0)
}

// FlushDiskTxMapForLoad implements Interface.FlushDiskTxMapForLoad
func (m *MockSubtreeProcessor) FlushDiskTxMapForLoad(where string, isReload bool) error {
	args := m.Called(where, isReload)

	if args.Get(0) == nil {
		return nil
	}

	return args.Error(0)
}

// CheckSubtreeProcessor implements Interface.CheckSubtreeProcessor
func (m *MockSubtreeProcessor) CheckSubtreeProcessor() error {
	args := m.Called()
	return args.Error(0)
}

// MoveForwardBlock implements Interface.MoveForwardBlock
func (m *MockSubtreeProcessor) MoveForwardBlock(block *model.Block) error {
	args := m.Called(block)
	return args.Error(0)
}

func (m *MockSubtreeProcessor) PrepareBlock(block *model.Block) {
	m.Called(block)
}

// DrainPendingInvalidations and QueueInvalidation implement the invalidation
// side of Interface.
//
// Deliberately plain no-ops rather than testify calls. Both are driven by block
// movement on every announcement, so routing them through testify would make
// every existing test that never mentions them fail on an unexpected call. The
// obvious workaround — scanning m.ExpectedCalls to decide whether a test has
// stubbed them — reads testify's state without its mutex, which races against
// any test still registering expectations while the assembler runs.
//
// Nothing currently asserts on these through the mock; the behaviour is covered
// against the real SubtreeProcessor in conflicting_ancestry_guard_test.go. A
// test that needs to assert on them should route that method through testify
// then, and set the expectation before starting the component under test.
func (m *MockSubtreeProcessor) DrainPendingInvalidations() []chainhash.Hash {
	return nil
}

func (m *MockSubtreeProcessor) QueueInvalidation(_ chainhash.Hash) {}

// Reorg implements Interface.Reorg
func (m *MockSubtreeProcessor) Reorg(moveBackBlocks []*model.Block, modeUpBlocks []*model.Block, opts ...ReorgOption) error {
	var req reorgBlocksRequest
	for _, opt := range opts {
		opt(&req)
	}

	m.reorgTipSeenAt.Store(&req.tipSeenAt)

	args := m.Called(moveBackBlocks, modeUpBlocks)
	return args.Error(0)
}

// Remove implements Interface.Remove
func (m *MockSubtreeProcessor) Remove(ctx context.Context, hash chainhash.Hash) error {
	args := m.Called(ctx, hash)
	return args.Error(0)
}

// DrainQueue implements Interface.DrainQueue
func (m *MockSubtreeProcessor) DrainQueue(dropHashes map[chainhash.Hash]struct{}) {
	m.Called(dropHashes)
}

// GetCompletedSubtreesForMiningCandidate implements Interface.GetCompletedSubtreesForMiningCandidate
func (m *MockSubtreeProcessor) GetCompletedSubtreesForMiningCandidate() []*subtree.Subtree {
	args := m.Called()
	return args.Get(0).([]*subtree.Subtree)
}

// InitCurrentBlockHeader implements Interface.InitCurrentBlockHeader
func (m *MockSubtreeProcessor) InitCurrentBlockHeader(blockHeader *model.BlockHeader) {
	m.Called(blockHeader)
}

func (m *MockSubtreeProcessor) WaitForPendingBlocks(ctx context.Context) error {
	args := m.Called(ctx)
	return args.Error(0)
}

// RequestBlockMaxSizeCheck implements Interface.RequestBlockMaxSizeCheck
func (m *MockSubtreeProcessor) RequestBlockMaxSizeCheck() {
	m.Called()
}

// Stop implements Interface.Stop
func (m *MockSubtreeProcessor) Stop(ctx context.Context) {
	m.Called(ctx)
}

// ReconcileCoinbases implements Interface.ReconcileCoinbases
func (m *MockSubtreeProcessor) ReconcileCoinbases(ctx context.Context, gapBlocks []*model.Block) error {
	args := m.Called(ctx, gapBlocks)
	return args.Error(0)
}

func (m *MockSubtreeProcessor) MarkRecoveredConflicts(ctx context.Context, hashes []chainhash.Hash) error {
	return m.Called(ctx, hashes).Error(0)
}
