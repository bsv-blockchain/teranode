// Package nullstore provides a null implementation of the UTXO store interface.
//
// The NullStore is a no-op implementation that discards all operations and returns
// empty results. It is primarily used for testing scenarios where UTXO storage
// functionality needs to be disabled or mocked out without affecting the rest
// of the system.
//
// All store operations succeed immediately without performing any actual storage,
// making it useful for performance testing or when UTXO tracking is not required.
package nullstore

import (
	"context"
	"net/http"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/util"
)

// NullStore implements the utxo.Store interface with no-op operations.
// All methods succeed immediately without performing any actual storage operations.
// This is useful for testing scenarios or when UTXO tracking needs to be disabled.
type NullStore struct {
	// utxo.BlockStateFields gives the null store the same block-state
	// behaviour as the real ones — including the rejection of height zero — so
	// it satisfies the interface contract rather than being a laxer special
	// case that the shared test suite would let through.
	utxo.BlockStateFields
}

// Stamper implements utxo.Store. The null store keeps nothing, so it has nothing to stamp.
func (m *NullStore) Stamper() pruner.Stamper {
	return pruner.NoStamp
}

// BatchDecorate implements utxo.Store.
func (m *NullStore) BatchDecorate(ctx context.Context, unresolvedMetaDataSlice []*utxo.UnresolvedMetaData, fields ...fields.FieldName) error {
	return nil
}

// NewNullStore creates a new NullStore instance.
// Returns a null UTXO store that implements all interface methods as no-ops.
func NewNullStore() (*NullStore, error) {
	return &NullStore{}, nil
}

// SupportsOutpointOnlySpend reports false: the null store performs no real UTXO work.
func (m *NullStore) SupportsOutpointOnlySpend() bool { return false }

// SupportsCreateFirst returns false: the null store has no tentative-create state.
func (m *NullStore) SupportsCreateFirst() bool { return false }

// FinalizeTransaction is a no-op: the null store has no tentative-create state.
func (m *NullStore) FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error {
	return nil
}

// QueryStaleCreatingTxs returns nothing: the null store has no tentative-create state.
func (m *NullStore) QueryStaleCreatingTxs(ctx context.Context, unminedSinceBefore uint32, limit int) ([]chainhash.Hash, error) {
	return nil, nil
}

// QueryCreatingTxsInRange returns nothing: the null store has no tentative-create state.
func (m *NullStore) QueryCreatingTxsInRange(ctx context.Context, from, before uint32) ([]utxo.CreatingTx, error) {
	return nil, nil
}

func (m *NullStore) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	return http.StatusOK, "NullStore Store available", nil
}

// Close is a no-op for the null store: it owns no batchers or connections.
func (m *NullStore) Close(_ context.Context) error {
	return nil
}

func (m *NullStore) Get(ctx context.Context, hash *chainhash.Hash, fields ...fields.FieldName) (*meta.Data, error) {
	// BlockHeights is non-empty so callers reading it (notably the validator's
	// parent-tx height lookup) treat the parent as confirmed at a real height
	// rather than triggering the unconfirmedParentHeight fallback. NullStore's
	// purpose is "everything succeeds with default data"; an empty BlockHeights
	// would force the consensus-mode rejection (bad-txns-unconfirmed-input-in-block)
	// on any test that uses NullStore as a parent-tx source.
	//
	// Tx carries outputs for the same reason: the validator re-extends every
	// transaction from the store instead of trusting the submitter's
	// previous-output fields (GHSA-v76m-6vc7-g7c7), so a parent with no outputs
	// now fails extension outright. The slice is built once and shared; nothing
	// on the extend path mutates it.
	return &meta.Data{BlockHeights: []uint32{1}, Tx: &bt.Tx{Outputs: nullStoreOutputs}}, nil
}

const (
	// nullStoreOutputCount sizes the default output vector. NullStore has no way
	// to know a caller's real output count, so it is large enough that fixtures
	// referencing a non-zero vout resolve.
	nullStoreOutputCount = 256

	// nullStoreOutputSatoshis is 1000 BSV per output — high enough that a
	// fixture's outputs never exceed its inputs and trip a value check. It
	// matches the value PreviousOutputsDecorate reports for the same reason.
	nullStoreOutputSatoshis = 100_000_000_000
)

// nullStoreOutputs is the default output vector every NullStore parent reports.
//
// Shared, not copied per call: NullStore's documented purpose includes
// performance testing, and Get is called once per parent, so allocating 256
// outputs per call would show up in exactly the measurements it exists to serve.
// The consumers are the extension paths, which copy the satoshi value and the
// script pointer onto transaction inputs and never mutate either. A future
// caller that mutates an output or a script in place would corrupt it for every
// other caller in the process; treat these as immutable.
var nullStoreOutputs = func() []*bt.Output {
	outputs := make([]*bt.Output, nullStoreOutputCount)
	for i := range outputs {
		outputs[i] = &bt.Output{
			Satoshis:      nullStoreOutputSatoshis,
			LockingScript: bscript.NewFromBytes([]byte{0x51}),
		}
	}

	return outputs
}()

func (m *NullStore) GetSpend(ctx context.Context, spend *utxo.Spend) (*utxo.SpendResponse, error) {
	return nil, nil
}

func (m *NullStore) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	result, err := m.Get(ctx, hash)
	if err != nil {
		return err
	}

	if result != nil {
		*data = *result
	}

	return nil
}

func (m *NullStore) MetaBatchDecorate(_ context.Context, _ []*utxo.UnresolvedMetaData, _ ...string) error {
	return nil
}

func (m *NullStore) PreviousOutputsDecorate(_ context.Context, tx *bt.Tx) error {
	for _, input := range tx.Inputs {
		if input == nil {
			continue
		}

		input.PreviousTxScript = bscript.NewFromBytes([]byte("test"))
		input.PreviousTxSatoshis = 100_000_000_000
	}

	return nil
}

// ParentOutputsForValidation answers every outpoint as mined at height 1 with
// the null store's default outputs, matching Get, so validation against the null
// store succeeds. An index past the default outputs is NoSuchIndex. A cancelled
// context fails the whole call, as it does on the other stores.
func (m *NullStore) ParentOutputsForValidation(ctx context.Context, outpoints []utxo.Outpoint, _ ...utxo.ParentOutputOption) ([]utxo.ParentOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	answers := make([]utxo.ParentOutput, len(outpoints))

	for i, op := range outpoints {
		if int(op.Vout) >= len(nullStoreOutputs) {
			answers[i] = utxo.ParentOutput{Status: utxo.ParentOutputNoSuchIndex}
			continue
		}

		out := nullStoreOutputs[op.Vout]
		answers[i] = utxo.ParentOutput{
			Status:        utxo.ParentOutputMined,
			Satoshis:      out.Satoshis,
			LockingScript: out.LockingScript,
			Height:        1,
		}
	}

	return answers, nil
}

// SpendAndCreateMulti writes the list through DefaultSpendAndCreateMulti.
func (m *NullStore) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	return utxo.DefaultSpendAndCreateMulti(ctx, m, utxo.UniformSpendAndCreateMultiWidths(1), txs, blockHeight, opts...)
}

func (m *NullStore) BatchPreviousOutputsDecorate(ctx context.Context, txs []*bt.Tx) error {
	for _, tx := range txs {
		if err := m.PreviousOutputsDecorate(ctx, tx); err != nil {
			return err
		}
	}
	return nil
}

func (m *NullStore) Create(_ context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, error) {
	options := &utxo.CreateOptions{}
	for _, opt := range opts {
		opt(options)
	}

	txMetaData, err := util.TxMetaDataFromTx(tx)
	if err != nil {
		return nil, err
	}

	if options.IsCoinbase != nil {
		txMetaData.IsCoinbase = *options.IsCoinbase
	}

	if options.Conflicting {
		txMetaData.Conflicting = true
	}

	if options.Locked {
		txMetaData.Locked = true
	}

	return txMetaData, nil
}

func (m *NullStore) Spend(ctx context.Context, tx *bt.Tx, blockHeight uint32, ignoreFlags ...utxo.IgnoreFlags) ([]*utxo.Spend, error) {
	if blockHeight == 0 {
		return nil, errors.NewProcessingError("blockHeight must be greater than zero")
	}

	return nil, nil
}

// SpendAndCreate implements utxo.Store as a no-op combination of Spend and Create.
func (m *NullStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	options, err := utxo.ParseCreateOptions(opts...)
	if err != nil {
		return nil, nil, err
	}

	var spends []*utxo.Spend

	if !options.CreateOnly {
		spends, err = m.Spend(ctx, tx, blockHeight, options.IgnoreFlags)
		if err != nil {
			return nil, spends, err
		}

		if options.SpendOnly {
			return nil, spends, nil
		}
	}

	md, err := m.Create(ctx, tx, blockHeight, opts...)
	if err != nil {
		return nil, spends, err
	}

	return md, spends, nil
}

func (m *NullStore) Unspend(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) error {
	return nil
}

func (m *NullStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	return nil, nil
}

func (m *NullStore) GetUnminedTxIterator() (utxo.UnminedTxIterator, error) {
	return nil, nil
}

func (m *NullStore) ScanInconsistentUnminedTxs() (utxo.ConsistencyScanIterator, error) {
	return nil, nil
}

func (m *NullStore) GetPrunableUnminedTxIterator(cutoffBlockHeight uint32) (utxo.UnminedTxIterator, error) {
	return nil, nil
}

func (m *NullStore) GetConflictingTxIterator() (utxo.UnminedTxIterator, error) {
	return nil, nil
}

// ConflictingTxHashes reports no conflicting transactions: the null store holds none.
func (m *NullStore) ConflictingTxHashes(_ context.Context) ([]chainhash.Hash, bool, error) {
	return nil, true, nil
}

func (m *NullStore) RemoveFromConflictingChildren(ctx context.Context, removals []utxo.ConflictingChildRemoval) error {
	return nil
}

func (m *NullStore) RemoveBlockIDs(ctx context.Context, removals []utxo.BlockIDsRemoval) error {
	return nil
}

func (m *NullStore) Delete(ctx context.Context, hash *chainhash.Hash) error {
	return nil
}

func (m *NullStore) DeleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	return nil
}

// DeleteCompleteAndUnspend does nothing: the null store holds no records.
func (m *NullStore) DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend, created bool) error {
	return nil
}

// EndCreateFirstRollback does nothing: the null store holds no records.
func (m *NullStore) EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	return nil
}

// TakeRollbackHold reports false: the null store holds no records, so none is rolling back.
func (m *NullStore) TakeRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return false, nil
}

// ReleaseRollbackHold does nothing: the null store holds no records.
func (m *NullStore) ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	return nil
}

// ClearCreateFirstHold reports false: the null store holds no records, so none is a hold.
func (m *NullStore) ClearCreateFirstHold(ctx context.Context, hash *chainhash.Hash, adopt bool) (bool, error) {
	return false, nil
}

// MarkBlockSeen reports nothing missing: the null store holds no records and deletes none.
func (m *NullStore) MarkBlockSeen(ctx context.Context, hashes []chainhash.Hash) ([]bool, error) {
	return make([]bool, len(hashes)), nil
}

// FinishShedRollback does nothing: the null store holds no records.
func (m *NullStore) FinishShedRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte, spends []*utxo.Spend) (utxo.ShedRollbackStep, error) {
	return utxo.ShedRollbackBusy, nil
}

// BeginCreateFirstRollback reports false: the null store holds no records, so none is creating.
func (m *NullStore) BeginCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return false, nil
}

func (m *NullStore) FreezeUTXOs(ctx context.Context, spends []*utxo.Spend, tSettings *settings.Settings) error {
	return nil
}

func (m *NullStore) UnFreezeUTXOs(ctx context.Context, spends []*utxo.Spend, tSettings *settings.Settings) error {
	return nil
}

func (m *NullStore) ReAssignUTXO(ctx context.Context, utxo *utxo.Spend, newUtxo *utxo.Spend, tSettings *settings.Settings) error {
	return nil
}

func (m *NullStore) GetCounterConflicting(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	return nil, nil
}

func (m *NullStore) GetConflictingChildren(_ context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	return nil, nil
}

func (m *NullStore) SetConflicting(ctx context.Context, txHashes []chainhash.Hash, setValue bool) ([]*utxo.Spend, []chainhash.Hash, error) {
	return nil, nil, nil
}

func (m *NullStore) SetLocked(ctx context.Context, txHashes []chainhash.Hash, setValue bool) error {
	return nil
}

func (m *NullStore) LockUnmined(ctx context.Context, txHashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	return txHashes, nil, nil
}

func (m *NullStore) BeginConflictIntent(ctx context.Context, intent utxo.ConflictIntent) error {
	return nil
}

func (m *NullStore) CompleteConflictIntent(ctx context.Context, intentID chainhash.Hash) error {
	return nil
}

func (m *NullStore) PendingConflictIntents(ctx context.Context) ([]utxo.ConflictIntent, error) {
	return nil, nil
}

func (m *NullStore) MarkTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) error {
	return nil
}

func (m *NullStore) QueryOldUnminedTransactions(ctx context.Context, cutoffBlockHeight uint32) ([]chainhash.Hash, error) {
	return []chainhash.Hash{}, nil
}

func (m *NullStore) PreserveTransactions(ctx context.Context, txIDs []chainhash.Hash, preserveUntilHeight uint32) error {
	return nil
}

func (m *NullStore) ProcessExpiredPreservations(ctx context.Context, currentHeight uint32) error {
	return nil
}

// SpendsMadeBy returns nothing, in keeping with every other method here.
func (m *NullStore) SpendsMadeBy(ctx context.Context, txHash chainhash.Hash) ([]*utxo.Spend, error) {
	return nil, nil
}

func (m *NullStore) SaveConflictRecovery(ctx context.Context, id chainhash.Hash, r *utxo.ConflictRecovery) error {
	return nil
}
func (m *NullStore) LoadConflictRecovery(ctx context.Context, id chainhash.Hash) (*utxo.ConflictRecovery, error) {
	return nil, nil
}
func (m *NullStore) RestoreConflictSpends(ctx context.Context, spends []*utxo.Spend, height uint32) error {
	return nil
}

func (m *NullStore) SetConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash, locked bool) error {
	return nil
}

func (m *NullStore) ReleaseConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash) error {
	return nil
}

// TakeSpendLease reports false and writes nothing. The null store holds no records, so none is creating.
func (m *NullStore) TakeSpendLease(ctx context.Context, hash *chainhash.Hash, attempt []byte) ([]byte, bool, error) {
	return nil, false, nil
}

// ReleaseSpendLease does nothing. The null store holds no records, so none is creating.
func (m *NullStore) ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error {
	return nil
}

// SpendLeasesLive reports false. The null store holds no records, so none is creating.
func (m *NullStore) SpendLeasesLive(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	return false, nil
}
