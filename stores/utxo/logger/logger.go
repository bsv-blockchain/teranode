// Package logger provides a logging wrapper for UTXO store implementations.
//
// The logger package implements a decorator pattern that wraps any utxo.Store
// implementation with comprehensive logging capabilities. It logs all store
// operations including method calls, parameters, return values, and execution
// times for debugging and monitoring purposes.
//
// This is particularly useful for:
//   - Debugging UTXO store operations
//   - Performance monitoring and profiling
//   - Audit trails for transaction processing
//   - Development and testing environments
package logger

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	"github.com/bsv-blockchain/teranode/ulogger"
)

// Store wraps a utxo.Store implementation with logging capabilities.
// It implements the decorator pattern to add comprehensive logging to all store operations.
type Store struct {
	logger ulogger.Logger
	store  utxo.Store
}

// CreatingConflictEvictor forwards recovery eviction through the logging wrapper.
func (s *Store) CreatingConflictEvictor() func([]chainhash.Hash) {
	if publisher, ok := utxo.As[utxo.CreatingConflictEvictorProvider](s.store); ok {
		return publisher.CreatingConflictEvictor()
	}

	return nil
}

// Callers that check the store for an optional method, such as the pruner
// service looking for a pruner, use utxo.As, which looks through the wrapper by
// way of Unwrap. Without it, turning logging on would hide those methods.
var _ utxo.Unwrapper = (*Store)(nil)

// New creates a new logging wrapper around the provided UTXO store.
// All operations on the returned store will be logged with detailed information
// including method names, parameters, return values, and execution times.
func New(ctx context.Context, logger ulogger.Logger, store utxo.Store) utxo.Store {
	s := &Store{
		logger: logger,
		store:  store,
	}

	return s
}

func caller() string {
	var callers []string

	depth := 5

	for i := 0; i < depth; i++ {
		// Get caller information for the given depth
		pc, file, line, ok := runtime.Caller(2 + i)
		if !ok {
			break
		}

		// The file path is too long, it seems to start from the home directory.
		// We need to remove the first few folders to make it more readable.
		// TODO Is there a better way to do this? This only works for my local setup.
		folders := strings.Split(file, string(filepath.Separator))
		if len(folders) > 0 {
			if folders[0] == "github.com" {
				folders = folders[1:]
			}

			if folders[0] == "bitcoin-sv" {
				folders = folders[1:]
			}

			if folders[0] == "teranode" {
				folders = folders[1:]
			}
		}

		file = filepath.Join(folders...)

		// Get function name
		funcName := runtime.FuncForPC(pc).Name()
		funcPaths := strings.Split(funcName, "/")
		funcName = funcPaths[len(funcPaths)-1]

		// Add formatted caller information to the result
		callers = append(callers, fmt.Sprintf("called from %s: %s:%d", funcName, file, line))
	}

	return strings.Join(callers, ",")
}

func (s *Store) SetBlockHeight(blockHeight uint32) error {
	return s.store.SetBlockHeight(blockHeight)
}

func (s *Store) GetBlockHeight() uint32 {
	height := s.store.GetBlockHeight()
	s.logger.Debugf("[UTXOStore][logger][GetBlockHeight] %d : %s", height, caller())

	return height
}

func (s *Store) SetMedianBlockTime(medianTime uint32) error {
	err := s.store.SetMedianBlockTime(medianTime)
	s.logger.Debugf("[UTXOStore][logger][SetMedianBlockTime] medianTime %d err %v : %s", medianTime, err, caller())

	return err
}

func (s *Store) GetMedianBlockTime() uint32 {
	res := s.store.GetMedianBlockTime()
	s.logger.Debugf("[UTXOStore][logger][GetMedianBlockTime] %d : %s", res, caller())

	return res
}

func (s *Store) SetBlockState(height, medianTime uint32) error {
	err := s.store.SetBlockState(height, medianTime)
	s.logger.Debugf("[UTXOStore][logger][SetBlockState] height: %d, medianTime: %d err %v : %s", height, medianTime, err, caller())

	return err
}

func (s *Store) GetBlockState() utxo.BlockState {
	blockState := s.store.GetBlockState()
	s.logger.Debugf("[UTXOStore][logger][GetBlockState] height: %d, medianTime: %d : %s", blockState.Height, blockState.MedianTime, caller())

	return blockState
}

func (s *Store) Stamper() pruner.Stamper {
	return s.store.Stamper()
}

// SupportsOutpointOnlySpend delegates to the wrapped store.
func (s *Store) SupportsOutpointOnlySpend() bool {
	return s.store.SupportsOutpointOnlySpend()
}

// OutpointOnlySpendReady forwards the wrapped store's answer.
func (s *Store) OutpointOnlySpendReady() bool {
	return utxo.OutpointOnlySpendReady(s.store)
}

// NetsBelowCheckpoint forwards the wrapped store's answer.
func (s *Store) NetsBelowCheckpoint() bool {
	return utxo.NetsBelowCheckpoint(s.store)
}

// SupportsCreateFirst delegates to the wrapped store.
func (s *Store) SupportsCreateFirst() bool {
	return s.store.SupportsCreateFirst()
}

// FinalizeTransaction delegates to the wrapped store.
func (s *Store) FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error {
	return s.store.FinalizeTransaction(ctx, tx, attempt, lease)
}

// QueryStaleCreatingTxs delegates to the wrapped store.
func (s *Store) QueryStaleCreatingTxs(ctx context.Context, unminedSinceBefore uint32, limit int) ([]chainhash.Hash, error) {
	return s.store.QueryStaleCreatingTxs(ctx, unminedSinceBefore, limit)
}

// QueryCreatingTxsInRange delegates to the wrapped store.
func (s *Store) QueryCreatingTxsInRange(ctx context.Context, from, before uint32) ([]utxo.CreatingTx, error) {
	return s.store.QueryCreatingTxsInRange(ctx, from, before)
}

func (s *Store) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	s.logger.Debugf("[UTXOStore][logger][Health] : %s", caller())
	return s.store.Health(ctx, checkLiveness)
}

func (s *Store) Close(ctx context.Context) error {
	s.logger.Debugf("[UTXOStore][logger][Close] : %s", caller())
	return s.store.Close(ctx)
}

func (s *Store) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	err := s.store.GetMeta(ctx, hash, data)
	s.logger.Debugf("[UTXOStore][logger][GetMeta] hash %s data %v err %v : %s", hash.String(), data, err, caller())

	return err
}

func (s *Store) Get(ctx context.Context, hash *chainhash.Hash, fields ...fields.FieldName) (*meta.Data, error) {
	data, err := s.store.Get(ctx, hash, fields...)
	s.logger.Debugf("[UTXOStore][logger][Get] hash %s, fields %v data %v err %v : %s", hash.String(), fields, data, err, caller())

	return data, err
}

// SpendAndCreate delegates the combined spend+create operation to the wrapped store.
func (s *Store) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	data, spends, err := s.store.SpendAndCreate(ctx, tx, blockHeight, opts...)

	// a tx with a nil output cannot be serialized for its txid
	skipLogging := false

	for _, output := range tx.Outputs {
		if output == nil {
			skipLogging = true
			break
		}
	}

	if !skipLogging {
		inputDetails := make([]string, len(tx.Inputs))

		for i, input := range tx.Inputs {
			inputDetails[i] = fmt.Sprintf("{Input %d: PreviousTxID %s, PreviousTxOutIndex %d, SequenceNumber %d}",
				i, input.PreviousTxIDChainHash(), input.PreviousTxOutIndex, input.SequenceNumber)
		}

		outputDetails := make([]string, len(tx.Outputs))

		for i, output := range tx.Outputs {
			outputDetails[i] = fmt.Sprintf("{Output %d: Satoshis %d}",
				i, output.Satoshis)
		}

		spendDetails := make([]string, len(spends))

		for i, spend := range spends {
			spendDetails[i] = fmt.Sprintf("{SpendingData: %v, TxID: %s, Vout: %d}", spend.SpendingData, spend.TxID, spend.Vout)
		}

		s.logger.Debugf("[UTXOStore][logger][SpendAndCreate] tx %s, inputs: [%s], outputs: [%s], spends: [%s], isCoinbase %t, blockHeight %d, lockTime %d, version %d, data %v, err %v : %s",
			tx.TxIDChainHash(),
			strings.Join(inputDetails, ", "),
			strings.Join(outputDetails, ", "),
			strings.Join(spendDetails, ", "),
			tx.IsCoinbase(),
			blockHeight,
			tx.LockTime,
			tx.Version,
			data,
			err,
			caller())
	}

	return data, spends, err
}

func (s *Store) Unspend(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) error {
	err := s.store.Unspend(ctx, spends, flagAsLocked...)
	spendDetails := make([]string, len(spends))

	for i, spend := range spends {
		spendDetails[i] = fmt.Sprintf("{SpendingData: %v, TxID: %s, Vout: %d}", spend.SpendingData, spend.TxID, spend.Vout)
	}

	s.logger.Debugf("[UTXOStore][logger][Unspend] spends: [%s], err: %v : %s",
		strings.Join(spendDetails, ", "), err, caller())

	return err
}

func (s *Store) Delete(ctx context.Context, hash *chainhash.Hash) error {
	err := s.store.Delete(ctx, hash)
	s.logger.Debugf("[UTXOStore][logger][Delete] hash %s err %v : %s", hash.String(), err, caller())

	return err
}

func (s *Store) DeleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	err := s.store.DeleteComplete(ctx, hash)
	s.logger.Debugf("[UTXOStore][logger][DeleteComplete] hash %s err %v : %s", hash.String(), err, caller())

	return err
}

func (s *Store) DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend, created bool) error {
	err := s.store.DeleteCompleteAndUnspend(ctx, hash, spends, created)
	s.logger.Debugf("[UTXOStore][logger][DeleteCompleteAndUnspend] hash %s spends %d created %t err %v : %s", hash.String(), len(spends), created, err, caller())

	return err
}

func (s *Store) EndCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	err := s.store.EndCreateFirstRollback(ctx, hash, attempt)
	s.logger.Debugf("[UTXOStore][logger][EndCreateFirstRollback] hash %s err %v : %s", hash.String(), err, caller())

	return err
}

func (s *Store) TakeRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	took, err := s.store.TakeRollbackHold(ctx, hash, attempt)
	s.logger.Debugf("[UTXOStore][logger][TakeRollbackHold] hash %s took %v err %v : %s", hash.String(), took, err, caller())

	return took, err
}

func (s *Store) ReleaseRollbackHold(ctx context.Context, hash *chainhash.Hash, attempt []byte) error {
	err := s.store.ReleaseRollbackHold(ctx, hash, attempt)
	s.logger.Debugf("[UTXOStore][logger][ReleaseRollbackHold] hash %s err %v : %s", hash.String(), err, caller())

	return err
}

// SpendRollbackTimeout returns the rollback bound of the wrapped store, so that the shared
// rollback and roll-forward run under the same bound through this wrapper. Zero when the wrapped
// store names none.
func (s *Store) SpendRollbackTimeout() time.Duration {
	if b, ok := s.store.(interface{ SpendRollbackTimeout() time.Duration }); ok {
		return b.SpendRollbackTimeout()
	}

	return 0
}

// SpendWaitTimeout returns the spend wait of the wrapped store, zero when it names none.
func (s *Store) SpendWaitTimeout() time.Duration {
	if b, ok := s.store.(interface{ SpendWaitTimeout() time.Duration }); ok {
		return b.SpendWaitTimeout()
	}

	return 0
}

func (s *Store) TakeSpendLease(ctx context.Context, hash *chainhash.Hash, attempt []byte) ([]byte, bool, error) {
	lease, took, err := s.store.TakeSpendLease(ctx, hash, attempt)
	s.logger.Debugf("[UTXOStore][logger][TakeSpendLease] hash %s took %v err %v : %s", hash.String(), took, err, caller())

	return lease, took, err
}

func (s *Store) ReleaseSpendLease(ctx context.Context, hash *chainhash.Hash, attempt, lease []byte) error {
	err := s.store.ReleaseSpendLease(ctx, hash, attempt, lease)
	s.logger.Debugf("[UTXOStore][logger][ReleaseSpendLease] hash %s err %v : %s", hash.String(), err, caller())

	return err
}

func (s *Store) SpendLeasesLive(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	live, err := s.store.SpendLeasesLive(ctx, hash, attempt)
	s.logger.Debugf("[UTXOStore][logger][SpendLeasesLive] hash %s live %v err %v : %s", hash.String(), live, err, caller())

	return live, err
}

func (s *Store) ClearCreateFirstHold(ctx context.Context, hash *chainhash.Hash, adopt bool) (bool, error) {
	cleared, err := s.store.ClearCreateFirstHold(ctx, hash, adopt)
	s.logger.Debugf("[UTXOStore][logger][ClearCreateFirstHold] hash %s adopt %v cleared %v err %v : %s", hash.String(), adopt, cleared, err, caller())

	return cleared, err
}

func (s *Store) MarkBlockSeen(ctx context.Context, hashes []chainhash.Hash) ([]bool, error) {
	missing, err := s.store.MarkBlockSeen(ctx, hashes)
	s.logger.Debugf("[UTXOStore][logger][MarkBlockSeen] hashes %v missing %v err %v : %s", hashes, missing, err, caller())

	return missing, err
}

func (s *Store) FinishShedRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte, spends []*utxo.Spend) (utxo.ShedRollbackStep, error) {
	step, err := s.store.FinishShedRollback(ctx, hash, attempt, spends)
	s.logger.Debugf("[UTXOStore][logger][FinishShedRollback] hash %s spends %d step %d err %v : %s", hash.String(), len(spends), step, err, caller())

	return step, err
}

func (s *Store) BeginCreateFirstRollback(ctx context.Context, hash *chainhash.Hash, attempt []byte) (bool, error) {
	began, err := s.store.BeginCreateFirstRollback(ctx, hash, attempt)
	s.logger.Debugf("[UTXOStore][logger][BeginCreateFirstRollback] hash %s began %v err %v : %s", hash.String(), began, err, caller())

	return began, err
}

func (s *Store) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, minedBlockInfo utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	blockIDsMap, err := s.store.SetMinedMulti(ctx, hashes, minedBlockInfo)
	s.logger.Debugf("[UTXOStore][logger][SetMinedMulti] hashes %v blockID %d err %v : %s", hashes, minedBlockInfo.BlockID, err, caller())

	return blockIDsMap, err
}

func (s *Store) GetUnminedTxIterator() (utxo.UnminedTxIterator, error) {
	return s.store.GetUnminedTxIterator()
}

func (s *Store) ScanInconsistentUnminedTxs() (utxo.ConsistencyScanIterator, error) {
	return s.store.ScanInconsistentUnminedTxs()
}

func (s *Store) GetPrunableUnminedTxIterator(cutoffBlockHeight uint32) (utxo.UnminedTxIterator, error) {
	return s.store.GetPrunableUnminedTxIterator(cutoffBlockHeight)
}

func (s *Store) GetConflictingTxIterator() (utxo.UnminedTxIterator, error) {
	return s.store.GetConflictingTxIterator()
}

func (s *Store) ConflictingTxHashes(ctx context.Context) ([]chainhash.Hash, bool, error) {
	return s.store.ConflictingTxHashes(ctx)
}

func (s *Store) RemoveFromConflictingChildren(ctx context.Context, removals []utxo.ConflictingChildRemoval) error {
	err := s.store.RemoveFromConflictingChildren(ctx, removals)
	s.logger.Debugf("[UTXOStore][logger][RemoveFromConflictingChildren] count %d err %v : %s", len(removals), err, caller())

	return err
}

func (s *Store) RemoveBlockIDs(ctx context.Context, removals []utxo.BlockIDsRemoval) error {
	err := s.store.RemoveBlockIDs(ctx, removals)
	s.logger.Debugf("[UTXOStore][logger][RemoveBlockIDs] count %d err %v : %s", len(removals), err, caller())

	return err
}

func (s *Store) GetSpend(ctx context.Context, spend *utxo.Spend) (*utxo.SpendResponse, error) {
	resp, err := s.store.GetSpend(ctx, spend)
	s.logger.Debugf("[UTXOStore][logger][GetSpend] spend %v resp %v err %v : %s", spend, resp, err, caller())

	return resp, err
}

func (s *Store) BatchDecorate(ctx context.Context, unresolvedMetaDataSlice []*utxo.UnresolvedMetaData, fields ...fields.FieldName) error {
	err := s.store.BatchDecorate(ctx, unresolvedMetaDataSlice, fields...)
	s.logger.Debugf("[UTXOStore][logger][BatchDecorate] unresolvedMetaDataSlice %v, fields %v err %v : %s", unresolvedMetaDataSlice, fields, err, caller())

	return err
}

func (s *Store) PreviousOutputsDecorate(ctx context.Context, tx *bt.Tx) error {
	err := s.store.PreviousOutputsDecorate(ctx, tx)
	s.logger.Debugf("[UTXOStore][logger][PreviousOutputsDecorate] outpoints %v err %v : %s", tx, err, caller())

	return err
}

func (s *Store) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	results, err := s.store.SpendAndCreateMulti(ctx, txs, blockHeight, opts...)
	s.logger.Debugf("[UTXOStore][logger][SpendAndCreateMulti] txCount=%d blockHeight=%d err=%v : %s", len(txs), blockHeight, err, caller())

	return results, err
}

func (s *Store) ParentOutputsForValidation(ctx context.Context, outpoints []utxo.Outpoint, opts ...utxo.ParentOutputOption) ([]utxo.ParentOutput, error) {
	answers, err := s.store.ParentOutputsForValidation(ctx, outpoints, opts...)
	s.logger.Debugf("[UTXOStore][logger][ParentOutputsForValidation] outpoints=%d err=%v : %s", len(outpoints), err, caller())

	return answers, err
}

func (s *Store) BatchPreviousOutputsDecorate(ctx context.Context, txs []*bt.Tx) error {
	err := s.store.BatchPreviousOutputsDecorate(ctx, txs)
	s.logger.Debugf("[UTXOStore][logger][BatchPreviousOutputsDecorate] txCount=%d err=%v : %s", len(txs), err, caller())

	return err
}

func (s *Store) FreezeUTXOs(ctx context.Context, spends []*utxo.Spend, tSettings *settings.Settings) error {
	err := s.store.FreezeUTXOs(ctx, spends, tSettings)
	s.logger.Debugf("[UTXOStore][logger][FreezeUTXOs] spends %v err %v : %s", spends, err, caller())

	return err
}

func (s *Store) UnFreezeUTXOs(ctx context.Context, spends []*utxo.Spend, tSettings *settings.Settings) error {
	err := s.store.UnFreezeUTXOs(ctx, spends, tSettings)
	s.logger.Debugf("[UTXOStore][logger][UnFreezeUTXOs] spends %v err %v : %s", spends, err, caller())

	return err
}

func (s *Store) ReAssignUTXO(ctx context.Context, utxo *utxo.Spend, newUtxo *utxo.Spend, tSettings *settings.Settings) error {
	err := s.store.ReAssignUTXO(ctx, utxo, newUtxo, tSettings)
	s.logger.Debugf("[UTXOStore][logger][ReAssignUTXO] utxo %v newUtxo %v err %v : %s", utxo, newUtxo, err, caller())

	return err
}

func (s *Store) GetCounterConflicting(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	conflictingHashes, err := s.store.GetCounterConflicting(ctx, txHash)
	s.logger.Debugf("[UTXOStore][logger][GetCounterConflicting] txHash %s err %v : %s", txHash.String(), err, caller())

	return conflictingHashes, err
}

func (s *Store) GetConflictingChildren(ctx context.Context, txHash chainhash.Hash) ([]chainhash.Hash, error) {
	conflictingHashes, err := s.store.GetConflictingChildren(ctx, txHash)
	s.logger.Debugf("[UTXOStore][logger][GetConflictingChildren] txHash %s err %v : %s", txHash.String(), err, caller())

	return conflictingHashes, err
}

func (s *Store) SetConflicting(ctx context.Context, txHashes []chainhash.Hash, setValue bool) ([]*utxo.Spend, []chainhash.Hash, error) {
	spends, conflictingHashes, err := s.store.SetConflicting(ctx, txHashes, setValue)
	s.logger.Debugf("[UTXOStore][logger][SetConflicting] txHashes %v setValue %v err %v : %s", txHashes, setValue, err, caller())

	return spends, conflictingHashes, err
}

func (s *Store) SetLocked(ctx context.Context, txHashes []chainhash.Hash, setValue bool) error {
	err := s.store.SetLocked(ctx, txHashes, setValue)
	s.logger.Debugf("[UTXOStore][logger][SetLocked] txHashes %v setValue %v err %v : %s", txHashes, setValue, err, caller())

	return err
}

func (s *Store) LockUnmined(ctx context.Context, txHashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	locked, forkMined, err := s.store.LockUnmined(ctx, txHashes)
	s.logger.Debugf("[UTXOStore][logger][LockUnmined] txHashes %v locked %d forkMined %d err %v : %s", txHashes, len(locked), len(forkMined), err, caller())

	return locked, forkMined, err
}

func (s *Store) BeginConflictIntent(ctx context.Context, intent utxo.ConflictIntent) error {
	err := s.store.BeginConflictIntent(ctx, intent)
	s.logger.Debugf("[UTXOStore][logger][BeginConflictIntent] kind %s height %d hashes %v err %v : %s", intent.Kind, intent.BlockHeight, intent.TxHashes, err, caller())

	return err
}

func (s *Store) CompleteConflictIntent(ctx context.Context, intentID chainhash.Hash) error {
	err := s.store.CompleteConflictIntent(ctx, intentID)
	s.logger.Debugf("[UTXOStore][logger][CompleteConflictIntent] intentID %s err %v : %s", intentID, err, caller())

	return err
}

func (s *Store) PendingConflictIntents(ctx context.Context) ([]utxo.ConflictIntent, error) {
	intents, err := s.store.PendingConflictIntents(ctx)
	s.logger.Debugf("[UTXOStore][logger][PendingConflictIntents] count %d err %v : %s", len(intents), err, caller())

	return intents, err
}

func (s *Store) MarkTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) error {
	err := s.store.MarkTransactionsOnLongestChain(ctx, txHashes, onLongestChain)
	s.logger.Debugf("[UTXOStore][logger][MarkTransactionsOnLongestChain] txHashes %v onLongestChain %v err %v : %s", txHashes, onLongestChain, err, caller())

	return err
}

func (s *Store) QueryOldUnminedTransactions(ctx context.Context, cutoffBlockHeight uint32) ([]chainhash.Hash, error) {
	hashes, err := s.store.QueryOldUnminedTransactions(ctx, cutoffBlockHeight)
	s.logger.Debugf("[UTXOStore][logger][QueryOldUnminedTransactions] cutoffBlockHeight %d count %d err %v : %s", cutoffBlockHeight, len(hashes), err, caller())

	return hashes, err
}

func (s *Store) PreserveTransactions(ctx context.Context, txIDs []chainhash.Hash, preserveUntilHeight uint32) error {
	err := s.store.PreserveTransactions(ctx, txIDs, preserveUntilHeight)
	s.logger.Debugf("[UTXOStore][logger][PreserveTransactions] txIDs count %d preserveUntilHeight %d err %v : %s", len(txIDs), preserveUntilHeight, err, caller())

	return err
}

func (s *Store) ProcessExpiredPreservations(ctx context.Context, currentHeight uint32) error {
	err := s.store.ProcessExpiredPreservations(ctx, currentHeight)
	s.logger.Debugf("[UTXOStore][logger][ProcessExpiredPreservations] currentHeight %d err %v : %s", currentHeight, err, caller())

	return err
}

// SpendsMadeBy passes through, with the record count logged. The records themselves are not
// logged: undoing a conflict on a wide transaction would produce thousands.
func (s *Store) SpendsMadeBy(ctx context.Context, txHash chainhash.Hash) ([]*utxo.Spend, error) {
	spends, err := s.store.SpendsMadeBy(ctx, txHash)
	s.logger.Debugf("[UTXOStore][logger][SpendsMadeBy] %s returned %d spends, err %v", txHash.String(), len(spends), err)

	return spends, err
}

// Unwrap returns the wrapped store.
func (s *Store) Unwrap() utxo.Store {
	return s.store
}

func (s *Store) SaveConflictRecovery(ctx context.Context, id chainhash.Hash, r *utxo.ConflictRecovery) error {
	return s.store.SaveConflictRecovery(ctx, id, r)
}
func (s *Store) LoadConflictRecovery(ctx context.Context, id chainhash.Hash) (*utxo.ConflictRecovery, error) {
	return s.store.LoadConflictRecovery(ctx, id)
}
func (s *Store) RestoreConflictSpends(ctx context.Context, spends []*utxo.Spend, height uint32) error {
	return s.store.RestoreConflictSpends(ctx, spends, height)
}

func (s *Store) SetConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash, locked bool) error {
	return s.store.SetConflictLocks(ctx, id, parents, locked)
}

func (s *Store) ReleaseConflictLocks(ctx context.Context, id chainhash.Hash, parents []chainhash.Hash) error {
	return s.store.ReleaseConflictLocks(ctx, id, parents)
}
