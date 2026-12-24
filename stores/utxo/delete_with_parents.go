package utxo

import (
	"context"
	"slices"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtree "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util"
)

// DeleteWithParents deletes a transaction record and clears every reference to it in surviving
// parent records. It unspends the outputs the transaction spent, deletes the record, and removes
// the transaction from the conflictingChildren list of each parent when it was marked conflicting.
//
// A transaction that is already gone is not an error. A store with ParentRefsDeleter does all of it
// in one database transaction and fails, changing nothing, when it cannot account for a coin the
// transaction spent, which includes a parent that is gone. On any other store a parent that is
// already gone is not an error.
func DeleteWithParents(ctx context.Context, s Store, txHash *chainhash.Hash) error {
	deleteFailed := func(err error) error {
		return errors.NewStorageError("[DeleteWithParents][%s] failed to delete tx", txHash.String(), err)
	}

	txMeta, err := s.Get(ctx, txHash, fields.Tx, fields.Conflicting)
	if err != nil {
		if !isNotFoundErr(err) {
			return errors.NewStorageError("[DeleteWithParents][%s] failed to get tx", txHash.String(), err)
		}

		if err = s.Delete(ctx, txHash); err != nil && !isNotFoundErr(err) {
			return deleteFailed(err)
		}

		return nil
	}

	_, err = DeleteAndClearParentRefs(ctx, s, txHash, txMeta.Tx, txMeta.Conflicting, UnspendTolerantOfMissingParents, deleteFailed)

	return err
}

// DeleteAndClearParentRefs deletes a transaction its caller has already read, as ClearParentRefsOf
// takes it, and clears its parents' references to it. A store with ParentRefsDeleter does both in one
// database transaction, and its error is returned as it is. Any other store is cleared with unspend
// and then deleted, with deleteFailed wording an error of the delete. It returns how many
// conflictingChildren entries it asked the store to remove.
func DeleteAndClearParentRefs(ctx context.Context, s Store, txHash *chainhash.Hash, tx *bt.Tx, conflicting bool,
	unspend func(context.Context, SpendReverser, []*Spend) error, deleteFailed func(error) error) (int, error) {
	if deleter, ok := As[ParentRefsDeleter](s); ok {
		spends, removals, err := parentRefsOf(ctx, s, txHash, tx, conflicting)
		if err != nil {
			return 0, err
		}

		if err = deleter.DeleteWithParentRefs(ctx, txHash, spends, removals); err != nil {
			return 0, err
		}

		return len(removals), nil
	}

	removed, err := ClearParentRefsOf(ctx, s, txHash, tx, conflicting, unspend)
	if err != nil {
		return 0, err
	}

	if err = s.Delete(ctx, txHash); err != nil && !isNotFoundErr(err) {
		return removed, deleteFailed(err)
	}

	return removed, nil
}

// KnownSpenders returns the transactions a record names as spending it, read with fields.Utxos and
// fields.ConflictingChildren: its conflicting children, then the spenders of its outputs.
func KnownSpenders(txMeta *meta.Data) []chainhash.Hash {
	return slices.DeleteFunc(conflictingWalkChildren(txMeta), func(hash chainhash.Hash) bool {
		// The coinbase placeholder is the same 32 bytes, so this leaves it out too.
		return hash.Equal(subtree.FrozenBytesTxHash)
	})
}

// RequireRecordedInputs returns an error when tx, read back from a store, has no inputs. Its record
// kept only its outputs (trimmed below the checkpoint, or seeded from a UTXO snapshot), so the
// outputs it spent are not known: unspending nothing and deleting it, or recreating it, would leave
// its parents' outputs spent by a transaction that no longer exists.
func RequireRecordedInputs(tx *bt.Tx, txHash *chainhash.Hash) error {
	if len(tx.Inputs) == 0 {
		return errors.NewProcessingError("[%s] the store kept only the outputs of this transaction, so the outputs it spent are not known", txHash.String())
	}

	return nil
}

// OutpointUnspender is a store whose Unspend finds the coin by outpoint and spender and does not
// read UTXOHash, so a caller need not read the parent outputs to build the spends.
type OutpointUnspender interface {
	UnspendsByOutpoint() bool
}

// ParentRefsDeleter is implemented by a store that deletes a transaction, restores the coins its
// spends took and takes it off its parents' conflicting-children lists in one database transaction.
// Found with As.
type ParentRefsDeleter interface {
	// DeleteWithParentRefs writes nothing when it returns an error, unless the commit itself failed,
	// whose outcome is unknown. A record already gone is success when spends are accounted for. It
	// returns a *SpendRestoreShortfallError when they are not.
	DeleteWithParentRefs(ctx context.Context, txHash *chainhash.Hash, spends []*Spend, removals []ConflictingChildRemoval) error
}

// SpendRestoreShortfallError is DeleteWithParentRefs's error when a coin the transaction spent is
// neither restored, nor already live, nor taken by another spender: nothing was changed. Match it
// with errors.As on the error as returned: the errors package keeps only the message of an error of
// this type that it wraps.
type SpendRestoreShortfallError struct{ Err error }

func (e *SpendRestoreShortfallError) Error() string { return e.Err.Error() }

// Is answers for the error it carries. The type has no Unwrap: the errors package's As would follow
// it to that error and stop there, without matching this one.
func (e *SpendRestoreShortfallError) Is(target error) bool { return errors.Is(e.Err, target) }

// ClearParentRefs removes every reference surviving parent records hold to a transaction, without
// deleting the transaction. It unspends the outputs the transaction spent and removes the
// transaction from the conflictingChildren list of each parent when it was marked conflicting.
//
// A parent that is already gone is not an error. A transaction that is already gone is not an error.
func ClearParentRefs(ctx context.Context, s Store, txHash *chainhash.Hash) error {
	txMeta, err := s.Get(ctx, txHash, fields.Tx, fields.Conflicting)
	if err != nil {
		if isNotFoundErr(err) {
			return nil
		}

		return errors.NewStorageError("[ClearParentRefs][%s] failed to get tx", txHash.String(), err)
	}

	_, err = ClearParentRefsOf(ctx, s, txHash, txMeta.Tx, txMeta.Conflicting, UnspendTolerantOfMissingParents)

	return err
}

// ClearParentRefsOf is ClearParentRefs for a transaction its caller has already read: tx as the
// store returned it, and whether the record is marked conflicting. unspend frees the parents'
// outputs, for example UnspendTolerantOfMissingParents. It returns how many conflictingChildren
// entries it asked the store to remove.
func ClearParentRefsOf(ctx context.Context, s Store, txHash *chainhash.Hash, tx *bt.Tx, conflicting bool,
	unspend func(context.Context, SpendReverser, []*Spend) error) (int, error) {
	spends, removals, err := parentRefsOf(ctx, s, txHash, tx, conflicting)
	if err != nil {
		return 0, err
	}

	if err := unspend(ctx, s, spends); err != nil {
		return 0, errors.NewStorageError("[ClearParentRefs][%s] failed to unspend parents", txHash.String(), err)
	}

	if len(removals) == 0 {
		return 0, nil
	}

	if err := s.RemoveFromConflictingChildren(ctx, removals); err != nil {
		return 0, errors.NewStorageError("[ClearParentRefs][%s] failed to remove conflicting child refs", txHash.String(), err)
	}

	return len(removals), nil
}

// parentRefsOf returns the spends that free what tx spent and, for a conflicting transaction, its
// entries on its parents' conflictingChildren lists.
func parentRefsOf(ctx context.Context, s Store, txHash *chainhash.Hash, tx *bt.Tx, conflicting bool) ([]*Spend, []ConflictingChildRemoval, error) {
	if tx == nil {
		return nil, nil, errors.NewProcessingError("[ClearParentRefs][%s] store returned no tx, cannot unspend inputs", txHash.String())
	}

	if err := RequireRecordedInputs(tx, txHash); err != nil {
		return nil, nil, err
	}

	spends, err := spendsToReverse(ctx, s, txHash, tx)
	if err != nil {
		return nil, nil, err
	}

	if !conflicting {
		return spends, nil, nil
	}

	removals := make([]ConflictingChildRemoval, 0, len(tx.Inputs))
	seen := make(map[chainhash.Hash]struct{}, len(tx.Inputs))

	for _, input := range tx.Inputs {
		parentHash := input.PreviousTxIDChainHash()
		if parentHash == nil {
			continue
		}

		if _, dup := seen[*parentHash]; dup {
			continue
		}

		seen[*parentHash] = struct{}{}
		removals = append(removals, ConflictingChildRemoval{ParentHash: parentHash, ChildHash: txHash})
	}

	return spends, removals, nil
}

// spendsToReverse builds the spends that undo tx's inputs. A store that unspends by outpoint gets them
// addressed by outpoint alone. Any other store needs each UTXO hash, so the parent outputs are read.
func spendsToReverse(ctx context.Context, s Store, txHash *chainhash.Hash, tx *bt.Tx) ([]*Spend, error) {
	if unspender, ok := As[OutpointUnspender](s); ok && unspender.UnspendsByOutpoint() {
		return GetSpendsOutpointOnly(tx)
	}

	if err := s.PreviousOutputsDecorate(ctx, tx); err != nil {
		return nil, errors.NewStorageError("[ClearParentRefs][%s] failed to decorate previous outputs", txHash.String(), err)
	}

	spends := make([]*Spend, 0, len(tx.Inputs))

	for i, input := range tx.Inputs {
		utxoHash, hashErr := util.UTXOHashFromInput(input)
		if hashErr != nil {
			return nil, errors.NewProcessingError("[ClearParentRefs][%s] failed to hash input %d", txHash.String(), i, hashErr)
		}

		spends = append(spends, &Spend{
			TxID:         input.PreviousTxIDChainHash(),
			Vout:         input.PreviousTxOutIndex,
			UTXOHash:     utxoHash,
			SpendingData: spendpkg.NewSpendingData(txHash, i),
		})
	}

	return spends, nil
}

// UnspendTolerantOfMissingParents unspends the outputs, skipping any whose parent is gone and any whose
// output the spending tx cannot have spent: a vout that does not exist or a UTXO hash that does not match.
// A store may run one Unspend call as one database transaction, so one of these would undo the unspends of
// the other parents in the same call. On such an error, it repeats one spend at a time.
func UnspendTolerantOfMissingParents(ctx context.Context, s SpendReverser, spends []*Spend) error {
	return unspendSkipping(ctx, s, spends, isNeverSpentErr)
}

// UnspendTolerantOfNotFound is UnspendTolerantOfMissingParents for a caller whose transaction did
// spend its inputs: it skips a parent or output that is gone, and returns a UTXO hash mismatch.
func UnspendTolerantOfNotFound(ctx context.Context, s SpendReverser, spends []*Spend) error {
	return unspendSkipping(ctx, s, spends, isNotFoundErr)
}

func unspendSkipping(ctx context.Context, s SpendReverser, spends []*Spend, skip func(error) bool) error {
	if len(spends) == 0 {
		return nil
	}

	err := s.Unspend(ctx, spends)
	if err == nil {
		return nil
	}

	if !skip(err) {
		return err
	}

	for _, spend := range spends {
		if err = s.Unspend(ctx, []*Spend{spend}); err != nil && !skip(err) {
			return err
		}
	}

	return nil
}

func isNotFoundErr(err error) bool {
	return errors.Is(err, errors.ErrTxNotFound) || errors.Is(err, errors.ErrNotFound)
}

func isNeverSpentErr(err error) bool {
	return isNotFoundErr(err) || errors.Is(err, errors.ErrUtxoHashMismatch)
}
