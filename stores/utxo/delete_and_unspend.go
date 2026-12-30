package utxo

import (
	"context"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
)

// UnwindOutcome names where DeleteCompleteAndUnspend stopped, so its caller can count and log each
// case on its own.
type UnwindOutcome int

const (
	// UnwindResidue: the delete failed after the master record was gone, and the spends were then
	// reversed. Only what the cascade did not reach can remain: orphan pagination records, locked
	// until a create of the same transaction adopts them, and an external blob.
	UnwindResidue UnwindOutcome = iota + 1
	// UnwindDeleteFailed: nothing was reversed. In the stepwise form the delete reported an error and
	// a record is readable, possibly one recreated after the delete; a store that unwinds in one
	// transaction rolled the whole call back.
	UnwindDeleteFailed
	// UnwindRecordSurvived: the delete reported success but the record is still readable. Nothing
	// was reversed.
	UnwindRecordSurvived
	// UnwindDeleteUnverified: nothing could establish whether the record is gone. Nothing was
	// reversed, except after a failed commit by a store that unwinds in one transaction, where the
	// reversal may or may not have landed.
	UnwindDeleteUnverified
	// UnwindReappeared: the record was gone after the delete and readable again before the spends
	// were reversed. Nothing was reversed.
	UnwindReappeared
	// UnwindUnownedRecord: the submission created nothing and the store holds a record of the
	// transaction, which belongs to another submission, or (utxoset) the journal recorded a spend to
	// restore at least half the retention below the store's height. Nothing was reversed.
	UnwindUnownedRecord
	// UnwindAbsenceUnverified: nothing could establish that the store holds no record of the
	// transaction before the spends were reversed. Nothing was reversed, except after a failed
	// commit by a store that unwinds in one transaction, where the reversal may or may not have
	// landed.
	UnwindAbsenceUnverified
	// UnwindUnspendFailed: the record is gone, or was never created, and reversing the spends failed.
	// On a store that claims a record before it removes it, the record is instead left rolling back,
	// and a later sweep or create of the transaction finishes it.
	UnwindUnspendFailed
	// UnwindRefused: a block check marked the transaction, a child spent one of its outputs, or it is
	// no longer locked and unmined. Nothing was written.
	UnwindRefused
	// UnwindKeptLarge: the record has pagination records, so a store that cannot claim them with it
	// left it in place, or the transaction has more inputs than one claim can free. Nothing was
	// written.
	UnwindKeptLarge
)

// UnwindError is the error DeleteCompleteAndUnspend returns.
type UnwindError struct {
	Outcome UnwindOutcome
	// DeleteErr is the delete's own failure, when the delete failed.
	DeleteErr error
	// Err is the failure the call reports.
	Err error
}

func (e *UnwindError) Error() string { return e.Err.Error() }

func (e *UnwindError) Unwrap() error { return e.Err }

// AsUnwindError returns the *UnwindError in err's chain. teranode's errors.As searches only from
// the first *errors.Error in a chain once that error wraps another, so it misses an UnwindError
// outside it; this walks the chain itself.
func AsUnwindError(err error) (*UnwindError, bool) {
	for err != nil {
		if unwindErr, ok := err.(*UnwindError); ok {
			return unwindErr, true
		}

		wrapper, ok := err.(interface{ Unwrap() error })
		if !ok {
			return nil, false
		}

		err = wrapper.Unwrap()
	}

	return nil, false
}

// UnwindVerifyAttempts is how many reads DeleteCompleteThenUnspend makes before it treats a read
// that keeps failing as inconclusive.
const UnwindVerifyAttempts = 3

// unwindVerifyBackoff is the pause between those reads.
const unwindVerifyBackoff = 5 * time.Millisecond

// DeleteCompleteThenUnspend is DeleteCompleteAndUnspend for a store that cannot delete a record and
// reverse spends in one write: DeleteComplete, a read that proves the record gone, a second read
// just before the reversal that proves it has not come back, then Unspend. With created false only
// the second read and the reversal run.
//
// The delete comes first because a record whose inputs are free can be mined beside a competing
// spend of those inputs, while inputs left spent by a deleted record are only unspendable until an
// operator frees them. For the same reason every read that is not conclusive stops the call before
// the reversal. Between the second read and the reversal a create of the same transaction can still
// land; nothing here serialises against it.
func DeleteCompleteThenUnspend(ctx context.Context, s Store, hash *chainhash.Hash, spends []*Spend, created bool) error {
	var deleteErr error

	if created {
		deleteErr = s.DeleteComplete(ctx, hash)

		// The read runs even after a failed delete: a cascade that failed after removing the master
		// leaves only locked orphan pagination records and an external blob, so a read that finds no
		// record lets the reversal go on.
		// A record it finds stops the call, whether the delete touched nothing or a create brought
		// the record back.
		gone, verifyErr := recordGone(ctx, s, hash)

		switch {
		case gone:
		case verifyErr == nil && deleteErr != nil:
			return &UnwindError{Outcome: UnwindDeleteFailed, DeleteErr: deleteErr, Err: deleteErr}
		case verifyErr == nil:
			return &UnwindError{Outcome: UnwindRecordSurvived,
				Err: errors.NewProcessingError("[DeleteCompleteThenUnspend][%s] record survived a successful delete", hash)}
		default:
			return &UnwindError{Outcome: UnwindDeleteUnverified, DeleteErr: deleteErr, Err: verifyErr}
		}
	}

	if len(spends) == 0 {
		return residue(deleteErr)
	}

	gone, verifyErr := recordGone(ctx, s, hash)

	switch {
	case gone:
	case verifyErr == nil && created:
		return &UnwindError{Outcome: UnwindReappeared, DeleteErr: deleteErr,
			Err: errors.NewProcessingError("[DeleteCompleteThenUnspend][%s] record reappeared before unspend", hash)}
	case verifyErr == nil:
		return &UnwindError{Outcome: UnwindUnownedRecord,
			Err: errors.NewProcessingError("[DeleteCompleteThenUnspend][%s] record present on the spend-only shape", hash)}
	default:
		return &UnwindError{Outcome: UnwindAbsenceUnverified, DeleteErr: deleteErr, Err: verifyErr}
	}

	if err := s.Unspend(ctx, spends); err != nil {
		return &UnwindError{Outcome: UnwindUnspendFailed, DeleteErr: deleteErr, Err: err}
	}

	return residue(deleteErr)
}

// residue is the result of an unwind whose spends were reversed: nil, or UnwindResidue when the
// delete had failed after the master record was gone.
func residue(deleteErr error) error {
	if deleteErr == nil {
		return nil
	}

	return &UnwindError{Outcome: UnwindResidue, DeleteErr: deleteErr, Err: deleteErr}
}

// recordGone reports whether the record of hash is provably gone, retrying a failed read up to
// UnwindVerifyAttempts times.
//
//	(true, nil)    ErrTxNotFound: provably gone.
//	(false, nil)   the record is readable. Conclusive, so it is not retried.
//	(false, err)   inconclusive after every attempt.
func recordGone(ctx context.Context, s Store, hash *chainhash.Hash) (bool, error) {
	var lastErr error

	for attempt := 0; attempt < UnwindVerifyAttempts; attempt++ {
		if attempt > 0 {
			timer := time.NewTimer(unwindVerifyBackoff)

			select {
			case <-ctx.Done():
				timer.Stop()

				return false, ctx.Err()
			case <-timer.C:
			}
		}

		err := s.GetMeta(ctx, hash, &meta.Data{})

		switch {
		case err == nil:
			return false, nil
		case errors.Is(err, errors.ErrTxNotFound):
			return true, nil
		default:
			lastErr = err
		}
	}

	return false, lastErr
}
