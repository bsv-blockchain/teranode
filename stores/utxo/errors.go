// Package utxo provides UTXO (Unspent Transaction Output) management for the BSV Blockchain Teranode implementation.
//
// The UTXO package implements functionality for tracking, managing, and validating Unspent Transaction
// Outputs within the BSV Blockchain. It provides comprehensive error handling for transaction
// validation scenarios including locktime enforcement, freeze management, and conflicting transaction
// detection.
//
// Error handling in this package follows a structured approach where domain-specific errors
// are created with appropriate context information to facilitate debugging and client feedback.
package utxo

import (
	"fmt"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
)

const (
	// isoFormat defines the ISO 8601 time format used for locktime error messages.
	// This format provides a standardized timestamp representation (ISO 8601) for error messages
	// related to time-based locktimes.
	isoFormat = "2006-01-02T15:04:05Z"
	// nilString is a constant representing a nil value in string form.
	// Used for string representation of nil values in error messages.
	nilString = "nil"
)

// NewErrLockTime creates a new transaction locktime error with context-specific messaging.
// It handles both block height-based and timestamp-based locktimes.
//
// The function differentiates between three locktime scenarios:
//  1. lockTime == 0: Simple locktime error with no time constraints
//  2. lockTime < 500,000,000: Timestamp-based locktime (Unix timestamp in seconds)
//  3. lockTime >= 500,000,000: Block height-based locktime
//
// The threshold of 500,000,000 is the standard Bitcoin protocol distinction between
// timestamp-based and block height-based locktimes.
//
// Parameters:
//   - lockTime: The locktime value to check against (block height or Unix timestamp)
//   - blockHeight: Current block height for comparison with height-based locktimes
//   - optionalErrs: Optional errors to include in the error context
//
// Returns:
//   - A formatted TxLockTimeError with appropriate context message that clearly
//     indicates why the transaction is locked and when it will become valid
func NewErrLockTime(lockTime uint32, blockHeight uint32, optionalErrs ...error) error {
	var errorString string

	switch {
	case lockTime == 0:
		errorString = "ErrLockTime"
	case lockTime < 500_000_000:
		// This is a timestamp based locktime
		spendableAt := time.Unix(int64(lockTime), 0)
		errorString = fmt.Sprintf("utxo is locked until %s", spendableAt.UTC().Format(isoFormat))
	default:
		errorString = fmt.Sprintf("utxo is locked until block %d (height check: %d)", lockTime, blockHeight)
	}

	return errors.NewTxLockTimeError(errorString)
}

// setMinedOnlyMissingKey is set to true in the data of the outermost error SetMinedMulti returns when
// every transaction it did not mark has no record (MarkSetMinedOnlyMissing).
const setMinedOnlyMissingKey = "set_mined_only_missing_records"

// MarkSetMinedOnlyMissing marks err, which SetMinedMulti is about to return, as reporting only
// transactions that have no record: every other transaction of the call was marked in full, its
// extra records' locked and creating cleared and its follow-up writes done. A store marks the error
// only then. An err that is not an *errors.Error is returned unmarked.
func MarkSetMinedOnlyMissing(err error) error {
	e, ok := err.(*errors.Error) //nolint:errorlint // the mark goes on the outermost error only
	if !ok {
		return err
	}

	e.SetData(setMinedOnlyMissingKey, true)

	return e
}

// SetMinedOnlyMissing reports whether err, as SetMinedMulti returned it, carries the mark of
// MarkSetMinedOnlyMissing on its outermost error. A mark further down the chain does not count: an
// error joined on top of a marked one is a failure the mark does not cover.
func SetMinedOnlyMissing(err error) bool {
	e, ok := err.(*errors.Error) //nolint:errorlint // only the outermost error carries the mark
	if !ok {
		return false
	}

	v, _ := e.GetData(setMinedOnlyMissingKey).(bool)

	return v
}
