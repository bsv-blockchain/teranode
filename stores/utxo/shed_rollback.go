package utxo

import (
	"crypto/rand"

	"github.com/bsv-blockchain/teranode/errors"
)

// ShedRollbackStep is what one FinishShedRollback call did.
type ShedRollbackStep int

const (
	// ShedRollbackBusy: the record is absent, belongs to another attempt or is claimed by a live
	// holder. Nothing was done.
	ShedRollbackBusy ShedRollbackStep = iota
	// ShedRollbackReversed: the rollback was open. The spends were reversed, the files removed and
	// the record is now a hold.
	ShedRollbackReversed
	// ShedRollbackCleaned: the spends had already been reversed. The spends given were reversed too,
	// since a submission may have spent an input again, then the files were removed and the record is
	// now a hold.
	ShedRollbackCleaned
	// ShedRollbackFreed: the record was already a hold. The spends given were reversed under a claim
	// on it, and the claim was released.
	ShedRollbackFreed
)

const (
	// shedAttemptLength is one byte longer than the token of an ordinary create-first attempt, so no
	// such token can be taken for a shed one.
	shedAttemptLength = 17

	// shedAttemptMarker is the last byte of a shed token.
	shedAttemptMarker = 0x01
)

// NewShedAttempt returns a new token for the rollback of a shed transaction.
func NewShedAttempt() ([]byte, error) {
	attempt := make([]byte, shedAttemptLength)
	if _, err := rand.Read(attempt); err != nil {
		return nil, errors.NewProcessingError("failed to generate the shed rollback token", err)
	}

	attempt[shedAttemptLength-1] = shedAttemptMarker

	return attempt, nil
}

// IsShedAttempt reports whether attempt is the token of a shed rollback.
func IsShedAttempt(attempt []byte) bool {
	return len(attempt) == shedAttemptLength && attempt[shedAttemptLength-1] == shedAttemptMarker
}
