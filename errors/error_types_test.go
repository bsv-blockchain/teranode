package errors

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNewUnknownError tests the NewUnknownError function to ensure it creates an error with the correct code and message.
func TestNewUnknownError(t *testing.T) {
	message := "test unknown error %s %d"
	params := []interface{}{"param1", 42}
	err := NewUnknownError(message, params...)

	assert.Equal(t, ERR_UNKNOWN, err.Code(), "error code should be ERR_UNKNOWN")
	assert.Equal(t, "test unknown error param1 42", err.Message(), "error message should match")

	// Adjusted test to reflect current behavior: Data is not set by NewUnknownError.
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewInvalidArgumentError tests the NewInvalidArgumentError function to ensure it creates an error with the correct code and message.
func TestNewInvalidArgumentError(t *testing.T) {
	message := "test invalid argument error %s %d"
	params := []interface{}{"param1", 42}
	err := NewInvalidArgumentError(message, params...)

	assert.Equal(t, ERR_INVALID_ARGUMENT, err.Code(), "error code should be ERR_INVALID_ARGUMENT")
	assert.Equal(t, "test invalid argument error param1 42", err.Message(), "error message should match")

	// Adjusted test to reflect current behavior: Data is not set by NewInvalidArgumentError.
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewThresholdExceededError tests the NewThresholdExceededError function to ensure it creates an error with the correct code and message.
func TestNewThresholdExceededError(t *testing.T) {
	message := "test threshold exceeded error %s %d"
	params := []interface{}{"param1", 42}
	err := NewThresholdExceededError(message, params...)

	assert.Equal(t, ERR_THRESHOLD_EXCEEDED, err.Code(), "error code should be ERR_THRESHOLD_EXCEEDED")
	assert.Equal(t, "test threshold exceeded error param1 42", err.Message(), "error message should match")

	// Adjusted test to reflect current behavior: Data is not set by NewThresholdExceededError.
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewTxPolicyError tests the NewTxPolicyError function to ensure it creates an error with the correct code and message.
func TestNewTxPolicyError(t *testing.T) {
	message := "test tx policy error %s %d"
	params := []interface{}{"param1", 42}
	err := NewTxPolicyError(message, params...)

	assert.Equal(t, ERR_TX_POLICY, err.Code(), "error code should be ERR_TX_POLICY")
	assert.Equal(t, "test tx policy error param1 42", err.Message(), "error message should match")

	// Adjusted test to reflect current behavior: Data is not set by NewTxPolicyError.
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewNotFoundError tests the NewNotFoundError function to ensure it creates an error with the correct code and message.
func TestNewNotFoundError(t *testing.T) {
	message := "test not found error %s %d"
	params := []interface{}{"param1", 42}
	err := NewNotFoundError(message, params...)

	assert.Equal(t, ERR_NOT_FOUND, err.Code(), "error code should be ERR_NOT_FOUND")
	assert.Equal(t, "test not found error param1 42", err.Message(), "error message should match")

	// Adjusted test to reflect current behavior: Data is not set by NewNotFoundError.
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewConfigurationError tests the NewConfigurationError function to ensure it creates an error with the correct code and message.
func TestNewConfigurationError(t *testing.T) {
	message := "test configuration error %s %d"
	params := []interface{}{"param1", 42}
	err := NewConfigurationError(message, params...)

	assert.Equal(t, ERR_CONFIGURATION, err.Code(), "error code should be ERR_CONFIGURATION")
	assert.Equal(t, "test configuration error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewContextCanceledError tests the NewContextCanceledError function to ensure it creates an error with the correct code and message.
func TestNewContextCanceledError(t *testing.T) {
	message := "test context canceled error %s %d"
	params := []interface{}{"param1", 42}
	err := NewContextCanceledError(message, params...)

	assert.Equal(t, ERR_CONTEXT_CANCELED, err.Code(), "error code should be ERR_CONTEXT_CANCELED")
	assert.Equal(t, "test context canceled error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewExternalError tests the NewExternalError function to ensure it creates an error with the correct code and message.
func TestNewExternalError(t *testing.T) {
	message := "test external error %s %d"
	params := []interface{}{"param1", 42}
	err := NewExternalError(message, params...)

	assert.Equal(t, ERR_EXTERNAL, err.Code(), "error code should be ERR_EXTERNAL")
	assert.Equal(t, "test external error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewBlockNotFoundError tests the NewBlockNotFoundError function to ensure it creates an error with the correct code and message.
func TestNewBlockNotFoundError(t *testing.T) {
	message := "test block not found error %s %d"
	params := []interface{}{"param1", 42}
	err := NewBlockNotFoundError(message, params...)

	assert.Equal(t, ERR_BLOCK_NOT_FOUND, err.Code(), "error code should be ERR_BLOCK_NOT_FOUND")
	assert.Equal(t, "test block not found error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewBlockParentNotMinedError tests the NewBlockParentNotMinedError function to ensure it creates an error with the correct code and message.
func TestNewBlockParentNotMinedError(t *testing.T) {
	message := "test block parent not mined error %s %d"
	params := []interface{}{"param1", 42}
	err := NewBlockParentNotMinedError(message, params...)

	assert.Equal(t, ERR_BLOCK_PARENT_NOT_MINED, err.Code(), "error code should be ERR_BLOCK_PARENT_NOT_MINED")
	assert.Equal(t, "test block parent not mined error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewBlockIncompleteError tests the NewBlockIncompleteError function to ensure it creates an error with the correct code and message.
func TestNewBlockIncompleteError(t *testing.T) {
	message := "test block incomplete error %s %d"
	params := []interface{}{"param1", 42}
	err := NewBlockIncompleteError(message, params...)

	assert.Equal(t, ERR_BLOCK_INCOMPLETE, err.Code(), "error code should be ERR_BLOCK_INCOMPLETE")
	assert.Equal(t, "test block incomplete error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestBlockIncompleteTransient verifies the transient-local variant keeps the
// ERR_BLOCK_INCOMPLETE code (so existing errors.Is retry checks still match) while being
// distinguishable via IsTransientBlockIncomplete, including through wrapping.
func TestBlockIncompleteTransient(t *testing.T) {
	transient := NewBlockIncompleteTransientError("transient %s", "state")

	// Same code: existing ErrBlockIncomplete retry/abort checks keep matching.
	require.Equal(t, ERR_BLOCK_INCOMPLETE, transient.Code(), "transient variant keeps the ERR_BLOCK_INCOMPLETE code")
	require.True(t, Is(transient, ErrBlockIncomplete), "transient variant must still match ErrBlockIncomplete")
	require.True(t, IsTransientBlockIncomplete(transient), "transient variant must be detected as transient-local")

	// A plain incomplete error is peer-attributable, not transient-local.
	plain := NewBlockIncompleteError("plain incomplete")
	require.True(t, Is(plain, ErrBlockIncomplete))
	require.False(t, IsTransientBlockIncomplete(plain), "plain incomplete must not be flagged transient-local")

	// The marker is still found when the transient error is wrapped by an outer *Error.
	wrapped := NewProcessingError("outer wrap", transient)
	require.True(t, Is(wrapped, ErrBlockIncomplete), "wrapped transient must still match ErrBlockIncomplete")
	require.True(t, IsTransientBlockIncomplete(wrapped), "wrapped transient must still be detected as transient-local")

	// Unrelated errors and nil are never transient-local.
	require.False(t, IsTransientBlockIncomplete(NewBlockInvalidError("invalid")))
	require.False(t, IsTransientBlockIncomplete(nil))
}

// TestNewBlockInvalidError tests the NewBlockInvalidError function to ensure it creates an error with the correct code and message.
func TestNewBlockInvalidError(t *testing.T) {
	message := "test block invalid error %s %d"
	params := []interface{}{"param1", 42}
	err := NewBlockInvalidError(message, params...)

	assert.Equal(t, ERR_BLOCK_INVALID, err.Code(), "error code should be ERR_BLOCK_INVALID")
	assert.Equal(t, "test block invalid error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewBlockExistsError tests the NewBlockExistsError function to ensure it creates an error with the correct code and message.
func TestNewBlockExistsError(t *testing.T) {
	message := "test block exists error %s %d"
	params := []interface{}{"param1", 42}
	err := NewBlockExistsError(message, params...)

	assert.Equal(t, ERR_BLOCK_EXISTS, err.Code(), "error code should be ERR_BLOCK_EXISTS")
	assert.Equal(t, "test block exists error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewBlockIDOrderError checks the constructor carries its own code, so Is matches it and
// no other refusal, and that the code stays in the block category and out of the malicious bucket.
func TestNewBlockIDOrderError(t *testing.T) {
	err := NewBlockIDOrderError("block %s id %d is not above parent id %d", "aa", 5, 7)

	require.Equal(t, ERR_BLOCK_ID_ORDER, err.Code())
	require.Equal(t, "block aa id 5 is not above parent id 7", err.Message())
	require.True(t, Is(NewStorageError("store block", err), ErrBlockIDOrder), "the code must be found through a wrapper")
	require.False(t, Is(NewInvalidArgumentError("x"), ErrBlockIDOrder), "an unrelated refusal must not match")
	require.False(t, Is(err, ErrInvalidArgument))
	require.Equal(t, "BLOCK_ID_ORDER", ERR_BLOCK_ID_ORDER.String())
	require.Equal(t, "block", errorCodeCategory(ERR_BLOCK_ID_ORDER))

	unfinished := NewBlockQuickValidationUnfinishedError("block %s holds reservation %d", "aa", 5)
	require.Equal(t, ERR_BLOCK_QUICK_VALIDATION_UNFINISHED, unfinished.Code())
	require.Equal(t, "block aa holds reservation 5", unfinished.Message())
	require.True(t, Is(NewStorageError("store block", unfinished), ErrBlockQuickValidationUnfinished), "the code must be found through a wrapper")
	require.False(t, Is(err, ErrBlockQuickValidationUnfinished), "the id-order refusal must not match")
	require.Equal(t, "block", errorCodeCategory(ERR_BLOCK_QUICK_VALIDATION_UNFINISHED))
	require.False(t, IsMaliciousResponseError(err), "an id-order refusal is never a verdict on a peer")
}

// TestNewBlockError tests the NewBlockError function to ensure it creates an error with the correct code and message.
func TestNewBlockError(t *testing.T) {
	message := "test block error %s %d"
	params := []interface{}{"param1", 42}
	err := NewBlockError(message, params...)

	assert.Equal(t, ERR_BLOCK_ERROR, err.Code(), "error code should be ERR_BLOCK_ERROR")
	assert.Equal(t, "test block error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewSubtreeNotFoundError tests the NewSubtreeNotFoundError function to ensure it creates an error with the correct code and message.
func TestNewSubtreeNotFoundError(t *testing.T) {
	message := "test subtree not found error %s %d"
	params := []interface{}{"param1", 42}
	err := NewSubtreeNotFoundError(message, params...)

	assert.Equal(t, ERR_SUBTREE_NOT_FOUND, err.Code(), "error code should be ERR_SUBTREE_NOT_FOUND")
	assert.Equal(t, "test subtree not found error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewSubtreeInvalidError tests the NewSubtreeInvalidError function to ensure it creates an error with the correct code and message.
func TestNewSubtreeInvalidError(t *testing.T) {
	message := "test subtree invalid error %s %d"
	params := []interface{}{"param1", 42}
	err := NewSubtreeInvalidError(message, params...)

	assert.Equal(t, ERR_SUBTREE_INVALID, err.Code(), "error code should be ERR_SUBTREE_INVALID")
	assert.Equal(t, "test subtree invalid error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewSubtreeError tests the NewSubtreeError function to ensure it creates an error with the correct code and message.
func TestNewSubtreeError(t *testing.T) {
	message := "test subtree error %s %d"
	params := []interface{}{"param1", 42}
	err := NewSubtreeError(message, params...)

	assert.Equal(t, ERR_SUBTREE_ERROR, err.Code(), "error code should be ERR_SUBTREE_ERROR")
	assert.Equal(t, "test subtree error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewTxNotFoundError tests the NewTxNotFoundError function to ensure it creates an error with the correct code and message.
func TestNewTxNotFoundError(t *testing.T) {
	message := "test tx not found error %s %d"
	params := []interface{}{"param1", 42}
	err := NewTxNotFoundError(message, params...)

	assert.Equal(t, ERR_TX_NOT_FOUND, err.Code(), "error code should be ERR_TX_NOT_FOUND")
	assert.Equal(t, "test tx not found error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewTxInvalidDoubleSpendError tests the NewTxInvalidDoubleSpendError function to ensure it creates an error with the correct code and message.
func TestNewTxInvalidDoubleSpendError(t *testing.T) {
	message := "test tx invalid double spend error %s %d"
	params := []interface{}{"param1", 42}
	err := NewTxInvalidDoubleSpendError(message, params...)

	assert.Equal(t, ERR_TX_INVALID_DOUBLE_SPEND, err.Code(), "error code should be ERR_TX_INVALID_DOUBLE_SPEND")
	assert.Equal(t, "test tx invalid double spend error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewTxExistsError tests the NewTxExistsError function to ensure it creates an error with the correct code and message.
func TestNewTxExistsError(t *testing.T) {
	message := "test tx exists error %s %d"
	params := []interface{}{"param1", 42}
	err := NewTxExistsError(message, params...)

	assert.Equal(t, ERR_TX_EXISTS, err.Code(), "error code should be ERR_TX_EXISTS")
	assert.Equal(t, "test tx exists error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewTxMissingParentError tests the NewTxMissingParentError function to ensure it creates an error with the correct code and message.
func TestNewTxMissingParentError(t *testing.T) {
	message := "test tx missing parent error %s %d"
	params := []interface{}{"param1", 42}
	err := NewTxMissingParentError(message, params...)

	assert.Equal(t, ERR_TX_MISSING_PARENT, err.Code(), "error code should be ERR_TX_MISSING_PARENT")
	assert.Equal(t, "test tx missing parent error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewTxLockTimeError tests the NewTxLockTimeError function to ensure it creates an error with the correct code and message.
func TestNewTxLockTimeError(t *testing.T) {
	message := "test tx lock time error %s %d"
	params := []interface{}{"param1", 42}
	err := NewTxLockTimeError(message, params...)

	assert.Equal(t, ERR_TX_LOCK_TIME, err.Code(), "error code should be ERR_TX_LOCK_TIME")
	assert.Equal(t, "test tx lock time error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewTxConflictingError tests the NewTxConflictingError function to ensure it creates an error with the correct code and message.
func TestNewTxConflictingError(t *testing.T) {
	message := "test tx conflicting error %s %d"
	params := []interface{}{"param1", 42}
	err := NewTxConflictingError(message, params...)

	assert.Equal(t, ERR_TX_CONFLICTING, err.Code(), "error code should be ERR_TX_CONFLICTING")
	assert.Equal(t, "test tx conflicting error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewTxLockedError tests the NewTxLockedError function to ensure it creates an error with the correct code and message.
func TestNewTxLockedError(t *testing.T) {
	message := "test tx locked error %s %d"
	params := []interface{}{"param1", 42}
	err := NewTxLockedError(message, params...)

	assert.Equal(t, ERR_TX_LOCKED, err.Code(), "error code should be ERR_TX_LOCKED")
	assert.Equal(t, "test tx locked error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewTxCoinbaseImmatureError tests the NewTxCoinbaseImmatureError function to ensure it creates an error with the correct code and message.
func TestNewTxCoinbaseImmatureError(t *testing.T) {
	message := "test tx coinbase immature error %s %d"
	params := []interface{}{"param1", 42}
	err := NewTxCoinbaseImmatureError(message, params...)

	assert.Equal(t, ERR_TX_COINBASE_IMMATURE, err.Code(), "error code should be ERR_TX_COINBASE_IMMATURE")
	assert.Equal(t, "test tx coinbase immature error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewTxError tests the NewTxError function to ensure it creates an error with the correct code and message.
func TestNewTxError(t *testing.T) {
	message := "test tx error %s %d"
	params := []interface{}{"param1", 42}
	err := NewTxError(message, params...)

	assert.Equal(t, ERR_TX_ERROR, err.Code(), "error code should be ERR_TX_ERROR")
	assert.Equal(t, "test tx error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewServiceUnavailableError tests the NewServiceUnavailableError function to ensure it creates an error with the correct code and message.
func TestNewServiceUnavailableError(t *testing.T) {
	message := "test service unavailable error %s %d"
	params := []interface{}{"param1", 42}
	err := NewServiceUnavailableError(message, params...)

	assert.Equal(t, ERR_SERVICE_UNAVAILABLE, err.Code(), "error code should be ERR_SERVICE_UNAVAILABLE")
	assert.Equal(t, "test service unavailable error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewServiceNotStartedError tests the NewServiceNotStartedError function to ensure it creates an error with the correct code and message.
func TestNewServiceNotStartedError(t *testing.T) {
	message := "test service not started error %s %d"
	params := []interface{}{"param1", 42}
	err := NewServiceNotStartedError(message, params...)

	assert.Equal(t, ERR_SERVICE_NOT_STARTED, err.Code(), "error code should be ERR_SERVICE_NOT_STARTED")
	assert.Equal(t, "test service not started error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewServiceError tests the NewServiceError function to ensure it creates an error with the correct code and message.
func TestNewServiceError(t *testing.T) {
	message := "test service error %s %d"
	params := []interface{}{"param1", 42}
	err := NewServiceError(message, params...)

	assert.Equal(t, ERR_SERVICE_ERROR, err.Code(), "error code should be ERR_SERVICE_ERROR")
	assert.Equal(t, "test service error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewStorageUnavailableError tests the NewStorageUnavailableError function to ensure it creates an error with the correct code and message.
func TestNewStorageUnavailableError(t *testing.T) {
	message := "test storage unavailable error %s %d"
	params := []interface{}{"param1", 42}
	err := NewStorageUnavailableError(message, params...)

	assert.Equal(t, ERR_STORAGE_UNAVAILABLE, err.Code(), "error code should be ERR_STORAGE_UNAVAILABLE")
	assert.Equal(t, "test storage unavailable error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewStorageNotStartedError tests the NewStorageNotStartedError function to ensure it creates an error with the correct code and message.
func TestNewStorageNotStartedError(t *testing.T) {
	message := "test storage not started error %s %d"
	params := []interface{}{"param1", 42}
	err := NewStorageNotStartedError(message, params...)

	assert.Equal(t, ERR_STORAGE_NOT_STARTED, err.Code(), "error code should be ERR_STORAGE_NOT_STARTED")
	assert.Equal(t, "test storage not started error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewStorageError tests the NewStorageError function to ensure it creates an error with the correct code and message.
func TestNewStorageError(t *testing.T) {
	message := "test storage error %s %d"
	params := []interface{}{"param1", 42}
	err := NewStorageError(message, params...)

	assert.Equal(t, ERR_STORAGE_ERROR, err.Code(), "error code should be ERR_STORAGE_ERROR")
	assert.Equal(t, "test storage error param1 42", err.Message(), "error message should match")

	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewBlockCoinbaseMissingHeightError tests the NewBlockCoinbaseMissingHeightError function to ensure it creates an error with the correct code and message.
func TestNewBlockCoinbaseMissingHeightError(t *testing.T) {
	message := "test block coinbase missing height error %s %d"
	params := []interface{}{"param1", 42}
	err := NewBlockCoinbaseMissingHeightError(message, params...)

	assert.Equal(t, ERR_BLOCK_COINBASE_MISSING_HEIGHT, err.Code(), "error code should be ERR_BLOCK_COINBASE_MISSING_HEIGHT")
	assert.Equal(t, "test block coinbase missing height error param1 42", err.Message(), "error message should match")
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewBlockAssemblyResetError tests the NewBlockAssemblyResetError function to ensure it creates an error with the correct code and message.
func TestNewBlockAssemblyResetError(t *testing.T) {
	message := "test block assembly reset error %s %d"
	params := []interface{}{"param1", 42}
	err := NewBlockAssemblyResetError(message, params...)

	assert.Equal(t, ERR_BLOCK_ASSEMBLY_RESET, err.Code(), "error code should be ERR_BLOCK_ASSEMBLY_RESET")
	assert.Equal(t, "test block assembly reset error param1 42", err.Message(), "error message should match")
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewUtxoNonFinalError tests the NewUtxoNonFinalError function to ensure it creates an error with the correct code and message.
func TestNewUtxoNonFinalError(t *testing.T) {
	message := "test utxo non-final error %s %d"
	params := []interface{}{"param1", 42}
	err := NewUtxoNonFinalError(message, params...)

	assert.Equal(t, ERR_UTXO_NON_FINAL, err.Code(), "error code should be ERR_UTXO_NON_FINAL")
	assert.Equal(t, "test utxo non-final error param1 42", err.Message(), "error message should match")
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewUtxoFrozenError tests the NewUtxoFrozenError function to ensure it creates an error with the correct code and message.
func TestNewUtxoFrozenError(t *testing.T) {
	message := "test utxo frozen error %s %d"
	params := []interface{}{"param1", 42}
	err := NewUtxoFrozenError(message, params...)

	assert.Equal(t, ERR_UTXO_FROZEN, err.Code(), "error code should be ERR_UTXO_FROZEN")
	assert.Equal(t, "test utxo frozen error param1 42", err.Message(), "error message should match")
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewStateInitializationError tests the NewStateInitializationError function to ensure it creates an error with the correct code and message.
func TestNewStateInitializationError(t *testing.T) {
	message := "test state initialization error %s %d"
	params := []interface{}{"param1", 42}
	err := NewStateInitializationError(message, params...)

	assert.Equal(t, ERR_STATE_INITIALIZATION, err.Code(), "error code should be ERR_STATE_INITIALIZATION")
	assert.Equal(t, "test state initialization error param1 42", err.Message(), "error message should match")
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewStateError tests the NewStateError function to ensure it creates an error with the correct code and message.
func TestNewStateError(t *testing.T) {
	message := "test state error %s %d"
	params := []interface{}{"param1", 42}
	err := NewStateError(message, params...)

	assert.Equal(t, ERR_STATE_ERROR, err.Code(), "error code should be ERR_STATE_ERROR")
	assert.Equal(t, "test state error param1 42", err.Message(), "error message should match")
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewBlobAlreadyExistsError tests the NewBlobAlreadyExistsError function to ensure it creates an error with the correct code and message.
func TestNewBlobAlreadyExistsError(t *testing.T) {
	message := "test blob already exists error %s %d"
	params := []interface{}{"param1", 42}
	err := NewBlobAlreadyExistsError(message, params...)

	assert.Equal(t, ERR_BLOB_EXISTS, err.Code(), "error code should be ERR_BLOB_EXISTS")
	assert.Equal(t, "test blob already exists error param1 42", err.Message(), "error message should match")
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewBlobNotFoundError tests the NewBlobNotFoundError function to ensure it creates an error with the correct code and message.
func TestNewBlobNotFoundError(t *testing.T) {
	message := "test blob not found error %s %d"
	params := []interface{}{"param1", 42}
	err := NewBlobNotFoundError(message, params...)

	assert.Equal(t, ERR_BLOB_NOT_FOUND, err.Code(), "error code should be ERR_BLOB_NOT_FOUND")
	assert.Equal(t, "test blob not found error param1 42", err.Message(), "error message should match")
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewBlobError tests the NewBlobError function to ensure it creates an error with the correct code and message.
func TestNewBlobError(t *testing.T) {
	message := "test blob error %s %d"
	params := []interface{}{"param1", 42}
	err := NewBlobError(message, params...)

	assert.Equal(t, ERR_BLOB_ERROR, err.Code(), "error code should be ERR_BLOB_ERROR")
	assert.Equal(t, "test blob error param1 42", err.Message(), "error message should match")
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewBlobCorruptError pins the blob-corrupt code and that IsBlobCorrupt finds it as the
// cause under a StorageError, the shape the file and S3 stores return for a bad header.
func TestNewBlobCorruptError(t *testing.T) {
	err := NewBlobCorruptError("test blob corrupt error %s %d", "param1", 42)

	assert.Equal(t, ERR_BLOB_CORRUPT, err.Code(), "error code should be ERR_BLOB_CORRUPT")
	assert.Equal(t, "test blob corrupt error param1 42", err.Message(), "error message should match")

	wrapped := NewStorageError("header unreadable", NewBlobCorruptError("bad magic"))
	assert.True(t, IsBlobCorrupt(wrapped), "the corrupt cause must be found under the StorageError")
	assert.True(t, Is(wrapped, ErrStorageError), "the StorageError must stay for existing callers")

	assert.False(t, IsBlobCorrupt(nil))
	assert.False(t, IsBlobCorrupt(NewStorageError("disk read failed")))
}

// TestNewBlobFooterSizeMismatchError tests the NewBlobFooterSizeMismatchError function to ensure it creates an error with the correct code and message.
func TestNewBlobFooterSizeMismatchError(t *testing.T) {
	message := "test blob footer size mismatch error %s %d"
	params := []interface{}{"param1", 42}
	err := NewBlobFooterSizeMismatchError(message, params...)

	assert.Equal(t, ERR_BLOB_FOOTER_SIZE_MISMATCH, err.Code(), "error code should be ERR_BLOB_FOOTER_SIZE_MISMATCH")
	assert.Equal(t, "test blob footer size mismatch error param1 42", err.Message(), "error message should match")
	assert.Nil(t, err.Data(), "error data should be nil when params are provided")
}

// TestNewBlockHeaderContextError pins the two properties that make this constructor work, both
// of which are invisible at the call site and both of which were wrong once already.
//
// It must satisfy TWO predicates at the same time: Is(err, ErrBlockHeaderContext), which the
// catchup classifier and the gRPC handler use to tell a local context failure from a peer or
// consensus one, and Is(err, ErrProcessing), which the pre-existing transient handling uses to
// keep it retryable. And the caller's cause has to survive: New() takes the LAST param as the
// wrapped error, so appending the ERR_PROCESSING tail to params — the obvious "simplification" —
// displaces the caller's error into a format argument and renders it as %!(EXTRA ...).
func TestNewBlockHeaderContextError(t *testing.T) {
	cause := NewProcessingError("header X does not follow Y")
	err := NewBlockHeaderContextError("[BLOCK][%s] window is not a linked chain", "abc", cause)

	require.Equal(t, ERR_BLOCK_HEADER_CONTEXT, err.Code())
	require.True(t, Is(err, ErrBlockHeaderContext), "the catchup classifier and gRPC handler match on this")
	require.True(t, Is(err, ErrProcessing), "existing retryable handling matches on this")
	require.False(t, Is(err, ErrBlockInvalid), "a bad header context is never a verdict on the block")

	// The caller's cause is wrapped, not formatted away.
	require.Contains(t, err.Error(), "does not follow", "the cause must survive as the wrapped error")
	require.NotContains(t, err.Error(), "%!", "a displaced cause renders as %!(EXTRA ...)")
	require.Contains(t, err.Error(), "abc", "the format argument is still applied")

	// The ERR_PROCESSING tail must be a fresh instance. SetWrappedErr and Join walk to the tail
	// and assign, so sharing the package-level singleton would let a later Join mutate it
	// process-wide. Assert it after a Join rather than at construction: at construction the
	// singleton's own wrappedErr is still nil either way, so the check passes even when the
	// constructor shares the global — it is the later append that does the damage.
	_ = Join(err, NewStorageError("later"))
	require.Nil(t, ErrProcessing.WrappedErr(), "the ErrProcessing global must never be mutated")

	// Works with no cause supplied at all.
	bare := NewBlockHeaderContextError("no cause here")
	require.True(t, Is(bare, ErrBlockHeaderContext))
	require.True(t, Is(bare, ErrProcessing))
	require.NotContains(t, bare.Error(), "%!")
}

// TestNewBlockHeaderContextError_DoesNotMutateACallerSuppliedSingleton pins the other half of the
// tail-attachment hazard, and the half that is easy to miss.
//
// SetWrappedErr assigns to the LAST *Error in the chain. When the caller supplies a cause, that
// last link is the caller's object — and every Err* in this package is a process-wide singleton,
// so NewBlockHeaderContextError("...", ErrServiceError) would write the ERR_PROCESSING tail into
// the global ErrServiceError itself, permanently. From then on Is(ErrServiceError, ErrProcessing)
// is true for every caller in the process, which silently widens the Is(err, ErrProcessing) gates
// this error kind exists to keep narrow.
//
// No current call site passes a singleton, so this is latent — which is exactly why it needs a
// test rather than a comment.
//
// Scope note: a LATER append reaching a caller-supplied singleton is a separate, pre-existing
// property of this package, not something this constructor introduced — Join(NewProcessingError(
// "x", ErrConfiguration), ...) writes into ErrConfiguration just the same, because New() puts the
// caller's object in the chain and Join assigns to whatever sits at the tail. That is worth its
// own issue and its own fix; what is pinned here is the part this error kind is responsible for,
// which is not doing the mutation itself at construction time.
func TestNewBlockHeaderContextError_DoesNotMutateACallerSuppliedSingleton(t *testing.T) {
	require.Nil(t, ErrServiceError.WrappedErr(), "precondition: the singleton starts clean")
	require.False(t, Is(ErrServiceError, ErrProcessing), "precondition: and unrelated to processing")

	err := NewBlockHeaderContextError("[BLOCK][%s] window is not anchored", "abc", ErrServiceError)

	require.Nil(t, ErrServiceError.WrappedErr(), "the caller's singleton must not gain a tail")
	require.False(t, Is(ErrServiceError, ErrProcessing), "and must not start matching ErrProcessing")

	// The error itself still has to satisfy both predicates and keep the caller's cause reachable.
	require.True(t, Is(err, ErrBlockHeaderContext))
	require.True(t, Is(err, ErrProcessing), "existing retryable handling matches on this")
	require.True(t, Is(err, ErrServiceError), "the caller's cause must stay reachable")
	require.NotContains(t, err.Error(), "%!")
}
