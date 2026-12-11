package errors

import stderrors "errors"

// Error type usage guidelines:
//
//	storage error -> error returned from processing a file on s3, aerospike.
//	service error -> error when performing an operation with one of the services, i.e., if it is using our GRPC of one of our services, error when
//	processing error -> error when manipulating data, i.e., when processing a block, a transaction, etc., inside the method/function.
var (
	ErrBlobAlreadyExists          = New(ERR_BLOB_EXISTS, "blob already exists")
	ErrBlobCorrupt                = New(ERR_BLOB_CORRUPT, "blob corrupt")
	ErrBlobError                  = New(ERR_BLOB_ERROR, "blob error")
	ErrBlobNotFound               = New(ERR_BLOB_NOT_FOUND, "blob not found")
	ErrBlockAssemblyReset         = New(ERR_BLOCK_ASSEMBLY_RESET, "block assembly reset")
	ErrBlockBodyMismatch          = New(ERR_BLOCK_BODY_MISMATCH, "the body is not the body its header commits to")
	ErrBlockCoinbaseMissingHeight = New(ERR_BLOCK_COINBASE_MISSING_HEIGHT, "the coinbase signature script doesn't have the block height")
	ErrBlockCorrupt               = New(ERR_BLOCK_CORRUPT, "block corrupt")
	ErrBlockPolicyDeclined        = New(ERR_BLOCK_POLICY_DECLINED, "block declined by local policy")
	ErrBlockError                 = New(ERR_BLOCK_ERROR, "block error")
	ErrBlockExists                = New(ERR_BLOCK_EXISTS, "block exists")
	ErrBlockIDOrder               = New(ERR_BLOCK_ID_ORDER, "block id is not above its parent's id")
	ErrBlockHeaderContext         = New(ERR_BLOCK_HEADER_CONTEXT, "block header context invalid")
	ErrBlockIncomplete            = New(ERR_BLOCK_INCOMPLETE, "block incomplete")
	ErrBlockInvalid               = New(ERR_BLOCK_INVALID, "block invalid")
	ErrBlockInvalidFormat         = New(ERR_BLOCK_INVALID_FORMAT, "block format is invalid")
	ErrBlockNotFound              = New(ERR_BLOCK_NOT_FOUND, "block not found")
	ErrBlockParentNotMined        = New(ERR_BLOCK_PARENT_NOT_MINED, "block parent not mined")
	ErrCatchupInProgress          = New(ERR_CATCHUP_IN_PROGRESS, "catchup in progress")
	ErrConfiguration              = New(ERR_CONFIGURATION, "configuration error")
	ErrContextCanceled            = New(ERR_CONTEXT_CANCELED, "context canceled")
	ErrError                      = New(ERR_ERROR, "generic error")
	ErrExternal                   = New(ERR_EXTERNAL, "external error")
	ErrInvalidArgument            = New(ERR_INVALID_ARGUMENT, "invalid argument")
	ErrInvalidIP                  = New(ERR_INVALID_IP, "invalid ip")
	ErrInvalidSubnet              = New(ERR_INVALID_SUBNET, "invalid subnet")
	ErrKafkaDecode                = New(ERR_KAFKA_DECODE_ERROR, "error decoding kafka message")
	ErrNotFound                   = New(ERR_NOT_FOUND, "not found")
	ErrProcessing                 = New(ERR_PROCESSING, "error processing")
	ErrServiceError               = New(ERR_SERVICE_ERROR, "service error")
	ErrServiceNotStarted          = New(ERR_SERVICE_NOT_STARTED, "service not started")
	ErrServiceUnavailable         = New(ERR_SERVICE_UNAVAILABLE, "service unavailable")
	ErrServiceRateLimited         = New(ERR_SERVICE_RATE_LIMITED, "service rate limited")
	ErrServiceNotReady            = New(ERR_SERVICE_NOT_READY, "service not ready")
	ErrFrozen                     = New(ERR_UTXO_FROZEN, "tx is frozen")
	ErrNonFinal                   = New(ERR_UTXO_NON_FINAL, "tx is non-final")
	ErrSpent                      = New(ERR_UTXO_SPENT, "utxo already spent")
	ErrUtxoHashMismatch           = New(ERR_UTXO_MISMATCH, "utxo hash mismatch")
	ErrUtxoInvalidSize            = New(ERR_UTXO_INVALID_SIZE, "utxo invalid size")
	ErrUtxoUnspent                = New(ERR_UTXO_UNSPENT, "utxo is unspent")
	ErrUtxoWalkLimitExceeded      = New(ERR_UTXO_WALK_LIMIT_EXCEEDED, "utxo walk limit exceeded")
	ErrUtxoSpendingTxPruned       = New(ERR_UTXO_SPENDING_TX_PRUNED, "spending transaction was pruned")
	ErrUtxoError                  = New(ERR_UTXO_ERROR, "utxo error")
	ErrStateError                 = New(ERR_STATE_ERROR, "error in state")
	ErrStateInitialization        = New(ERR_STATE_INITIALIZATION, "error initializing state")
	ErrStorageError               = New(ERR_STORAGE_ERROR, "storage error")
	ErrStorageNotStarted          = New(ERR_STORAGE_NOT_STARTED, "storage not started")
	ErrStorageUnavailable         = New(ERR_STORAGE_UNAVAILABLE, "storage unavailable")
	ErrSubtreeError               = New(ERR_SUBTREE_ERROR, "subtree error")
	ErrSubtreeExists              = New(ERR_SUBTREE_EXISTS, "subtree exists")
	ErrSubtreeInvalid             = New(ERR_SUBTREE_INVALID, "subtree invalid")
	ErrSubtreeInvalidFormat       = New(ERR_SUBTREE_INVALID_FORMAT, "subtree format is invalid")
	ErrSubtreeNotFound            = New(ERR_SUBTREE_NOT_FOUND, "subtree not found")
	ErrThresholdExceeded          = New(ERR_THRESHOLD_EXCEEDED, "threshold exceeded")
	ErrTxCoinbaseImmature         = New(ERR_TX_COINBASE_IMMATURE, "coinbase is not spendable yet")
	ErrTxConflicting              = New(ERR_TX_CONFLICTING, "tx conflicting")
	ErrTxRejectedConflicting      = New(ERR_TX_REJECTED_CONFLICTING, "tx rejected as conflicting")
	ErrTxError                    = New(ERR_TX_ERROR, "tx error")
	ErrTxExists                   = New(ERR_TX_EXISTS, "tx already exists")
	ErrTxInvalid                  = New(ERR_TX_INVALID, "tx invalid")
	ErrTxInvalidDoubleSpend       = New(ERR_TX_INVALID_DOUBLE_SPEND, "tx invalid double spend")
	ErrTxLockTime                 = New(ERR_TX_LOCK_TIME, "Bad tx lock time")
	ErrTxMissingParent            = New(ERR_TX_MISSING_PARENT, "missing parent tx")
	ErrTxNotFound                 = New(ERR_TX_NOT_FOUND, "tx not found")
	ErrTxPolicy                   = New(ERR_TX_POLICY, "tx policy error")
	ErrTxLocked                   = New(ERR_TX_LOCKED, "tx locked")
	ErrTxCreating                 = New(ERR_TX_CREATING, "tx creating")
	ErrTxUnlockFailed             = New(ERR_TX_UNLOCK_FAILED, "tx unlock failed")
	ErrUnknown                    = New(ERR_UNKNOWN, "unknown error")
	ErrNetworkError               = New(ERR_NETWORK_ERROR, "network error")
	ErrNetworkTimeout             = New(ERR_NETWORK_TIMEOUT, "network timeout")
	ErrNetworkConnectionRefused   = New(ERR_NETWORK_CONNECTION_REFUSED, "network connection refused")
	ErrNetworkInvalidResponse     = New(ERR_NETWORK_INVALID_RESPONSE, "network invalid response")
	ErrNetworkPeerMalicious       = New(ERR_NETWORK_PEER_MALICIOUS, "network peer malicious")
)

// NewUnknownError creates a new error with the unknown error code.
func NewUnknownError(message string, params ...interface{}) *Error {
	return New(ERR_UNKNOWN, message, params...)
}

func NewInvalidArgumentError(message string, params ...interface{}) *Error {
	return New(ERR_INVALID_ARGUMENT, message, params...)
}

// NewThresholdExceededError creates a new error with the threshold exceeded error code.
func NewThresholdExceededError(message string, params ...interface{}) *Error {
	return New(ERR_THRESHOLD_EXCEEDED, message, params...)
}

// NewTxPolicyError creates a new error with the transaction policy error code.
func NewTxPolicyError(message string, params ...interface{}) *Error {
	return New(ERR_TX_POLICY, message, params...)
}

// NewNotFoundError creates a new error with the not found error code.
func NewNotFoundError(message string, params ...interface{}) *Error {
	return New(ERR_NOT_FOUND, message, params...)
}

// NewProcessingError creates a new error with the processing error code.
func NewProcessingError(message string, params ...interface{}) *Error {
	return New(ERR_PROCESSING, message, params...)
}

// NewBlockHeaderContextError creates a new error for a block whose header could not be evaluated
// because the CHAIN CONTEXT supplied alongside it was wrong — the parent-header run was not
// anchored at the block's parent, was not a linked chain, or was too short to hold the
// median-time-past window. It says nothing about the block itself, so it must never be turned
// into a block-invalid verdict or charged to the peer that served the block.
//
// It wraps ErrProcessing so the existing transient/infrastructure handling (which matches on
// ErrProcessing) keeps treating it as retryable, while callers that need to distinguish a local
// context failure from a generic processing error can match this code specifically.
func NewBlockHeaderContextError(message string, params ...interface{}) *Error {
	// New() takes the LAST param as the wrapped cause, so the ErrProcessing tail cannot be
	// appended to params — that would displace a caller-supplied cause into a format argument
	// and render it as %!(EXTRA ...). Build the error first so the caller's cause is wrapped
	// normally, then attach the tail. The tail is a fresh instance, never the ErrProcessing
	// singleton: SetWrappedErr and Join walk to the tail and assign, so sharing the global
	// would let a later Join mutate process-wide state.
	e := New(ERR_BLOCK_HEADER_CONTEXT, message, params...)
	tail := New(ERR_PROCESSING, "error processing")

	// Attaching the tail with SetWrappedErr is only safe when nothing is wrapped yet, because it
	// assigns to the LAST *Error in the chain — which, when the caller supplied a cause, is the
	// caller's own object. Every Err* here is a process-wide singleton, so
	// NewBlockHeaderContextError("...", ErrServiceError) would write this tail into the global
	// ErrServiceError permanently, making Is(ErrServiceError, ErrProcessing) true for every
	// caller in the process. Splice the tail in above the caller's cause instead: the cause stays
	// reachable, both predicates still hold, and no object we do not own is touched.
	if e.wrappedErr == nil {
		e.SetWrappedErr(tail)

		return e
	}

	tail.wrappedErr = e.wrappedErr
	e.wrappedErr = tail

	return e
}

// NewConfigurationError creates a new error with the configuration error code.
func NewConfigurationError(message string, params ...interface{}) *Error {
	return New(ERR_CONFIGURATION, message, params...)
}

// NewContextCanceledError creates a new error with the context canceled error code.
func NewContextCanceledError(message string, params ...interface{}) *Error {
	return New(ERR_CONTEXT_CANCELED, message, params...)
}

// NewExternalError creates a new error with the external error code.
func NewExternalError(message string, params ...interface{}) *Error {
	return New(ERR_EXTERNAL, message, params...)
}

// NewError creates a new error with the generic error code.
func NewError(message string, params ...interface{}) *Error {
	return New(ERR_ERROR, message, params...)
}

// NewBlockNotFoundError creates a new error with the block not found error code.
func NewBlockNotFoundError(message string, params ...interface{}) *Error {
	return New(ERR_BLOCK_NOT_FOUND, message, params...)
}

// NewBlockParentNotMinedError creates a new error with the block parent not mined error code.
func NewBlockParentNotMinedError(message string, params ...interface{}) *Error {
	return New(ERR_BLOCK_PARENT_NOT_MINED, message, params...)
}

// NewBlockIncompleteError creates a new error for blocks with missing data (e.g. no coinbase from seeded peers).
func NewBlockIncompleteError(message string, params ...interface{}) *Error {
	return New(ERR_BLOCK_INCOMPLETE, message, params...)
}

const (
	incompleteKindDataKey        = "block_incomplete_kind"
	incompleteKindTransientLocal = "transient_local"
)

// NewBlockIncompleteTransientError builds a block-incomplete error attributable to a
// local, transient missing-data condition (e.g. a not-yet-absorbed parent during catchup
// ordering), NOT to the serving peer. It keeps the ERR_BLOCK_INCOMPLETE code so existing
// errors.Is retry/abort checks keep working unchanged, but IsTransientBlockIncomplete
// reports true so callers can skip peer-reputation penalties for it.
func NewBlockIncompleteTransientError(message string, params ...interface{}) *Error {
	e := New(ERR_BLOCK_INCOMPLETE, message, params...)
	e.SetData(incompleteKindDataKey, incompleteKindTransientLocal)
	return e
}

// IsTransientBlockIncomplete reports whether err (or anything it wraps) is a
// block-incomplete error marked transient-local rather than peer-attributable.
// stderrors.As locates the next *Error link (walking through any foreign wrappers); Unwrap
// then advances past each checked link so every *Error in the chain is inspected.
func IsTransientBlockIncomplete(err error) bool {
	for cur := err; cur != nil; {
		var e *Error
		if !stderrors.As(cur, &e) {
			return false
		}
		if v := e.GetData(incompleteKindDataKey); v == incompleteKindTransientLocal {
			return true
		}
		cur = e.Unwrap()
	}
	return false
}

// NewBlockInvalidError creates a new error with the block invalid error code.
func NewBlockInvalidError(message string, params ...interface{}) *Error {
	return New(ERR_BLOCK_INVALID, message, params...)
}

// NewBlockCorruptError creates a new error for a block whose received body fails a
// body-derived check before the body is bound to its header (see bitcoin-sv/teranode#4692). A
// corrupt body is insufficient evidence to permanently condemn the block hash: it
// cannot distinguish an honestly-mined block corrupted in transit from an attacker's
// junk, so unlike NewBlockInvalidError it must NOT persist invalid=true. Callers
// re-download from another peer and strike the serving connection, mirroring svnode's
// CorruptionOrDoS stance (bitcoin-sv/src/consensus/validation.h). A dedicated code,
// not ERR_BLOCK_INVALID, so it never matches errors.Is(err, ErrBlockInvalid) on the
// poison paths (extends the transient-vs-invalid split from PR #1036 / a0790830b).
func NewBlockCorruptError(message string, params ...interface{}) *Error {
	return New(ERR_BLOCK_CORRUPT, message, sanitizeCorruptParams(params)...)
}

// sanitizeCorruptParams guards against a call site wrapping an invalid-classified cause
// into a corrupt error: New's trailing-error handling would chain it as wrappedErr, and
// since (*Error).Is walks that chain, the resulting corrupt error would also satisfy
// errors.Is(_, ErrBlockInvalid) and could slip past a poisoning branch that gates
// specifically on IsBlockCorrupt (bitcoin-sv/teranode#4692). No call site does this today;
// this is a runtime backstop for a programming error, not a condition to route around. Silent by
// design (this package does not otherwise log): it replaces the offending argument with a plain
// error carrying the same message text — New still wraps it (preserving the "cause -> message"
// rendering) but as a bare error rather than an *Error, so the resulting chain never carries
// ERR_BLOCK_INVALID.
//
// Never mutates the caller's slice: params is variadic, so a caller passing an existing slice
// via NewBlockCorruptError(msg, args...) still owns it. A substitution copies first, on the
// (expected-empty) slow path only.
func sanitizeCorruptParams(params []interface{}) []interface{} {
	var sanitized []interface{} // allocated lazily, only once a substitution is actually needed

	for i, p := range params {
		if err, ok := p.(error); ok && Is(err, ErrBlockInvalid) {
			if sanitized == nil {
				sanitized = make([]interface{}, len(params))
				copy(sanitized, params)
			}

			sanitized[i] = stderrors.New(err.Error())
		}
	}

	if sanitized != nil {
		return sanitized
	}

	return params
}

// NewBlockPolicyDeclinedError creates a new error for a block this node declined under its own
// local policy — an excessiveblocksize above the configured limit, say. It is a statement about
// this node's configuration, not about the block and not about the peer that served it: the rest
// of the network may well accept the block, so unlike NewBlockInvalidError it must NOT persist
// invalid=true (that would cascade to every descendant and fork this node off the chain), and
// unlike NewBlockCorruptError it must not charge the peer or spend the corrupt budget. A
// dedicated code, not ERR_BLOCK_ERROR, so callers can end the catch-up cycle on it without also
// ending it on the retryable "given up waiting on previous blocks" timeout, which keeps
// ERR_BLOCK_ERROR (bitcoin-sv/teranode#4692).
//
// No sanitizing wrapper is needed here: unlike NewBlockCorruptError this code carries no
// mutual-exclusion obligation against ERR_BLOCK_INVALID, it simply never matches it. And the
// rendered name "BLOCK_POLICY_DECLINED" contains none of IsMaliciousResponseError's substrings
// (invalid header, malformed, corrupt, attack, malicious, invalid format, protocol violation),
// so the substring fallback over the rendered text cannot mis-classify a decline as malicious —
// the trap ERR_BLOCK_CORRUPT fell into and needed an early-out for.
func NewBlockPolicyDeclinedError(message string, params ...interface{}) *Error {
	return New(ERR_BLOCK_POLICY_DECLINED, message, params...)
}

// NewBlockIDOrderError creates a new error for a block whose id is not above its parent's id.
// StoreBlock refuses such a block: the ancestry queries bound their walk by the gap between two
// ids, so a child stored below its parent would make them answer "not an ancestor" for a true
// ancestor. Callers match it with Is(err, ErrBlockIDOrder).
func NewBlockIDOrderError(message string, params ...interface{}) *Error {
	return New(ERR_BLOCK_ID_ORDER, message, params...)
}

// ErrBlockQuickValidationUnfinished is the code StoreBlock refuses a block stored without an id
// with, while an id reservation for its hash is visible, the block is not stored, and its height is
// at or below the highest checkpoint. Declared on its own so the aligned block above is left as it is.
var ErrBlockQuickValidationUnfinished = New(ERR_BLOCK_QUICK_VALIDATION_UNFINISHED, "the block's id is reserved and the block is not stored")

// NewBlockQuickValidationUnfinishedError creates a new error for a block stored without an id
// while an id reservation for its hash is visible and the block is not stored. Quick validation
// takes one before it writes the block's records, and the AssignBlockID RPC can take one for any
// hash. Callers match it with Is(err, ErrBlockQuickValidationUnfinished).
func NewBlockQuickValidationUnfinishedError(message string, params ...interface{}) *Error {
	return New(ERR_BLOCK_QUICK_VALIDATION_UNFINISHED, message, params...)
}

// IsBlockBodyMismatch reports whether err carries ERR_BLOCK_BODY_MISMATCH anywhere
// in its chain: a block body that was read to its declared end and cannot be the
// block its header names (wrong merkle root, duplicate transaction, no coinbase).
//
// The code is a marker, not a verdict of its own. The sites that raise it (the
// legacy pipeline sink and its stream builder and transaction stream,
// services/legacy/netsync) wrap ErrBlockBodyMismatch inside their
// NewBlockInvalidError, so the outermost code stays ERR_BLOCK_INVALID and every
// reader of that verdict is unchanged; this marker is what lets the legacy peer
// server tell those three refusals, which SV Node scores DoS(100), from every
// other invalid verdict, which it does not ban for. A delivery that ended early
// never carries it: those sites judge only a body that parsed to its end. The
// marker alone is not grounds for a ban: SV Node scores those three only after
// the message checksum passed, and the legacy streaming path cannot check that
// checksum yet (peer.BlockBodyRejectedError.ProvenBad).
func IsBlockBodyMismatch(err error) bool {
	if err == nil {
		return false
	}

	return Is(err, ErrBlockBodyMismatch)
}

// IsBlockCorrupt reports whether err (or anything it wraps, including across a gRPC
// boundary) is a block-corrupt error. Callers gate the re-download / peer-strike path
// on this and must check it BEFORE any generic ErrBlockInvalid handling so a corrupt
// body is never routed onto a poison path.
func IsBlockCorrupt(err error) bool {
	if err == nil {
		return false
	}

	return Is(err, ErrBlockCorrupt)
}

// NewBlockExistsError creates a new error with the block exists error code.
func NewBlockExistsError(message string, params ...interface{}) *Error {
	return New(ERR_BLOCK_EXISTS, message, params...)
}

// NewBlockError creates a new error with the block error code.
func NewBlockError(message string, params ...interface{}) *Error {
	return New(ERR_BLOCK_ERROR, message, params...)
}

// NewSubtreeNotFoundError creates a new error with the subtree not found error code.
func NewSubtreeNotFoundError(message string, params ...interface{}) *Error {
	return New(ERR_SUBTREE_NOT_FOUND, message, params...)
}

// NewSubtreeInvalidError creates a new error with the subtree invalid error code.
func NewSubtreeInvalidError(message string, params ...interface{}) *Error {
	return New(ERR_SUBTREE_INVALID, message, params...)
}

// NewSubtreeError creates a new error with the subtree error code.
func NewSubtreeError(message string, params ...interface{}) *Error {
	return New(ERR_SUBTREE_ERROR, message, params...)
}

// NewSubtreeExistsError creates a new error with the subtree exists error code.
func NewSubtreeExistsError(message string, params ...interface{}) *Error {
	return New(ERR_SUBTREE_EXISTS, message, params...)
}

// NewTxNotFoundError creates a new error with the transaction not found error code.
func NewTxNotFoundError(message string, params ...interface{}) *Error {
	return New(ERR_TX_NOT_FOUND, message, params...)
}

// NewTxInvalidError creates a new error with the transaction invalid error code.
func NewTxInvalidError(message string, params ...interface{}) *Error {
	return New(ERR_TX_INVALID, message, params...)
}

// NewTxInvalidDoubleSpendError creates a new error with the transaction invalid double spend error code.
func NewTxInvalidDoubleSpendError(message string, params ...interface{}) *Error {
	return New(ERR_TX_INVALID_DOUBLE_SPEND, message, params...)
}

// NewTxExistsError creates a new error with the transaction exists error code.
func NewTxExistsError(message string, params ...interface{}) *Error {
	return New(ERR_TX_EXISTS, message, params...)
}

// NewTxMissingParentError creates a new error with the transaction missing parent error code.
func NewTxMissingParentError(message string, params ...interface{}) *Error {
	return New(ERR_TX_MISSING_PARENT, message, params...)
}

// NewTxLockTimeError creates a new error with the transaction lock time error code.
func NewTxLockTimeError(message string, params ...interface{}) *Error {
	return New(ERR_TX_LOCK_TIME, message, params...)
}

// NewTxConflictingError creates a new error with the transaction conflicting error code.
func NewTxConflictingError(message string, params ...interface{}) *Error {
	return New(ERR_TX_CONFLICTING, message, params...)
}

// NewTxRejectedConflictingError creates a new error with the transaction rejected as
// conflicting error code: every input that failed to spend conflicts with an accepted tx.
func NewTxRejectedConflictingError(message string, params ...interface{}) *Error {
	return New(ERR_TX_REJECTED_CONFLICTING, message, params...)
}

// NewTxLockedError creates a new error with the transaction locked error code.
func NewTxLockedError(message string, params ...interface{}) *Error {
	return New(ERR_TX_LOCKED, message, params...)
}

// NewTxCreatingError creates a new error with the transaction creating error code.
func NewTxCreatingError(message string, params ...interface{}) *Error {
	return New(ERR_TX_CREATING, message, params...)
}

// NewTxUnlockFailedError creates a new error with the transaction unlock failed error code.
// It marks a transaction that was accepted, spent and created, but whose two-phase-commit
// unlock did not complete, so the record stays locked until it is mined.
func NewTxUnlockFailedError(message string, params ...interface{}) *Error {
	return New(ERR_TX_UNLOCK_FAILED, message, params...)
}

// NewTxCoinbaseImmatureError creates a new error with the transaction coinbase immature error code.
func NewTxCoinbaseImmatureError(message string, params ...interface{}) *Error {
	return New(ERR_TX_COINBASE_IMMATURE, message, params...)
}

// NewTxError creates a new error with the transaction error code.
func NewTxError(message string, params ...interface{}) *Error {
	return New(ERR_TX_ERROR, message, params...)
}

// NewServiceUnavailableError creates a new error with the service unavailable error code.
func NewServiceUnavailableError(message string, params ...interface{}) *Error {
	return New(ERR_SERVICE_UNAVAILABLE, message, params...)
}

// NewServiceRateLimitedError creates a new error with the service rate limited error code.
//
// This is a REMOTE admission decision: the server we called answered 429 because we
// exceeded its rate limit. It is deliberately distinct from ERR_SERVICE_UNAVAILABLE,
// which IsTransientLocalError treats as a fault in this node's own stack and which
// legacy block sync uses to decide whether to keep a delivering peer. A single 429 is
// not the peer's fault; retry with backoff.
func NewServiceRateLimitedError(message string, params ...interface{}) *Error {
	return New(ERR_SERVICE_RATE_LIMITED, message, params...)
}

// NewServiceNotReadyError creates a new error with the service not ready error code.
//
// The service is up but still loading state it needs, and refuses work it will
// accept shortly; nothing is broken. It is distinct from ERR_SERVICE_NOT_STARTED,
// whose producers report a service that failed to start, and from
// ERR_SERVICE_UNAVAILABLE, which callers treat as a fault. It carries no gRPC
// status of its own (codes.Internal), so it does not wake the client retry gate.
func NewServiceNotReadyError(message string, params ...interface{}) *Error {
	return New(ERR_SERVICE_NOT_READY, message, params...)
}

// NewServiceNotStartedError creates a new error with the service not started error code.
func NewServiceNotStartedError(message string, params ...interface{}) *Error {
	return New(ERR_SERVICE_NOT_STARTED, message, params...)
}

// NewServiceError creates a new error with the service error code.
func NewServiceError(message string, params ...interface{}) *Error {
	return New(ERR_SERVICE_ERROR, message, params...)
}

// NewStorageUnavailableError creates a new error with the storage-unavailable error code.
func NewStorageUnavailableError(message string, params ...interface{}) *Error {
	return New(ERR_STORAGE_UNAVAILABLE, message, params...)
}

// NewStorageNotStartedError creates a new error with the storage not started error code.
func NewStorageNotStartedError(message string, params ...interface{}) *Error {
	return New(ERR_STORAGE_NOT_STARTED, message, params...)
}

// NewStorageError creates a new error with the storage error code.
func NewStorageError(message string, params ...interface{}) *Error {
	return New(ERR_STORAGE_ERROR, message, params...)
}

// NewBlockCoinbaseMissingHeightError creates a new error with the block coinbase missing height error code.
func NewBlockCoinbaseMissingHeightError(message string, params ...interface{}) *Error {
	return New(ERR_BLOCK_COINBASE_MISSING_HEIGHT, message, params...)
}

// NewBlockAssemblyResetError creates a new error with the block assembly reset error code.
func NewBlockAssemblyResetError(message string, params ...interface{}) *Error {
	return New(ERR_BLOCK_ASSEMBLY_RESET, message, params...)
}

// NewUtxoNonFinalError creates a new error with the utxo non-final error code.
func NewUtxoNonFinalError(message string, params ...interface{}) *Error {
	return New(ERR_UTXO_NON_FINAL, message, params...)
}

// NewUtxoFrozenError creates a new error with the utxo frozen error code.
func NewUtxoFrozenError(message string, params ...interface{}) *Error {
	return New(ERR_UTXO_FROZEN, message, params...)
}

// NewUtxoHashMismatchError creates a new error with the utxo hash mismatch error code.
func NewUtxoHashMismatchError(message string, params ...interface{}) *Error {
	return New(ERR_UTXO_MISMATCH, message, params...)
}

// NewUtxoInvalidSize creates a new error with the utxo invalid size error code.
func NewUtxoInvalidSize(message string, params ...interface{}) *Error {
	return New(ERR_UTXO_INVALID_SIZE, message, params...)
}

// NewUtxoUnspentError creates a new error indicating the UTXO is unspent.
// Returned by Unspend when the caller's expected SpendingData does not match
// the stored value because the row is already cleared. Treated as idempotent
// success by retry-safe callers like validator.reverseSpends.
func NewUtxoUnspentError(message string, params ...interface{}) *Error {
	return New(ERR_UTXO_UNSPENT, message, params...)
}

// NewUtxoWalkLimitExceededError creates a new error indicating a UTXO
// descendant-graph walk exceeded its node budget. Fail-closed guard on the
// conflicting-children BFS (issue 1391): the walk is aborted deterministically
// instead of stalling for the lifetime of the request context. Deliberately
// distinct from ERR_THRESHOLD_EXCEEDED (missing-tx retry semantics) and never
// matched by ErrTxInvalid/ErrTxNotFound classification.
func NewUtxoWalkLimitExceededError(message string, params ...interface{}) *Error {
	return New(ERR_UTXO_WALK_LIMIT_EXCEEDED, message, params...)
}

// NewUtxoSpendingTxPrunedError creates a new error indicating that the
// transaction attempting to spend an output is one the pruner has already
// removed. It has two producers. In both stores, the output still names the
// transaction as its spender, the spend was recorded long enough ago to be
// history (utxo.IsHistoricalSpend), and the transaction has no record. In the
// Aerospike store it is also the answer to a deletedChildren marker the pruner
// wrote before spend heights were recorded (Lua INVALID_SPEND), which checks
// neither the height nor whether the transaction's record exists. Without this answer the spend would succeed as an
// idempotent re-spend and let the caller recreate the pruned transaction.
//
// It carries its own code rather than ERR_UTXO_ERROR because callers have to
// tell it apart from the generic utxo error: it is one of the rejections that
// must roll back the sibling spends of the same transaction (see
// utxo.IsSpendRollbackError / utxo.NeedsSpendRollback in
// stores/utxo/rollback_set.go).
func NewUtxoSpendingTxPrunedError(message string, params ...interface{}) *Error {
	return New(ERR_UTXO_SPENDING_TX_PRUNED, message, params...)
}

// NewUtxoError creates a new generic utxo error.
func NewUtxoError(message string, params ...interface{}) *Error {
	return New(ERR_UTXO_ERROR, message, params...)
}

// NewStateInitializationError creates a new error with the state initialization error code.
func NewStateInitializationError(message string, params ...interface{}) *Error {
	return New(ERR_STATE_INITIALIZATION, message, params...)
}

// NewCatchupInProgressError creates a new error with the catchup in progress error code.
func NewCatchupInProgressError(message string, params ...interface{}) *Error {
	return New(ERR_CATCHUP_IN_PROGRESS, message, params...)
}

// NewStateError creates a new error with the state error code.
func NewStateError(message string, params ...interface{}) *Error {
	return New(ERR_STATE_ERROR, message, params...)
}

// NewBlobAlreadyExistsError creates a new error with the blob already exists error code.
func NewBlobAlreadyExistsError(message string, params ...interface{}) *Error {
	return New(ERR_BLOB_EXISTS, message, params...)
}

// NewBlobNotFoundError creates a new error with the blob not found error code.
func NewBlobNotFoundError(message string, params ...interface{}) *Error {
	return New(ERR_BLOB_NOT_FOUND, message, params...)
}

// NewBlobError creates a new error with the blob error code.
func NewBlobError(message string, params ...interface{}) *Error {
	return New(ERR_BLOB_ERROR, message, params...)
}

// NewBlobCorruptError creates an error for a stored blob whose bytes are present but unusable,
// such as a missing, truncated or wrong-type header. Stores write blobs whole (temp file then
// rename, or a single S3 put), so such a blob stays broken and a retry of the same read cannot
// help. A store keeps its StorageError and adds this as the cause, so the StorageError and
// IsRetryableError checks are unchanged. The rendered message contains BLOB_CORRUPT, which the
// substring match in IsMaliciousResponseError catches, so a caller that must not retry checks
// IsBlobCorrupt first. Block validation's priority-queue worker does: it neither requeues a block
// that failed on one nor tries another source for it. Catchup and the legacy park do not check it
// yet; they treat it as a local storage fault and retry the block later.
func NewBlobCorruptError(message string, params ...interface{}) *Error {
	return New(ERR_BLOB_CORRUPT, message, params...)
}

// IsBlobCorrupt reports whether err, or anything it wraps, is a blob-corrupt error.
func IsBlobCorrupt(err error) bool {
	if err == nil {
		return false
	}

	return Is(err, ErrBlobCorrupt)
}

// NewBlobFooterSizeMismatchError creates a new error with the blob footer size mismatch error code.
func NewBlobFooterSizeMismatchError(message string, params ...interface{}) *Error {
	return New(ERR_BLOB_FOOTER_SIZE_MISMATCH, message, params...)
}

// NewNetworkError creates a new error with the network error code.
func NewNetworkError(message string, params ...interface{}) *Error {
	return New(ERR_NETWORK_ERROR, message, params...)
}

// NewNetworkTimeoutError creates a new error with the network timeout error code.
func NewNetworkTimeoutError(message string, params ...interface{}) *Error {
	return New(ERR_NETWORK_TIMEOUT, message, params...)
}

// NewNetworkConnectionRefusedError creates a new error with the network connection refused error code.
func NewNetworkConnectionRefusedError(message string, params ...interface{}) *Error {
	return New(ERR_NETWORK_CONNECTION_REFUSED, message, params...)
}

// NewNetworkInvalidResponseError creates a new error with the network invalid response error code.
func NewNetworkInvalidResponseError(message string, params ...interface{}) *Error {
	return New(ERR_NETWORK_INVALID_RESPONSE, message, params...)
}

// NewNetworkPeerMaliciousError creates a new error with the network peer malicious error code.
func NewNetworkPeerMaliciousError(message string, params ...interface{}) *Error {
	return New(ERR_NETWORK_PEER_MALICIOUS, message, params...)
}
