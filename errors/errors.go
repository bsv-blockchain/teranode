// Package errors provides a comprehensive framework for defining, handling, and propagating errors within the Teranode project.
//
// This package includes:
// - Custom error types with additional context, such as file, line, and function information.
// - Methods for wrapping and unwrapping errors to maintain error chains.
// - Integration with gRPC for error serialization and deserialization.
// - Support for structured error data to provide detailed information about specific error cases.
//
// The errors package is designed to enhance debugging and error reporting by providing rich contextual information.
// It is used throughout the Teranode project to ensure consistent error handling and propagation.
package errors

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
	"google.golang.org/protobuf/types/known/anypb"
)

// errCodeMsgFmt is the format string for error code and message: "NAME (code): message".
const errCodeMsgFmt = "%s (%d): %s"

// Error represents a custom error type with additional context.
type Error struct {
	code       ERR
	message    string
	file       string
	line       int
	function   string
	wrappedErr error
	data       ErrDataI
}

// Interface defines the methods that the Error type must implement to be compatible with the standard error interface.
type Interface interface {
	As(target interface{}) bool
	Code() ERR
	Data() ErrDataI
	Error() string
	Is(target error) bool
	Message() string
	Unwrap() error
	WrappedErr() error
}

// Error returns the string representation of the error.
func (e *Error) Error() string {
	// Error() can be called on wrapped errors, which can be nil, for example, predefined errors
	if e == nil {
		return "<nil>"
	}

	// Use strings.Builder for efficient string concatenation
	var b strings.Builder
	// Pre-allocate reasonable capacity to reduce allocations
	b.Grow(256)

	// Get data message if it exists
	dataMsg := ""
	if e.Data() != nil {
		dataMsg = e.data.Error()
	}

	// If the wrapped error is nil, return the error message without the wrapped error
	if e.WrappedErr() == nil {
		if dataMsg == "" {
			b.WriteString(e.code.String())
			b.WriteString(" (")
			b.WriteString(fmt.Sprint(int32(e.code)))
			b.WriteString("): ")
			b.WriteString(e.message)
		} else {
			// Special format when data but no wrapped error: just number
			b.WriteString(fmt.Sprint(int32(e.code)))
			b.WriteString(": ")
			b.WriteString(e.message)
			b.WriteString(" \"")
			b.WriteString(dataMsg)
			b.WriteString("\"")
		}
		return b.String()
	}

	// Has wrapped error - use full format with name
	b.WriteString(e.code.String())
	b.WriteString(" (")
	b.WriteString(fmt.Sprint(int32(e.code)))
	b.WriteString("): ")
	b.WriteString(e.message)

	// Add data message if present
	if dataMsg != "" {
		b.WriteString(" \"")
		b.WriteString(dataMsg)
		b.WriteString("\"")
	}

	// Add wrapped error chain - use iterative approach to avoid recursive Error() calls
	if e.wrappedErr != nil {
		b.WriteString(" -> ")
		// Limit chain depth to prevent excessive formatting
		depth := 0
		maxDepth := 20
		current := e.wrappedErr

		for current != nil && depth < maxDepth {
			if errPtr, ok := current.(*Error); ok {
				b.WriteString(errPtr.code.String())
				b.WriteString(" (")
				b.WriteString(fmt.Sprint(int32(errPtr.code)))
				b.WriteString("): ")
				b.WriteString(errPtr.message)

				if errPtr.Data() != nil {
					dataMsg := errPtr.data.Error()
					if dataMsg != "" {
						b.WriteString(" \"")
						b.WriteString(dataMsg)
						b.WriteString("\"")
					}
				}

				current = errPtr.wrappedErr
				if current != nil {
					b.WriteString(" -> ")
				}
			} else {
				// Non-Error type, use Error() method
				b.WriteString(current.Error())
				break
			}
			depth++
		}

		if depth >= maxDepth {
			b.WriteString("... (chain truncated at ")
			b.WriteString(fmt.Sprint(maxDepth))
			b.WriteString(" errors)")
		}
	}

	return b.String()
}

// maxIsChainDepth bounds the chain walk in (*Error).Is as insurance against a
// cycle that slipped past SetWrappedErr's guards. Far above any legitimate
// chain depth.
const maxIsChainDepth = 1 << 20

// Is reports whether any error in e's wrapped chain matches target's code.
//
// Implemented as a flat loop. The previous implementation recursed into the
// remaining chain at every level — and the stdlib errors.Is driver already
// invokes this method once per unwrap level — giving O(N²) reflection-based
// errors.As calls for an N-link chain. A mass spend failure on a
// high-input-count tx produced chains tens of thousands of links deep,
// turning a single errors.Is into CPU-hours (mainnet IBD stall, block 820116).
func (e *Error) Is(target error) bool {
	if e == nil || target == nil {
		return false
	}

	// Resolve the target *Error once, not per chain link.
	targetError, ok := target.(*Error)
	if !ok && !errors.As(target, &targetError) {
		// Target is not an *Error: fall back to substring matching on the
		// rendered message. Error() truncates the chain at a fixed depth, so
		// this stays bounded even for pathological chains.
		return strings.Contains(e.Error(), target.Error())
	}

	for cur, depth := e, 0; cur != nil && depth < maxIsChainDepth; depth++ {
		if cur.code == targetError.code {
			return true
		}

		if cur.wrappedErr == nil {
			return false
		}

		next, ok := cur.wrappedErr.(*Error)
		if !ok {
			// Non-*Error link: let errors.As dig through foreign wrappers to
			// the next *Error, mirroring the previous unwrap behaviour.
			if !errors.As(cur.wrappedErr, &next) {
				return false
			}
		}

		cur = next
	}

	return false
}

// As attempts to assign the error to the target if types are compatible.
func (e *Error) As(target interface{}) bool {
	if e == nil {
		return false
	}

	// Fast path for our own error type.
	if te, ok := target.(**Error); ok {
		*te = e
		return true
	}

	// Try the data payload (not reachable via Unwrap, so check it here).
	if err, ok := e.data.(error); ok {
		if as, ok := err.(interface{ As(interface{}) bool }); ok && as.As(target) {
			return true
		}
	}

	// Try wrapped error, but ONLY if it's not an *Error type.
	// If wrapped error is *Error, skip here - Go's errors.As will find it via Unwrap().
	// This prevents infinite recursion when *Error wraps *Error.
	if e.wrappedErr != nil {
		// Skip if wrapped error is *Error to avoid recursive loop
		if _, isError := e.wrappedErr.(*Error); !isError {
			if as, ok := e.wrappedErr.(interface{ As(interface{}) bool }); ok && as.As(target) {
				return true
			}
		}
	}

	return false
}

// SetWrappedErr sets the wrapped error in the error chain.
func (e *Error) SetWrappedErr(err error) {
	if e == nil || err == nil {
		return
	}

	// Prevent self-referencing
	if errPtr, ok := err.(*Error); ok && errPtr == e {
		return
	}

	// Check if adding err would create a cycle
	if errPtr, ok := err.(*Error); ok && errPtr.contains(e) {
		return
	}

	// find the last wrapper error in the chain and set the new error as the wrapped error
	var lastWrappedErr *Error

	lastErr := e

	for lastErr.wrappedErr != nil {
		// Fast path: direct *Error link, no reflection. Appending to an N-link
		// chain via errors.As cost O(N) reflection calls per append — O(N²) to
		// build a chain through repeated appends (the errors.Join loop shape).
		if next, ok := lastErr.wrappedErr.(*Error); ok {
			lastErr = next
			continue
		}

		if errors.As(lastErr.wrappedErr, &lastWrappedErr) {
			lastErr = lastWrappedErr
		} else {
			// this will set lastErr.wrappedErr to nil
			lastErr = NewError(lastWrappedErr.Error())
		}
	}

	// Final check: don't add if err already exists in our chain
	if errPtr, ok := err.(*Error); ok && e.contains(errPtr) {
		return
	}

	lastErr.wrappedErr = err
}

// Unwrap returns the wrapped error if present.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}

	return e.wrappedErr
}

// Code returns the error code.
func (e *Error) Code() ERR {
	if e == nil {
		return ERR_UNKNOWN
	}

	return e.code
}

// Message returns the error message.
func (e *Error) Message() string {
	if e == nil {
		return ""
	}

	return e.message
}

// WrappedErr returns the wrapped error if present.
func (e *Error) WrappedErr() error {
	if e == nil {
		return nil
	}

	return e.wrappedErr
}

// Data retrieves the error data associated with the error.
func (e *Error) Data() ErrDataI {
	if e == nil {
		return nil
	}

	return e.data
}

// SetData sets a key-value pair in the error data.
func (e *Error) SetData(key string, value interface{}) {
	if e.data == nil {
		e.data = &ErrData{}
	}

	var data *ErrData
	if errors.As(e.data, &data) {
		data.SetData(key, value)
	}
}

// GetData retrieves the value associated with a key in the error data.
func (e *Error) GetData(key string) interface{} {
	if e == nil || e.data == nil {
		return nil
	}
	return e.data.GetData(key)
}

// New creates a new Error instance with the specified code, message, and optional parameters.
//
// Pass the causing error as the final argument to wrap it; do NOT use a %w verb
// in the message. The trailing error is extracted before fmt.Errorf runs, so a
// %w would be orphaned (rendering "%!w(MISSING)" or a literal "%w"); the wrapped
// error is rendered by Error() via " -> " instead. Any orphaned %w is stripped
// defensively, but the errors.New* format strings should simply omit it.
func New(code ERR, message string, params ...interface{}) *Error {
	var wErr *Error

	// Extract the wrapped error, if present
	if len(params) > 0 {
		lastParam := params[len(params)-1]

		switch err := lastParam.(type) {
		case *Error:
			wErr = err
			params = params[:len(params)-1]
		case error:
			wErr = &Error{message: err.Error()}
			params = params[:len(params)-1]
		}
	}

	// A trailing error argument was extracted as the wrapped error above, so any
	// %w verb left in the format string is now orphaned: fmt.Errorf would render
	// it as %!w(MISSING), or (when no params remain) the literal %w would survive
	// unformatted. The wrapped error is rendered by Error() via " -> ", so the
	// verb is redundant here — strip it. Escaped %%w is preserved.
	if wErr != nil {
		message = stripOrphanedWrapVerbs(message)
	}

	// Format the message with the remaining parameters
	if len(params) > 0 {
		//nolint:forbidigo // Ignore this linter warning, this is an exception where we want to use fmt.Errorf
		err := fmt.Errorf(message, params...)
		message = err.Error()
	}

	pc, file, line, _ := runtime.Caller(2)
	fn := runtime.FuncForPC(pc)
	parts := strings.Split(fn.Name(), "/")

	// Check if the code exists in the ErrorConstants enum
	if _, ok := ERR_name[int32(code)]; !ok {
		returnErr := &Error{
			code:     code,
			message:  "invalid error code",
			file:     file,
			line:     line,
			function: parts[len(parts)-1],
		}
		// Only wrap if wErr exists and won't create a cycle
		if wErr != nil && wErr != returnErr && !wErr.contains(returnErr) {
			returnErr.wrappedErr = wErr
		}

		return returnErr
	}

	returnErr := &Error{
		code:     code,
		message:  message,
		file:     file,
		line:     line,
		function: parts[len(parts)-1],
	}

	// Only wrap if wErr exists and won't create a cycle
	if wErr != nil && wErr != returnErr && !wErr.contains(returnErr) {
		returnErr.wrappedErr = wErr
	}

	return returnErr
}

// stripOrphanedWrapVerbs removes unescaped %w verbs from a format string, together
// with one immediately preceding separator run (trailing spaces and/or ':', '-',
// ','), so "GetBlock: %w" -> "GetBlock" and "failed %s: %w" -> "failed %s". Escaped
// verbs (%%w, i.e. a literal "%w") are preserved. It is only called once a trailing
// error argument has been extracted as the wrapped error, at which point any %w in
// the format is orphaned (see New). The scan is escape-aware rather than a regex so
// that the second % of a %%w sequence is never mistaken for a verb.
func stripOrphanedWrapVerbs(format string) string {
	if !strings.Contains(format, "%w") {
		return format
	}

	var b strings.Builder
	b.Grow(len(format))

	for i := 0; i < len(format); i++ {
		if format[i] != '%' {
			b.WriteByte(format[i])
			continue
		}

		// Escaped percent: keep both bytes verbatim so "%%w" stays a literal "%w".
		if i+1 < len(format) && format[i+1] == '%' {
			b.WriteString("%%")
			i++

			continue
		}

		// Orphaned wrap verb: drop it and tidy any dangling separator that preceded it.
		if i+1 < len(format) && format[i+1] == 'w' {
			s := strings.TrimRight(b.String(), " ")
			s = strings.TrimRight(s, ":-,")
			s = strings.TrimRight(s, " ")
			b.Reset()
			b.WriteString(s)
			i++

			continue
		}

		b.WriteByte(format[i])
	}

	return b.String()
}

// contains checks if the target error or any of its wrapped errors exist in this error's chain
func (e *Error) contains(target *Error) bool {
	if e == nil || target == nil {
		return false
	}

	// Build a set of all errors in e's chain using struct{} for zero memory overhead
	// Pre-allocate with capacity to reduce allocations for typical chain depths
	eChain := make(map[*Error]struct{}, 8)

	current := e
	for current != nil {
		// Check for cycles while building the chain
		if _, exists := eChain[current]; exists {
			break // Cycle detected, stop traversal
		}
		eChain[current] = struct{}{}

		// Move to the next wrapped error
		if wrappedErr, ok := current.wrappedErr.(*Error); ok {
			current = wrappedErr
		} else {
			break
		}
	}

	// Check if any error in target's chain exists in e's chain
	// Track visited errors in target's chain to detect cycles
	visited := make(map[*Error]struct{}, 4)
	current = target
	for current != nil {
		if _, exists := visited[current]; exists {
			return false // Cycle detected in target chain
		}
		visited[current] = struct{}{}

		// Check if this target error exists in e's chain
		if _, exists := eChain[current]; exists {
			return true
		}

		// Move to the next wrapped error in target's chain
		if wrappedErr, ok := current.wrappedErr.(*Error); ok {
			current = wrappedErr
		} else {
			break
		}
	}

	return false
}

// Error represents a custom error type that implements the error interface.
func (x *TError) Error() string {
	if x.IsNil() {
		return "<nil>"
	}

	if x.WrappedError == nil {
		return fmt.Sprintf(errCodeMsgFmt, x.Code.String(), x.Code, x.Message)
	}

	return fmt.Sprintf(errCodeMsgFmt+" -> %v", x.Code.String(), x.Code, x.Message, x.WrappedError)
}

// IsNil checks if the TError is nil or has no meaningful content.
func (x *TError) IsNil() bool {
	if x == nil || (x.Code == ERR_UNKNOWN && x.Message == "") {
		return true
	}

	return false
}

func (x *TError) Unwrap() error {
	if x.WrappedError == nil {
		return nil
	}

	return x.WrappedError
}

func (x *TError) Is(target error) bool {
	if x == nil {
		return false
	}

	if target == nil {
		return false
	}

	targetTError, ok := target.(*TError)
	if ok && x.Code == targetTError.Code {
		return true
	}

	targetError, ok := target.(*Error)
	if ok && x.Code == targetError.Code() {
		return true
	}

	return false
}

// Wrap converts a standard error into a TError, preserving the error code and message.
func Wrap(err error) *TError {
	if err == nil {
		return nil
	}

	var castError *Error
	if errors.As(err, &castError) {
		return &TError{
			Code:         castError.code,
			Message:      RemoveInvalidUTF8(castError.message),
			WrappedError: Wrap(castError.wrappedErr),
			File:         castError.file,
			Line:         int32(castError.line), // nolint:gosec
			Function:     castError.function,
		}
	}

	return &TError{
		Code:    ERR_UNKNOWN,
		Message: RemoveInvalidUTF8(err.Error()),
	}
}

// WrapGRPC wraps an error with gRPC status details.
// NOTE: GRPC generated code expects this to return error or nil - *Error seems to not evaluate to nil?
// returning *Error seemed to break asset service endpoints that try to delegate to blockchain service
// which in turn breaks the dashboard homepage
func WrapGRPC(err error) error {
	if err == nil {
		return nil
	}

	// If the error is an "*Error", get all wrapped errors, and wrap with gRPC details
	var castedErr *Error
	if errors.As(err, &castedErr) {
		// check if the error is already wrapped, don't wrap it with gRPC details
		if castedErr.wrappedErr != nil {
			if _, ok := status.FromError(castedErr.wrappedErr); ok {
				return err // Already wrapped, skip further wrapping
			}
		}

		var wrappedErrDetails []protoadapt.MessageV1

		var pbError error

		// If the error is already an *Error, wrap it with gRPC details
		var details protoadapt.MessageV1
		if castedErr.data != nil {
			details, pbError = anypb.New(&TError{
				Code:     castedErr.code,
				Message:  castedErr.message,
				Data:     castedErr.data.EncodeErrorData(),
				File:     castedErr.file,
				Line:     int32(castedErr.line), // nolint:gosec
				Function: castedErr.function,
			})
		} else {
			details, pbError = anypb.New(&TError{
				Code:     castedErr.code,
				Message:  castedErr.message,
				File:     castedErr.file,
				Line:     int32(castedErr.line), // nolint:gosec
				Function: castedErr.function,
			})
		}

		if pbError != nil {
			pc, file, line, _ := runtime.Caller(1)
			fn := runtime.FuncForPC(pc)
			parts := strings.Split(fn.Name(), "/")

			return &Error{
				// TODO: add grpc construction error type
				code:       ERR_ERROR,
				message:    "error serializing TError to protobuf Any",
				file:       file,
				line:       line,
				function:   parts[len(parts)-1],
				wrappedErr: err,
			}
		}

		wrappedErrDetails = append(wrappedErrDetails, details)

		if castedErr.wrappedErr != nil {
			currWrappedErr := castedErr.wrappedErr
			for currWrappedErr != nil {
				var err *Error
				if errors.As(currWrappedErr, &err) {
					var details protoadapt.MessageV1

					var pbError error

					if err.data != nil {
						details, pbError = anypb.New(&TError{
							Code:     err.code,
							Message:  err.message,
							Data:     err.data.EncodeErrorData(),
							File:     err.file,
							Line:     int32(err.line), // nolint:gosec
							Function: err.function,
						})
					} else {
						details, pbError = anypb.New(&TError{
							Code:     err.code,
							Message:  err.message,
							File:     err.file,
							Line:     int32(err.line), // nolint:gosec
							Function: err.function,
						})
					}

					if pbError != nil {
						pc, file, line, _ := runtime.Caller(1)
						fn := runtime.FuncForPC(pc)
						parts := strings.Split(fn.Name(), "/")

						err2 := &Error{
							// TODO: add grpc construction error type
							code:       ERR_ERROR,
							message:    "error serializing TError to protobuf Any",
							file:       file,
							line:       line,
							function:   parts[len(parts)-1],
							wrappedErr: err,
						}

						return err2
					}

					wrappedErrDetails = append(wrappedErrDetails, details)
					currWrappedErr = err.wrappedErr
				} else {
					// currWrappedErr is a plain error with no *Error at or below
					// it (errors.As walks the whole remaining chain), so there is
					// nothing more to extract. Emit its message as an ERR_ERROR
					// detail so the caller still sees it, then stop. Without this
					// the loop never advances currWrappedErr and spins forever at
					// 100% CPU, hanging the gRPC handler (issue #2007).
					plainDetails, plainPbError := anypb.New(&TError{
						Code:    ERR_ERROR,
						Message: currWrappedErr.Error(),
					})
					if plainPbError != nil {
						pc, file, line, _ := runtime.Caller(1)
						fn := runtime.FuncForPC(pc)
						parts := strings.Split(fn.Name(), "/")

						return &Error{
							// TODO: add grpc construction error type
							code:       ERR_ERROR,
							message:    "error serializing TError to protobuf Any",
							file:       file,
							line:       line,
							function:   parts[len(parts)-1],
							wrappedErr: currWrappedErr,
						}
					}

					wrappedErrDetails = append(wrappedErrDetails, plainDetails)

					break
				}
			}
		}

		st := status.New(ErrorCodeToGRPCCode(castedErr.code), castedErr.message)
		st, detailsErr := st.WithDetails(wrappedErrDetails...)

		if detailsErr != nil {
			pc, file, line, _ := runtime.Caller(1)
			fn := runtime.FuncForPC(pc)
			parts := strings.Split(fn.Name(), "/")

			return &Error{
				// TODO: add grpc construction error type
				code:       ERR_ERROR,
				message:    "error adding details to the error's gRPC status",
				file:       file,
				line:       line,
				function:   parts[len(parts)-1],
				wrappedErr: err,
			}
		}

		return st.Err()
	}

	st := status.New(ErrorCodeToGRPCCode(ErrUnknown.code), ErrUnknown.message)
	details, _ := anypb.New(&TError{
		Code:    ERR_ERROR,
		Message: err.Error(),
	})
	st, detailsErr := st.WithDetails(details)

	if detailsErr != nil {
		// the following should not be used.
		return &Error{
			// TODO: add grpc construction error type
			code:       ERR_ERROR,
			message:    "error adding details to the error's gRPC status",
			wrappedErr: err,
		}
	}

	return &Error{
		code:       ERR_ERROR,
		message:    err.Error(),
		wrappedErr: st.Err(),
	}
}

// publicCauseCodes is the allowlist of client-safe verdict codes whose inner
// code+message may be surfaced through the public error boundary. Each names a
// verdict about the submitted transaction, carries no node-internal state, and
// is actionable by the submitter; everything else collapses to the outermost code.
//
// This allowlist is intentionally narrower than the set of codes an HTTP handler
// may classify as client errors: some codes earn a specific 4xx status yet are
// deliberately absent here and from ErrorCodeToGRPCCode. An HTTP status only sorts
// the request into a coarse client-error category and exposes neither the detailed
// ERR code nor its message; surfacing a message is held to the stricter bar of a
// client-safe, actionable verdict. Widening this set therefore needs the same
// safety review — it is not kept in sync with the HTTP classifier by design.
var publicCauseCodes = map[ERR]struct{}{
	ERR_UTXO_NON_FINAL:          {},
	ERR_TX_LOCK_TIME:            {},
	ERR_TX_POLICY:               {},
	ERR_TX_INVALID:              {},
	ERR_TX_INVALID_DOUBLE_SPEND: {},
	ERR_TX_CONFLICTING:          {},
	ERR_UTXO_SPENT:              {},
	ERR_TX_LOCKED:               {},
	// ERR_UTXO_SPENDING_TX_PRUNED is answered like ERR_UTXO_SPENT, but it is this
	// node's record and not a consensus verdict: this node pruned this
	// transaction, usually after it was mined, fully spent and buried, and it
	// keeps that answer while the parent output still records it as the
	// spender. The pruner also deletes conflicting records that were never
	// mined, so the answer does not by itself say the transaction confirmed.
	// The Aerospike marker message and the SQL height message name the parent
	// outpoint; the Aerospike height message also names the spending
	// transaction. The
	// submitter already sent both. No message carries node-internal state such
	// as the recorded heights; the stores log those at Warn instead.
	ERR_UTXO_SPENDING_TX_PRUNED: {},
	// ERR_TX_CREATING is the same kind of verdict as ERR_TX_LOCKED: the parent
	// tx this one spends from is still completing its own commit. It carries no
	// node-internal state and is actionable by the submitter (resubmit shortly),
	// so it belongs on the same allowlist for the same reason ERR_TX_LOCKED does.
	ERR_TX_CREATING: {},
	// ERR_UTXO_FROZEN is a verdict about the submitted tx — an output it spends is
	// held, either outright or until a given height. Its producers do not all
	// format the same fields, so the claim here is only that none of them carries
	// node-internal state: the transaction id always, the output index in every
	// producer except the aerospike record-group formatter (createGeneralError,
	// which reports the group rather than one output and substitutes the current
	// block height), and the height the hold expires at only where the store knows
	// it. All of that is either supplied by the submitter or already public.
	ERR_UTXO_FROZEN: {},
	// ERR_TX_MISSING_PARENT meets every bar above: its messages name transactions
	// and nothing else, and "a parent this transaction spends is not in my utxo
	// set" is the most actionable thing a submitter can be told — resubmit the
	// parent, or resubmit this one after it lands. Call sites should name the
	// child and the parent; one today does not (validator.extendTransaction says
	// only "error extending transaction, parent tx not found"), which costs the
	// client detail but never leaks node state.
	//
	// It is also the code whose absence did the most damage. Collapsing it to
	// the outermost PROCESSING wrapper made an ordering artifact
	// indistinguishable from a permanent validation failure, so clients that
	// broadcast a chain across several requests terminalized their own
	// children as REJECTED and cascaded that verdict onto the descendants.
	ERR_TX_MISSING_PARENT: {},
}

// Deliberately NOT on the allowlist, recorded so the decision is not re-made by
// accident:
//
//   - ERR_TX_COINBASE_IMMATURE: the message is built by the utxo store and
//     embeds the node's block height and an internal batch id. It would qualify
//     once it carries only the outpoint and the maturity height. RPC's
//     sendrawtransaction shows it as a fixed text instead (services/rpc,
//     fixedVerdictText), which needs no change here.
//   - ERR_STORAGE_ERROR, ERR_SERVICE_ERROR, ERR_PROCESSING: faults in this
//     node, not verdicts. Collapsing them is correct — a caller that cannot
//     tell them apart from a rejection would terminalize on an outage.

// isPublicCause reports whether code is on the client-safe allowlist.
func isPublicCause(code ERR) bool {
	_, ok := publicCauseCodes[code]
	return ok
}

// DeepestPublicCause walks err's wrapped chain and returns the innermost error
// whose code is on the client-safe allowlist (publicCauseCodes), or nil if none
// is present. The walk is bounded like (*Error).Is to stay safe on pathological
// chains. Only code+message are meaningful on the returned error; callers must
// never surface its file/line/function, data, or the rest of the chain.
//
// This helper backs the shared public error boundary — UserMessage, PublicError,
// and thus WrapGRPCPublic — consumed by all external surfaces (propagation /tx and
// /txs, the asset HTTP error boundary, p2p), so preferring the deepest allowlisted
// cause is a global boundary behaviour, not scoped to a single service. It is safe
// by construction: only codes on publicCauseCodes are ever surfaced, and any other
// cause collapses to the outermost code.
func DeepestPublicCause(err error) *Error {
	if err == nil {
		return nil
	}

	var cur *Error
	if !errors.As(err, &cur) || cur == nil {
		return nil
	}

	var deepest *Error

	for depth := 0; cur != nil && depth < maxIsChainDepth; depth++ {
		if isPublicCause(cur.code) {
			deepest = cur
		}

		if cur.wrappedErr == nil {
			break
		}

		next, ok := cur.wrappedErr.(*Error)
		if !ok {
			// Non-*Error link: let errors.As dig through foreign wrappers to
			// the next *Error, mirroring (*Error).Is.
			if !errors.As(cur.wrappedErr, &next) {
				break
			}
		}

		cur = next
	}

	return deepest
}

// IsPublicCause reports whether code is on the shared public-cause allowlist.
//
// Exported so a surface that needs per-link membership rather than
// DeepestPublicCause's whole-chain answer still asks publicCauseCodes instead of
// keeping its own copy. A second list is how the closed-membership test in
// public_cause_allowlist_test.go gets bypassed: the widening happens somewhere
// the test does not look.
func IsPublicCause(code ERR) bool {
	return isPublicCause(code)
}

// UserMessage returns a concise, user-facing error message without wrapped error chains or data.
// It is intended for external surfaces (HTTP/gRPC) where internal details should not be exposed.
func UserMessage(err error) string {
	if err == nil {
		return ""
	}

	if isGRPCWrappedError(err) {
		err = UnwrapGRPC(err)
	}

	// Prefer an allowlisted verdict cause so actionable tx-rejection reasons
	// survive the boundary instead of collapsing to the outermost generic code.
	if cause := DeepestPublicCause(err); cause != nil {
		return fmt.Sprintf(errCodeMsgFmt, cause.code.String(), cause.code, cause.message)
	}

	var tErr *Error
	if errors.As(err, &tErr) && tErr != nil {
		return fmt.Sprintf(errCodeMsgFmt, tErr.code.String(), tErr.code, tErr.message)
	}

	var tProtoErr *TError
	if errors.As(err, &tProtoErr) && tProtoErr != nil {
		return fmt.Sprintf(errCodeMsgFmt, tProtoErr.Code.String(), tProtoErr.Code, tProtoErr.Message)
	}

	return "internal error"
}

// PublicError returns a sanitized Error suitable for returning to external callers.
// It strips wrapped errors, file/line/function details, and error data.
func PublicError(err error) *Error {
	if err == nil {
		return nil
	}

	if isGRPCWrappedError(err) {
		err = UnwrapGRPC(err)
	}

	// Prefer an allowlisted verdict cause when present; still emit code+message only.
	if cause := DeepestPublicCause(err); cause != nil {
		return &Error{
			code:    cause.code,
			message: cause.message,
		}
	}

	var tErr *Error
	if errors.As(err, &tErr) && tErr != nil {
		return &Error{
			code:    tErr.code,
			message: tErr.message,
		}
	}

	var tProtoErr *TError
	if errors.As(err, &tProtoErr) && tProtoErr != nil {
		return &Error{
			code:    tProtoErr.Code,
			message: tProtoErr.Message,
		}
	}

	return &Error{
		code:    ERR_ERROR,
		message: "internal error",
	}
}

// WrapGRPCPublic wraps an error for gRPC without exposing internal structured details.
// It includes a sanitized TError detail (code + message only) so that UnwrapGRPC
// can reconstruct the correct application error code on the client side.
// Structured metadata such as file paths, line numbers, function names, wrapped error
// chains, and error data is omitted; the error message itself is preserved (UTF-8 sanitized).
func WrapGRPCPublic(err error) error {
	if err == nil {
		return nil
	}

	publicErr := PublicError(err)
	if publicErr == nil {
		return nil
	}

	// Sanitize message for valid UTF-8 to prevent gRPC/protobuf marshaling failures
	sanitizedMsg := RemoveInvalidUTF8(publicErr.message)

	st := status.New(ErrorCodeToGRPCCode(publicErr.code), sanitizedMsg)

	// Attach a sanitized TError detail so clients can recover the application error code.
	// After UTF-8 sanitization this cannot practically fail, but if it does we fall
	// through and return the bare status (same as pre-fix behavior).
	detail, pbErr := anypb.New(&TError{
		Code:    publicErr.code,
		Message: sanitizedMsg,
	})
	if pbErr == nil {
		if newSt, detailsErr := st.WithDetails(detail); detailsErr == nil {
			st = newSt
		}
	}

	return st.Err()
}

// WrapPublic converts an error into a TError without wrapped details for external use.
func WrapPublic(err error) *TError {
	if err == nil {
		return nil
	}

	return Wrap(PublicError(err))
}

// UnwrapGRPC converts a gRPC error into a Teranode error. It returns an error whose concrete type
// is *Error; nil only for nil.
func UnwrapGRPC(err error) error {
	if err == nil {
		return nil
	}

	// If the error is not an "*Error", but "error", unwrap details
	st, ok := status.FromError(err)
	if !ok {
		// return err // Not a gRPC status error
		return &Error{
			code:       ERR_ERROR,
			message:    "error unwrapping gRPC details",
			wrappedErr: err,
		}
	}

	links := make([]*TError, 0, len(st.Details()))

	for _, detail := range st.Details() {
		// Cast the protoadapt.MessageV1 to *anypb.Any, which is what we need to unmarshal
		detailAny, ok := detail.(*anypb.Any)
		if !ok {
			// TODO: This should not happen, detail is not of type anypb.Any. What to do here?
			continue // If the detail isn't of the expected type, skip it
		}

		customDetails := &TError{}
		if unmarshalErr := anypb.UnmarshalTo(detailAny, customDetails, proto.UnmarshalOptions{}); unmarshalErr == nil {
			links = append(links, customDetails)
		}
	}

	// No details, or none that holds a TError: the call still failed, so this must not be nil.
	if len(links) == 0 {
		return &Error{
			code:    ERR_ERROR,
			message: err.Error(),
		}
	}

	return chainFromTErrors(links)
}

// UnwrapTError converts a *TError chain into the equivalent *Error chain.
//
// A *TError is the protobuf form of an error, and it reaches callers without a
// gRPC status around it wherever a response message carries errors as a field -
// the validator's batch response does, one per transaction. Handing it on
// unconverted leaves every consumer that reads a Teranode error with As seeing a
// foreign one, so this is the same conversion UnwrapGRPC applies to a status.
//
// It returns an error whose concrete type is *Error; nil only for a nil or empty *TError.
func UnwrapTError(t *TError) error {
	if t.IsNil() {
		return nil
	}

	// Iterative, not recursive: a mass spend failure builds a chain tens of
	// thousands of links deep, and Wrap already recursed once to encode it.
	links := make([]*TError, 0, 4)
	for cur := t; cur != nil; cur = cur.WrappedError {
		links = append(links, cur)
	}

	return chainFromTErrors(links)
}

// chainFromTErrors rebuilds an *Error chain from its protobuf links, given
// outermost first. Code, message, data and source location are carried across
// link by link, and the result's wrapping order matches the input order.
//
// Returns nil when links is empty.
func chainFromTErrors(links []*TError) *Error {
	var prevErr, currErr *Error

	for i := len(links) - 1; i >= 0; i-- {
		link := links[i]

		currErr = New(link.Code, link.Message)

		if link.Data != nil {
			// get the data
			data, errorGettingData := GetErrorData(link.Code, link.Data)
			if errorGettingData != nil {
				// TODO (GOKHAN) CHECK OPTION OF LOGGING / PRINTING HERE
				currErr.data = nil
			} else {
				currErr.data = data
			}
		}

		// Set file, line and function information from the TError
		currErr.file = link.File
		currErr.line = int(link.Line)
		currErr.function = link.Function

		// if we moved up higher in the hierarchy
		if prevErr != nil {
			currErr.wrappedErr = prevErr
		}

		prevErr = currErr
	}

	return currErr
}

// ErrorCodeToGRPCCode maps your application-specific error codes to gRPC status codes.
func ErrorCodeToGRPCCode(code ERR) codes.Code {
	switch code {
	case ERR_UNKNOWN:
		return codes.Unknown
	case ERR_INVALID_ARGUMENT:
		return codes.InvalidArgument
	case ERR_THRESHOLD_EXCEEDED:
		return codes.ResourceExhausted
	// Tx-rejection verdicts: the submitted tx is not acceptable — a client error,
	// not a server fault. This is a pure ERR->codes.Code lookup consumed by BOTH
	// WrapGRPC (outermost code) and WrapGRPCPublic (public cause), so these rows
	// change the gRPC status for every WrapGRPC caller, not only the public tx
	// surfaces. That reach is intentional and benign: no caller branches on
	// codes.Internal, the retry gate keys only on Unavailable/DeadlineExceeded, and
	// application control-flow keys on the reconstructed ERR code, not the gRPC code.
	case ERR_TX_INVALID, ERR_TX_LOCK_TIME, ERR_UTXO_NON_FINAL, ERR_TX_POLICY:
		return codes.InvalidArgument
	// Conflict/locked family: valid request, chain-state conflict. TX_MISSING_PARENT
	// belongs here rather than with the InvalidArgument rows above: the bytes are
	// not the problem, the node's current utxo set is, and the same submission
	// succeeds once the parent lands. Every code on publicCauseCodes must have a
	// row in this switch — WrapGRPCPublic derives its status from the public cause,
	// so an allowlisted code that falls through to codes.Internal returns the right
	// message inside a transport status that says "this node broke", which is
	// exactly the ambiguity the allowlist exists to remove.
	//
	// Most codes in this family clear on their own, but ERR_UTXO_FROZEN does not —
	// an outright freeze never clears, and a height-gated hold clears only many
	// blocks later — so the family name should not be read as a promise that it
	// will. It still belongs here rather than codes.PermissionDenied, which gRPC
	// reserves for the caller lacking authorisation: a frozen output rejects every
	// submitter equally, so it is a statement about the chain state, not about who
	// asked. The HTTP layer answers 403 for the same error and the two maps are
	// independent by design; see httpStatusForTxError in services/propagation.
	case ERR_TX_INVALID_DOUBLE_SPEND, ERR_TX_CONFLICTING, ERR_TX_REJECTED_CONFLICTING, ERR_UTXO_SPENT, ERR_TX_LOCKED,
		ERR_TX_CREATING, ERR_UTXO_FROZEN, ERR_TX_MISSING_PARENT, ERR_UTXO_SPENDING_TX_PRUNED:
		return codes.FailedPrecondition
	// ERR_TX_UNLOCK_FAILED is not in the family above: the transaction WAS accepted
	// (spent, created, delivered to block assembly) and only the post-acceptance
	// unlock failed, so FailedPrecondition would be the wrong claim — that family
	// means "not accepted yet, come back later", while a resubmit of this one is an
	// already-exists success. Aborted says "the operation took effect, its final step
	// did not", which is the truth, and matches what the validator's own HTTP /tx
	// handler answers for the same outcome (200 OK, see handleSingleTx). It is not on
	// publicCauseCodes, so the message stays private inside the status. Safe to move
	// off codes.Internal: the retry gate keys on Unavailable/DeadlineExceeded only and
	// the oversized-message HTTP fallback keys on ResourceExhausted, so neither fires
	// on Aborted, and callers key control flow on the reconstructed ERR code.
	case ERR_TX_UNLOCK_FAILED:
		return codes.Aborted
	default:
		return codes.Internal
	}
}

// isNilError reports whether err is nil, or a nil *Error inside a non-nil error interface.
func isNilError(err error) bool {
	if err == nil {
		return true
	}

	typed, ok := err.(*Error)

	return ok && typed == nil
}

// Join combines multiple errors into a single error. Nil arguments, a nil *Error included, are
// ignored in any position. When the first non-nil error is an *Error the others are attached to it
// and it is returned.
func Join(errs ...error) error {
	var (
		messages    []string
		tErr        *Error
		tErr2       *Error
		previousErr *Error
	)

	// Filter into a new slice, so the caller's is left as it was.
	nonNil := make([]error, 0, len(errs))

	for _, err := range errs {
		if isNilError(err) {
			continue
		}

		nonNil = append(nonNil, err)
	}

	errs = nonNil

	// If the first error is a custom Error type, chain the rest as wrapped errors.
	if len(errs) > 0 && errors.As(errs[0], &tErr) {
		previousErr = tErr

		for i := 1; i < len(errs); i++ {
			if errors.As(errs[i], &tErr2) {
				previousErr.SetWrappedErr(tErr2)
			} else {
				tErr2 = NewError(errs[i].Error())
				previousErr.SetWrappedErr(tErr2)
			}

			previousErr = tErr2
		}

		return tErr
	}

	for _, err := range errs {
		if err != nil {
			messages = append(messages, err.Error())
		}
	}

	if len(messages) == 0 {
		return nil
	}

	return errors.New(strings.Join(messages, ", "))
}

// JoinCapped combines errors like Join but keeps at most maxErrs wrapped
// links; the remainder is summarized by count in a final link. Use it for
// per-item failure aggregation (batch spends, batch record updates) where the
// item count is unbounded: every link makes each subsequent errors.Is walk
// longer, gRPC serialization carries the whole chain, and nobody consumes
// more than the first few links anyway.
func JoinCapped(maxErrs int, errs ...error) error {
	if maxErrs <= 0 {
		maxErrs = 1
	}

	kept := make([]error, 0, min(len(errs), maxErrs+1))
	total := 0

	for _, err := range errs {
		if isNilError(err) {
			continue
		}

		total++

		if len(kept) < maxErrs {
			kept = append(kept, err)
		}
	}

	if total == 0 {
		return nil
	}

	if total > maxErrs {
		kept = append(kept, NewError(fmt.Sprintf("... and %d more errors", total-maxErrs)))
	}

	return Join(kept...)
}

// Is checks if the error matches the target error.
func Is(err, target error) bool {
	origErr := err

	if isGRPCWrappedError(err) {
		err = UnwrapGRPC(err)
	}

	// Fast path: both sides are *Error — one flat O(N) chain walk.
	// Letting the stdlib errors.Is drive instead invokes (*Error).Is once per
	// unwrap level, each walking the remaining chain: O(N²) on deep chains.
	// (*Error).Is digs through foreign (non-*Error) links via errors.As, so
	// the only behaviour given up is a foreign error type whose own Is method
	// matches a teranode *Error target — a shape that does not exist here.
	if e, ok := err.(*Error); ok {
		if t, ok := target.(*Error); ok {
			if e.Is(t) {
				return true
			}

			return checkGRPCContextError(origErr, err, target)
		}
	}

	if errors.Is(err, target) {
		return true
	}

	// we have additional control for GRPC context errors
	return checkGRPCContextError(origErr, err, target)
}

// AsData attempts to assign the error data to the target if types are compatible.
func AsData(err error, target interface{}) bool {
	if isGRPCWrappedError(err) {
		err = UnwrapGRPC(err)
	}

	// cycle through the wrapped errors and check if any of them match the target
	var castedErr *Error
	if errors.As(err, &castedErr) {
		if errors.As(castedErr.data, target) {
			return true
		}

		if castedErr.wrappedErr != nil {
			return AsData(castedErr.wrappedErr, target)
		}
	}

	return false
}

// As attempts to assign the error to the target if types are compatible.
func As(err error, target any) bool {
	if isGRPCWrappedError(err) {
		err = UnwrapGRPC(err)
	}

	// cycle through the wrapped errors and check if any of them match the target
	var castedErr *Error
	if errors.As(err, &castedErr) {
		if castedErr.As(target) {
			return true
		}

		if castedErr != nil && castedErr.wrappedErr != nil {
			return errors.As(castedErr.wrappedErr, target)
		}
	}

	return errors.As(err, target)
}

// isGRPCWrappedError checks if the error is a gRPC wrapped error.
func isGRPCWrappedError(err error) bool {
	_, ok := status.FromError(err)
	return ok
}

// hasGRPCCode checks whether any error in the unwrap chain is a gRPC status
// with the specified code.
func hasGRPCCode(err error, code codes.Code) bool {
	for current := err; current != nil; current = errors.Unwrap(current) {
		if st, ok := status.FromError(current); ok && st.Code() == code {
			return true
		}
	}

	return false
}

// checkGRPCContextError maps Go context sentinels to equivalent gRPC status
// codes and checks both original and normalized error shapes.
func checkGRPCContextError(origErr error, normalizedErr error, target error) bool {
	var code codes.Code
	switch target {
	case context.Canceled:
		code = codes.Canceled
	case context.DeadlineExceeded:
		code = codes.DeadlineExceeded
	default:
		return false
	}

	return hasGRPCCode(origErr, code) || hasGRPCCode(normalizedErr, code)
}

// buildStackTrace returns just the stack trace portion of the error message.
func (e *Error) buildStackTrace() string {
	trace := fmt.Sprintf("\n- %s%s() %s:%d [%d] %s", "", e.function, e.file, e.line, e.code, e.message)

	if e.wrappedErr != nil {
		var wrappedErr *Error
		if errors.As(e.wrappedErr, &wrappedErr) && wrappedErr.Code() != ERR_UNKNOWN {
			trace += wrappedErr.buildStackTrace()
		}
	}

	return trace
}

// Format implements fmt.Formatter for custom formatting.
func (e *Error) Format(f fmt.State, c rune) {
	msg := e.Error()
	if c == 'v' && (f.Flag('+') || f.Flag('#')) {
		msg += e.buildStackTrace()
	}

	_, _ = fmt.Fprint(f, msg)
}

// RemoveInvalidUTF8 sanitizes a string by removing invalid UTF-8 characters.
// This is used to clean error messages before sending them to clients.
//
// Parameters:
//   - s: string to sanitize
//
// Returns:
//   - string: sanitized string with valid UTF-8 characters only
func RemoveInvalidUTF8(s string) string {
	var buf = make([]rune, 0, len(s))

	for _, r := range s {
		if r == utf8.RuneError {
			continue
		}

		buf = append(buf, r)
	}

	return string(buf)
}
