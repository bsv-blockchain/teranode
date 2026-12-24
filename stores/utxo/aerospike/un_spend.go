// Package aerospike provides an Aerospike-based implementation of the UTXO store interface.
// It offers high performance, distributed storage capabilities with support for large-scale
// UTXO sets and complex operations like freezing, reassignment, and batch processing.
//
// # Architecture
//
// The implementation uses a combination of Aerospike Key-Value store and Lua scripts
// for atomic operations. Transactions are stored with the following structure:
//   - Main Record: Contains transaction metadata and up to utxostore_utxoBatchSize UTXOs (default 128)
//   - Pagination Records: Additional records for transactions with more outputs than utxostore_utxoBatchSize (default 128)
//   - External Storage: Optional blob storage for large transactions
//
// # Features
//
//   - Efficient UTXO lifecycle management (create, spend, unspend)
//   - Support for batched operations with LUA scripting
//   - Automatic cleanup of spent UTXOs through DAH
//   - Alert system integration for freezing/unfreezing UTXOs
//   - Metrics tracking via Prometheus
//   - Support for large transactions through external blob storage
//
// # Usage
//
//	store, err := aerospike.New(ctx, logger, settings, &url.URL{
//	    Scheme: "aerospike",
//	    Host:   "localhost:3000",
//	    Path:   "/test/utxos",
//	    RawQuery: "expiration=3600&set=txmeta",
//	})
//
// # Database Structure
//
// Normal Transaction:
//   - inputs: Transaction input data
//   - outputs: Transaction output data
//   - utxos: List of UTXO hashes
//   - totalUtxos: Total number of UTXOs in the transaction
//   - recordUtxos: Total number of UTXO in this record
//   - spentUtxos: Number of spent UTXOs in this record
//   - blockIDs: Block references
//   - isCoinbase: Coinbase flag
//   - spendingHeight: Coinbase maturity height
//   - frozen: Frozen status
//
// Large Transaction with External Storage:
//   - Same as normal but with external=true
//   - Transaction data stored in blob storage
//   - Multiple records when outputs exceed utxostore_utxoBatchSize
//
// # Thread Safety
//
// The implementation is fully thread-safe and supports concurrent access through:
//   - Atomic operations via Lua scripts
//   - Batched operations for better performance
//   - Lock-free reads with optimistic concurrency
package aerospike

import (
	"context"
	"math"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// Unspend operations handle reverting spent UTXOs back to an unspent state.
// This is primarily used during blockchain reorganizations to handle
// transaction rollbacks.
//
// # Operation Flow
//
//	Validation → Lua Script → Update Records → Handle External Storage
//
// The operation:
//   1. Verifies UTXO exists
//   2. Clears spending transaction ID
//   3. Updates record counts for pagination
//   4. Manages external storage DAH
//   5. Updates metrics

// Unspend reverts spent UTXOs to unspent state.
// Parameters:
//   - ctx: Context for cancellation
//   - spends: Array of UTXOs to unspend
//   - flagAsLocked: ignored. The unspend UDF never changes the locked flag,
//     which setMined clears, and no caller in teranode passes it.
//
// Returns error if:
//   - Context is cancelled
//   - Timeout occurs
//   - UTXO doesn't exist
//   - Operation fails
//
// Thread Safety:
//   - Uses Lua scripts for atomic operations
//   - Handles concurrent unspend operations
//   - Coordinates with external storage
func (s *Store) Unspend(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) (err error) {
	_, err = s.unspend(ctx, spends, flagAsLocked...)

	return err
}

// beforeUnspendHook runs at the start of unspend. Tests only: it lets a test act between the last
// read of an unwind and its reversal.
var beforeUnspendHook func()

// sendOnceKey carries the deadline of withSendOnceBefore.
type sendOnceKey struct{}

// withSendOnceBefore makes every unspend write under ctx go out at most once, with no client or
// overload retry, and none of them at or after deadline. Since such a caller cannot repeat a pass,
// unspend also skips a spend that cannot have been made (utxo.IsNeverSpentErr). The counter writes that
// follow an unspend on a paginated parent keep their retries.
func withSendOnceBefore(ctx context.Context, deadline time.Time) context.Context {
	return context.WithValue(ctx, sendOnceKey{}, deadline)
}

// loserUnspendKey marks the unspends that reverse a conflict loser: under it a parent that is a hold
// counts as a parent that is gone.
type loserUnspendKey struct{}

// withLoserUnspend marks ctx as loserUnspendKey says.
func withLoserUnspend(ctx context.Context) context.Context {
	return context.WithValue(ctx, loserUnspendKey{}, true)
}

// unspend implements the core unspend logic.
// For each UTXO:
//  1. Checks context cancellation
//  2. Logs operation details
//  3. Executes Lua script
//  4. Handles response
//
// This is a best-effort-over-all rollback: a failure on one spend does not
// abort the loop, because every subsequent spend in the batch is a dangling
// spender reference that also needs unwinding. Aborting on the first error
// (as this used to do) leaves those later spends applied with no record to
// point at - the exact "ghost spender" condition this rollback exists to
// prevent. Failures are collected and returned together at the end; only a
// cancelled/expired context stops the loop early, since further Lua calls
// would just fail too.
//
// Note for callers: a returned error means "some, possibly nearly all, spends
// were reverted", not "the first k were". A caller deciding "did this happen?"
// from the error alone must treat a failed unspend as partially applied.
// unspend returns how many spends could NOT be reverted alongside the aggregated
// error, so the partial-spend rollback can count dangling refs rather than failed
// calls — the sql store's counter of the same name is a ref count, and a fleet
// dashboard summing the two must not mix units.
// failed counts SPENDS that could not be reverted, not errors. The two differ on
// the ctx.Done arm, which abandons every spend from the abort index onward after
// appending a single marker error: those spends are still applied, so counting
// errors there under-reports dangling refs by the whole remainder — in exactly the
// deadline-truncation case this counter exists to measure. The marker itself is
// not a spend, so len(errs) is wrong in the other direction too.
func (s *Store) unspend(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) (failed int, err error) {
	if beforeUnspendHook != nil {
		beforeUnspendHook()
	}

	var errs []error

	_, sendOnce := ctx.Value(sendOnceKey{}).(time.Time)

	keepBelow, loser, err := s.reversalOf(ctx)
	if err != nil {
		return len(spends), err
	}

	if loser {
		ctx = withLoserUnspend(ctx)
	}

loop:
	for i, spend := range spends {
		select {
		case <-ctx.Done():
			// A cancelled/expired context is the one case that still stops the
			// loop early: further Lua calls would just fail too, so there is no
			// rollback value in continuing. Say so clearly in the aggregated
			// error rather than reporting it as an ordinary per-spend failure.
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				errs = append(errs, errors.NewStorageError("timeout un-spending %d of %d utxos, aborting remaining unspends early", i, len(spends)))
			} else {
				errs = append(errs, errors.NewStorageError("context cancelled un-spending %d of %d utxos, aborting remaining unspends early", i, len(spends)))
			}

			// Everything from here on is never attempted, so it stays applied.
			failed += len(spends) - i

			break loop
		default:
			if spend != nil {
				// Debug, not Warn: rollback now fires on every error class
				// (including the ErrTxLocked retry path), so a single wide
				// transaction retried a few times can emit tens of thousands
				// of these lines. The operator-facing signal is now the
				// aggregate error returned below plus the caller's rollback
				// counters in spend.go, so no signal is lost. This log line is
				// shared with ProcessConflicting - kept as a deliberate,
				// commented change rather than a silent one.
				s.logger.Debugf("un-spending utxo %s of tx %s:%d, spending data: %v", spend.UTXOHash.String(), spend.TxID.String(), spend.Vout, spend.SpendingData)

				// A never-spent error is the answer to the unspend write itself: the counter and
				// delete-at-height updates that follow a successful one return no such error.
				if err = s.unspendLua(ctx, spend, keepBelow); err != nil && !(sendOnce && utxo.IsNeverSpentErr(err)) {
					failed++

					errs = append(errs, err)
				}
			}
		}
	}

	if len(errs) == 0 {
		return 0, nil
	}

	// Best-effort-over-all: every spend in the batch is attempted (unless the
	// context aborts) even after an earlier one fails, because a spend past a
	// failed index is exactly the dangling "ghost spender" reference this
	// rollback exists to unwind. Aggregate with a hard cap so a mass failure
	// on a wide transaction doesn't build an O(N^2) error chain.
	return failed, errors.NewStorageError("error un-spending %d of %d utxos", failed, len(spends), errors.JoinCapped(maxAggregatedSpendErrs, errs...))
}

// unspendLua executes the Lua script for a single UTXO unspend.
// The operation:
//  1. Calculates key and offset
//  2. Executes Lua script
//  3. Processes response
//  4. Updates record counts
//  5. Manages external storage
//
// Lua Return Values:
//   - Map response with status="OK" and optional signal
//   - Map response with status="ERROR" and message field
//
// Metrics:
//   - prometheusUtxoMapReset: Successful unspends
//   - prometheusUtxoMapErrors: Failed operations
//
// keepBelow is the optional keepBelowHeight argument of the Lua function: a spend recorded at a
// lower height stays, and the call still succeeds (see reversalOf). 0 sends no argument.
func (s *Store) unspendLua(ctx context.Context, spend *utxo.Spend, keepBelow uint32) error {
	policy := util.GetAerospikeWritePolicy(s.settings, 0)

	keySource := uaerospike.CalculateKeySource(spend.TxID, spend.Vout, s.utxoBatchSize)

	key, aErr := aerospike.NewKey(s.namespace, s.setName, keySource)
	if aErr != nil {
		if e, ok := aErr.(*aerospike.AerospikeError); ok {
			prometheusUtxoMapErrors.WithLabelValues("Reset", e.ResultCode.String()).Inc()
		} else {
			prometheusUtxoMapErrors.WithLabelValues("Reset", "unknown").Inc()
		}
		return errors.NewProcessingError("error in aerospike NewKey", aErr)
	}

	offset := s.calculateOffsetForOutput(spend.Vout)

	// SpendingData is mandatory after #766 — unspend uses it to verify ownership
	// before reversing the spend. It is forwarded verbatim as arg index 2.
	//
	// Unspend is FENCED to the UDF/Lua path: executeTeranodeOp routes subOpUnspend
	// through the UDF executor even when aerospike_use_native_teranode_ops is on
	// (see useNativeForSubOp). The UDF path always enforces the #766 ownership
	// comparison, whereas the native subOpUnspend=3 dispatcher's enforcement cannot
	// be verified from the client (#899) — so reversing a spend never depends on an
	// unverifiable server build. The other sub-ops keep the native operate-path.
	if spend.SpendingData == nil {
		return errors.NewProcessingError("[Unspend] SpendingData is required for %s:%d", spend.TxID, spend.Vout)
	}

	args := []any{
		int(offset),                // vout adjusted for utxoBatchSize
		spend.UTXOHash[:],          // utxo hash
		spend.SpendingData.Bytes(), // expected stored spending data (mandatory ownership check; #766)
		int(s.GetBlockHeight()),
		s.settings.GetUtxoStoreSpentDeleteRetention(),
	}

	// An outpoint-only spend recorded no utxo hash of its own (its UTXOHash is the zero hash), so
	// its unspend asks teranode.lua to skip the hash comparison; the ownership check still runs.
	// keepBelowHeight follows skipUtxoHash in the Lua signature, and lanesDAH follows
	// keepBelowHeight, so a call that carries one sends the arguments before it too. At lanes with no
	// keepBelow it sends 0, below which no spend is recorded, so every spend is cleared as with no
	// argument. Every other unspend sends the arguments it always did.
	lanes := s.lanesDAH()

	if spend.OutpointOnly || keepBelow > 0 || lanes {
		args = append(args, spend.OutpointOnly)
	}

	if keepBelow > 0 || lanes {
		args = append(args, int(keepBelow))
	}

	if lanes {
		args = append(args, true)
	}

	var (
		ret   any
		opErr aerospike.Error
	)

	if deadline, sendOnce := ctx.Value(sendOnceKey{}).(time.Time); sendOnce {
		opErr = s.shedWrite("free", func() (writeErr aerospike.Error) {
			ret, writeErr = s.client.ExecuteOnceBefore(deadline, policy, key, LuaPackage, "unspend", udfValues(args)...)
			return writeErr
		})
	} else {
		ret, opErr = s.executeTeranodeOp(policy, key, subOpUnspend, "unspend", args...)
	}

	if opErr != nil {
		if e, ok := opErr.(*aerospike.AerospikeError); ok {
			prometheusUtxoMapErrors.WithLabelValues("Reset", e.ResultCode.String()).Inc()
		} else {
			prometheusUtxoMapErrors.WithLabelValues("Reset", "unknown").Inc()
		}
		return errors.NewStorageError("error in aerospike unspend record", opErr)
	}

	res, err := s.ParseLuaMapResponse(ret)
	if err != nil {
		prometheusUtxoMapErrors.WithLabelValues("Reset", "error parsing response").Inc()
		return errors.NewProcessingError("[unspend][%s] error parsing response (value %s): %s", describeUTXOSpend(spend), describeAerospikeValue(ret), err.Error(), err)
	}

	if res.Status == LuaStatusOK && res.Kept {
		s.logger.Warnf("[unspend][%s] kept the spend of vout %d: it was recorded before the record being rolled back (for a conflict loser, neither its slot nor an owed slot move names it; a create records no more than %d owed moves)",
			spend.TxID.String(), spend.Vout, maxSlotMovesOwed)
	}

	if res.Status == LuaStatusOK {
		// Handle signal if present
		if res.Signal == LuaSignalNotAllSpent {
			// Decrement spentExtraRecs on the master record since this child
			// record transitioned from ALLSPENT back to NOTALLSPENT.
			// This mirrors the +1 increment done in handleSpendSignal for ALLSPENT.
			// Pass 0 so the DAH height falls back to the current block height; a
			// decrement clears the DAH (tx no longer all-spent) rather than setting
			// it, so the height is not actually used here.
			if err := s.handleExtraRecords(ctx, spend.TxID, -1, 0); err != nil {
				return err
			}
		}

		if err := s.reconcileChildDAH(spend.TxID, res, s.GetBlockHeight()); err != nil {
			return err
		}
	} else if res.Status == LuaStatusError {
		prometheusUtxoMapErrors.WithLabelValues("Reset", "error response").Inc()

		// A record with no utxos list is the hold a rolled back or removed transaction leaves. For
		// a conflict loser its outputs are as absent as with no record.
		_, loser := ctx.Value(loserUnspendKey{}).(bool)
		if res.ErrorCode == LuaErrorCodeTxNotFound || (loser && res.ErrorCode == LuaErrorCodeUtxosNotFound) {
			return errors.NewNotFoundError("output %s:%d not found", spend.TxID, spend.Vout)
		}

		if res.ErrorCode == LuaErrorCodeUtxoNotFound {
			return errors.NewTxNotFoundError("[unspend][%s] UTXO not found for vout %d: %s", spend.TxID, spend.Vout, res.Message)
		}

		if res.ErrorCode == LuaErrorCodeUtxoHashMismatch {
			return errors.NewUtxoHashMismatchError("[unspend][%s] UTXO hash mismatch for vout %d: %s", spend.TxID, spend.Vout, res.Message)
		}

		return errors.NewStorageError("error in aerospike unspend record: %s", res.Message)
	}

	if !res.Kept {
		prometheusUtxoMapReset.Inc()
	}

	return nil
}

// reversalOf reads what the unspends that run under ctx need from the record they reverse, the one a
// create-first reversal guard names. keepBelow is their keepBelowHeight argument: the
// height below which a recorded spend stays (utxo.KeepBelowHeight), or 0 when ctx carries no
// create-first reversal guard. The store reads the unminedSince of the tentative record being
// rolled back, which is the height the record was created at, or on the claim of a conflict
// loser's removal its loserSince, which is the height of the claim: the loser's own spends are told
// by the slot or the owed list (splitOwnSpends), and a spend recorded at or after loserSince was made
// while the claim was open, by a block that brought the transaction back. A record that is gone, or
// one that carries none, leaves the age rule alone to decide. A read that fails fails the unspend,
// so no spend is cleared that the guard could not judge. loser reports that the record is a conflict
// loser at lanes: it is conflicting, or the claim of a loser's removal is on it.
func (s *Store) reversalOf(ctx context.Context) (keepBelow uint32, loser bool, err error) {
	guard, ok := utxo.ReversalGuardFrom(ctx)
	if !ok || guard.Record == nil {
		return 0, false, nil
	}

	retention := s.settings.GetUtxoStoreBlockHeightRetention()
	if retention == 0 && !s.lanesDAH() {
		return 0, false, nil
	}

	if err := ctx.Err(); err != nil {
		return 0, false, err
	}

	key, aErr := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySource(guard.Record, 0, s.utxoBatchSize))
	if aErr != nil {
		return 0, false, errors.NewProcessingError("[unspend][%s] error in aerospike NewKey", guard.Record.String(), aErr)
	}

	state, err := s.readCreatingState(key)
	if err != nil {
		return 0, false, errors.NewStorageError("[unspend][%s] cannot read the height of the record being rolled back", guard.Record.String(), err)
	}

	var recordHeight uint32

	since, hasSince := state.unminedSince, state.hasUnminedSince
	if state.hasLoserSince {
		since, hasSince = state.loserSince, true
	}

	if hasSince && since > 0 {
		recordHeight = uint32(min(since, math.MaxUint32)) //nolint:gosec // bounded by the min
	}

	loser = s.lanesDAH() && (state.conflicting || state.hasLoserSince)

	if retention == 0 {
		return 0, loser, nil
	}

	return utxo.KeepBelowHeight(recordHeight, max(s.GetBlockHeight(), guard.CallHeight), retention), loser, nil
}

// txa & txb both spending txp

// processConflicting(txb)
//    mark txa conflicting
//    change spend of txp
//    mark txb not conflicting
