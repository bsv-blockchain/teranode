// Package aerospike — native operate-path support for mod-teranode.
//
// Each mod-teranode UDF function (spend, setMined, freeze, ...) can be
// invoked through one of two paths:
//
//  1. UDF path (legacy):  aerospike.NewBatchUDF(..., "<fn>", args...)
//  2. Native path:        aerospike.NewBatchWrite(..., TeranodeModifyOp("SUCCESS", payload))
//
// The native path bypasses the UDF executor and runs under the same
// lock as native ops like LIST_APPEND. It requires both:
//
//   - A server running the BSV fork of aerospike-server (which
//     adds wire opcodes 200/201 and the SUBOP_TABLE dispatcher).
//   - The setting `AerospikeSettings.UseNativeTeranodeOps = true`.
//
// If either is missing, calls fall back transparently to the UDF
// path. The decision is made once at store init and cached.
//
// Call sites should not branch themselves — they use the wrappers
// teranodeBatchRecord / executeTeranodeOp here, which hide the
// path selection.

package aerospike

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"time"

	aerospike "github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/vmihailenco/msgpack/v5"
)

// Sub-op IDs are wire contract — frozen, must match the SUBOP_TABLE
// in modules/mod-teranode/src/main/mod_teranode_native_op.c on the
// server-private fork. Never renumber.
const (
	subOpSpend                  uint8 = 1
	subOpSpendMulti             uint8 = 2
	subOpUnspend                uint8 = 3
	subOpSetMined               uint8 = 4
	subOpFreeze                 uint8 = 5
	subOpUnfreeze               uint8 = 6
	subOpReassign               uint8 = 7
	subOpSetConflicting         uint8 = 8
	subOpPreserveUntil          uint8 = 9
	subOpSetLocked              uint8 = 10
	subOpIncrementSpentExtraRec uint8 = 11
	subOpSetDeleteAtHeight      uint8 = 12
	subOpAddDeletedChildren     uint8 = 13
	subOpMarkLongestChain       uint8 = 14
)

// nativeOpResultBin is the bin name used by the native-op result message.
// Keep this aligned with LuaSuccess so existing batch response parsing works
// for both UDF and native paths.
const nativeOpResultBin = string(LuaSuccess)

// encodeNativeOpPayload serializes a sub-op invocation onto the wire
// as MessagePack `[sub_op_id, [args...]]` matching the dispatcher's
// expected format. A nil args slice is normalized to an empty list so a
// zero-arg sub-op encodes as `[id, []]` rather than `[id, nil]` — the
// documented contract is always an args *list*.
func encodeNativeOpPayload(subOp uint8, args []any) ([]byte, error) {
	if args == nil {
		args = []any{}
	}
	return msgpack.Marshal([]any{subOp, args})
}

// useNativeForSubOp decides whether a given mod-teranode sub-op may use the
// native operate-path. It requires the setting+capability flag, and additionally
// FENCES unspend (subOpUnspend) to the UDF/Lua path regardless of the flag.
//
// Rationale (#899): the UDF unspend path always enforces the #766 SpendingData
// ownership check before reversing a spend. The native path would forward
// SpendingData to the server-fork subOpUnspend=3 dispatcher, whose enforcement
// the startup probe does not exercise — it proves setLocked dispatch and
// spendMulti first-seen semantics (see probeNativeSpendSemantics), not
// unspend's ownership check. Running native unspend against a server that
// accepts sub-op 3 without enforcing ownership (an older fork build, a
// mixed-version cluster, or a dispatcher that silently ignores the arg) would
// be a silent spend-reversal / UTXO-resurrection primitive on the reorg /
// ProcessConflicting / catchup path, so unspend stays on the UDF path. An
// ownership-rejection probe analogous to the spend probe could un-fence it in
// a follow-up once that scenario is exercised end-to-end.
//
// The sub-ops that carry replay protection are fenced separately, on the
// outcome of probeNativeReplayProtection rather than for everyone: spendMulti
// and the single-output spend must consult the replay marker, report idempotent
// matches and record and report each spend's height. addDeletedChildren, which
// nothing in production calls, stays fenced with them. A fork build that passes
// the first-seen probe but predates those semantics keeps the native path for
// every other sub-op and runs these three through the UDF. Those other sub-ops
// do not read the spend heights, which live in their own bin, so an older
// dispatcher serves them correctly.
func (s *Store) useNativeForSubOp(subOp uint8) bool {
	if !s.useNativeTeranodeOps.Load() || subOp == subOpUnspend {
		return false
	}

	if isReplayProtectionSubOp(subOp) {
		return s.nativeReplayProtection.Load()
	}

	return true
}

// isReplayProtectionSubOp reports whether subOp carries replay-protection
// semantics that only probeNativeReplayProtection can vouch for.
func isReplayProtectionSubOp(subOp uint8) bool {
	return subOp == subOpSpendMulti || subOp == subOpSpend || subOp == subOpAddDeletedChildren
}

// useNativeMarkLongestChain reports whether MarkTransactionsOnLongestChain sends native sub-op 14.
// It needs native ops on and its own probe passed, because a server built before sub-op 14 serves
// every other native op.
func (s *Store) useNativeMark() bool {
	return s.useNativeTeranodeOps.Load() && s.useNativeMarkLongestChain.Load()
}

// encodeMarkLongestChainPayload builds the sub-op 14 payload
// [14, [onLongestChain, baseHeight, blockHeightRetention, unminedSinceStamp]]. The arguments do not
// depend on the transaction, so one payload serves every record of a call.
func encodeMarkLongestChainPayload(onLongestChain bool, baseHeight, retention, unminedSinceStamp uint32) ([]byte, error) {
	return encodeNativeOpPayload(subOpMarkLongestChain, []any{onLongestChain, int64(baseHeight), int64(retention), int64(unminedSinceStamp)})
}

// detectNativeMarkLongestChainSupport proves the server serves sub-op 14: it runs the on-chain mark,
// with retention 0 so no deleteAtHeight logic runs, on a short-lived probe record carrying
// unminedSince, and requires an OK response and the bin cleared. A server built before sub-op 14
// answers PARAMETER_ERROR, which keeps the mark on its expression path and every other op native.
func (s *Store) detectNativeMarkLongestChainSupport(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}

	key, err := aerospike.NewKey(s.namespace, s.setName, fmt.Sprintf("_teranode-native-mark-probe-%d-%d", os.Getpid(), time.Now().UnixNano()))
	if err != nil {
		s.logger.Warnf("[teranode-native-op] markLongestChain probe key creation failed: %v; the longest-chain mark keeps its expression path", err)
		return false
	}

	payload, encErr := encodeMarkLongestChainPayload(true, 1, 0, 1)
	if encErr != nil {
		s.logger.Warnf("[teranode-native-op] markLongestChain probe payload encode failed: %v; the longest-chain mark keeps its expression path", encErr)
		return false
	}

	policy := aerospike.NewWritePolicy(0, 0)
	policy.TotalTimeout = 2 * time.Second
	policy.Expiration = 60

	if err = s.client.PutBins(policy, key, aerospike.NewBin(fields.UnminedSince.String(), 7), aerospike.NewBin(fields.TotalExtraRecs.String(), 0)); err != nil {
		s.logger.Warnf("[teranode-native-op] markLongestChain probe record setup failed: %v; the longest-chain mark keeps its expression path", err)
		return false
	}
	defer func() {
		_, _ = s.client.Delete(policy, key)
	}()

	rec, opErr := s.client.Operate(policy, key, aerospike.TeranodeModifyOp(nativeOpResultBin, payload))
	if opErr != nil {
		if hasResultCode(opErr, types.PARAMETER_ERROR) {
			s.logger.Warnf("[teranode-native-op] server does not serve sub-op 14 (markLongestChain); the longest-chain mark keeps its expression path")
		} else {
			s.logger.Warnf("[teranode-native-op] markLongestChain probe failed: %v; the longest-chain mark keeps its expression path", opErr)
		}

		return false
	}

	if rec == nil || rec.Bins == nil {
		s.logger.Warnf("[teranode-native-op] markLongestChain probe returned no record; the longest-chain mark keeps its expression path")
		return false
	}

	res, parseErr := s.ParseLuaMapResponse(rec.Bins[nativeOpResultBin])
	if parseErr != nil || res.Status != LuaStatusOK {
		s.logger.Warnf("[teranode-native-op] markLongestChain probe returned %+v (%v); the longest-chain mark keeps its expression path", res, parseErr)
		return false
	}

	readPolicy := aerospike.NewPolicy()
	readPolicy.TotalTimeout = 2 * time.Second

	after, err := s.client.Get(readPolicy, key, fields.UnminedSince.String())
	if err != nil || after == nil || after.Bins[fields.UnminedSince.String()] != nil {
		s.logger.Warnf("[teranode-native-op] markLongestChain probe did not clear %s (%v); the longest-chain mark keeps its expression path", fields.UnminedSince.String(), err)
		return false
	}

	return true
}

// demoteNativeOnUnsupported permanently demotes the store to the UDF path when
// a mod-teranode operation comes back with PARAMETER_ERROR — the result code an
// unpatched aerospike-server returns for the unknown wire op 200. The startup
// probe samples a single partition master, so a mixed-version cluster (or a
// node rolled back to a stock build after startup) can pass the probe and then
// reject native writes on other partitions at runtime. Without demotion every
// mod-teranode write to those partitions fails for the process lifetime; with
// it the affected batch fails once and everything after falls back to UDF.
//
// Called from the per-record error branches of every native-capable call site
// and from executeTeranodeOp. A no-op when native ops are already off (the
// UDF path can also surface PARAMETER_ERROR for unrelated reasons; we only
// interpret it as "native unsupported" while native ops are active).
func (s *Store) demoteNativeOnUnsupported(err error) {
	if err == nil || !s.useNativeTeranodeOps.Load() {
		return
	}

	if hasResultCode(err, types.PARAMETER_ERROR) && s.useNativeTeranodeOps.CompareAndSwap(true, false) {
		// Clear the replay-protection verdict too. useNativeForSubOp checks
		// useNativeTeranodeOps first, so this is not load-bearing today, but a
		// stale true would re-arm the fenced sub-ops if that order ever changed.
		s.nativeReplayProtection.Store(false)
		s.publishNativeRouting()
		s.logger.Errorf("[teranode-native-op] server rejected a native op with PARAMETER_ERROR; demoting to the UDF path for the rest of this process")
	}
}

// isKeyNotFound reports whether err carries the per-record KEY_NOT_FOUND_ERROR
// result code — the shape a missing record takes on the native path under
// UPDATE_ONLY. The UDF path reports the same condition as a Lua TX_NOT_FOUND
// status instead, so result handlers use this to keep both transports
// producing identical not-found semantics.
func isKeyNotFound(err error) bool {
	return hasResultCode(err, types.KEY_NOT_FOUND_ERROR)
}

// hasResultCode reports whether err carries the given aerospike result code.
//
// The client sets every per-record batch error to a bare *AerospikeError with
// nothing wrapped (BatchRecord.setError in aerospike-client-go v8.7.1-bsv6). The
// pruner sees one of those for about half the parents it touches, the ones it
// already deleted, so that shape is answered from the ResultCode field. Anything
// else takes the full walk: teranode's errors.As, which also unwraps gRPC-wrapped
// errors, then Matches, which follows the aerospike error's own wrapped chain.
// The walk costs ~900ns and 10 allocations a call.
func hasResultCode(err error, code types.ResultCode) bool {
	if bare, ok := err.(*aerospike.AerospikeError); ok { //nolint:errorlint // exact-type fast path; anything wrapped takes errors.As below
		if bare == nil {
			// A typed nil carries no code; the walk below would panic formatting it.
			return false
		}

		if bare.Unwrap() == nil {
			return bare.ResultCode == code
		}
	}

	var aerr aerospike.Error

	return errors.As(err, &aerr) && aerr.Matches(code)
}

// teranodeBatchRecordResponse validates one mod-teranode batch record result
// and extracts its parsed response. Returns:
//   - (res, nil) when the record carries a parseable response map (the caller
//     still branches on res.Status);
//   - (nil, TxNotFoundError) when the record is missing (native UPDATE_ONLY
//     KEY_NOT_FOUND — the UDF path's TX_NOT_FOUND equivalent);
//   - (nil, StorageError) for every other failure shape (nil record, batch
//     error, missing response bin, unparsable response).
//
// prefix is the caller's log tag (e.g. "[freeze][3][txid:vout]") and is
// prepended verbatim to every error. Also feeds demoteNativeOnUnsupported so
// a runtime PARAMETER_ERROR from a mixed-version cluster demotes the store
// to the UDF path.
func (s *Store) teranodeBatchRecordResponse(prefix string, record aerospike.BatchRecordIfc) (*LuaMapResponse, error) {
	if record == nil {
		return nil, errors.NewStorageError("%s missing batch record; %s", prefix, describeAerospikeBatchRecord(record))
	}

	batchRec := record.BatchRec()
	if batchRec == nil {
		return nil, errors.NewStorageError("%s missing batch record; %s", prefix, describeAerospikeBatchRecord(record))
	}

	if batchRec.Err != nil {
		s.demoteNativeOnUnsupported(batchRec.Err)

		if isKeyNotFound(batchRec.Err) {
			return nil, errors.NewTxNotFoundError("%s transaction not found", prefix, batchRec.Err)
		}

		return nil, errors.NewStorageError("%s batch record failed; %s: %s", prefix, describeAerospikeBatchRecord(record), batchRec.Err.Error(), batchRec.Err)
	}

	response := batchRec.Record
	if response == nil || response.Bins == nil || response.Bins[LuaSuccess.String()] == nil {
		return nil, errors.NewStorageError("%s missing expected response bin %q; %s", prefix, LuaSuccess.String(), describeAerospikeBatchRecord(record))
	}

	rawResponse := response.Bins[LuaSuccess.String()]

	res, err := s.ParseLuaMapResponse(rawResponse)
	if err != nil {
		return nil, errors.NewStorageError("%s failed to parse response bin %q (value %s); %s: %s", prefix, LuaSuccess.String(), describeAerospikeValue(rawResponse), describeAerospikeBatchRecord(record), err.Error(), err)
	}

	return res, nil
}

// teranodeBatchRecord builds a BatchRecord that invokes a mod-teranode
// function. The record uses either the native operate-path (when the
// store has determined both the setting + capability allow it) or the
// legacy UDF path. Args must be plain Go values (int64, []byte, bool,
// string, []any, map[any]any, ...) that round-trip through both
// MessagePack and aerospike.NewValue.
//
// udfPolicy / udfPackage are used only when falling back to the UDF
// path — on the native path only udfPolicy's FilterExpression is
// honoured; any other non-default BatchUDFPolicy field is dropped.
// Most call sites pass LuaPackage as udfPackage; setMined optionally
// uses LuaPackageMined; spendMulti optionally uses one of
// s.spendLuaPackages. Pass nil for udfPolicy to get default.
func (s *Store) teranodeBatchRecord(
	udfPolicy *aerospike.BatchUDFPolicy,
	udfPackage string,
	key *aerospike.Key,
	subOp uint8,
	udfFnName string,
	args ...any,
) aerospike.BatchRecordIfc {
	if s.useNativeForSubOp(subOp) {
		payload, err := encodeNativeOpPayload(subOp, args)
		if err != nil {
			// Fallback: encoding shouldn't fail for plain Go types.
			// Log once and use UDF.
			s.logger.Warnf("[teranodeBatchRecord] msgpack encode failed for sub_op=%d: %v; falling back to UDF",
				subOp, err)
			return s.teranodeBatchUDFRecord(udfPolicy, udfPackage, key, udfFnName, args)
		}

		return s.nativeOpBatchWrite(udfPolicy, key, payload)
	}
	return s.teranodeBatchUDFRecord(udfPolicy, udfPackage, key, udfFnName, args)
}

// nativeOpBatchWrite wraps an encoded mod-teranode payload in the native
// operate-path BatchWrite.
func (s *Store) nativeOpBatchWrite(udfPolicy *aerospike.BatchUDFPolicy, key *aerospike.Key, payload []byte) aerospike.BatchRecordIfc {
	// Reuse the Store's shared filterless BatchWritePolicy (allocated once
	// in initNativeTeranodeOps) on the hot path. The Aerospike client only
	// reads from the policy during BatchOperate, and no caller mutates it
	// after init.
	writePolicy := s.nativeOpBatchWritePolicy

	// Carry a caller-supplied server-side FilterExpression onto the native
	// write so filtered-out records are skipped server-side exactly as on
	// the UDF path. PreserveTransactions sets the deleteAtHeight/preserveUntil
	// eligibility gate here; without carrying it the native path would write
	// preserveUntil to every record — including the partially-spent parents
	// the gate deliberately excludes. Allocate a per-call copy only when a
	// filter is actually present (today only subOpPreserveUntil), leaving the
	// shared filterless policy for the hot spend/setMined/locked ops.
	if udfPolicy != nil && udfPolicy.FilterExpression != nil {
		wp := *s.nativeOpBatchWritePolicy
		wp.FilterExpression = udfPolicy.FilterExpression
		writePolicy = &wp
	}

	return aerospike.NewBatchWrite(
		writePolicy,
		key,
		aerospike.TeranodeModifyOp(nativeOpResultBin, payload),
	)
}

// teranodeBatchUDFRecord is the UDF-path branch of teranodeBatchRecord.
// Split out so it can also be called explicitly when a fallback is
// needed mid-flight (e.g. after the native path returned an error
// the call site classifies as transient).
func (s *Store) teranodeBatchUDFRecord(
	udfPolicy *aerospike.BatchUDFPolicy,
	udfPackage string,
	key *aerospike.Key,
	udfFnName string,
	args []any,
) aerospike.BatchRecordIfc {
	if udfPolicy == nil {
		udfPolicy = aerospike.NewBatchUDFPolicy()
	}
	if udfPackage == "" {
		udfPackage = LuaPackage
	}
	udfArgs := make([]aerospike.Value, len(args))
	for i, a := range args {
		udfArgs[i] = aerospike.NewValue(a)
	}
	return aerospike.NewBatchUDF(udfPolicy, key, udfPackage, udfFnName, udfArgs...)
}

// executeTeranodeOp issues a single-record (non-batch) mod-teranode
// invocation against the store. Returns the same shape of result as
// client.Execute would, regardless of which path was taken: an
// interface{} carrying the result map (or nil if the function
// returned no value).
func (s *Store) executeTeranodeOp(
	udfPolicy *aerospike.WritePolicy,
	key *aerospike.Key,
	subOp uint8,
	udfFnName string,
	args ...any,
) (any, aerospike.Error) {
	if s.useNativeForSubOp(subOp) {
		payload, err := encodeNativeOpPayload(subOp, args)
		if err != nil {
			s.logger.Warnf("[executeTeranodeOp] msgpack encode failed for sub_op=%d: %v; falling back to UDF",
				subOp, err)
			return s.executeTeranodeUDF(udfPolicy, key, udfFnName, args)
		}
		// Reuse the caller's WritePolicy so timeouts/retries/commit-level/TTL stay
		// consistent with the UDF path. Only synthesise a default when the caller
		// passed nil (the UDF path's client.Execute tolerates a nil policy, but
		// client.Operate does not).
		writePolicy := udfPolicy
		if writePolicy == nil {
			writePolicy = aerospike.NewWritePolicy(0, 0)
		}
		rec, opErr := s.client.Operate(writePolicy, key, aerospike.TeranodeModifyOp(nativeOpResultBin, payload))
		if opErr != nil {
			s.demoteNativeOnUnsupported(opErr)
			return nil, opErr
		}
		if rec == nil || rec.Bins == nil {
			return nil, nil
		}
		return rec.Bins[nativeOpResultBin], nil
	}
	return s.executeTeranodeUDF(udfPolicy, key, udfFnName, args)
}

func (s *Store) executeTeranodeUDF(
	udfPolicy *aerospike.WritePolicy,
	key *aerospike.Key,
	udfFnName string,
	args []any,
) (any, aerospike.Error) {
	udfArgs := make([]aerospike.Value, len(args))
	for i, a := range args {
		udfArgs[i] = aerospike.NewValue(a)
	}
	return s.client.Execute(udfPolicy, key, LuaPackage, udfFnName, udfArgs...)
}

// detectNativeTeranodeOpSupport probes the cluster to confirm it
// understands AS_MSG_OP_TERANODE_MODIFY (wire op 200). Returns true
// only when the server accepts a valid native sub-op, returns a parseable
// response, applies the expected record mutation, AND proves spend
// semantics: a synthetic single-UTXO record built through the production
// GetBinsToStore path must spend natively and then REJECT a re-spend
// with different SpendingData (LuaErrorCodeSpent). Anything else biases
// toward false-negative so the fallback never runs against a server that
// doesn't support the op — or supports the opcode without enforcing
// first-seen on spend.
//
// The probe honours ctx between round-trips: cancellation aborts it and
// falls back to the UDF path.
//
// Called once during store construction; the result is cached in
// s.useNativeTeranodeOps.
func (s *Store) detectNativeTeranodeOpSupport(ctx context.Context) bool {
	if !s.settings.Aerospike.UseNativeTeranodeOps {
		return false
	}

	if ctx.Err() != nil {
		s.logger.Warnf("[teranode-native-op] probe aborted by context: %v; falling back to UDF path", ctx.Err())
		return false
	}

	// Probe key — chosen to never collide with real txid keys (always
	// 32 bytes / chainhash). Create a short-lived record and run a valid
	// setLocked sub-op via TeranodeModifyOp: a patched server recognises wire
	// op 200, executes the sub-op, and returns a structured response; an
	// unpatched server rejects the unknown opcode with PARAMETER_ERROR.
	// Per-process probe key. Two teranode instances booting concurrently against
	// the same cluster would otherwise share the same key — their PutBins /
	// Operate / Get sequences can interleave so one instance observes a record
	// whose Locked bin was overwritten by the other and returns a false-negative.
	// PID + nanosecond starttime is unique across simultaneous processes on any
	// host, and the probe record's 60s TTL bounds the namespace residency in the
	// rare case Delete fails.
	probeKeyName := fmt.Sprintf("_teranode-native-op-probe-%d-%d", os.Getpid(), time.Now().UnixNano())
	probeKey, err := aerospike.NewKey(s.namespace, s.setName, probeKeyName)
	if err != nil {
		s.logger.Warnf("[teranode-native-op] probe key creation failed: %v; falling back to UDF path", err)
		return false
	}

	payload, encErr := encodeNativeOpPayload(subOpSetLocked, []any{true})
	if encErr != nil {
		s.logger.Warnf("[teranode-native-op] probe payload encode failed: %v; falling back to UDF path", encErr)
		return false
	}

	probeOp := aerospike.TeranodeModifyOp(nativeOpResultBin, payload)

	policy := aerospike.NewWritePolicy(0, 0)
	policy.TotalTimeout = 2 * time.Second
	policy.Expiration = 60

	if putErr := s.client.PutBins(policy, probeKey, aerospike.NewBin("_nativeProbe", true)); putErr != nil {
		s.logger.Warnf("[teranode-native-op] probe record setup failed: %v; falling back to UDF path", putErr)
		return false
	}
	defer func() {
		_, _ = s.client.Delete(policy, probeKey)
	}()

	if ctx.Err() != nil {
		s.logger.Warnf("[teranode-native-op] probe aborted by context: %v; falling back to UDF path", ctx.Err())
		return false
	}

	rec, opErr := s.client.Operate(policy, probeKey, probeOp)
	if opErr == nil {
		if rec == nil || rec.Bins == nil || rec.Bins[nativeOpResultBin] == nil {
			s.logger.Warnf("[teranode-native-op] probe returned no %q bin; %s; falling back to UDF path", nativeOpResultBin, describeAerospikeRecord(rec))
			return false
		}

		rawResponse := rec.Bins[nativeOpResultBin]
		res, parseErr := s.ParseLuaMapResponse(rawResponse)
		if parseErr != nil {
			s.logger.Warnf("[teranode-native-op] probe returned unparsable response bin %q (value %s); %s: %v; falling back to UDF path", nativeOpResultBin, describeAerospikeValue(rawResponse), describeAerospikeRecord(rec), parseErr)
			return false
		}

		if res.Status != LuaStatusOK {
			s.logger.Warnf("[teranode-native-op] probe returned non-OK response (%+v); falling back to UDF path", res)
			return false
		}

		readPolicy := aerospike.NewPolicy()
		readPolicy.TotalTimeout = 2 * time.Second

		probeRecord, readErr := s.client.Get(readPolicy, probeKey, fields.Locked.String())
		if readErr != nil {
			s.logger.Warnf("[teranode-native-op] probe verification failed: %v; falling back to UDF path", readErr)
			return false
		}
		if probeRecord == nil || probeRecord.Bins == nil {
			s.logger.Warnf("[teranode-native-op] probe verification returned no record; falling back to UDF path")
			return false
		}
		if locked, ok := probeRecord.Bins[fields.Locked.String()].(bool); !ok || !locked {
			s.logger.Warnf("[teranode-native-op] probe did not set %q=true; falling back to UDF path", fields.Locked.String())
			return false
		}

		if ctx.Err() != nil {
			s.logger.Warnf("[teranode-native-op] probe aborted by context: %v; falling back to UDF path", ctx.Err())
			return false
		}

		// Opcode dispatch is proven; now prove the semantics the gate actually
		// protects. spendMulti is the consensus-critical sub-op — an opcode-only
		// probe says nothing about first-seen enforcement.
		if !s.probeNativeSpendSemantics(ctx, policy) {
			return false
		}

		// First-seen enforcement is not the only semantics spendMulti carries.
		// The pruner's replay marker and the idempotent-match report are both
		// enforced in teranode.lua, and neither is exercised above. A dispatcher
		// that fails this keeps the native path for every other sub-op; only the
		// replay-protection sub-ops are fenced (useNativeForSubOp).
		s.recordReplayProtection(s.probeNativeReplayProtectionVerdict(ctx, policy))

		// An outpoint-only spend item asks the dispatcher to skip the utxo-hash comparison. A build
		// that predates the key compares the zero hash and refuses every such spend, which is safe
		// but would stall a below-checkpoint sync, so those spends stay on the UDF until proven.
		// They ride spendMulti, so replay protection must hold first.
		s.nativeOutpointOnly.Store(s.nativeReplayProtection.Load() && s.probeNativeOutpointOnly(ctx, outpointOnlyProbePolicy()))

		return true
	}

	var aerr aerospike.Error
	if errors.As(opErr, &aerr) {
		if aerr.Matches(types.PARAMETER_ERROR) {
			s.logger.Infof("[teranode-native-op] server rejected native-op probe; falling back to UDF path")
			return false
		}
		s.logger.Warnf("[teranode-native-op] probe got unexpected error code (%v); "+
			"falling back to UDF path", aerr)
		return false
	}

	s.logger.Warnf("[teranode-native-op] probe failed with non-aerospike error (%v); "+
		"falling back to UDF path", opErr)
	return false
}

// probeNativeSpendSemantics proves the native dispatcher enforces first-seen
// spend semantics before spendMulti is allowed onto the native path. The UDF
// unspend fence exists because server-side enforcement cannot be read from
// the client; for spend it CAN be exercised: build a synthetic single-UTXO
// record through the production GetBinsToStore path (so the record layout is
// exactly what real transactions get), spend it natively, then attempt a
// re-spend of the same offset with different SpendingData and require the
// dispatcher to reject it with LuaErrorCodeSpent. Any other outcome — first
// spend fails, re-spend succeeds, re-spend fails with anything but SPENT —
// reports unsupported and keeps the store on the UDF path.
//
// The record is keyed with the same CalculateKeySource form as real records;
// the synthetic transaction's satoshi value carries per-process entropy so
// concurrent booting instances never contend on one probe record. The 60s
// TTL on the shared probe policy bounds residue if the deferred Delete fails.
func (s *Store) probeNativeSpendSemantics(ctx context.Context, policy *aerospike.WritePolicy) bool {
	const (
		probeBlockHeight = uint32(1)
		probeVout        = uint32(0)
	)

	if s.utxoBatchSize <= 0 {
		s.logger.Warnf("[teranode-native-op] spend probe skipped: invalid utxoBatchSize %d; falling back to UDF path", s.utxoBatchSize)
		return false
	}

	key, utxoHashes, cleanup, built := s.buildProbeRecord(policy, "spend probe", probeBlockHeight, probeVout)
	if !built {
		return false
	}

	defer cleanup()

	spendOnce := func(spendingData *spendpkg.SpendingData) (*LuaMapResponse, bool) {
		return s.nativeProbeSpend(ctx, policy, "spend probe", key, utxoHashes[0], spendingData, probeBlockHeight, probeVout)
	}

	firstRes, ok := spendOnce(spendpkg.NewSpendingData(&chainhash.Hash{0x01}, 0))
	if !ok {
		return false
	}
	if firstRes.Status != LuaStatusOK || len(firstRes.Errors) != 0 {
		s.logger.Warnf("[teranode-native-op] spend probe first spend not accepted (%+v); falling back to UDF path", firstRes)
		return false
	}

	secondRes, ok := spendOnce(spendpkg.NewSpendingData(&chainhash.Hash{0x02}, 0))
	if !ok {
		return false
	}

	if secondRes.Status != LuaStatusError {
		s.logger.Warnf("[teranode-native-op] spend probe double-spend was NOT rejected (%+v); native dispatcher does not enforce first-seen; falling back to UDF path", secondRes)
		return false
	}

	if !rejectsWith(secondRes, LuaErrorCodeSpent) {
		s.logger.Warnf("[teranode-native-op] spend probe double-spend rejected with wrong error (%+v), want %s; falling back to UDF path", secondRes, LuaErrorCodeSpent)
		return false
	}

	return true
}

// nativeSupportProbes are the start-up probes initNativeTeranodeOps runs: the
// native opcode and spend semantics (which record the replay-protection verdict),
// then an independent longest-chain probe gated on that first result.
type nativeSupportProbes struct {
	ops, markLongestChain func(ctx context.Context) bool
}

// initNativeTeranodeOps caches the native-op decision on the store and
// allocates the shared BatchWritePolicy used by every record the native-op
// path emits. Idempotent; safe to call from store construction.
//
// nativeOpBatchWritePolicy is shared across every NewBatchWrite the native
// path constructs (one allocation per Store, not per record). The Aerospike
// client only reads from this policy during BatchOperate, so concurrent reads
// from many goroutines are safe. Do NOT mutate the policy after this call.
func (s *Store) initNativeTeranodeOps(ctx context.Context) {
	probes := nativeSupportProbes{
		ops:              s.detectNativeTeranodeOpSupport,
		markLongestChain: s.detectNativeMarkLongestChainSupport,
	}

	if s.nativeProbes != nil {
		probes = *s.nativeProbes
	}

	supported := probes.ops(ctx)
	s.useNativeTeranodeOps.Store(supported)
	s.useNativeMarkLongestChain.Store(supported && probes.markLongestChain(ctx))
	s.nativeOpBatchWritePolicy = aerospike.NewBatchWritePolicy()
	// UPDATE_ONLY: a mod-teranode invocation must never create a record. On
	// the UDF path a missing key runs the Lua function against no record and
	// returns TX_NOT_FOUND without persisting anything; the native dispatcher
	// lives out-of-repo, so pin the guarantee client-side. A missing record
	// therefore surfaces as a per-record KEY_NOT_FOUND_ERROR, which the result
	// handlers map to the same TX_NOT_FOUND semantics as the Lua status.
	s.nativeOpBatchWritePolicy.RecordExistsAction = aerospike.UPDATE_ONLY

	if s.settings.Aerospike.UseNativeTeranodeOps && !supported {
		s.logger.Infof("[teranode-native-op] setting requested native ops but server " +
			"capability probe rejected; using UDF path")
	} else if supported {
		s.logger.Infof("[teranode-native-op] enabled (op type 200, sub_op_id wire format)")
	}

	s.publishNativeRouting()
}

// buildProbeRecord writes a throwaway single-UTXO record through the production
// GetBinsToStore path, so a probe exercises exactly the record layout real
// transactions get. Returns the record's key, its UTXO hashes, and a cleanup
// that removes it; the 60s TTL on the probe policy bounds residue if that fails.
//
// The synthetic transaction's satoshi value carries per-process entropy, so its
// txid and therefore its record key are unique and two instances booting against
// one cluster never contend on the same probe record.
func (s *Store) buildProbeRecord(policy *aerospike.WritePolicy, label string, blockHeight uint32, vout uint32) (*aerospike.Key, []*chainhash.Hash, func(), bool) {
	noop := func() {}

	if s.utxoBatchSize <= 0 {
		s.logger.Warnf("[teranode-native-op] %s skipped: invalid utxoBatchSize %d; falling back to UDF path", label, s.utxoBatchSize)
		return nil, nil, noop, false
	}

	lockingScript, scriptErr := bscript.NewFromHexString("76a914000000000000000000000000000000000000000088ac")
	if scriptErr != nil {
		s.logger.Warnf("[teranode-native-op] %s script build failed: %v; falling back to UDF path", label, scriptErr)
		return nil, nil, noop, false
	}

	tx := bt.NewTx()
	tx.Outputs = append(tx.Outputs, &bt.Output{
		Satoshis:      (uint64(os.Getpid())<<32 | uint64(time.Now().UnixNano())&0xFFFFFFFF) | 1,
		LockingScript: lockingScript,
	})

	txHash := tx.TxIDChainHash()

	utxoHashes, hashErr := utxo.GetUtxoHashes(tx, txHash)
	if hashErr != nil || len(utxoHashes) != 1 {
		s.logger.Warnf("[teranode-native-op] %s utxo hash failed (%v, %d hashes); falling back to UDF path", label, hashErr, len(utxoHashes))
		return nil, nil, noop, false
	}

	bins, binsErr := s.GetBinsToStore(tx, blockHeight, nil, nil, nil, false, txHash, false, false, false, lane.None, nil)
	if binsErr != nil || len(bins) != 1 {
		s.logger.Warnf("[teranode-native-op] %s record build failed (%v, %d batches); falling back to UDF path", label, binsErr, len(bins))
		return nil, nil, noop, false
	}

	key, keyErr := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySource(txHash, vout, s.utxoBatchSize))
	if keyErr != nil {
		s.logger.Warnf("[teranode-native-op] %s key creation failed: %v; falling back to UDF path", label, keyErr)
		return nil, nil, noop, false
	}

	if putErr := s.client.PutBins(policy, key, bins[0]...); putErr != nil {
		s.logger.Warnf("[teranode-native-op] %s record setup failed: %v; falling back to UDF path", label, putErr)
		return nil, nil, noop, false
	}

	return key, utxoHashes, func() { _, _ = s.client.Delete(policy, key) }, true
}

// probeSpendIdx is the batch index the probe gives its one spend. It is deliberately not 0:
// the probe record's offset and vOut are both 0, and a dispatcher that reports a match or an
// error under the offset or the vout instead of the idx would otherwise read as correct. The
// store keys everything a spendMulti reports by this idx, so the probe has to tell them apart.
const probeSpendIdx = 7

// probeSpendItem builds the probe's one spend item. Its idx differs from its offset and vOut.
func (s *Store) probeSpendItem(utxoHash *chainhash.Hash, spendingData *spendpkg.SpendingData, vout uint32) aerospike.MapValue {
	return aerospike.NewMapValue(map[any]any{
		"idx":          probeSpendIdx,
		"offset":       s.calculateOffsetForOutput(vout),
		"vOut":         vout,
		"utxoHash":     utxoHash[:],
		"spendingData": spendingData.Bytes(),
	})
}

// nativeProbeSpend issues one spendMulti through the native dispatcher against a
// probe record and returns the parsed response.
func (s *Store) nativeProbeSpend(ctx context.Context, policy *aerospike.WritePolicy, label string, key *aerospike.Key,
	utxoHash *chainhash.Hash, spendingData *spendpkg.SpendingData, blockHeight uint32, vout uint32) (*LuaMapResponse, bool) {
	return s.nativeProbeSpendItems(ctx, policy, label, key, []aerospike.MapValue{s.probeSpendItem(utxoHash, spendingData, vout)}, blockHeight)
}

// nativeProbeSpendItems issues one spendMulti of items through the native dispatcher against a
// probe record and returns the parsed response.
func (s *Store) nativeProbeSpendItems(ctx context.Context, policy *aerospike.WritePolicy, label string, key *aerospike.Key,
	items []aerospike.MapValue, blockHeight uint32) (*LuaMapResponse, bool) {
	if ctx.Err() != nil {
		s.logger.Warnf("[teranode-native-op] %s aborted by context: %v; falling back to UDF path", label, ctx.Err())
		return nil, false
	}

	payload, encErr := encodeNativeOpPayload(subOpSpendMulti, []any{
		items, false, false, blockHeight, s.settings.GetUtxoStoreSpentDeleteRetention(),
	})
	if encErr != nil {
		s.logger.Warnf("[teranode-native-op] %s payload encode failed: %v; falling back to UDF path", label, encErr)
		return nil, false
	}

	rec, opErr := s.client.Operate(policy, key, aerospike.TeranodeModifyOp(nativeOpResultBin, payload))
	if opErr != nil {
		s.logger.Warnf("[teranode-native-op] %s operate failed: %v; falling back to UDF path", label, opErr)
		return nil, false
	}

	if rec == nil || rec.Bins == nil || rec.Bins[nativeOpResultBin] == nil {
		s.logger.Warnf("[teranode-native-op] %s returned no %q bin; %s; falling back to UDF path", label, nativeOpResultBin, describeAerospikeRecord(rec))
		return nil, false
	}

	res, parseErr := s.ParseLuaMapResponse(rec.Bins[nativeOpResultBin])
	if parseErr != nil {
		s.logger.Warnf("[teranode-native-op] %s returned unparsable response (value %s): %v; falling back to UDF path", label, describeAerospikeValue(rec.Bins[nativeOpResultBin]), parseErr)
		return nil, false
	}

	return res, true
}

// replayProbeVerdict is what probeNativeReplayProtectionVerdict concluded.
type replayProbeVerdict uint8

const (
	// replayProbeProven: the dispatcher enforces the replay marker and reports idempotent matches.
	replayProbeProven replayProbeVerdict = iota
	// replayProbeMismatch: the server answered the probe, and the answer says the dispatcher
	// predates one of the semantics. That is a server build older than this release.
	replayProbeMismatch
	// replayProbeUnavailable: the probe could not finish, for a setup or transport failure, a
	// refused opcode or a cancelled context. It says nothing about the server build.
	replayProbeUnavailable
)

// recordReplayProtection stores the probe's verdict and says what happened. The verdict is final
// for the life of the process, so a mismatch is an Error that names the cost, and a probe that
// could not finish is a Warn that says it is not retried. It does not publish the routing gauge:
// it runs inside the probe, before initNativeTeranodeOps has stored useNativeTeranodeOps, so a
// publish here would write 0 for the route. initNativeTeranodeOps publishes once the whole
// decision is made.
func (s *Store) recordReplayProtection(verdict replayProbeVerdict) {
	s.nativeReplayProtection.Store(verdict == replayProbeProven)

	switch verdict {
	case replayProbeMismatch:
		s.logger.Errorf("[teranode-native-op] native ops are enabled but the dispatcher does not prove replay protection (it does not enforce the replay marker, does not report idempotent matches or does not record and report the spend height); spendMulti, spend and addDeletedChildren run on the UDF path for the life of this process, slower but correct. Deploy the mod-teranode build that records the spend height. Every other sub-op keeps its routing and unspend is always UDF")
	case replayProbeUnavailable:
		s.logger.Warnf("[teranode-native-op] the replay-protection probe could not finish (see the probe message above); spendMulti, spend and addDeletedChildren run on the UDF path for the life of this process because the verdict is not retried, every other sub-op keeps its routing and unspend is always UDF")
	}
}

// The routes of the native routing gauge.
const (
	nativeRouteReplayProtection = "replay_protection"
	nativeRouteOutpointOnly     = "outpoint_only"
	// routeOutpointOnlyMode is 1 when the server proved the outpoint-only skip on the UDF, so
	// below-checkpoint blocks spend by outpoint at all, natively or not.
	routeOutpointOnlyMode = "outpoint_only_mode"
)

// publishNativeRouting sets the native routing gauge from the store's current decisions.
// It is called wherever one of them changes.
func (s *Store) publishNativeRouting() {
	if prometheusAerospikeNativeRouting == nil {
		return
	}

	set := func(route string, native bool) {
		value := 0.0
		if native {
			value = 1
		}

		prometheusAerospikeNativeRouting.WithLabelValues(route).Set(value)
	}

	set(nativeRouteReplayProtection, s.useNativeTeranodeOps.Load() && s.nativeReplayProtection.Load())
	set(nativeRouteOutpointOnly, s.outpointOnly.Load() && s.useNativeTeranodeOps.Load() && s.nativeReplayProtection.Load() && s.nativeOutpointOnly.Load())
	set(routeOutpointOnlyMode, s.outpointOnly.Load())
}

// probeNativeReplayProtection reports whether probeNativeReplayProtectionVerdict proved the
// dispatcher.
func (s *Store) probeNativeReplayProtection(ctx context.Context, policy *aerospike.WritePolicy) bool {
	return s.probeNativeReplayProtectionVerdict(ctx, policy) == replayProbeProven
}

// probeNativeReplayProtectionVerdict proves the native dispatcher honours the three
// spendMulti semantics replay protection depends on, before spendMulti is allowed
// onto the native path: the deletedChildren refusal, the idempotent list, and the
// spend height in idempotentHeights.
//
// All three are enforced in teranode.lua and none is visible to the client, so
// like the first-seen probe beside it they are exercised rather than assumed.
// A Lua change is version-gated by bumping LuaPackage; the native dispatcher
// lives in the server fork and has no such gate, so a build that predates any
// of them is indistinguishable from one that implements it except by asking.
//
//  1. The replay marker. A pruner before the spend height wrote the pruned
//     child's txid into the parent's deletedChildren bin before deleting it, and
//     a later spend by that child of an output that still names it must be
//     rejected; teranode.lua still does, for the children those pruners marked.
//     A dispatcher that ignores the bin accepts the replay and recreates a mined,
//     fully spent transaction with unspent outputs. The expression fast path does not save
//     us: a re-spend there is FILTERED_OUT and re-issued through this same sub-op.
//
//  2. The idempotent report. A re-spend by the same spender writes nothing, and
//     the response says so in its idempotent list. Spend uses that to keep a
//     historical confirmed spend out of the rollback set when another input of
//     the same transaction fails; a dispatcher that omits the list makes the
//     store unspend a confirmed output, which is a double-spend of it.
//
//  3. The spend height. A fresh spend records its block height in the spendHeights bin,
//     and an idempotent match reports the height it recorded, in idempotentHeights
//     keyed by the spend's idx. The store refuses a replay of a pruned
//     transaction from that height (utxo.IsHistoricalSpend). A dispatcher that
//     records and reports none makes every match count as young, so no replay of a
//     pruned transaction would ever be refused.
//
// A failure keeps spendMulti, spend and addDeletedChildren on the UDF path,
// where all of this is enforced in-repo; every other sub-op keeps its routing,
// and unspend is always UDF. That is the whole point: the native path stays
// available to a fork build that implements them, rather than being fenced off
// for everyone.
func (s *Store) probeNativeReplayProtectionVerdict(ctx context.Context, policy *aerospike.WritePolicy) replayProbeVerdict {
	const (
		probeBlockHeight       = uint32(1)
		probeRepeatBlockHeight = uint32(5)
		probeVout              = uint32(0)
	)

	// Stage 1: a spend by a child the parent records as already pruned.
	markerKey, markerHashes, markerCleanup, built := s.buildProbeRecord(policy, "replay-marker probe", probeBlockHeight, probeVout)
	if !built {
		return replayProbeUnavailable
	}

	defer markerCleanup()

	prunedChild := spendpkg.NewSpendingData(&chainhash.Hash{0x03}, 0)

	// The child's original spend, so the output names it, as it does for every
	// child the pruner marks.
	spentRes, ok := s.nativeProbeSpend(ctx, policy, "replay-marker probe", markerKey, markerHashes[0],
		prunedChild, probeBlockHeight, probeVout)
	if !ok {
		return replayProbeUnavailable
	}

	if spentRes.Status != LuaStatusOK || len(spentRes.Errors) != 0 {
		s.logger.Warnf("[teranode-native-op] replay-marker probe: the child's first spend was not accepted (%+v); falling back to UDF path", spentRes)
		return replayProbeMismatch
	}

	// Planted with the pruner's own write, so the probe proves the native spend
	// reads the marker in the key format and value the pruner writes.
	if !s.probePlantMarker(ctx, policy, markerKey, prunedChild.TxID) {
		return replayProbeUnavailable
	}

	markerRes, ok := s.nativeProbeSpend(ctx, policy, "replay-marker probe", markerKey, markerHashes[0],
		prunedChild, probeBlockHeight, probeVout)
	if !ok {
		return replayProbeUnavailable
	}

	if markerRes.Status != LuaStatusError {
		s.logger.Warnf("[teranode-native-op] replay-marker probe: a spend by an already-pruned child was NOT rejected (%+v); "+
			"the native dispatcher does not enforce %q, so pruning is not replay-safe on it; falling back to UDF path",
			markerRes, fields.DeletedChildren.String())
		return replayProbeMismatch
	}

	if !probeReplayRejected(markerRes) {
		s.logger.Warnf("[teranode-native-op] replay-marker probe: pruned-child spend rejected with the wrong error (%+v), want %s; falling back to UDF path",
			markerRes, LuaErrorCodeInvalidSpend)
		return replayProbeMismatch
	}

	// Stage 2: a re-spend by the same spender must be reported as idempotent.
	idemKey, idemHashes, idemCleanup, built := s.buildProbeRecord(policy, "idempotent-report probe", probeBlockHeight, probeVout)
	if !built {
		return replayProbeUnavailable
	}

	defer idemCleanup()

	spender := spendpkg.NewSpendingData(&chainhash.Hash{0x04}, 0)

	firstRes, ok := s.nativeProbeSpend(ctx, policy, "idempotent-report probe", idemKey, idemHashes[0], spender, probeBlockHeight, probeVout)
	if !ok {
		return replayProbeUnavailable
	}

	if firstRes.Status != LuaStatusOK || len(firstRes.Errors) != 0 {
		s.logger.Warnf("[teranode-native-op] idempotent-report probe: first spend not accepted (%+v); falling back to UDF path", firstRes)
		return replayProbeMismatch
	}

	// The repeat comes at a later height than the first spend, so a dispatcher that echoes the
	// incoming height instead of reporting the one it recorded cannot pass.
	repeatRes, ok := s.nativeProbeSpend(ctx, policy, "idempotent-report probe", idemKey, idemHashes[0], spender, probeRepeatBlockHeight, probeVout)
	if !ok {
		return replayProbeUnavailable
	}

	if repeatRes.Status != LuaStatusOK || len(repeatRes.Errors) != 0 {
		s.logger.Warnf("[teranode-native-op] idempotent-report probe: re-spend by the same spender was not accepted (%+v); falling back to UDF path", repeatRes)
		return replayProbeMismatch
	}

	if !probeReportsIdempotent(repeatRes) {
		s.logger.Warnf("[teranode-native-op] idempotent-report probe: a re-spend by the same spender was accepted but not reported as idempotent (%+v); "+
			"the rollback would reverse a confirmed spend on this dispatcher; falling back to UDF path", repeatRes)
		return replayProbeMismatch
	}

	// Stage 3: the match must carry the height the first spend recorded. The store refuses a
	// replay of a pruned transaction from that height. A match reported without one never counts
	// as history, so on a dispatcher that does not record and report it every match is young and
	// no replay of a pruned transaction is refused. The UDF path records the height.
	if !probeReportsHeight(repeatRes, probeBlockHeight) {
		s.logger.Warnf("[teranode-native-op] spend-height probe: the re-spend was reported as idempotent without the height the first spend recorded (%+v, want %d); "+
			"the dispatcher does not record and report the spend height, so no replay of a pruned transaction would be refused; falling back to UDF path", repeatRes, probeBlockHeight)
		return replayProbeMismatch
	}

	return replayProbeProven
}

// probePlantMarker records child as pruned on a probe record with the marker an older pruner
// left, {child.String(): true} in the deletedChildren bin, written here as a plain MapPutItems.
// The pruner no longer writes it, but the Lua spend still refuses a child marked by a pruner that
// did, so the native spend must too.
func (s *Store) probePlantMarker(ctx context.Context, policy *aerospike.WritePolicy, key *aerospike.Key, child *chainhash.Hash) bool {
	if ctx.Err() != nil {
		s.logger.Warnf("[teranode-native-op] replay-marker probe aborted by context: %v", ctx.Err())
		return false
	}

	items := map[interface{}]interface{}{child.String(): true}

	if _, opErr := s.client.Operate(policy, key, aerospike.MapPutItemsOp(aerospike.DefaultMapPolicy(), fields.DeletedChildren.String(), items)); opErr != nil {
		s.logger.Warnf("[teranode-native-op] replay-marker probe could not write %q: %v", fields.DeletedChildren.String(), opErr)
		return false
	}

	return true
}

// rejectsWith reports whether a spend response is a rejection carrying code,
// either as the whole-response code or against one of the spends in the batch.
// Extracted so a probe verdict can be tested without a server: a stock container
// refuses the opcode outright, so the probe demotes long before it reaches these
// decisions, and only a fork image exercises them end to end.
func rejectsWith(res *LuaMapResponse, code LuaErrorCode) bool {
	if res == nil || res.Status != LuaStatusError {
		return false
	}

	if res.ErrorCode == code {
		return true
	}

	for _, e := range res.Errors {
		if e.ErrorCode == code {
			return true
		}
	}

	return false
}

// rejectsItemWith reports whether a spend response is a rejection that carries code against
// the spend at idx, the way teranode.lua reports it. A whole-response code, or an entry under
// any other key, does not count: the store reads per-spend errors by idx, so a dispatcher that
// keys them differently has to fail the probe.
func rejectsItemWith(res *LuaMapResponse, idx int, code LuaErrorCode) bool {
	if res == nil || res.Status != LuaStatusError {
		return false
	}

	e, ok := res.Errors[idx]

	return ok && e.ErrorCode == code
}

// probeReplayRejected is the replay-marker stage's verdict on the reply to the replayed spend: the
// marker rejection, under the probe spend's idx.
func probeReplayRejected(res *LuaMapResponse) bool {
	return rejectsItemWith(res, probeSpendIdx, LuaErrorCodeInvalidSpend)
}

// probeReportsIdempotent is the idempotent-report stage's verdict on the reply to the repeated
// spend: a match reported under the probe spend's idx.
func probeReportsIdempotent(res *LuaMapResponse) bool {
	return reportsIdempotent(res, probeSpendIdx)
}

// probeReportsHeight is the spend-height stage's verdict on the reply to the repeated spend: the
// match carries, under the probe spend's idx, the height the first spend recorded.
func probeReportsHeight(res *LuaMapResponse, want uint32) bool {
	if res == nil || res.Status != LuaStatusOK {
		return false
	}

	got, ok := res.IdempotentHeights[probeSpendIdx]

	return ok && got == want
}

// reportsIdempotent reports whether a successful spend response says the spend
// at idx matched what the output already recorded and therefore wrote nothing.
// See rejectsWith for why this is a separate function.
func reportsIdempotent(res *LuaMapResponse, idx int) bool {
	if res == nil || res.Status != LuaStatusOK {
		return false
	}

	for _, got := range res.Idempotent {
		if got == idx {
			return true
		}
	}

	return false
}

// probeOutpointOnly proves the server honours an outpoint-only spend on the UDF route before the
// store reports the below-checkpoint mode (SupportsOutpointOnlySpend). On the BSV fork of
// aerospike-server every teranode UDF call runs the mod-teranode C module, not teranode.lua, so
// a server whose module predates the skip refuses every such spend and undo with
// UTXO_HASH_MISMATCH. The mode stays off on that server, and the node validates as it did before.
// The UDF route carries every outpoint-only undo, and every outpoint-only spend the native route
// has not proven, so it must pass the spend and the undo.
func (s *Store) probeOutpointOnly(ctx context.Context) bool {
	policy := outpointOnlyProbePolicy()

	spend := func(key *aerospike.Key, items []aerospike.MapValue, blockHeight uint32) (*LuaMapResponse, bool) {
		if ctx.Err() != nil {
			s.logger.Warnf("[outpoint-only] probe aborted by context: %v", ctx.Err())
			return nil, false
		}

		ret, aErr := s.executeTeranodeUDF(policy, key, "spendMulti", []any{
			items, false, false, blockHeight, s.settings.GetUtxoStoreSpentDeleteRetention(),
		})
		if aErr != nil {
			s.logger.Warnf("[outpoint-only] probe spend failed: %v", aErr)
			return nil, false
		}

		res, err := s.ParseLuaMapResponse(ret)
		if err != nil {
			s.logger.Warnf("[outpoint-only] probe spend returned an unparsable response (value %s): %v", describeAerospikeValue(ret), err)
			return nil, false
		}

		return res, true
	}

	undo := func(key *aerospike.Key, offset uint32, spendingData *spendpkg.SpendingData, blockHeight uint32) (*LuaMapResponse, bool) {
		if ctx.Err() != nil {
			s.logger.Warnf("[outpoint-only] probe aborted by context: %v", ctx.Err())
			return nil, false
		}

		ret, aErr := s.executeTeranodeUDF(policy, key, "unspend", []any{
			int(offset), make([]byte, chainhash.HashSize), spendingData.Bytes(), int(blockHeight),
			s.settings.GetUtxoStoreSpentDeleteRetention(), true,
		})
		if aErr != nil {
			s.logger.Warnf("[outpoint-only] probe undo failed: %v", aErr)
			return nil, false
		}

		res, err := s.ParseLuaMapResponse(ret)
		if err != nil {
			s.logger.Warnf("[outpoint-only] probe undo returned an unparsable response (value %s): %v", describeAerospikeValue(ret), err)
			return nil, false
		}

		return res, true
	}

	switch s.proveOutpointOnly(policy, "outpoint-only probe", spend, undo) {
	case replayProbeProven:
		s.logger.Infof("[outpoint-only] the server skips the utxo hash for outpoint-only spends and undos; with blockvalidation_outpoint_only_below_checkpoint on, below-checkpoint blocks spend by outpoint and read no parent outputs")
		return true
	case replayProbeMismatch:
		s.logger.Errorf("[outpoint-only] the server answered the probe but does not skip the utxo hash for outpoint-only spends (see above); below-checkpoint blocks read every parent output and spend with its utxo hash, as before. Deploy the server build whose mod-teranode reads %q to make them spend by outpoint", spendItemSkipUtxoHash)
	default:
		s.logger.Warnf("[outpoint-only] the probe could not finish (see above), which says nothing about the server build; below-checkpoint blocks read every parent output and spend with its utxo hash for the life of this process, because the probe is not retried")
	}

	return false
}

// outpointOnlyProbePolicy is the write policy of the outpoint-only probes. Their verdict holds for
// the life of the process, so a busy server gets longer than the other probes' 2 s, and a call that
// times out is retried: every step gives the same answer when it runs twice (a repeated spend by
// the same spender is idempotent, a repeated undo finds the output unspent).
func outpointOnlyProbePolicy() *aerospike.WritePolicy {
	policy := aerospike.NewWritePolicy(0, 0)
	policy.TotalTimeout = 10 * time.Second
	policy.MaxRetries = 2
	policy.Expiration = 60

	return policy
}

// probeNativeOutpointOnly proves the native dispatcher honours an outpoint-only spend item
// (spendItemSkipUtxoHash) before such spends leave the UDF path. The undo always runs on the
// UDF, which probeOutpointOnly proves.
func (s *Store) probeNativeOutpointOnly(ctx context.Context, policy *aerospike.WritePolicy) bool {
	const label = "native outpoint-only probe"

	spend := func(key *aerospike.Key, items []aerospike.MapValue, blockHeight uint32) (*LuaMapResponse, bool) {
		return s.nativeProbeSpendItems(ctx, policy, label, key, items, blockHeight)
	}

	return s.proveOutpointOnly(policy, label, spend, nil) == replayProbeProven
}

// proveOutpointOnly runs the outpoint-only checks on a fresh probe record, spending through spend
// and, when undo is set, undoing through it. It spends output 0 with the zero hash and the skip
// key, and requires: the spend is accepted; the output keeps its own utxo hash, not the zero hash
// the item carried; a second outpoint-only spend by another spender is refused as SPENT; and the
// undo of the first spend is accepted and leaves the output unspent with its own hash. A server
// that ignores the key fails the first step with UTXO_HASH_MISMATCH, which is the expected answer
// from a build older than this release. The verdict tells a wrong answer (replayProbeMismatch)
// from a probe that could not finish (replayProbeUnavailable); spend and undo report false for the
// second.
func (s *Store) proveOutpointOnly(policy *aerospike.WritePolicy, label string,
	spend func(key *aerospike.Key, items []aerospike.MapValue, blockHeight uint32) (*LuaMapResponse, bool),
	undo func(key *aerospike.Key, offset uint32, spendingData *spendpkg.SpendingData, blockHeight uint32) (*LuaMapResponse, bool),
) replayProbeVerdict {
	const (
		probeBlockHeight = uint32(1)
		probeVout        = uint32(0)
	)

	key, utxoHashes, cleanup, built := s.buildProbeRecord(policy, label, probeBlockHeight, probeVout)
	if !built {
		return replayProbeUnavailable
	}

	defer cleanup()

	spenderData := func(spender byte) *spendpkg.SpendingData {
		return spendpkg.NewSpendingData(&chainhash.Hash{spender}, 0)
	}

	spendOnce := func(spender byte) (*LuaMapResponse, bool) {
		item := s.probeSpendItem(&chainhash.Hash{}, spenderData(spender), probeVout)
		item[spendItemSkipUtxoHash] = true

		return spend(key, []aerospike.MapValue{item}, probeBlockHeight)
	}

	storedEntry := func() ([]byte, bool) {
		rec, err := s.client.Get(nil, key, fields.Utxos.String())
		if err != nil || rec == nil {
			s.logger.Warnf("[outpoint-only] %s could not read the probe record back: %v", label, err)
			return nil, false
		}

		utxos, _ := rec.Bins[fields.Utxos.String()].([]interface{})
		if len(utxos) == 0 {
			return nil, true
		}

		entry, _ := utxos[0].([]byte)

		return entry, true
	}

	first, ok := spendOnce(0x01)
	if !ok {
		return replayProbeUnavailable
	}

	if first.Status != LuaStatusOK || len(first.Errors) != 0 {
		s.logger.Warnf("[outpoint-only] %s: the server does not skip the utxo hash for an outpoint-only spend (%+v)", label, first)
		return replayProbeMismatch
	}

	entry, ok := storedEntry()
	if !ok {
		return replayProbeUnavailable
	}

	// A spent entry is the 32-byte utxo hash followed by the 36-byte spending data.
	if len(entry) != chainhash.HashSize+36 || !bytes.Equal(entry[:chainhash.HashSize], utxoHashes[0][:]) {
		s.logger.Errorf("[outpoint-only] %s: the server did not keep the output's utxo hash on an outpoint-only spend (entry %x)", label, entry)
		return replayProbeMismatch
	}

	second, ok := spendOnce(0x02)
	if !ok {
		return replayProbeUnavailable
	}

	if !rejectsWith(second, LuaErrorCodeSpent) {
		s.logger.Errorf("[outpoint-only] %s: the server did not refuse a second outpoint-only spend of one output as SPENT (%+v)", label, second)
		return replayProbeMismatch
	}

	if undo == nil {
		return replayProbeProven
	}

	undone, ok := undo(key, s.calculateOffsetForOutput(probeVout), spenderData(0x01), probeBlockHeight)
	if !ok {
		return replayProbeUnavailable
	}

	if undone.Status != LuaStatusOK {
		s.logger.Warnf("[outpoint-only] %s: the server does not skip the utxo hash when it undoes an outpoint-only spend (%+v)", label, undone)
		return replayProbeMismatch
	}

	entry, ok = storedEntry()
	if !ok {
		return replayProbeUnavailable
	}

	if !bytes.Equal(entry, utxoHashes[0][:]) {
		s.logger.Errorf("[outpoint-only] %s: the undo of an outpoint-only spend did not leave the output unspent with its own utxo hash (entry %x)", label, entry)
		return replayProbeMismatch
	}

	return replayProbeProven
}
