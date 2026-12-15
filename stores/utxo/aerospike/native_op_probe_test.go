package aerospike

import (
	"context"
	"os"
	"testing"
	"time"

	aerospike "github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// TestNativeTeranodeOpProbe_Container exercises the startup capability probe
// (opcode dispatch + spend semantics) against a real aerospike-server.
//
// Against the stock image (the default in CI) the probe must reject and leave
// the store on the UDF path — covering the graceful-fallback branches. The
// fork-image CI job points AEROSPIKE_CONTAINER_IMAGE at the BSV fork and sets
// AEROSPIKE_EXPECT_NATIVE_OPS=true, flipping every assertion here to the
// native path: the probe must succeed (including the double-spend rejection
// stage) and executeTeranodeOp must run natively.
func TestNativeTeranodeOpProbe_Container(t *testing.T) {
	t.Parallel()

	logger := ulogger.NewErrorTestLogger(t)
	ctx := context.Background()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Aerospike.UseNativeTeranodeOps = true

	// The probes write records under keys of their own, so the server can be shared.
	store, _ := newSharedTestStore(t, logger, tSettings, "&externalStore=file://./data/external")

	expectNative := os.Getenv("AEROSPIKE_EXPECT_NATIVE_OPS") == "true"

	probePolicy := func() *aerospike.WritePolicy {
		policy := aerospike.NewWritePolicy(0, 0)
		policy.TotalTimeout = 2 * time.Second
		policy.Expiration = 60
		return policy
	}

	t.Run("probe_decision_matches_server", func(t *testing.T) {
		require.Equal(t, expectNative, store.useNativeTeranodeOps.Load(),
			"probe decision must match the server image the suite runs against")
	})

	// The start-up probe records its replay-protection verdict, which routes
	// spendMulti: native only on a dispatcher that proved the marker and the
	// idempotent report.
	t.Run("replay_protection_verdict_matches_server", func(t *testing.T) {
		require.Equal(t, expectNative, store.nativeReplayProtection.Load())
		require.Equal(t, expectNative, store.useNativeForSubOp(subOpSpendMulti))
	})

	// Every probe writes a short-lived record and must delete it again, on any
	// server image.
	t.Run("probe_record_cleanup_deletes_it", func(t *testing.T) {
		key, _, cleanup, built := store.buildProbeRecord(probePolicy(), "cleanup test", 1000, 0)
		require.True(t, built)

		exists, err := store.client.Exists(nil, key)
		require.NoError(t, err)
		require.True(t, exists, "fixture: the probe record was written")

		cleanup()

		exists, err = store.client.Exists(nil, key)
		require.NoError(t, err)
		require.False(t, exists, "the probe's cleanup deletes its record")
	})

	t.Run("spend_semantics_probe_direct", func(t *testing.T) {
		require.Equal(t, expectNative, store.probeNativeSpendSemantics(ctx, probePolicy()),
			"spend probe must accept the fork dispatcher and reject a stock server")
	})

	// The replay marker and the idempotent report are enforced in teranode.lua
	// and are invisible to the client, so the gate asks the server rather than
	// assuming. Against a stock server this must answer false, which is what
	// keeps spendMulti on the UDF path where both are enforced in-repo.
	t.Run("replay_protection_probe_direct", func(t *testing.T) {
		require.Equal(t, expectNative, store.probeNativeReplayProtection(ctx, probePolicy()),
			"replay-protection probe must accept a dispatcher that enforces deletedChildren and reports idempotent matches, and reject one that does not")
	})

	// A stock server refuses the opcode, so the probe could not finish. That says nothing about
	// the build's semantics and must not be reported as the mismatch an older fork build gives.
	t.Run("replay_protection_probe_verdict_on_a_server_that_refuses_the_opcode", func(t *testing.T) {
		if expectNative {
			t.Skip("the fork image serves the opcode")
		}

		require.Equal(t, replayProbeUnavailable, store.probeNativeReplayProtectionVerdict(ctx, probePolicy()))
	})

	// The outpoint-only mode is on only where the UDF route skips the hash for the spend and its
	// undo: stock Aerospike runs teranode.lua, the fork runs mod-teranode, which must read the skip
	// (AEROSPIKE_EXPECT_OUTPOINT_ONLY=true). Such spends go native only where the dispatcher does too.
	t.Run("outpoint_only_probe_matches_server", func(t *testing.T) {
		expectMode := aerospikeServerSkipsUtxoHash()
		expectNativeOutpointOnly := expectNative && os.Getenv("AEROSPIKE_EXPECT_OUTPOINT_ONLY") == "true"

		require.Equal(t, expectMode, store.OutpointOnlySpendReady())
		require.Equal(t, expectMode, store.probeOutpointOnly(ctx))
		require.True(t, store.SupportsOutpointOnlySpend(), "the fee skip reads a capability that does not change with the server")
		require.Equal(t, expectNativeOutpointOnly, store.nativeOutpointOnly.Load())
		require.Equal(t, expectNativeOutpointOnly, store.probeNativeOutpointOnly(ctx, probePolicy()))
	})

	// Each check of the outpoint-only probe refuses a server that answers it wrongly, and a server
	// that does not answer leaves the verdict unavailable rather than mismatched.
	t.Run("outpoint_only_probe_checks_each_answer", func(t *testing.T) {
		udfSpend := func(key *aerospike.Key, items []aerospike.MapValue, height uint32) (*LuaMapResponse, bool) {
			raw, aerr := store.executeTeranodeUDF(probePolicy(), key, "spendMulti", []any{items, false, false, height, store.settings.GetUtxoStoreSpentDeleteRetention()})
			require.Nil(t, aerr)

			res, err := store.ParseLuaMapResponse(raw)
			require.NoError(t, err)

			return res, true
		}

		udfUndo := func(key *aerospike.Key, offset uint32, data *spendpkg.SpendingData, height uint32) (*LuaMapResponse, bool) {
			raw, aerr := store.executeTeranodeUDF(probePolicy(), key, "unspend", []any{int(offset), make([]byte, 32), data.Bytes(), int(height), store.settings.GetUtxoStoreSpentDeleteRetention(), true})
			require.Nil(t, aerr)

			res, err := store.ParseLuaMapResponse(raw)
			require.NoError(t, err)

			return res, true
		}

		ok := &LuaMapResponse{Status: LuaStatusOK}
		calls := 0
		nth := func(n int, answer *LuaMapResponse) func(*aerospike.Key, []aerospike.MapValue, uint32) (*LuaMapResponse, bool) {
			return func(key *aerospike.Key, items []aerospike.MapValue, height uint32) (*LuaMapResponse, bool) {
				calls++
				if calls == n {
					return answer, answer != nil
				}

				return udfSpend(key, items, height)
			}
		}

		// realFirst rows let the server under test answer the first spend; one without the skip
		// refuses it, so those rows end there as a mismatch.
		for _, tc := range []struct {
			name      string
			spend     func(*aerospike.Key, []aerospike.MapValue, uint32) (*LuaMapResponse, bool)
			undo      func(*aerospike.Key, uint32, *spendpkg.SpendingData, uint32) (*LuaMapResponse, bool)
			want      replayProbeVerdict
			realFirst bool
		}{
			{name: "the server under test", spend: udfSpend, undo: udfUndo, want: replayProbeProven, realFirst: true},
			{name: "a spend refused for its hash", spend: nth(1, &LuaMapResponse{Status: LuaStatusError, ErrorCode: LuaErrorCodeUtxoHashMismatch}), undo: udfUndo, want: replayProbeMismatch},
			{name: "a spend reported but not written", spend: nth(1, ok), undo: udfUndo, want: replayProbeMismatch},
			{name: "a second spender accepted", spend: nth(2, ok), undo: udfUndo, want: replayProbeMismatch, realFirst: true},
			{name: "a second spender refused under another item", spend: nth(2, &LuaMapResponse{Status: LuaStatusError, Errors: map[int]LuaErrorInfo{probeSpendIdx + 1: {ErrorCode: LuaErrorCodeSpent}}}), undo: udfUndo, want: replayProbeMismatch, realFirst: true},
			{name: "an undo refused", spend: udfSpend, undo: func(*aerospike.Key, uint32, *spendpkg.SpendingData, uint32) (*LuaMapResponse, bool) {
				return &LuaMapResponse{Status: LuaStatusError}, true
			}, want: replayProbeMismatch, realFirst: true},
			{name: "an undo reported but not written", spend: udfSpend, undo: func(*aerospike.Key, uint32, *spendpkg.SpendingData, uint32) (*LuaMapResponse, bool) {
				return ok, true
			}, want: replayProbeMismatch, realFirst: true},
			{name: "a spend that never came back", spend: nth(1, nil), undo: udfUndo, want: replayProbeUnavailable},
			{name: "an undo that never came back", spend: udfSpend, undo: func(*aerospike.Key, uint32, *spendpkg.SpendingData, uint32) (*LuaMapResponse, bool) {
				return nil, false
			}, want: replayProbeUnavailable, realFirst: true},
			// The native probe runs no undo, so only the spent-entry check sees a lost hash.
			{name: "a native spend that kept the caller's zero hash", spend: func(key *aerospike.Key, items []aerospike.MapValue, height uint32) (*LuaMapResponse, bool) {
				calls++
				if calls > 1 {
					return udfSpend(key, items, height)
				}

				spendingData, _ := items[0]["spendingData"].([]byte)
				_, aerr := store.client.Operate(probePolicy(), key, aerospike.ListSetOp(fields.Utxos.String(), 0, append(make([]byte, chainhash.HashSize), spendingData...)))
				require.Nil(t, aerr)

				return ok, true
			}, want: replayProbeMismatch},
		} {
			calls = 0

			if tc.realFirst && !aerospikeServerSkipsUtxoHash() {
				tc.want = replayProbeMismatch
			}

			require.Equal(t, tc.want, store.proveOutpointOnly(probePolicy(), tc.name, tc.spend, tc.undo), tc.name)
		}
	})

	t.Run("replay_protection_probe_honours_cancelled_context", func(t *testing.T) {
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		require.False(t, store.probeNativeReplayProtection(cancelled, probePolicy()),
			"a cancelled probe must demote rather than pass by default")
	})

	// The probe reads the dispatcher's answers under probeSpendIdx, which differs from the probe
	// record's offset and vout. Whatever serves spendMulti here, the UDF on a stock image or the
	// native dispatcher on the fork image, must key what it reports by that idx.
	t.Run("spend_multi_reports_by_the_probe_idx", func(t *testing.T) {
		key, hashes, cleanup, built := store.buildProbeRecord(probePolicy(), "idx test", 1000, 0)
		require.True(t, built)

		defer cleanup()

		spender := spendpkg.NewSpendingData(&chainhash.Hash{0x04}, 0)

		spendAt := func(data *spendpkg.SpendingData, height uint32) *LuaMapResponse {
			raw, aerr := store.executeTeranodeOp(probePolicy(), key, subOpSpendMulti, "spendMulti",
				[]aerospike.MapValue{store.probeSpendItem(hashes[0], data, 0)}, false, false, height, store.settings.GetUtxoStoreBlockHeightRetention())
			require.Nil(t, aerr)

			res, err := store.ParseLuaMapResponse(raw)
			require.NoError(t, err)

			return res
		}

		spend := func(data *spendpkg.SpendingData) *LuaMapResponse { return spendAt(data, 1000) }

		first := spend(spender)
		require.Equal(t, LuaStatusOK, first.Status)
		require.Empty(t, first.Idempotent, "the spend that wrote is not idempotent")

		// the repeat comes later, so a reply that echoes the incoming height cannot pass
		repeat := spendAt(spender, 1005)
		require.Equal(t, LuaStatusOK, repeat.Status)
		require.Equal(t, []int{probeSpendIdx}, repeat.Idempotent, "the match is reported under the spend's idx")
		require.True(t, probeReportsIdempotent(repeat))
		require.Equal(t, map[int]uint32{probeSpendIdx: 1000}, repeat.IdempotentHeights, "the match carries the height the first spend recorded")
		require.True(t, probeReportsHeight(repeat, 1000))

		other := spend(spendpkg.NewSpendingData(&chainhash.Hash{0x05}, 0))
		require.Equal(t, LuaStatusError, other.Status)
		require.Contains(t, other.Errors, probeSpendIdx, "a rejection is reported under the spend's idx")
		require.Equal(t, LuaErrorCodeSpent, other.Errors[probeSpendIdx].ErrorCode)

		require.True(t, store.probePlantMarker(ctx, probePolicy(), key, spender.TxID))

		replayed := spend(spender)
		require.True(t, probeReplayRejected(replayed), "the replay-marker rejection is reported under the spend's idx: %+v", replayed)
	})

	t.Run("probe_honours_cancelled_context", func(t *testing.T) {
		cancelled, cancel := context.WithCancel(ctx)
		cancel()
		require.False(t, store.detectNativeTeranodeOpSupport(cancelled))
	})

	t.Run("executeTeranodeOp_native_path", func(t *testing.T) {
		// Force the native single-record path regardless of the probe outcome:
		// the stock server exercises the error + runtime-demotion branch, the
		// fork server the success branch with a verified mutation.
		prev, prevReplay := store.useNativeTeranodeOps.Load(), store.nativeReplayProtection.Load()
		store.useNativeTeranodeOps.Store(true)
		store.nativeReplayProtection.Store(true)
		defer func() {
			store.useNativeTeranodeOps.Store(prev)
			store.nativeReplayProtection.Store(prevReplay)
		}()

		key, err := aerospike.NewKey(store.namespace, store.setName, "_native-op-exec-test")
		require.NoError(t, err)

		policy := probePolicy()

		require.NoError(t, store.client.PutBins(policy, key, aerospike.NewBin("_probe", true)))
		defer func() {
			_, _ = store.client.Delete(policy, key)
		}()

		res, opErr := store.executeTeranodeOp(policy, key, subOpSetLocked, "setLocked", true)
		if expectNative {
			require.NoError(t, opErr)

			parsed, perr := store.ParseLuaMapResponse(res)
			require.NoError(t, perr)
			require.Equal(t, LuaStatusOK, parsed.Status)

			rec, gerr := store.client.Get(nil, key, fields.Locked.String())
			require.NoError(t, gerr)
			require.Equal(t, true, rec.Bins[fields.Locked.String()])
		} else {
			require.Error(t, opErr)
			require.False(t, store.useNativeTeranodeOps.Load(),
				"PARAMETER_ERROR from a stock server must demote the store to the UDF path")
		}
	})
}

// aerospikeServerSkipsUtxoHash says whether the server the internal tests run on skips the utxo
// hash for an outpoint-only spend: the stock image runs teranode.lua, which does; any other image
// (a fork) does only when AEROSPIKE_EXPECT_OUTPOINT_ONLY=true says its mod-teranode reads the skip.
func aerospikeServerSkipsUtxoHash() bool {
	image, _ := internalTestImage()

	return image == "" || os.Getenv("AEROSPIKE_EXPECT_OUTPOINT_ONLY") == "true"
}
