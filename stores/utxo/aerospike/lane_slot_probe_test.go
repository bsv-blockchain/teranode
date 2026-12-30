package aerospike

import (
	"context"
	"fmt"
	"net/url"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// The lines of teranode.lua each probe check depends on, taken out to stand for a server without it.
const (
	probeSlotWriteLine   = "slotLanes = setSlotLanePos(slotLanes, offset, lanePos)"
	probeParentReplyLine = "            response[FIELD_LANE_POS] = lanePos\n"
	probeRepeatReplyLine = "            response[FIELD_IDEMPOTENT_LANE_POS] = idempotentLanes\n"
)

// The start-up probe needs a record on every node, so it tries probe records until each node is
// partition master of one, and leaves a node out only once every partition's master was seen.
func TestChooseLaneProbes(t *testing.T) {
	nodes := []string{"A", "B", "C"}
	noMap := errors.NewStorageError("no partition map")

	for _, tc := range []struct {
		name     string
		nodes    []string
		owner    func(try int) (string, int, error)
		want     map[string]int
		unprobed []string
		tried    int
		failed   bool
	}{
		{name: "every node is covered", nodes: nodes,
			owner: func(try int) (string, int, error) {
				return []string{"A", "A", "B", "A", "C"}[try%5], try % laneProbePartitions, nil
			},
			want: map[string]int{"A": 0, "B": 2, "C": 4}, tried: 5},
		{name: "a node that masters no partition is left out", nodes: nodes,
			owner: func(try int) (string, int, error) { return []string{"A", "C"}[try%2], try % laneProbePartitions, nil },
			want:  map[string]int{"A": 0, "C": 1}, tried: laneProbePartitions},
		{name: "a node is unprobed while a partition has no known master", nodes: nodes,
			owner: func(try int) (string, int, error) {
				if try%laneProbePartitions == 7 {
					return "", 7, noMap
				}

				return []string{"A", "C"}[try%2], try % laneProbePartitions, nil
			},
			want: map[string]int{"A": 0, "C": 1}, unprobed: []string{"B"}, tried: laneProbeMaxTries},
		{name: "a node that masters one partition is found late", nodes: nodes,
			owner: func(try int) (string, int, error) {
				if try == 5000 {
					return "C", laneProbePartitions - 1, nil
				}

				return nodes[try%2], try % (laneProbePartitions - 1), nil
			},
			want: map[string]int{"A": 0, "B": 1, "C": 5000}, tried: 5001},
		{name: "a lookup that fails on some tries", nodes: []string{"A"},
			owner: func(try int) (string, int, error) {
				if try == 0 {
					return "", 0, noMap
				}

				return "A", 0, nil
			},
			want: map[string]int{"A": 1}, tried: 2},
		{name: "a lookup that always fails", nodes: nodes,
			owner:  func(int) (string, int, error) { return "", 0, noMap },
			failed: true},
		{name: "no key has one of the nodes as master", nodes: nodes,
			owner:  func(try int) (string, int, error) { return "D", try % laneProbePartitions, nil },
			failed: true},
		{name: "no node", nodes: nil,
			owner:  func(int) (string, int, error) { return "A", 0, nil },
			failed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tried := 0

			got, unprobed, err := chooseLaneProbes(tc.nodes, laneProbeMaxTries, func(try int) (string, int, error) {
				tried++
				return tc.owner(try)
			})

			if tc.failed {
				require.ErrorIs(t, err, errors.ErrStorageError)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tc.want, got)
			require.Equal(t, tc.unprobed, unprobed)
			require.Equal(t, tc.tried, tried)
		})
	}
}

// At lanes a store does not open on a server that fails a slot check. Every later open probes again,
// so it keeps refusing. At shadow it opens and only warns.
func TestNewRequiresTheLaneSlotChecksAtLanes(t *testing.T) {
	// The stock image on the Lua path: the fork image's compiled module ignores teranodeLUA.
	server := AcquireOwnTestServer(t, "", "")

	aeroURL, err := url.Parse(fmt.Sprintf("aerospike://%s:%d/test?set=test&externalStore=file://%s", server.Host, server.Port, t.TempDir()))
	require.NoError(t, err)

	// open runs New, which registers script, at step.
	open := func(t *testing.T, ctx context.Context, step settings.LaneMigration, script []byte) (*Store, error) {
		t.Helper()

		was := teranodeLUA
		teranodeLUA = script
		t.Cleanup(func() { teranodeLUA = was })

		tSettings := test.CreateBaseTestSettings(t)
		tSettings.UtxoStore.LaneMigration = step
		tSettings.Aerospike.UseNativeTeranodeOps = false

		store, err := New(ctx, ulogger.NewErrorTestLogger(t), tSettings, aeroURL)
		if err == nil {
			t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
		}

		return store, err
	}

	for _, tc := range []struct {
		name    string
		removed string
		check   string
	}{
		{name: "no slot write", removed: probeSlotWriteLine, check: "recording the spender's lane position"},
		{name: "no parent position in the reply", removed: probeParentReplyLine, check: "reporting the spent record's lane position"},
		{name: "no slot position in a repeat's reply", removed: probeRepeatReplyLine, check: "reporting the slot's position to a repeated spend"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Contains(t, string(teranodeLUA), tc.removed)
			script := []byte(strings.Replace(string(teranodeLUA), tc.removed, "", 1))

			// What is left is the stats goroutine util keeps for each client, and the check's own.
			before := runtime.NumGoroutine()

			for range 2 {
				_, err := open(t, t.Context(), settings.LaneMigrationLanes, script)
				require.ErrorIs(t, err, errors.ErrStorageError)
				require.ErrorContains(t, err, tc.check)
				require.ErrorContains(t, err, "node ")
			}

			require.Eventually(t, func() bool { return runtime.NumGoroutine() <= before+3 }, 10*time.Second, 10*time.Millisecond,
				"a refused open left its batchers, caches or client running")

			store, err := open(t, t.Context(), settings.LaneMigrationShadow, script)
			require.NoError(t, err)
			require.NotNil(t, store)
		})
	}

	// Every store on a host shares one client, so a later open must not find the one being closed.
	t.Run("a cancelled open has closed its client when it returns", func(t *testing.T) {
		client, err := util.GetAerospikeClient(ulogger.NewErrorTestLogger(t), aeroURL, test.CreateBaseTestSettings(t))
		require.NoError(t, err)
		require.True(t, client.IsConnected())

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		_, err = open(t, ctx, settings.LaneMigrationLanes, teranodeLUA)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, client.IsConnected())
	})

	t.Run("the real script", func(t *testing.T) {
		store, err := open(t, t.Context(), settings.LaneMigrationLanes, teranodeLUA)
		require.NoError(t, err)
		require.True(t, store.LaneSlotPositionsRecorded())
		require.True(t, store.LaneSlotPositionsReported())
		require.True(t, store.laneParentReplies.Load())
		require.True(t, store.lanesDAHProven.Load())

		// A start that is stopped is reported as that, not as a server that failed a check.
		requireStopped := func(t *testing.T, ctx context.Context) {
			t.Helper()

			err := store.requireLaneSlotsOnEveryNode(ctx)
			require.ErrorIs(t, err, context.Canceled)
			require.NotContains(t, err.Error(), "did not pass")
		}

		t.Run("cancelled before a node's probe", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			requireStopped(t, ctx)
		})

		t.Run("cancelled during a node's probe", func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			store.batchOperateFn = func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error {
				cancel()
				return aerospike.ErrNetwork
			}
			t.Cleanup(func() { store.batchOperateFn = nil })

			requireStopped(t, ctx)
		})

		// A partition that moves takes the probe's writes to another server, so the node is unchecked.
		t.Run("the probe record's partition moved during its probe", func(t *testing.T) {
			nodes := store.client.GetNodes()
			require.Len(t, nodes, 1)
			node := nodes[0].GetName()

			var (
				probed    bool
				lookupErr error
				moved     func(satoshis uint64) (string, int, error)
			)

			// The real lookup until a probe has run, and afterwards another node or lookupErr.
			moved = func(satoshis uint64) (string, int, error) {
				if probed && lookupErr != nil {
					return "", 0, lookupErr
				}

				store.laneProbeMasterFn = nil
				defer func() { store.laneProbeMasterFn = moved }()

				name, partition, err := store.laneProbeMaster(satoshis)
				if probed {
					name = "another node"
				}

				return name, partition, err
			}
			store.laneProbeMasterFn = moved
			store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				probed = true
				return store.client.BatchOperate(policy, records)
			}
			t.Cleanup(func() { store.laneProbeMasterFn, store.batchOperateFn = nil, nil })

			requireUnchecked := func(t *testing.T, cause string) {
				t.Helper()

				probed = false
				err := store.requireLaneSlotsOnEveryNode(t.Context())
				require.ErrorIs(t, err, errors.ErrStorageError)
				require.ErrorContains(t, err, "node "+node)
				require.ErrorContains(t, err, "moved while it was probed")
				require.ErrorContains(t, err, cause)
				require.NotContains(t, err.Error(), "did not pass")
			}

			// Twice, so a later open with the move still in place refuses too.
			requireUnchecked(t, "Start again once the cluster has finished moving partitions")
			requireUnchecked(t, "Start again once the cluster has finished moving partitions")

			lookupErr = errors.NewStorageError("no partition map")
			requireUnchecked(t, "no partition map")

			store.laneProbeMasterFn = nil
			require.NoError(t, store.requireLaneSlotsOnEveryNode(t.Context()))
		})
	})
}

// The slot probe answers false whenever it cannot prove the server records the position, and a
// store that probed false counts its spends as not carrying one. The server here runs a copy of
// teranode.lua with the slot write taken out, the shape of a server that predates the lanePos key.
func TestLaneSlotProbeAnswersFalseWithoutProof(t *testing.T) {
	// Not parallel: it reads the process-wide lane spend counts, which other tests' spends add to.
	s, client := setupStoreForLockTestOwnServer(t)
	ctx := t.Context()

	s.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	_, child := restoreTestTxs(t, s, 1)
	spends, err := utxo.GetSpends(child)
	require.NoError(t, err)
	require.NoError(t, s.Unspend(ctx, spends))

	registerLua := func(t *testing.T, script []byte) {
		t.Helper()

		task, err := client.RegisterUDF(nil, script, LuaPackage+".lua", aerospike.LUA)
		require.NoError(t, err)
		require.NoError(t, <-task.OnComplete())
	}

	// spendAndCount spends child with a lane position and returns how much each carried count
	// rose by, then unspends so the next case starts from an unspent parent.
	spendAndCount := func(t *testing.T) (carried, missing float64) {
		t.Helper()

		yes, no := laneSpendCount(t, "yes"), laneSpendCount(t, "no")

		spent, err := s.SpendWithLanePosition(ctx, child, 2, lane.Pack(9, 9), utxo.IgnoreFlags{})
		require.NoError(t, err)
		require.NoError(t, s.Unspend(ctx, spent))

		return laneSpendCount(t, "yes") - yes, laneSpendCount(t, "no") - no
	}

	t.Run("a server that does not store the position", func(t *testing.T) {
		require.Contains(t, string(teranodeLUA), probeSlotWriteLine)
		registerLua(t, []byte(strings.Replace(string(teranodeLUA), probeSlotWriteLine, "", 1)))
		t.Cleanup(func() { registerLua(t, teranodeLUA) })

		s.laneSlotWrites.Store(s.probeLaneSlotWrites(ctx))
		require.False(t, s.LaneSlotPositionsRecorded(), "the probe read back no position")

		carried, missing := spendAndCount(t)
		require.InDelta(t, 0, carried, 0)
		require.InDelta(t, 1, missing, 0, "a spend on that server counts as not carrying its position")

		registerLua(t, teranodeLUA)

		s.laneSlotWrites.Store(s.probeLaneSlotWrites(ctx))
		require.True(t, s.LaneSlotPositionsRecorded(), "the real script passes the probe")

		carried, missing = spendAndCount(t)
		require.InDelta(t, 1, carried, 0)
		require.InDelta(t, 0, missing, 0)
	})

	t.Run("a server that stores the position but does not report the parent's", func(t *testing.T) {
		require.Contains(t, string(teranodeLUA), probeParentReplyLine)
		registerLua(t, []byte(strings.Replace(string(teranodeLUA), probeParentReplyLine, "", 1)))
		t.Cleanup(func() { registerLua(t, teranodeLUA) })

		s.laneSlotWrites.Store(s.probeLaneSlotWrites(ctx))
		require.True(t, s.LaneSlotPositionsRecorded(), "the slot write still passes")
		require.False(t, s.laneParentReplies.Load(), "the probe saw no parent position in the reply")

		before := laneParentReasonCount(t, utxo.LaneParentPositionServer)
		spendAndCount(t)
		require.InDelta(t, 1, laneParentReasonCount(t, utxo.LaneParentPositionServer)-before, 0,
			"a spend on that server counts its missing parent position under server")

		registerLua(t, teranodeLUA)

		s.laneSlotWrites.Store(s.probeLaneSlotWrites(ctx))
		require.True(t, s.laneParentReplies.Load(), "the real script reports it")

		before = laneParentReasonCount(t, utxo.LaneParentPositionServer)
		spendAndCount(t)
		require.InDelta(t, 0, laneParentReasonCount(t, utxo.LaneParentPositionServer)-before, 0)
	})

	t.Run("a server that does not report a repeat's slot position", func(t *testing.T) {
		require.Contains(t, string(teranodeLUA), probeRepeatReplyLine)
		registerLua(t, []byte(strings.Replace(string(teranodeLUA), probeRepeatReplyLine, "", 1)))
		t.Cleanup(func() { registerLua(t, teranodeLUA) })

		s.laneSlotWrites.Store(s.probeLaneSlotWrites(ctx))
		require.True(t, s.LaneSlotPositionsRecorded(), "the slot write still passes")
		require.False(t, s.LaneSlotPositionsReported(), "the repeat's reply carried no slot position")

		registerLua(t, teranodeLUA)

		s.laneSlotWrites.Store(s.probeLaneSlotWrites(ctx))
		require.True(t, s.LaneSlotPositionsReported(), "the real script reports it")
	})

	t.Run("a probe spend that reports an error", func(t *testing.T) {
		// The spend reaches the server and records the position, but the call reports an error,
		// so the probe must not trust what it would read back.
		s.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			_ = s.client.BatchOperate(policy, records)
			return aerospike.ErrNetwork
		}
		t.Cleanup(func() { s.batchOperateFn = nil })

		require.False(t, s.probeLaneSlotWrites(ctx), "a failed probe spend proves nothing")
	})

	t.Run("a probe spend whose response is an error", func(t *testing.T) {
		// The spend reaches the server and records the position, but the script's answer is an
		// error, so the probe must not trust what it would read back.
		s.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if err := s.client.BatchOperate(policy, records); err != nil {
				return err
			}

			records[0].BatchRec().Record.Bins[LuaSuccess.String()] = map[interface{}]interface{}{"status": string(LuaStatusError)}

			return nil
		}
		t.Cleanup(func() { s.batchOperateFn = nil })

		require.False(t, s.probeLaneSlotWrites(ctx), "a refused probe spend proves nothing")
	})

	t.Run("at lanes, a server that keeps the mined test", func(t *testing.T) {
		const minedTest = "local mined = lanesDAH == true or (hasBlockIDs and isOnLongestChain)"

		s.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		t.Cleanup(func() { s.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow })

		require.Contains(t, string(teranodeLUA), minedTest)
		registerLua(t, []byte(strings.Replace(string(teranodeLUA), minedTest, "local mined = (hasBlockIDs and isOnLongestChain)", 1)))
		t.Cleanup(func() { registerLua(t, teranodeLUA) })

		logger := &levelLogger{}
		storeLogger := s.logger
		s.logger = logger
		t.Cleanup(func() { s.logger = storeLogger })

		lanesDAHLines := func(lines []string) int {
			n := 0

			for _, line := range lines {
				if strings.Contains(line, "lanesDAH probe") {
					n++
				}
			}

			return n
		}

		s.laneSlotWrites.Store(s.probeLaneSlotWrites(ctx))
		require.False(t, s.lanesDAHProven.Load(), "the unmined probe record got no delete height")
		require.Equal(t, 1, lanesDAHLines(logger.errs), "a server that keeps the mined test is logged as an error")
		require.True(t, s.LaneSlotPositionsRecorded(), "the slot verdict does not depend on it")

		registerLua(t, teranodeLUA)

		s.laneSlotWrites.Store(s.probeLaneSlotWrites(ctx))
		require.True(t, s.lanesDAHProven.Load(), "the real script sets the delete height")
		require.Equal(t, 1, lanesDAHLines(logger.errs), "a proven server logs no further error")

		s.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			_ = s.client.BatchOperate(policy, records)
			return aerospike.ErrNetwork
		}
		t.Cleanup(func() { s.batchOperateFn = nil })

		s.probeLaneSlotWrites(ctx)
		require.False(t, s.lanesDAHProven.Load(), "a failed probe spend proves nothing")
		require.Equal(t, 1, lanesDAHLines(logger.warns), "a probe that could not finish is a warning")
		require.Equal(t, 1, lanesDAHLines(logger.errs), "and not an error")
	})
}

// laneParentReasonCount reads teranode_lane_spend_parent_positions_total{store="aerospike", reported="no", reason=reason}.
func laneParentReasonCount(t *testing.T, reason string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != "teranode_lane_spend_parent_positions_total" {
			continue
		}

		for _, m := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["store"] == laneStoreName && labels["reported"] == "no" && labels["reason"] == reason {
				return m.GetCounter().GetValue()
			}
		}
	}

	return 0
}

// laneSpendCount reads teranode_lane_spend_positions_total{store="aerospike", carried=carried}.
func laneSpendCount(t *testing.T, carried string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != "teranode_lane_spend_positions_total" {
			continue
		}

		for _, m := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["store"] == laneStoreName && labels["carried"] == carried {
				return m.GetCounter().GetValue()
			}
		}
	}

	return 0
}

// The probe record is no transaction other readers see: it has no txID, unminedSince or createdAt
// bin, no TTL, and its spend sets no deleteAtHeight. It is gone when the probe returns.
func TestLaneSlotProbeRecordIsInvisibleAndRemoved(t *testing.T) {
	t.Parallel()

	s, client := setupStoreForLockTest(t)
	ctx := t.Context()

	var (
		probeKey      *aerospike.Key
		before, after *aerospike.Record
	)

	s.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		probeKey = records[0].BatchRec().Key

		var err error

		before, err = client.Get(nil, probeKey)
		require.NoError(t, err)

		opErr := s.client.BatchOperate(policy, records)

		after, err = client.Get(nil, probeKey)
		require.NoError(t, err)

		return opErr
	}
	t.Cleanup(func() { s.batchOperateFn = nil })

	require.True(t, s.probeLaneSlotWrites(ctx), "the real script passes the probe")
	require.NotNil(t, before)
	require.NotNil(t, after)

	for _, bin := range []fields.FieldName{fields.TxID, fields.UnminedSince, fields.CreatedAt} {
		_, ok := before.Bins[bin.String()]
		require.False(t, ok, "the probe record has no %s bin", bin)
	}

	require.Equal(t, uint32(aerospike.TTLDontExpire), before.Expiration, "the probe record is written without a TTL")

	_, ok := after.Bins[fields.DeleteAtHeight.String()]
	require.False(t, ok, "the probe spend sets no deleteAtHeight")

	_, err := client.Get(nil, probeKey)
	require.True(t, isKeyNotFound(err), "no probe record is left behind: %v", err)
}
