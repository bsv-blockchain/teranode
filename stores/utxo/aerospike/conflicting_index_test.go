package aerospike_test

import (
	"context"
	"fmt"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests/lanecopies"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// initAerospikeImage runs initAerospike against the given server image.
func initAerospikeImage(t *testing.T, image string, tSettings *settings.Settings) (*teranode_aerospike.Store, context.Context) {
	t.Helper()

	_, store, ctx := initAerospikeImageWith(t, image, tSettings, nil)

	return store, ctx
}

// initAerospikeImageWith runs initAerospikeWith against the given server image
// and closes the store at cleanup, which stops its background index self-test.
func initAerospikeImageWith(t *testing.T, image string, tSettings *settings.Settings, beforeStore func(*uaerospike.Client)) (*uaerospike.Client, *teranode_aerospike.Store, context.Context) {
	t.Helper()

	host, port := startOwnAerospikeServer(t, image)

	client, store, ctx, cleanup, _ := openStore(t, host, port, false, tSettings, ulogger.NewErrorTestLogger(t), beforeStore)
	t.Cleanup(cleanup)
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()

		require.NoError(t, store.Close(closeCtx))
	})

	return client, store, ctx
}

// conflictingIndexTx builds a transaction spending the given outputs of parent,
// with outputs fresh outputs.
func conflictingIndexTx(t *testing.T, parent *bt.Tx, vouts []uint32, outputs int) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()

	for _, vout := range vouts {
		require.NoError(t, tx.From(parent.TxID(), vout, parent.Outputs[vout].LockingScript.String(), parent.Outputs[vout].Satoshis))
		tx.Inputs[len(tx.Inputs)-1].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})
	}

	for i := 0; i < outputs; i++ {
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", uint64(100+i)))
	}

	return tx
}

// conflictingIndexParent creates and stores a transaction with n outputs to spend.
func conflictingIndexParent(t *testing.T, ctx context.Context, store *teranode_aerospike.Store, seed, n int, opts ...utxo.CreateOption) *bt.Tx {
	t.Helper()

	parent := bt.NewTx()
	require.NoError(t, parent.From(fmt.Sprintf("%064x", seed), 0, "51", uint64(1_000_000*n)))

	for i := 0; i < n; i++ {
		require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000_000))
	}

	_, err := store.Create(ctx, parent, 100, opts...)
	require.NoError(t, err)

	return parent
}

// awaitConflictingIndex waits until the store's startup self-test has trusted
// the index; the index is created at startup and builds in the background.
// It deliberately does not call ConflictingTxHashes, so it also pins that the
// self-test runs without block validation asking for the index.
func awaitConflictingIndex(t *testing.T, store *teranode_aerospike.Store) {
	t.Helper()

	require.Eventually(t, func() bool {
		done, _ := store.ConflictingIndexVerdict()
		return done
	}, 30*time.Second, 100*time.Millisecond, "conflicting index self-test never finished")

	_, usable := store.ConflictingIndexVerdict()
	require.True(t, usable, "conflicting index self-test did not trust the index")
}

func conflictingSet(t *testing.T, ctx context.Context, store *teranode_aerospike.Store) map[chainhash.Hash]struct{} {
	t.Helper()

	hashes, indexed, err := store.ConflictingTxHashes(ctx)
	require.NoError(t, err)
	require.True(t, indexed)

	set := make(map[chainhash.Hash]struct{}, len(hashes))
	for _, h := range hashes {
		_, dup := set[h]
		require.False(t, dup, "transaction %s listed twice", h)

		set[h] = struct{}{}
	}

	return set
}

// TestConflictingTxHashes_TracksTheFlag pins that the index follows the
// conflicting flag through the store's own writers. It runs on a namespace with
// expiration disabled (nsup-period=0, and the default
// allow-ttl-without-nsup=false), where the server rejects any write carrying a
// TTL, so it also pins that the self-test works there and leaves no probe
// record behind.
func TestConflictingTxHashes_TracksTheFlag(t *testing.T) {
	t.Parallel()

	client, store, ctx := initAerospikeImageWith(t, "aerospike/aerospike-server:8.1", test.CreateBaseTestSettings(t), func(client *uaerospike.Client) {
		setNamespaceConfig(t, client, "allow-ttl-without-nsup=false")
		setNamespaceConfig(t, client, "nsup-period=0")
	})

	awaitConflictingIndex(t, store)
	require.Zero(t, probeRecordCount(t, client))

	parent := conflictingIndexParent(t, ctx, store, 1, 2)

	child := conflictingIndexTx(t, parent, []uint32{0}, 1)
	_, err := store.Create(ctx, child, 100)
	require.NoError(t, err)

	require.Empty(t, conflictingSet(t, ctx, store))

	_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*child.TxIDChainHash()}, true)
	require.NoError(t, err)
	require.Equal(t, map[chainhash.Hash]struct{}{*child.TxIDChainHash(): {}}, conflictingSet(t, ctx, store))

	_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*child.TxIDChainHash()}, false)
	require.NoError(t, err)
	require.Empty(t, conflictingSet(t, ctx, store))

	created := conflictingIndexTx(t, parent, []uint32{1}, 1)
	_, err = store.Create(ctx, created, 100, utxo.WithConflicting(true))
	require.NoError(t, err)
	require.Equal(t, map[chainhash.Hash]struct{}{*created.TxIDChainHash(): {}}, conflictingSet(t, ctx, store))

	// An index that goes away after the self-test trusted it is answered as not
	// indexed, never as an error that stalls block validation, nor as an
	// indexed empty set that reads as "nothing is conflicting".
	require.NoError(t, client.DropIndex(aerospike.NewWritePolicy(0, 0), aerospikeNamespace, aerospikeSet, "conflictingIndex"))

	var (
		readErr      error
		indexedEmpty bool
	)

	require.Eventually(t, func() bool {
		hashes, indexed, err := store.ConflictingTxHashes(ctx)
		if err != nil {
			readErr = err
			return true
		}

		if indexed && len(hashes) == 0 {
			indexedEmpty = true
			return true
		}

		return !indexed
	}, 10*time.Second, 50*time.Millisecond, "the store kept answering from a dropped index")

	require.NoError(t, readErr)
	require.False(t, indexedEmpty, "an indexed answer while the index was dropped listed nothing conflicting")
}

// conflictingGauge reads the conflicting transactions gauge, -1 when it is not registered.
func conflictingGauge(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() == "teranode_aerospike_conflicting_transactions" {
			return family.GetMetric()[0].GetGauge().GetValue()
		}
	}

	return -1
}

// At lanes a read of the list reports its size as a gauge; below lanes
// the gauge is left alone. Not parallel: the gauge is the process's.
func TestConflictingTxHashes_GaugeAtLanes(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

	_, store, ctx, cleanup := initAerospikeOwnServer(t, tSettings, ulogger.NewErrorTestLogger(t))
	t.Cleanup(cleanup)

	awaitConflictingIndex(t, store)

	txs := make([]chainhash.Hash, 0, 3)

	for seed := uint32(1); seed <= 3; seed++ {
		tx := laneParent(t, seed, 1)
		_, err := store.Create(ctx, tx, 100, utxo.WithLanePosition(lane.Pack(7, uint64(seed))))
		require.NoError(t, err)

		txs = append(txs, *tx.TxIDChainHash())
	}

	setConflicting := func(value bool, hashes ...chainhash.Hash) {
		_, _, err := store.SetConflicting(ctx, hashes, value)
		require.NoError(t, err)
	}

	setConflicting(true, txs[0], txs[1])
	require.Len(t, conflictingSet(t, ctx, store), 2)
	require.Equal(t, float64(2), conflictingGauge(t))

	setConflicting(false, txs[0])
	require.Len(t, conflictingSet(t, ctx, store), 1)
	require.Equal(t, float64(1), conflictingGauge(t))

	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationOff

	setConflicting(true, txs[2])
	require.Len(t, conflictingSet(t, ctx, store), 2)
	require.Equal(t, float64(1), conflictingGauge(t), "not set below lanes")
}

// TestConflictingTxHashes_MatchesTheFlagOnEveryRecord is the contract the
// already-validated subtree check relies on (issue 1742): the indexed set is
// exactly the set of transactions whose record reads Conflicting, including a
// paginated transaction, which is listed once.
func TestConflictingTxHashes_MatchesTheFlagOnEveryRecord(t *testing.T) {
	t.Parallel()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = 2

	store, ctx := initAerospikeImage(t, "aerospike/aerospike-server:8.1", tSettings)
	awaitConflictingIndex(t, store)

	const children = 40

	parent := conflictingIndexParent(t, ctx, store, 2, children)
	r := rand.New(rand.NewSource(7))

	all := make([]chainhash.Hash, 0, children)

	for i := 0; i < children; i++ {
		// Every fifth child is paginated: 5 outputs at 2 per record.
		outputs := 1
		if i%5 == 0 {
			outputs = 5
		}

		child := conflictingIndexTx(t, parent, []uint32{uint32(i)}, outputs) //nolint:gosec // i < 40

		var opts []utxo.CreateOption
		if r.Intn(4) == 0 {
			opts = append(opts, utxo.WithConflicting(true))
		}

		_, err := store.Create(ctx, child, 100, opts...)
		require.NoError(t, err)

		all = append(all, *child.TxIDChainHash())
	}

	for round := 0; round < 3; round++ {
		var set, clear []chainhash.Hash

		for _, h := range all {
			switch r.Intn(3) {
			case 0:
				set = append(set, h)
			case 1:
				clear = append(clear, h)
			}
		}

		_, _, err := store.SetConflicting(ctx, set, true)
		require.NoError(t, err)

		_, _, err = store.SetConflicting(ctx, clear, false)
		require.NoError(t, err)

		items := make([]*utxo.UnresolvedMetaData, len(all))
		for i, h := range all {
			items[i] = &utxo.UnresolvedMetaData{Hash: h, Idx: i}
		}

		require.NoError(t, store.BatchDecorate(ctx, items, fields.Conflicting))

		want := make(map[chainhash.Hash]struct{})

		for _, item := range items {
			require.NoError(t, item.Err)

			if item.Data.Conflicting {
				want[item.Hash] = struct{}{}
			}
		}

		require.NotEmpty(t, want, "round %d flags nothing, so it proves nothing", round)
		require.Equal(t, want, conflictingSet(t, ctx, store), "round %d", round)
	}
}

// setNamespaceConfig applies a dynamic namespace setting on every node. The wipe between tests does
// not reset namespace configuration, so the test's server is terminated when the test ends.
func setNamespaceConfig(t *testing.T, client *uaerospike.Client, setting string) {
	t.Helper()

	teranode_aerospike.RetireOwnTestServer(t)

	command := fmt.Sprintf("set-config:context=namespace;id=%s;%s", aerospikeNamespace, setting)

	for _, node := range client.GetNodes() {
		info, err := node.RequestInfo(aerospike.NewInfoPolicy(), command)
		require.NoError(t, err)
		require.Equal(t, "ok", info[command], "%s on node %s", command, node.GetName())
	}
}

// probeRecordCount counts records left behind by the index self-test.
func probeRecordCount(t *testing.T, client *uaerospike.Client) int {
	t.Helper()

	recordset, err := client.ScanAll(aerospike.NewScanPolicy(), aerospikeNamespace, aerospikeSet)
	require.NoError(t, err)

	count := 0

	for res := range recordset.Results() {
		require.NoError(t, res.Err)

		if _, ok := res.Record.Bins["_cfIdxProbe"]; ok {
			count++
		}
	}

	return count
}

// TestConflictingIndex_NotTrustedWhenItMissesTheFlag pins the self-test against
// a readable index that gives wrong answers: an index under the store's name
// that never follows the conflicting bin. The store must report not indexed,
// so block validation falls back, rather than reading "nothing is conflicting".
func TestConflictingIndex_NotTrustedWhenItMissesTheFlag(t *testing.T) {
	t.Parallel()

	_, store, ctx := initAerospikeImageWith(t, "aerospike/aerospike-server:8.1", test.CreateBaseTestSettings(t), func(client *uaerospike.Client) {
		// The server has the store's own index from an earlier store: replace it.
		require.NoError(t, client.DropIndex(nil, aerospikeNamespace, aerospikeSet, "conflictingIndex"))

		wrong := aerospike.ExpCond(aerospike.ExpBoolBin("_neverWritten"), aerospike.ExpIntVal(1), aerospike.ExpUnknown())

		task, err := client.CreateIndexWithExpression(aerospike.NewWritePolicy(0, 0), aerospikeNamespace, aerospikeSet, "conflictingIndex", aerospike.NUMERIC, aerospike.ICT_DEFAULT, wrong)
		require.NoError(t, err)
		require.NoError(t, <-task.OnComplete())
	})

	require.Eventually(t, func() bool {
		done, _ := store.ConflictingIndexVerdict()
		return done
	}, 30*time.Second, 100*time.Millisecond, "conflicting index self-test never finished")

	_, usable := store.ConflictingIndexVerdict()
	require.False(t, usable, "a conflicting index that misses the flag was trusted")

	parent := conflictingIndexParent(t, ctx, store, 3, 1)
	child := conflictingIndexTx(t, parent, []uint32{0}, 1)
	_, err := store.Create(ctx, child, 100, utxo.WithConflicting(true))
	require.NoError(t, err)

	hashes, indexed, err := store.ConflictingTxHashes(ctx)
	require.NoError(t, err)
	require.False(t, indexed)
	require.Nil(t, hashes)
}

// A spend that lands while a loser is being marked is returned as its child or refused, and a loser
// whose output a non-loser holds is kept with it.
func TestSetConflictingMissesNoChildAtLanes(t *testing.T) {
	f := newLanesLosers(t)

	for _, tc := range []struct {
		name  string
		after bool
	}{
		{name: "a spend just before the flag write"},
		{name: "a spend just after the flag write", after: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.use(t)

			loser := loserSpending(t, f.minedParent(1), 1)
			f.spend(loser)
			child := laneChild(t, loser, 0)
			position := f.position()

			key, keyErr := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), loser.TxIDChainHash().CloneBytes())
			require.NoError(t, keyErr)

			var (
				spent    atomic.Bool
				spendErr error
			)

			spend := func() {
				_, _, spendErr = f.store.SpendAndCreate(f.ctx, child, 1000, utxo.WithLanePosition(position))
			}

			f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				stall := false

				for _, record := range records {
					switch record.(type) {
					case *aerospike.BatchWrite, *aerospike.BatchUDF:
						if record.BatchRec().Key.Equals(key) {
							stall = spent.CompareAndSwap(false, true)
						}
					}
				}

				if stall && !tc.after {
					spend()
				}

				batchErr := f.client.Client.BatchOperate(policy, records)

				if stall && tc.after {
					spend()
				}

				return batchErr
			})
			t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })

			_, children, err := f.store.SetConflicting(f.ctx, []chainhash.Hash{*loser.TxIDChainHash()}, true)
			f.store.SetBatchOperateFn(nil)
			require.NoError(t, err)
			require.True(t, spent.Load(), "the mark writes the loser's record in a batch")

			if spendErr == nil {
				f.copies.Add(child)
				require.Contains(t, children, *child.TxIDChainHash(), "a spend that landed is returned as a child")
			} else {
				require.Nil(t, f.spenderOf(loser, 0), "a refused spend leaves the output free")
			}

			f.agree("the mark")
		})
	}

	t.Run("a child that is not a loser keeps both", func(t *testing.T) {
		f.use(t)

		loser := loserSpending(t, f.minedParent(1), 1)
		position := f.spend(loser)
		child := laneChild(t, loser, 0)
		childPosition := f.spend(child)
		f.setConflicting(true, loser)
		f.agree("marking the loser alone")

		_, control, _ := f.dueLoser(1)

		for pass := 1; pass <= 2; pass++ {
			f.prune()

			f.requireKept(loser, position, "the loser whose output is held")
			bins := f.record(child, 0)
			require.NotNil(t, bins, "pass %d keeps the child", pass)
			require.Equal(t, int(lane.ToSigned(childPosition)), bins[fields.LanePosition.String()])
			require.Equal(t, child.TxIDChainHash(), f.spenderOf(loser, 0))
		}

		f.requireRemoved(control, "control: a loser with no child")
	})
}

// SetConflicting reports a parent that refused the loser's name, and marks a loser whose parent is
// gone. At lanes it is refused on a record claimed for removal, and every page ends up flagged.
func TestSetConflictingWritesEveryRecordOrSaysSo(t *testing.T) {
	const batchSize, pagedOutputs = 128, 300

	f := newLanesLosers(t, func(s *settings.Settings) { s.UtxoStore.UtxoBatchSize = batchSize })

	key := func(t *testing.T, tx *bt.Tx, recordIdx uint32) *aerospike.Key {
		t.Helper()

		k, err := aerospike.NewKey(f.store.GetNamespace(), f.store.GetName(), uaerospike.CalculateKeySourceInternal(tx.TxIDChainHash(), recordIdx))
		require.NoError(t, err)

		return k
	}

	t.Run("a parent's name write fails, and a missing parent does not", func(t *testing.T) {
		f.use(t)

		// Two parents, so the batch of name writes answers for each record, not for the whole call.
		parent, other := f.minedParent(1), f.minedParent(1)
		loser := loserSpending(t, parent, 1)
		require.NoError(t, loser.FromUTXOs(&bt.UTXO{TxIDHash: other.TxIDChainHash(), Vout: 0,
			LockingScript: other.Outputs[0].LockingScript, Satoshis: other.Outputs[0].Satoshis}))
		f.spend(loser)

		// An overloaded device refuses this parent's write for now, and lets the others through.
		refused := key(t, parent, 0)
		f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			sent := make([]aerospike.BatchRecordIfc, 0, len(records))

			for _, record := range records {
				if write, ok := record.(*aerospike.BatchWrite); ok && write.Key.Equals(refused) {
					write.BatchRec().ResultCode = types.DEVICE_OVERLOAD
					write.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.DEVICE_OVERLOAD}

					continue
				}

				sent = append(sent, record)
			}

			if len(sent) == 0 {
				return nil
			}

			return f.client.Client.BatchOperate(policy, sent)
		})
		t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })

		hashes := []chainhash.Hash{*loser.TxIDChainHash()}
		_, _, err := f.store.SetConflicting(f.ctx, hashes, true)
		require.Error(t, err)
		require.NotEqual(t, true, f.record(loser, 0)[fields.Conflicting.String()], "the loser is not marked")
		f.store.SetBatchOperateFn(nil)

		require.NoError(t, f.store.DeleteComplete(f.ctx, parent.TxIDChainHash()))

		_, _, err = f.store.SetConflicting(f.ctx, hashes, true)
		require.NoError(t, err)
		require.Equal(t, true, f.record(loser, 0)[fields.Conflicting.String()])

		// Out of the way of the next pass.
		require.NoError(t, f.store.DeleteComplete(f.ctx, loser.TxIDChainHash()))
	})

	t.Run("a record claimed for removal", func(t *testing.T) {
		f.use(t)

		_, loser, _ := f.dueLoser(1)

		crash := &lanecopies.Crash{Step: "claim", Nth: 1}
		disarm := crash.Arm(t, f.store)
		_, _ = f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
		disarm()
		require.True(t, crash.Fired(), "fixture: the removal stops after its claim")
		require.NotNil(t, f.record(loser, 0)[fields.RollingBack.String()], "fixture: the claim is this loser's")

		for _, value := range []bool{false, true} {
			_, _, err := f.store.SetConflicting(f.ctx, []chainhash.Hash{*loser.TxIDChainHash()}, value)
			require.Error(t, err, "value %t", value)
			require.Equal(t, true, f.record(loser, 0)[fields.Conflicting.String()], "value %t: the claimed record keeps its flag", value)
		}
	})

	t.Run("a later delete height write reaches a page before the flag", func(t *testing.T) {
		f.use(t)

		loser := loserSpending(t, f.minedParent(1), pagedOutputs)
		f.spend(loser)

		page := key(t, loser, 1)

		var overtaken atomic.Bool

		// Just before the flag write of the first page arrives, the master takes a later version and
		// the page takes it too, as after a spend's delete height write.
		f.store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			for _, record := range records {
				write, ok := record.(*aerospike.BatchWrite)
				if ok && write.Key.Equals(page) && len(write.Ops) == 3 && overtaken.CompareAndSwap(false, true) {
					for _, k := range []*aerospike.Key{key(t, loser, 0), page} {
						require.NoError(t, f.client.PutBins(nil, k, aerospike.NewBin(fields.DAHVersion.String(), 50)))
					}
				}
			}

			return f.client.Client.BatchOperate(policy, records)
		})
		t.Cleanup(func() { f.store.SetBatchOperateFn(nil) })

		f.setConflicting(true, loser)
		f.store.SetBatchOperateFn(nil)

		require.True(t, overtaken.Load(), "fixture: the flag is written to the pages")

		for _, recordIdx := range []uint32{1, 2} {
			require.Equal(t, true, f.record(loser, recordIdx)[fields.Conflicting.String()], "page %d carries the flag", recordIdx)
		}
	})
}
