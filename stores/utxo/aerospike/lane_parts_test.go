package aerospike_test

import (
	"context"
	"fmt"
	"io"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranodeaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	apruner "github.com/bsv-blockchain/teranode/stores/utxo/aerospike/pruner"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// lanePartBase is the record index of part 0 of a parent list stored in parts, on side 0, and
// lanePartsPerSide how far each index of side 1 lies above the same part's on side 0.
const (
	lanePartBase     = uint32(0xFFF00000)
	lanePartsPerSide = uint32(524287)
)

// The audit's counts of lists stored in parts, by the text its report prints.
const (
	auditPartBroken = audit.Count("parent copy: a part record is missing or short (FAULT)")
	auditPart       = audit.Count("part record: holds part of a parent copy")
	auditPartOrphan = audit.Count("part record: orphan, its master record is gone or holds no list in parts")
)

func lanePartKey(t *testing.T, store *teranodeaerospike.Store, txid *chainhash.Hash, side, k int) *aerospike.Key {
	t.Helper()

	index := lanePartBase + uint32(side)*lanePartsPerSide + uint32(k)
	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(txid, index))
	require.NoError(t, err)

	return key
}

// lanePartDigests are the digests of parts 0 to parts-1 of both sides of txid's list.
func lanePartDigests(t *testing.T, store *teranodeaerospike.Store, txid *chainhash.Hash, parts int) map[string]bool {
	t.Helper()

	digests := make(map[string]bool, 2*parts)

	for side := range 2 {
		for k := range parts {
			digests[string(lanePartKey(t, store, txid, side, k).Digest())] = true
		}
	}

	return digests
}

func masterRecordKey(t *testing.T, store *teranodeaerospike.Store, txid *chainhash.Hash) *aerospike.Key {
	t.Helper()

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(txid, 0))
	require.NoError(t, err)

	return key
}

func signedPositions(positions []uint64) []interface{} {
	out := make([]interface{}, len(positions))
	for i, position := range positions {
		out[i] = int(lane.ToSigned(position))
	}

	return out
}

// writeLaneParts writes a marker and its parts by hand, in the format the store writes.
func writeLaneParts(t *testing.T, client *uaerospike.Client, store *teranodeaerospike.Store, txid *chainhash.Hash, limit int, positions []uint64) {
	t.Helper()

	parts := 0

	for start := 0; start < len(positions); start += limit {
		require.NoError(t, client.Put(nil, lanePartKey(t, store, txid, 0, parts), aerospike.BinMap{
			fields.TxID.String():                txid.CloneBytes(),
			fields.ParentLanePositions.String(): signedPositions(positions[start:min(start+limit, len(positions))]),
		}))
		parts++
	}

	require.NoError(t, client.Put(nil, masterRecordKey(t, store, txid), aerospike.BinMap{
		fields.ParentLanePositions.String(): []interface{}{0, parts, len(positions), 0},
	}))
}

// requireNoLaneSide asserts that side of txid's list has none of the parts from to to-1.
func requireNoLaneSide(t *testing.T, client *uaerospike.Client, store *teranodeaerospike.Store, txid *chainhash.Hash, side, from, to int) {
	t.Helper()

	for k := from; k < to; k++ {
		exists, err := client.Exists(nil, lanePartKey(t, store, txid, side, k))
		require.NoError(t, err)
		require.False(t, exists, "part %d of side %d of %s", k, side, txid)
	}
}

func requireNoLaneParts(t *testing.T, client *uaerospike.Client, store *teranodeaerospike.Store, txid *chainhash.Hash, from, to int) {
	t.Helper()

	for side := range 2 {
		requireNoLaneSide(t, client, store, txid, side, from, to)
	}
}

// requireLaneList asserts the raw records of the list the master names: the marker, on side, and
// each of its parts.
func requireLaneList(t *testing.T, client *uaerospike.Client, store *teranodeaerospike.Store, tx *bt.Tx, limit, side int, want []uint64) {
	t.Helper()

	txid := tx.TxIDChainHash()
	parts := (len(want) + limit - 1) / limit

	marker, ok := recordBin(t, client, store, tx, 0, fields.ParentLanePositions)
	require.True(t, ok, "the master holds the marker")
	require.Equal(t, []interface{}{0, parts, len(want), side}, marker)

	for k := range parts {
		rec, err := client.Get(nil, lanePartKey(t, store, txid, side, k))
		require.NoError(t, err, "part %d", k)
		require.Equal(t, aerospike.BinMap{
			fields.TxID.String():                txid.CloneBytes(),
			fields.ParentLanePositions.String(): signedPositions(want[k*limit : min((k+1)*limit, len(want))]),
		}, rec.Bins, "part %d", k)
	}
}

// requireLaneParts is requireLaneList with no other part: none past the last, and none on the other
// side.
func requireLaneParts(t *testing.T, client *uaerospike.Client, store *teranodeaerospike.Store, tx *bt.Tx, limit, side int, want []uint64) {
	t.Helper()

	requireLaneList(t, client, store, tx, limit, side, want)

	txid := tx.TxIDChainHash()
	parts := (len(want) + limit - 1) / limit

	requireNoLaneSide(t, client, store, txid, side, parts, parts+2)
	requireNoLaneSide(t, client, store, txid, 1-side, 0, parts+2)
}

// requireFinished asserts that the master and every page are there with no creating flag.
func requireFinished(t *testing.T, client *uaerospike.Client, store *teranodeaerospike.Store, tx *bt.Tx, pages int) {
	t.Helper()

	for i := range pages {
		_, creating := recordBin(t, client, store, tx, uint32(i), fields.Creating)
		require.False(t, creating, "record %d is still creating", i)
	}
}

// wideChild stores parents parents, each at a position of its own, and returns a child that spends
// one output of each and has outputs outputs, with each parent's position as its record holds it.
func wideChild(t *testing.T, ctx context.Context, client *uaerospike.Client, store *teranodeaerospike.Store,
	seed uint32, parents, outputs int) (*bt.Tx, []*bt.Tx, []uint64) {
	t.Helper()

	child := bt.NewTx()
	stored := make([]*bt.Tx, parents)
	positions := make([]uint64, parents)

	for i := range parents {
		parent := laneParent(t, seed+uint32(i), 1)
		_, err := store.Create(ctx, parent, 101, utxo.WithLanePosition(lane.Pack(8, uint64(seed)+uint64(i))))
		require.NoError(t, err)

		v, ok := recordBin(t, client, store, parent, 0, fields.LanePosition)
		require.True(t, ok)

		stored[i], positions[i] = parent, lane.FromSigned(int64(v.(int)))

		require.NoError(t, child.FromUTXOs(&bt.UTXO{
			TxIDHash:      parent.TxIDChainHash(),
			Vout:          0,
			LockingScript: parent.Outputs[0].LockingScript,
			Satoshis:      parent.Outputs[0].Satoshis,
		}))
	}

	for range outputs {
		require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))
	}

	return child, stored, positions
}

func laneShadowTestSettings(t *testing.T) *settings.Settings {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	return tSettings
}

// A record's list of parent positions over the limit is stored whole, in part records, whatever the
// route and the number of pages; a list at the limit stays inline.
func TestCreateStoresALongParentListInParts(t *testing.T) {
	ctx := context.Background()
	tSettings := laneShadowTestSettings(t)

	client, store, _, deferFn := initAerospike(t, tSettings, ulogger.NewErrorTestLogger(t))
	t.Cleanup(deferFn)

	const limit = 2

	t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(limit))

	batch := tSettings.UtxoStore.UtxoBatchSize

	var (
		txids []chainhash.Hash
		wants [][]uint64
		seed  = uint32(1_000)
	)

	for _, createFirst := range []bool{false, true} {
		for _, outputs := range []int{1, 2*batch + 3} {
			for _, parents := range []int{5, 4} {
				t.Run(fmt.Sprintf("create-first %v, %d outputs, %d parents", createFirst, outputs, parents), func(t *testing.T) {
					tSettings.UtxoStore.UseCreateFirstOrder = createFirst
					seed += 10

					child, _, want := wideChild(t, ctx, client, store, seed, parents, outputs)
					opts := []utxo.CreateOption{utxo.WithLanePosition(lane.Pack(9, uint64(seed)))}

					// Create-first writes the record before the spends, so its caller brings the list.
					if createFirst {
						opts = append(opts, utxo.WithParentLanePositions(want))
					}

					_, _, err := store.SpendAndCreate(ctx, child, 101, opts...)
					require.NoError(t, err)

					requireFinished(t, client, store, child, (outputs+batch-1)/batch)
					requireLaneParts(t, client, store, child, limit, 0, want)

					got, err := store.ReadListLanes(ctx, []chainhash.Hash{*child.TxIDChainHash()})
					require.NoError(t, err)
					require.Equal(t, want, got[0].Parents)

					txids, wants = append(txids, *child.TxIDChainHash()), append(wants, want)
				})
			}
		}
	}

	t.Run("one read of every list, which names more parts than one batch reads", func(t *testing.T) {
		got, err := store.ReadListLanes(ctx, txids)
		require.NoError(t, err)

		for i := range txids {
			require.Equal(t, wants[i], got[i].Parents, "list %d", i)
		}
	})

	t.Run("a second create with another list leaves the stored parts", func(t *testing.T) {
		createFirst := tSettings.UtxoStore.UseCreateFirstOrder
		tSettings.UtxoStore.UseCreateFirstOrder = false
		t.Cleanup(func() { tSettings.UtxoStore.UseCreateFirstOrder = createFirst })

		child, _, want := wideChild(t, ctx, client, store, 1_900, 5, 1)

		_, err := store.Create(ctx, child, 101, utxo.WithParentLanePositions(want))
		require.NoError(t, err)

		reversed := slices.Clone(want)
		slices.Reverse(reversed)

		_, err = store.Create(ctx, child, 101, utxo.WithParentLanePositions(reversed))
		require.ErrorIs(t, err, errors.ErrTxExists)
		requireLaneParts(t, client, store, child, limit, 0, want)
	})

	// The delete paths take no creation lock, so one can remove a master a create is completing.
	for _, outputs := range []int{1, 2*batch + 3} {
		t.Run(fmt.Sprintf("a master deleted while a repeat completes it is not written without its list, %d outputs", outputs), func(t *testing.T) {
			createFirst := tSettings.UtxoStore.UseCreateFirstOrder
			tSettings.UtxoStore.UseCreateFirstOrder = false
			t.Cleanup(func() { tSettings.UtxoStore.UseCreateFirstOrder = createFirst })

			seed += 10
			child, _, want := wideChild(t, ctx, client, store, seed, 5, outputs)
			opts := []utxo.CreateOption{utxo.WithLanePosition(lane.Pack(9, uint64(seed))), utxo.WithParentLanePositions(want)}
			master := masterRecordKey(t, store, child.TxIDChainHash())

			_, err := store.Create(ctx, child, 101, opts...)
			require.NoError(t, err)

			var deleteErr aerospike.Error

			deleted := false

			store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				if !deleted && slices.Equal(records[0].BatchRec().Key.Digest(), master.Digest()) {
					deleted, deleteErr = client.Delete(nil, master)
				}

				return client.BatchOperate(policy, records)
			})
			t.Cleanup(func() { store.SetBatchOperateFn(nil) })

			_, err = store.Create(ctx, child, 101, opts...)
			require.Nil(t, deleteErr)
			require.True(t, deleted, "the master was deleted ahead of the batch that names it")
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.True(t, utxo.IsCreateOutcomeUnknown(err), "the caller keeps its spends: %v", err)
			require.True(t, errors.IsRetryableError(err), "%v", err)

			exists, err := client.Exists(nil, master)
			require.NoError(t, err)
			require.False(t, exists)

			store.SetBatchOperateFn(nil)

			_, err = store.Create(ctx, child, 101, opts...)
			require.True(t, err == nil || errors.Is(err, errors.ErrTxExists), "%v", err)

			requireFinished(t, client, store, child, (outputs+batch-1)/batch)
			requireLaneParts(t, client, store, child, limit, 0, want)
		})
	}

	t.Run("a tentative create stays creating, with its parts written", func(t *testing.T) {
		child, _, want := wideChild(t, ctx, client, store, 2_000, 3, 1)

		_, err := store.Create(ctx, child, 101, utxo.WithCreating(true), utxo.WithLanePosition(lane.Pack(9, 2_000)),
			utxo.WithParentLanePositions(want))
		require.NoError(t, err)

		_, creating := recordBin(t, client, store, child, 0, fields.Creating)
		require.True(t, creating)
		requireLaneParts(t, client, store, child, limit, 0, want)
	})

	t.Run("a master that cannot be read fails the create, which writes nothing", func(t *testing.T) {
		child, _, want := wideChild(t, ctx, client, store, 2_500, 3, 1)

		store.FailMasterRead()
		t.Cleanup(store.RestoreMasterRead)

		_, err := store.Create(ctx, child, 101, utxo.WithLanePosition(lane.Pack(9, 2_500)), utxo.WithParentLanePositions(want))
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.True(t, utxo.IsCreateOutcomeUnknown(err), "the caller keeps its spends: %v", err)

		exists, err := client.Exists(nil, masterRecordKey(t, store, child.TxIDChainHash()))
		require.NoError(t, err)
		require.False(t, exists)
		requireNoLaneParts(t, client, store, child.TxIDChainHash(), 0, 2)
	})

	// The stored transaction may be finished, so its inputs stay spent whatever the read's error.
	for _, whole := range []bool{true, false} {
		t.Run(fmt.Sprintf("a repeat whose read of the master fails keeps its spends, whole batch %v", whole), func(t *testing.T) {
			seed += 10
			child, _, want := wideChild(t, ctx, client, store, seed, 5, 1)
			opts := []utxo.CreateOption{utxo.WithLanePosition(lane.Pack(9, uint64(seed))), utxo.WithParentLanePositions(want)}

			_, err := store.Create(ctx, child, 101, opts...)
			require.NoError(t, err)

			store.SetBatchOperateFn(func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				refused := &aerospike.AerospikeError{ResultCode: types.DEVICE_OVERLOAD}
				if whole {
					return refused
				}

				records[0].BatchRec().Err = refused

				return nil
			})
			t.Cleanup(func() { store.SetBatchOperateFn(nil) })

			_, err = store.Create(ctx, child, 101, opts...)
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.True(t, utxo.IsCreateOutcomeUnknown(err), "%v", err)

			store.SetBatchOperateFn(nil)
			requireFinished(t, client, store, child, 1)
			requireLaneParts(t, client, store, child, limit, 0, want)
		})
	}

	t.Run("a list at the limit is inline, with no part", func(t *testing.T) {
		tSettings.UtxoStore.UseCreateFirstOrder = false

		child, _, want := wideChild(t, ctx, client, store, 3_000, limit, 1)

		_, _, err := store.SpendAndCreate(ctx, child, 101, utxo.WithLanePosition(lane.Pack(9, 3_000)))
		require.NoError(t, err)

		v, ok := recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.True(t, ok)
		require.Equal(t, signedPositions(want), v)

		_, external := recordBin(t, client, store, child, 0, fields.External)
		require.False(t, external, "its path is unchanged")
		requireNoLaneParts(t, client, store, child.TxIDChainHash(), 0, 2)
	})
}

// A roll-forward writes a record's list of its parents' positions before it finishes it, in the
// record or in its parts, so a creator stopped after its spends leaves no wrong list behind.
func TestRollForwardWritesTheParentListBeforeTheFinalize(t *testing.T) {
	const (
		limit  = 3
		height = 101
	)

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	store := newMultiStore(t, true, settings.LaneMigrationLanes)
	client := store.GetClient()
	spy := watchListWrites(client, store)

	t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(limit))

	seed := uint32(0x7d00)

	for _, parents := range []int{2, 5} {
		for _, carried := range []string{"wrong", "none", "right"} {
			for _, fail := range []bool{false, true} {
				// The parts of a list are not written by the batch the spy sees.
				if fail && (parents > limit || carried == "right") {
					continue
				}

				t.Run(fmt.Sprintf("%d parents, %s list, write fails %v", parents, carried, fail), func(t *testing.T) {
					seed += 16

					child, _, want := wideChild(t, ctx, client, store, seed, parents, 1)
					position := utxo.WithLanePosition(lane.Pack(9, uint64(seed)))
					opts := []utxo.CreateOption{utxo.WithCreating(true), position}

					switch carried {
					case "wrong":
						reversed := slices.Clone(want)
						slices.Reverse(reversed)
						opts = append(opts, utxo.WithParentLanePositions(reversed))
					case "right":
						opts = append(opts, utxo.WithParentLanePositions(want))
					}

					// The creator: its record, its spends, and then nothing.
					md, err := store.Create(ctx, child, height, opts...)
					require.NoError(t, err)
					_, _, err = store.SpendAndCreate(ctx, child, height, utxo.WithSpendOnly(), position)
					require.NoError(t, err)
					require.NoError(t, store.ReleaseSpendLease(ctx, child.TxIDChainHash(), md.Attempt, md.Attempt))

					spy.failFor(t, store, child, fail)

					_, completed, err := utxo.RollForwardCreating(ctx, logger, store, child, md.Attempt, height)

					if fail {
						require.ErrorIs(t, err, errors.ErrStorageError)
						require.False(t, completed)
						require.True(t, isCreating(t, client, store, child))

						live, liveErr := store.SpendLeasesLive(ctx, child.TxIDChainHash(), md.Attempt)
						require.NoError(t, liveErr)
						require.False(t, live, "the roll-forward let go of its lease")

						return
					}

					require.NoError(t, err)
					require.True(t, completed)
					requireFinished(t, client, store, child, 1)

					if parents > limit {
						// A wrong list is replaced, on the other side from the one the create wrote.
						side := 0
						if carried == "wrong" {
							side = 1
						}

						requireLaneParts(t, client, store, child, limit, side, want)

						return
					}

					require.Equal(t, signedPositions(want), listCopy(t, client, store, child))
					require.Equal(t, 1, spy.count(t, store, child), "one filtered write, right list or not")
				})
			}
		}
	}
}

// The correction of tentative records' lists answers each record for itself, across batches: it
// writes only the attempt's own tentative record that holds another list or none.
func TestWriteCreatingParentLanePositionsAnswersEachRecord(t *testing.T) {
	const height = 101

	ctx := context.Background()
	store := newMultiStore(t, true, settings.LaneMigrationLanes)
	client := store.GetClient()

	t.Cleanup(teranodeaerospike.SetMaxBatchKeys(2))

	held, want := lane.Pack(8, 1), lane.Pack(8, 2)
	seed := uint32(0x7e00)

	tentative := func(list ...uint64) (*bt.Tx, []byte) {
		seed++

		tx := laneParent(t, seed, 1)
		opts := []utxo.CreateOption{utxo.WithCreating(true), utxo.WithLanePosition(lane.Pack(9, uint64(seed)))}

		if list != nil {
			opts = append(opts, utxo.WithParentLanePositions(list))
		}

		md, err := store.Create(ctx, tx, height, opts...)
		require.NoError(t, err)

		return tx, md.Attempt
	}

	stale, staleAttempt := tentative(held)
	right, rightAttempt := tentative(want)
	bare, bareAttempt := tentative()
	other, _ := tentative(held)
	finished, finishedAttempt := tentative(held)
	require.NoError(t, store.FinalizeTransaction(ctx, finished, finishedAttempt, finishedAttempt))

	missing := laneParent(t, 0x7eff, 1)
	last, lastAttempt := tentative(held)

	txs := []*bt.Tx{stale, right, bare, other, finished, missing, last}
	attempts := [][]byte{staleAttempt, rightAttempt, bareAttempt, []byte("another attempt"), finishedAttempt, staleAttempt, lastAttempt}
	wantAfter := []uint64{want, want, want, held, held, lane.None, want}

	txids := make([]chainhash.Hash, len(txs))
	lists := make([][]uint64, len(txs))

	for i, tx := range txs {
		txids[i], lists[i] = *tx.TxIDChainHash(), []uint64{want}
	}

	var sizes []int

	restore := store.WrapBatchOperateForTest(func(records []aerospike.BatchRecordIfc) { sizes = append(sizes, len(records)) })
	errs := store.WriteCreatingParentLanePositions(ctx, txids, attempts, lists)

	restore()

	require.Equal(t, []int{2, 2, 2, 1}, sizes)

	for i, tx := range txs {
		if wantAfter[i] == lane.None {
			require.ErrorIs(t, errs[i], errors.ErrStorageError, "record %d", i)

			exists, err := client.Exists(nil, masterRecordKey(t, store, tx.TxIDChainHash()))
			require.NoError(t, err)
			require.False(t, exists, "a missing record is not created")

			continue
		}

		require.NoError(t, errs[i], "record %d", i)
		require.Equal(t, signedPositions([]uint64{wantAfter[i]}), listCopy(t, client, store, tx), "record %d", i)
	}
}

// A list stored in parts is replaced beside the one the record names, so a replacement that fails or
// stops leaves the record its old list whole, and a repeat puts the new one.
func TestWriteCreatingParentLanePositionsOverTheLimit(t *testing.T) {
	const (
		limit  = 3
		height = 101
	)

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	store := newMultiStore(t, true, settings.LaneMigrationLanes)
	client := store.GetClient()

	t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(limit))

	// stopped is a creator that wrote the record with its list reversed, spent, and stopped.
	stopped := func(t *testing.T, seed uint32) (*bt.Tx, []byte, []uint64, []uint64) {
		t.Helper()

		child, _, want := wideChild(t, ctx, client, store, seed, 5, 1)
		position := utxo.WithLanePosition(lane.Pack(9, uint64(seed)))

		reversed := slices.Clone(want)
		slices.Reverse(reversed)

		md, err := store.Create(ctx, child, height, utxo.WithCreating(true), position, utxo.WithParentLanePositions(reversed))
		require.NoError(t, err)
		_, _, err = store.SpendAndCreate(ctx, child, height, utxo.WithSpendOnly(), position)
		require.NoError(t, err)
		require.NoError(t, store.ReleaseSpendLease(ctx, child.TxIDChainHash(), md.Attempt, md.Attempt))

		return child, md.Attempt, want, reversed
	}

	t.Run("a finished record is left as it is", func(t *testing.T) {
		child, attempt, want, reversed := stopped(t, 0x7f00)
		require.NoError(t, store.FinalizeTransaction(ctx, child, attempt, attempt))

		errs := store.WriteCreatingParentLanePositions(ctx, []chainhash.Hash{*child.TxIDChainHash()}, [][]byte{attempt}, [][]uint64{want})
		require.NoError(t, errs[0])
		requireLaneParts(t, client, store, child, limit, 0, reversed)
	})

	t.Run("a failed part write is finished by a repeat", func(t *testing.T) {
		child, attempt, want, reversed := stopped(t, 0x7f10)
		second := lanePartKey(t, store, child.TxIDChainHash(), 1, 1)

		var failing atomic.Bool

		failing.Store(true)
		store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			send := make([]aerospike.BatchRecordIfc, 0, len(records))

			for _, record := range records {
				write, ok := record.(*aerospike.BatchWrite)
				if ok && failing.Load() && slices.Equal(write.Key.Digest(), second.Digest()) {
					write.Err = aerospike.ErrTimeout

					continue
				}

				send = append(send, record)
			}

			if len(send) == 0 {
				return nil
			}

			return client.BatchOperate(policy, send)
		})

		_, completed, err := utxo.RollForwardCreating(ctx, logger, store, child, attempt, height)
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.False(t, completed)
		require.True(t, isCreating(t, client, store, child))

		requireLaneList(t, client, store, child, limit, 0, reversed)

		failing.Store(false)

		_, _, err = store.SpendAndCreate(ctx, child, height)
		require.True(t, utxo.IsRolledForward(err), "%v", err)
		requireFinished(t, client, store, child, 1)
		requireLaneParts(t, client, store, child, limit, 1, want)
	})

	// duringTheParts runs f once, ahead of the first batch that writes the parts of txid's list.
	duringTheParts := func(t *testing.T, txid *chainhash.Hash, f func()) {
		t.Helper()

		parts := lanePartDigests(t, store, txid, 1)
		ran := false

		store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if write, ok := records[0].(*aerospike.BatchWrite); ok && !ran && parts[string(write.Key.Digest())] {
				ran = true

				f()
			}

			return client.BatchOperate(policy, records)
		})
		t.Cleanup(func() {
			store.SetBatchOperateFn(nil)
			require.True(t, ran, "no part was written")
		})
	}

	// finished is a finished record holding its list reversed, with its own position.
	finished := func(t *testing.T, seed uint32) (*bt.Tx, uint64, []uint64, []uint64) {
		t.Helper()

		child, attempt, want, reversed := stopped(t, seed)
		require.NoError(t, store.FinalizeTransaction(ctx, child, attempt, attempt))

		return child, lane.Pack(9, uint64(seed)), want, reversed
	}

	repair := func(ctx context.Context, child *bt.Tx, own uint64, want, held []uint64) error {
		return store.RepairParentLanePositions(ctx, []chainhash.Hash{*child.TxIDChainHash()}, []uint64{own}, [][]uint64{want}, [][]uint64{held})
	}

	t.Run("a finished record written during the replacement still takes the new list", func(t *testing.T) {
		child, own, want, reversed := finished(t, 0x7f20)

		duringTheParts(t, child.TxIDChainHash(), func() {
			require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*child.TxIDChainHash()}, true))
		})

		require.NoError(t, repair(ctx, child, own, want, reversed))
		requireLaneParts(t, client, store, child, limit, 1, want)
	})

	t.Run("a tentative record written during the replacement still takes the new list", func(t *testing.T) {
		child, attempt, want, _ := stopped(t, 0x7f30)

		duringTheParts(t, child.TxIDChainHash(), func() {
			_, taken, err := store.TakeSpendLease(ctx, child.TxIDChainHash(), attempt)
			require.NoError(t, err)
			require.True(t, taken)
		})

		errs := store.WriteCreatingParentLanePositions(ctx, []chainhash.Hash{*child.TxIDChainHash()}, [][]byte{attempt}, [][]uint64{want})
		require.NoError(t, errs[0])
		requireLaneParts(t, client, store, child, limit, 1, want)
	})

	t.Run("a record whose own position changed during the replacement keeps its list", func(t *testing.T) {
		child, own, want, reversed := finished(t, 0x7f40)

		duringTheParts(t, child.TxIDChainHash(), func() {
			moved := aerospike.NewBin(fields.LanePosition.String(), lane.ToSigned(lane.Pack(8, 8)))
			require.NoError(t, client.PutBins(nil, masterRecordKey(t, store, child.TxIDChainHash()), moved))
		})

		require.NoError(t, repair(ctx, child, own, want, reversed))
		requireLaneList(t, client, store, child, limit, 0, reversed)
	})

	// masterWrites counts the batch writes of child's master, and passes every other record on to then.
	masterWrites := func(t *testing.T, child *bt.Tx, then func(records []aerospike.BatchRecordIfc) aerospike.Error) *int {
		t.Helper()

		master := masterRecordKey(t, store, child.TxIDChainHash()).Digest()
		writes := new(int)

		store.SetBatchOperateFn(func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if write, ok := records[0].(*aerospike.BatchWrite); ok && slices.Equal(write.Key.Digest(), master) {
				*writes++
			}

			return then(records)
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })

		return writes
	}

	send := func(records []aerospike.BatchRecordIfc) aerospike.Error {
		return client.BatchOperate(aerospike.NewBatchPolicy(), records)
	}

	for i, tc := range []struct {
		name              string
		tentative, ending bool
	}{
		{name: "a finished record's replacement that fails on its parts"},
		{name: "a finished record's replacement whose context ends at its parts", ending: true},
		{name: "a tentative record's replacement that fails on its parts", tentative: true},
		{name: "a tentative record's replacement whose context ends at its parts", tentative: true, ending: true},
	} {
		t.Run(tc.name+" keeps the old list", func(t *testing.T) {
			var (
				child          *bt.Tx
				want, reversed []uint64
				replace        func(ctx context.Context) error
			)

			seed := uint32(0x7fa0 + 0x10*i)

			if tc.tentative {
				var attempt []byte

				child, attempt, want, reversed = stopped(t, seed)
				replace = func(ctx context.Context) error {
					return store.WriteCreatingParentLanePositions(ctx, []chainhash.Hash{*child.TxIDChainHash()}, [][]byte{attempt}, [][]uint64{want})[0]
				}
			} else {
				var own uint64

				child, own, want, reversed = finished(t, seed)
				replace = func(ctx context.Context) error { return repair(ctx, child, own, want, reversed) }
			}

			caller, cancel := context.WithCancel(ctx)
			t.Cleanup(cancel)

			parts := lanePartDigests(t, store, child.TxIDChainHash(), 2)
			stops := 0

			writes := masterWrites(t, child, func(records []aerospike.BatchRecordIfc) aerospike.Error {
				if _, ok := records[0].(*aerospike.BatchWrite); !ok || !parts[string(records[0].BatchRec().Key.Digest())] {
					return send(records)
				}

				stops++

				// The parts land, and nothing may follow them.
				if tc.ending {
					cancel()
					return send(records)
				}

				// The first part lands and the rest do not.
				for _, record := range records[1:] {
					record.BatchRec().Err = aerospike.ErrTimeout
				}

				return send(records[:1])
			})

			require.ErrorIs(t, replace(caller), errors.ErrStorageError)
			require.Equal(t, 1, stops)
			require.Zero(t, *writes, "the marker is not sent")
			requireLaneList(t, client, store, child, limit, 0, reversed)

			store.SetBatchOperateFn(nil)

			require.NoError(t, replace(ctx))
			requireLaneParts(t, client, store, child, limit, 1, want)
		})
	}

	for i, whole := range []bool{false, true} {
		t.Run(fmt.Sprintf("a marker write that fails deletes nothing, whole batch %v", whole), func(t *testing.T) {
			child, own, want, reversed := finished(t, 0x8010+uint32(0x10*i))
			deletes := 0

			writes := masterWrites(t, child, func(records []aerospike.BatchRecordIfc) aerospike.Error {
				if _, ok := records[0].(*aerospike.BatchDelete); ok {
					deletes++
				}

				if !slices.Equal(records[0].BatchRec().Key.Digest(), masterRecordKey(t, store, child.TxIDChainHash()).Digest()) {
					return send(records)
				}

				if whole {
					return aerospike.ErrTimeout
				}

				records[0].BatchRec().Err = aerospike.ErrTimeout

				return nil
			})

			require.ErrorIs(t, repair(ctx, child, own, want, reversed), errors.ErrStorageError)
			require.Equal(t, 1, *writes)
			require.Zero(t, deletes)
			requireLaneList(t, client, store, child, limit, 0, reversed)
		})
	}

	t.Run("an old side that cannot be deleted is left for the record's delete", func(t *testing.T) {
		child, own, want, reversed := finished(t, 0x7fe0)
		txid := child.TxIDChainHash()
		refused := 0

		store.SetBatchOperateFn(func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if _, ok := records[0].(*aerospike.BatchDelete); ok {
				refused++
				return aerospike.ErrTimeout
			}

			return send(records)
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })

		require.NoError(t, repair(ctx, child, own, want, reversed))
		require.Equal(t, 1, refused)
		requireLaneList(t, client, store, child, limit, 1, want)

		exists, err := client.Exists(nil, lanePartKey(t, store, txid, 0, 0))
		require.NoError(t, err)
		require.True(t, exists, "the old side is still there")

		store.SetBatchOperateFn(nil)

		require.NoError(t, store.DeleteComplete(ctx, txid))
		requireNoLaneParts(t, client, store, txid, 0, 3)
	})

	t.Run("two replacements end on the first side", func(t *testing.T) {
		child, own, want, reversed := finished(t, 0x7ff0)

		require.NoError(t, repair(ctx, child, own, want, reversed))
		requireLaneParts(t, client, store, child, limit, 1, want)

		require.NoError(t, repair(ctx, child, own, reversed, want))
		requireLaneParts(t, client, store, child, limit, 0, reversed)
	})

	t.Run("a repair of a record with a missing part is an error and writes nothing", func(t *testing.T) {
		child, own, want, reversed := finished(t, 0x8000)

		_, err := client.Delete(nil, lanePartKey(t, store, child.TxIDChainHash(), 0, 1))
		require.NoError(t, err)

		writes := 0

		store.SetBatchOperateFn(func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if _, ok := records[0].(*aerospike.BatchWrite); ok {
				writes++
			}

			return send(records)
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })

		require.ErrorIs(t, repair(ctx, child, own, want, reversed), errors.ErrProcessing)
		require.Zero(t, writes)

		marker, ok := recordBin(t, client, store, child, 0, fields.ParentLanePositions)
		require.True(t, ok)
		require.Equal(t, []interface{}{0, 2, 5, 0}, marker)
	})

	// stored is the list the production reader finds on child's record.
	stored := func(t *testing.T, child *bt.Tx) []uint64 {
		t.Helper()

		got, err := store.ReadListLanes(ctx, []chainhash.Hash{*child.TxIDChainHash()})
		require.NoError(t, err)

		return got[0].Parents
	}

	t.Run("a record finalized while its list is replaced keeps the old list", func(t *testing.T) {
		child, attempt, want, reversed := stopped(t, 0x7f80)

		duringTheParts(t, child.TxIDChainHash(), func() {
			require.NoError(t, store.FinalizeTransaction(ctx, child, attempt, attempt))
		})

		errs := store.WriteCreatingParentLanePositions(ctx, []chainhash.Hash{*child.TxIDChainHash()}, [][]byte{attempt}, [][]uint64{want})

		require.Equal(t, reversed, stored(t, child), "the finished record holds its old list")
		require.NoError(t, errs[0])
		requireFinished(t, client, store, child, 1)
		requireLaneList(t, client, store, child, limit, 0, reversed)
	})

	t.Run("a list that can be neither read nor replaced stays", func(t *testing.T) {
		child, attempt, want, reversed := stopped(t, 0x7f90)
		parts := lanePartDigests(t, store, child.TxIDChainHash(), 2)

		store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			send := make([]aerospike.BatchRecordIfc, 0, len(records))

			for _, record := range records {
				if parts[string(record.BatchRec().Key.Digest())] {
					record.BatchRec().Err = aerospike.ErrTimeout
					continue
				}

				send = append(send, record)
			}

			if len(send) == 0 {
				return nil
			}

			return client.BatchOperate(policy, send)
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })

		errs := store.WriteCreatingParentLanePositions(ctx, []chainhash.Hash{*child.TxIDChainHash()}, [][]byte{attempt}, [][]uint64{want})
		require.ErrorIs(t, errs[0], errors.ErrStorageError)

		store.SetBatchOperateFn(nil)

		require.Equal(t, reversed, stored(t, child), "the old list is whole once it can be read")
		requireLaneList(t, client, store, child, limit, 0, reversed)
	})

	t.Run("a repair that fails keeps the cause's class and the whole old list", func(t *testing.T) {
		child, own, want, reversed := finished(t, 0x7f60)

		bad := slices.Clone(want)
		bad[len(bad)-1] = lane.None

		require.ErrorIs(t, repair(ctx, child, own, bad, reversed), errors.ErrProcessing)
		requireLaneParts(t, client, store, child, limit, 0, reversed)

		ended, cancel := context.WithCancel(ctx)
		cancel()

		require.ErrorIs(t, repair(ended, child, own, want, reversed), errors.ErrContextCanceled)
		requireLaneParts(t, client, store, child, limit, 0, reversed)
	})

	for i, tentative := range []bool{false, true} {
		t.Run(fmt.Sprintf("no write of a replacement starts after the lock's life, tentative %v", tentative), func(t *testing.T) {
			var (
				child          *bt.Tx
				want, reversed []uint64
				replace        func() error
			)

			seed := uint32(0x8200 + 0x10*i)

			if tentative {
				var attempt []byte

				child, attempt, want, reversed = stopped(t, seed)
				replace = func() error {
					return store.WriteCreatingParentLanePositions(ctx, []chainhash.Hash{*child.TxIDChainHash()}, [][]byte{attempt}, [][]uint64{want})[0]
				}
			} else {
				var own uint64

				child, own, want, reversed = finished(t, seed)
				replace = func() error { return repair(ctx, child, own, want, reversed) }
			}

			restore := teranodeaerospike.SetCreationLockLife(0)
			t.Cleanup(restore)

			writes := 0

			store.SetBatchOperateFn(func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
				if _, ok := records[0].(*aerospike.BatchWrite); ok {
					writes++
				}

				return send(records)
			})
			t.Cleanup(func() { store.SetBatchOperateFn(nil) })

			require.ErrorIs(t, replace(), errors.ErrStorageError)
			require.Zero(t, writes)

			restore()

			requireLaneList(t, client, store, child, limit, 0, reversed)
			requireNoLaneSide(t, client, store, child.TxIDChainHash(), 1, 0, 3)
		})
	}

	// Quick validation and a netted list read ErrTxExists as a record that is already stored.
	t.Run("a held creation lock is a storage error, not an existing transaction", func(t *testing.T) {
		child, attempt, want, reversed := stopped(t, 0x8100)
		txid := child.TxIDChainHash()

		lockKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(txid, teranodeaerospike.LockRecordIndex))
		require.NoError(t, err)
		require.NoError(t, client.Put(nil, lockKey, aerospike.BinMap{"created_at": 1}))

		errs := store.WriteCreatingParentLanePositions(ctx, []chainhash.Hash{*txid}, [][]byte{attempt}, [][]uint64{want})
		require.Error(t, errs[0])
		require.NotErrorIs(t, errs[0], errors.ErrTxExists)
		require.True(t, errors.IsRetryableError(errs[0]), "%v", errs[0])
		requireLaneParts(t, client, store, child, limit, 0, reversed)

		_, err = client.Delete(nil, lockKey)
		require.NoError(t, err)

		errs = store.WriteCreatingParentLanePositions(ctx, []chainhash.Hash{*txid}, [][]byte{attempt}, [][]uint64{want})
		require.NoError(t, errs[0])
		requireLaneParts(t, client, store, child, limit, 1, want)
	})
}

// setFailingBlobStore fails every write, after before when it is set.
type setFailingBlobStore struct {
	blob.Store
	before func()
}

func (s setFailingBlobStore) Set(context.Context, []byte, fileformat.FileType, []byte, ...options.FileOption) error {
	if s.before != nil {
		s.before()
	}

	return errors.NewStorageError("blob store unavailable")
}

func (s setFailingBlobStore) SetFromReader(context.Context, []byte, fileformat.FileType, io.ReadCloser, ...options.FileOption) error {
	if s.before != nil {
		s.before()
	}

	return errors.NewStorageError("blob store unavailable")
}

// A create stopped after its parts, or after its master record, is finished by the same call, with
// the whole list.
func TestCreateStoppedBesideItsPartsIsFinishedByARepeat(t *testing.T) {
	ctx := context.Background()
	tSettings := laneShadowTestSettings(t)

	client, store, _, deferFn := initAerospike(t, tSettings, ulogger.NewErrorTestLogger(t))
	t.Cleanup(deferFn)

	const limit = 2

	t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(limit))

	batch := tSettings.UtxoStore.UtxoBatchSize
	seed := uint32(4_000)

	for _, stop := range []struct {
		name        string
		set         func(func() error)
		afterMaster bool
	}{
		{"after the parts", teranodeaerospike.SetAfterParentLanePartsWritten, false},
		{"after the master", teranodeaerospike.SetAfterParentLaneMasterWritten, true},
	} {
		for _, createFirst := range []bool{false, true} {
			for _, outputs := range []int{1, 2*batch + 3} {
				t.Run(fmt.Sprintf("%s, create-first %v, %d outputs", stop.name, createFirst, outputs), func(t *testing.T) {
					tSettings.UtxoStore.UseCreateFirstOrder = createFirst
					seed += 10

					child, _, want := wideChild(t, ctx, client, store, seed, 5, outputs)
					opts := []utxo.CreateOption{utxo.WithLanePosition(lane.Pack(9, uint64(seed))), utxo.WithParentLanePositions(want)}
					master := masterRecordKey(t, store, child.TxIDChainHash())

					stopped := false

					stop.set(func() error {
						stopped = true

						return errors.NewStorageError("stopped %s", stop.name)
					})
					t.Cleanup(func() { stop.set(nil) })

					_, _, err := store.SpendAndCreate(ctx, child, 101, opts...)
					require.Error(t, err)
					require.True(t, stopped)

					exists, existsErr := client.Exists(nil, master)
					require.NoError(t, existsErr)
					require.Equal(t, stop.afterMaster, exists)

					for k := range 3 {
						exists, existsErr = client.Exists(nil, lanePartKey(t, store, child.TxIDChainHash(), 0, k))
						require.NoError(t, existsErr)
						require.True(t, exists, "part %d is written before the master", k)
					}

					stop.set(nil)

					_, _, err = store.SpendAndCreate(ctx, child, 101, opts...)
					require.True(t, err == nil || errors.Is(err, errors.ErrTxExists), "%v", err)

					requireFinished(t, client, store, child, (outputs+batch-1)/batch)
					requireLaneParts(t, client, store, child, limit, 0, want)
				})
			}
		}
	}

	// The life leaves room for the lock, the body and the parts, and the hook outlasts it.
	const shortLife = 3 * time.Second

	for _, lapse := range []struct {
		name       string
		life       time.Duration
		afterParts bool
		failBody   bool
	}{
		{name: "the lock runs out before the parts"},
		{name: "the lock runs out and the external body cannot be written", failBody: true},
		{name: "the lock runs out after the parts", life: shortLife, afterParts: true},
	} {
		for _, createFirst := range []bool{false, true} {
			for _, outputs := range []int{1, 2*batch + 3} {
				t.Run(fmt.Sprintf("%s, create-first %v, %d outputs", lapse.name, createFirst, outputs), func(t *testing.T) {
					tSettings.UtxoStore.UseCreateFirstOrder = createFirst
					seed += 10

					child, _, want := wideChild(t, ctx, client, store, seed, 5, outputs)
					opts := []utxo.CreateOption{utxo.WithLanePosition(lane.Pack(9, uint64(seed))), utxo.WithParentLanePositions(want)}

					restore := teranodeaerospike.SetCreationLockLife(lapse.life)
					t.Cleanup(restore)

					if lapse.failBody {
						store.SetExternalStore(setFailingBlobStore{Store: memory.New()})
						t.Cleanup(func() { store.SetExternalStore(memory.New()) })
					}

					if lapse.afterParts {
						teranodeaerospike.SetAfterParentLanePartsWritten(func() error {
							time.Sleep(lapse.life)

							return nil
						})
						t.Cleanup(func() { teranodeaerospike.SetAfterParentLanePartsWritten(nil) })
					}

					_, _, err := store.SpendAndCreate(ctx, child, 101, opts...)
					require.Error(t, err)
					require.True(t, utxo.IsCreateOutcomeUnknown(err), "%v", err)
					require.True(t, errors.IsRetryableError(err), "%v", err)

					exists, existsErr := client.Exists(nil, masterRecordKey(t, store, child.TxIDChainHash()))
					require.NoError(t, existsErr)
					require.False(t, exists, "no master")

					if lapse.afterParts {
						for k := range 3 {
							exists, existsErr = client.Exists(nil, lanePartKey(t, store, child.TxIDChainHash(), 0, k))
							require.NoError(t, existsErr)
							require.True(t, exists, "part %d", k)
						}
					} else {
						requireNoLaneParts(t, client, store, child.TxIDChainHash(), 0, 3)
					}

					restore()
					teranodeaerospike.SetAfterParentLanePartsWritten(nil)

					if lapse.failBody {
						store.SetExternalStore(memory.New())
					}

					_, _, err = store.SpendAndCreate(ctx, child, 101, opts...)
					require.NoError(t, err)

					requireFinished(t, client, store, child, (outputs+batch-1)/batch)
					requireLaneParts(t, client, store, child, limit, 0, want)
				})
			}
		}
	}
}

// A create that fails to write under a live lock stored nothing, so its caller may reverse its
// spends. Once the lock has run out another create may have stored the transaction.
func TestCreateFailedBesideItsPartsMarksOnlyALapsedLock(t *testing.T) {
	ctx := context.Background()
	tSettings := laneShadowTestSettings(t)

	client, store, _, deferFn, storeURL := initAerospikeWithURL(t, tSettings, ulogger.NewErrorTestLogger(t), nil)
	t.Cleanup(deferFn)

	const (
		limit     = 2
		shortLife = 3 * time.Second
	)

	t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(limit))

	seed := uint32(6_000)

	for _, fail := range []string{"body", "parts", "whole batch", "master record"} {
		for _, lapsed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, lock lapsed %v", fail, lapsed), func(t *testing.T) {
				seed += 10
				child, _, want := wideChild(t, ctx, client, store, seed, 5, 1)
				opts := []utxo.CreateOption{utxo.WithLanePosition(lane.Pack(9, uint64(seed))), utxo.WithParentLanePositions(want)}
				master := masterRecordKey(t, store, child.TxIDChainHash())
				failsAt := master

				if fail == "parts" {
					failsAt = lanePartKey(t, store, child.TxIDChainHash(), 0, 0)
				}

				wait := func() {}

				if lapsed {
					t.Cleanup(teranodeaerospike.SetCreationLockLife(shortLife))

					wait = func() { time.Sleep(shortLife) }
				}

				if fail == "body" {
					store.SetExternalStore(setFailingBlobStore{Store: memory.New(), before: wait})
					t.Cleanup(func() { store.SetExternalStore(memory.New()) })
				}

				store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
					if !slices.Equal(records[0].BatchRec().Key.Digest(), failsAt.Digest()) {
						return client.BatchOperate(policy, records)
					}

					wait()

					refused := &aerospike.AerospikeError{ResultCode: types.DEVICE_OVERLOAD}
					records[0].BatchRec().Err = refused

					if fail == "master record" {
						return nil
					}

					return refused
				})
				t.Cleanup(func() { store.SetBatchOperateFn(nil) })

				_, err := store.Create(ctx, child, 101, opts...)
				require.ErrorIs(t, err, errors.ErrStorageError)
				require.Equal(t, lapsed, utxo.IsCreateOutcomeUnknown(err), "%v", err)

				exists, existsErr := client.Exists(nil, master)
				require.NoError(t, existsErr)
				require.False(t, exists, "no master")
			})
		}
	}

	// A create runs on its store's context, which ends when the node stops. The body's own error
	// holds no cancellation, so there only the mark keeps the spends.
	for _, failBody := range []bool{false, true} {
		t.Run(fmt.Sprintf("the store's context ends, body fails %v", failBody), func(t *testing.T) {
			storeCtx, stop := context.WithCancel(ctx)
			t.Cleanup(stop)

			stopping, err := teranodeaerospike.New(storeCtx, ulogger.TestLogger{}, tSettings, storeURL)
			require.NoError(t, err)
			stopping.LeaveSharedClientOpenOnClose()
			stopping.SetExternalStore(memory.New())

			seed += 10
			child, _, want := wideChild(t, ctx, client, stopping, seed, 5, 1)

			if failBody {
				stopping.SetExternalStore(setFailingBlobStore{Store: memory.New(), before: stop})
			} else {
				teranodeaerospike.SetAfterParentLanePartsWritten(func() error {
					stop()

					return nil
				})
				t.Cleanup(func() { teranodeaerospike.SetAfterParentLanePartsWritten(nil) })
			}

			_, err = stopping.Create(ctx, child, 101, utxo.WithLanePosition(lane.Pack(9, uint64(seed))), utxo.WithParentLanePositions(want))
			require.ErrorIs(t, err, errors.ErrStorageError)
			require.Equal(t, !failBody, errors.Is(err, context.Canceled), "%v", err)
			require.True(t, utxo.IsCreateOutcomeUnknown(err), "%v", err)

			exists, err := client.Exists(nil, masterRecordKey(t, stopping, child.TxIDChainHash()))
			require.NoError(t, err)
			require.False(t, exists, "no master")
		})
	}
}

// A list in parts that cannot be read whole is an error from every reader, never a shorter list.
func TestUnreadableParentListIsAnError(t *testing.T) {
	tSettings := laneShadowTestSettings(t)
	client, store, ctx, storeURL := initAerospikeOnOwnSet(t, tSettings)

	const limit = 2

	t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(limit))

	child, parents, want := wideChild(t, ctx, client, store, 5_000, 5, 1)
	txid := child.TxIDChainHash()
	_, _, err := store.SpendAndCreate(ctx, child, 101, utxo.WithLanePosition(lane.Pack(9, 5_000)))
	require.NoError(t, err)

	namespace, set, err := teranodeaerospike.LaneAuditTarget(storeURL)
	require.NoError(t, err)

	partitions := make([]int, 4096)
	for i := range partitions {
		partitions[i] = i
	}

	auditSet := func(t *testing.T) *audit.Tally {
		t.Helper()

		tally, err := teranodeaerospike.AuditLaneCoverage(ctx, client, namespace, set, audit.NewChain(nil, 0),
			teranodeaerospike.LaneAuditOptions{Partitions: partitions, Workers: 4, External: store.GetExternalStore()})
		require.NoError(t, err)

		return tally
	}

	from := time.Now().Add(-time.Hour)

	reload := func(wants func(uint64) (bool, lane.Answer)) ([]uint64, error) {
		var got []uint64

		_, err := store.ReadLaneWindow(ctx, utxo.LaneWindow{From: from, Wants: wants}, func(batch []utxo.LaneWindowRecord) error {
			for _, record := range batch {
				if record.Hash == *txid && !record.NotMaster {
					got = record.ParentLanePositions
				}
			}

			return nil
		})

		return got, err
	}

	writeLaneParts(t, client, store, txid, limit, want)

	got, err := store.ReadListLanes(ctx, []chainhash.Hash{*txid})
	require.NoError(t, err)
	require.Equal(t, want, got[0].Parents)

	reloaded, err := reload(nil)
	require.NoError(t, err)
	require.Equal(t, want, reloaded)

	tally := auditSet(t)
	require.Equal(t, int64(1), tally.Counts[audit.ParentsPresent])
	require.Equal(t, int64(3), tally.Counts[auditPart])
	require.Zero(t, tally.Counts[auditPartBroken])
	require.Zero(t, tally.Counts[audit.ParentsMalformed])
	require.Zero(t, tally.Counts[audit.PageWithoutOwn], "a part is not compared as a page")

	master := masterRecordKey(t, store, txid)
	marker := func(values ...interface{}) func(t *testing.T) {
		return func(t *testing.T) {
			require.NoError(t, client.Put(nil, master, aerospike.BinMap{fields.ParentLanePositions.String(): values}))
		}
	}

	for _, tc := range []struct {
		name   string
		damage func(t *testing.T)
		count  audit.Count
	}{
		{"a part is missing", func(t *testing.T) {
			_, err := client.Delete(nil, lanePartKey(t, store, txid, 0, 1))
			require.NoError(t, err)
		}, auditPartBroken},
		{"a part is short", func(t *testing.T) {
			require.NoError(t, client.Put(nil, lanePartKey(t, store, txid, 0, 1), aerospike.BinMap{
				fields.ParentLanePositions.String(): signedPositions(want[2:3]),
			}))
		}, auditPartBroken},
		{"the parts hold fewer entries than the marker says", marker(0, 3, 6, 0), auditPartBroken},
		{"the marker has no total", marker(0, 3), audit.ParentsMalformed},
		{"the marker has no side", marker(0, 3, 5), audit.ParentsMalformed},
		{"the marker names a side that is neither", marker(0, 3, 5, 2), audit.ParentsMalformed},
		{"the marker names no part", marker(0, 0, 5, 0), audit.ParentsMalformed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeLaneParts(t, client, store, txid, limit, want)
			tc.damage(t)

			got, err := store.ReadListLanes(ctx, []chainhash.Hash{*txid, *parents[0].TxIDChainHash()})
			require.NoError(t, err)
			require.Equal(t, utxo.StoredListLanes{}, got[0], "unread, not holding none")
			require.True(t, got[1].Read, "the other records are still read")

			reloaded, err := reload(nil)
			require.ErrorContains(t, err, txid.String(), "%v", reloaded)

			_, err = reload(func(uint64) (bool, lane.Answer) { return false, lane.Answer{Mined: true} })
			require.NoError(t, err, "a record the reload does not return has no part read")

			tally := auditSet(t)
			require.Equal(t, int64(1), tally.Counts[tc.count])
			require.Zero(t, tally.Counts[audit.ParentsPresent])
		})
	}

	t.Run("a part holding an invalid position is a malformed copy", func(t *testing.T) {
		bad := slices.Clone(want)
		bad[3] = lane.Pack(1, 0)
		writeLaneParts(t, client, store, txid, limit, bad)

		tally := auditSet(t)
		require.Equal(t, int64(1), tally.Counts[audit.ParentsMalformed])
		require.Zero(t, tally.Counts[audit.ParentsPresent])
	})

	t.Run("parts that cannot be read are unread, not broken", func(t *testing.T) {
		writeLaneParts(t, client, store, txid, limit, want)

		// A filter no record passes fails every point read.
		policy := aerospike.NewPolicy()
		policy.FilterExpression = aerospike.ExpEq(aerospike.ExpIntVal(0), aerospike.ExpIntVal(1))

		tally, err := teranodeaerospike.AuditLaneCoverage(ctx, client, namespace, set, audit.NewChain(nil, 0),
			teranodeaerospike.LaneAuditOptions{Partitions: partitions, Workers: 4, External: store.GetExternalStore(), ReadPolicy: policy})
		require.NoError(t, err)
		require.Equal(t, int64(1), tally.Counts[audit.ParentsPartsUnread])
		require.Zero(t, tally.Counts[auditPartBroken])
	})

	t.Run("parts whose master is gone are orphans", func(t *testing.T) {
		writeLaneParts(t, client, store, txid, limit, want)

		_, err := client.Delete(nil, master)
		require.NoError(t, err)

		tally := auditSet(t)
		require.Equal(t, int64(3), tally.Counts[auditPartOrphan])
		require.Zero(t, tally.Counts[auditPart])
		require.Zero(t, tally.Faults())
	})
}

// The pruner deletes the parts of a long parent list before the master: they carry no delete
// height, so nothing would find one left behind.
func TestPrunerRemovesTheParentListParts(t *testing.T) {
	tSettings := laneShadowTestSettings(t)

	client, store, ctx, deferFn := initAerospikeOwnServer(t, tSettings, ulogger.NewErrorTestLogger(t))
	t.Cleanup(deferFn)

	const limit = 2

	t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(limit))
	teranodeaerospike.UsePrunerServiceForTest(t)

	batch := tSettings.UtxoStore.UtxoBatchSize

	wide, _, want := wideChild(t, ctx, client, store, 6_000, 5, 1)
	paged, _, pagedWant := wideChild(t, ctx, client, store, 6_100, 5, 2*batch+3)

	unmined, _, unminedWant := wideChild(t, ctx, client, store, 6_200, 5, 1)
	// blobless loses its stored transaction, so the pruner reads no inputs for it.
	blobless, _, _ := wideChild(t, ctx, client, store, 6_300, 5, 1)

	for i, tx := range []*bt.Tx{wide, paged, unmined, blobless} {
		_, _, err := store.SpendAndCreate(ctx, tx, 101, utxo.WithLanePosition(lane.Pack(9, uint64(6_000+i))))
		require.NoError(t, err)
	}

	// Due for deletion while still unmined: the pruner keeps it, so its parts stay too.
	require.NoError(t, client.Put(nil, masterRecordKey(t, store, unmined.TxIDChainHash()), aerospike.BinMap{fields.DeleteAtHeight.String(): 200}))

	requireLaneParts(t, client, store, wide, limit, 0, want)
	requireLaneParts(t, client, store, paged, limit, 0, pagedWant)

	// A replacement that could not delete the old side leaves parts the marker does not name.
	for k := range 3 {
		require.NoError(t, client.Put(nil, lanePartKey(t, store, wide.TxIDChainHash(), 1, k), aerospike.BinMap{fields.TxID.String(): wide.TxIDChainHash().CloneBytes()}))
	}

	txBlob := blobless.TxIDChainHash().CloneBytes()
	require.NoError(t, store.GetExternalStore().Del(ctx, txBlob, fileformat.FileTypeTx))

	// Mined, as far as the pruner reads it, and due for deletion.
	for _, tx := range []*bt.Tx{wide, paged, blobless} {
		require.NoError(t, client.Put(nil, masterRecordKey(t, store, tx.TxIDChainHash()),
			aerospike.BinMap{fields.DeleteAtHeight.String(): 200, fields.UnminedSince.String(): nil}))
	}

	require.NoError(t, store.CreateIndexIfNotExists(ctx, apruner.IndexName, fields.DeleteAtHeight.String(), aerospike.NUMERIC))
	require.NoError(t, store.WaitForIndexReady(ctx, apruner.IndexName))

	svc, err := store.GetPrunerService()
	require.NoError(t, err)

	_, err = svc.(*apruner.Service).PruneWithPartitions(ctx, 5_000, "lane-parts", 1)
	require.NoError(t, err)

	for _, tx := range []*bt.Tx{wide, paged, blobless} {
		exists, err := client.Exists(nil, masterRecordKey(t, store, tx.TxIDChainHash()))
		require.NoError(t, err)
		require.False(t, exists, "the master is pruned")
		requireNoLaneParts(t, client, store, tx.TxIDChainHash(), 0, 3)
	}

	requireLaneParts(t, client, store, unmined, limit, 0, unminedWant)

	stored, err := store.ReadListLanes(ctx, []chainhash.Hash{*unmined.TxIDChainHash()})
	require.NoError(t, err)
	require.Equal(t, unminedWant, stored[0].Parents)
}

// Get and BatchDecorate return a record's whole parent list, or for a bin they cannot read whole an
// error on that record alone: a caller counts positions against parents, so never nil or a part.
func TestGetAndBatchDecorateReadTheWholeParentList(t *testing.T) {
	tSettings := laneShadowTestSettings(t)
	client, store, ctx, deferFn := initAerospike(t, tSettings, ulogger.NewErrorTestLogger(t))
	t.Cleanup(deferFn)

	const limit = 2

	t.Cleanup(teranodeaerospike.SetMaxParentLanePositions(limit))

	create := func(t *testing.T, seed uint32, parents int) (*chainhash.Hash, []*bt.Tx, []uint64) {
		t.Helper()

		child, stored, want := wideChild(t, ctx, client, store, seed, parents, 1)
		_, _, err := store.SpendAndCreate(ctx, child, 101, utxo.WithLanePosition(lane.Pack(9, uint64(seed))),
			utxo.WithParentLanePositions(want))
		require.NoError(t, err)

		if parents > limit {
			requireLaneParts(t, client, store, child, limit, 0, want)
		}

		return child.TxIDChainHash(), stored, want
	}

	txid, _, want := create(t, 7_000, 5)
	wide, _, wideWant := create(t, 7_100, 5)
	inline, parents, inlineWant := create(t, 7_200, limit)
	absent := parents[0].TxIDChainHash()

	named := []fields.FieldName{fields.TxInpoints, fields.ParentLanePositions}

	decorate := func(t *testing.T, names []fields.FieldName, hashes ...*chainhash.Hash) []*utxo.UnresolvedMetaData {
		t.Helper()

		items := make([]*utxo.UnresolvedMetaData, len(hashes))
		for i, hash := range hashes {
			items[i] = &utxo.UnresolvedMetaData{Hash: *hash}
		}

		require.NoError(t, store.BatchDecorate(ctx, items, names...))

		return items
	}

	t.Run("whole, inline and absent", func(t *testing.T) {
		hashes := []*chainhash.Hash{txid, inline, absent, txid}
		wants := [][]uint64{want, inlineWant, nil, want}

		items := decorate(t, named, hashes...)

		for i, hash := range hashes {
			got, err := store.Get(ctx, hash, named...)
			require.NoError(t, err, "record %d", i)
			require.Equal(t, wants[i], got.ParentLanePositions, "Get of record %d", i)

			require.NoError(t, items[i].Err, "record %d", i)
			require.Equal(t, wants[i], items[i].Data.ParentLanePositions, "BatchDecorate of record %d", i)
		}
	})

	master := masterRecordKey(t, store, txid)
	put := func(key *aerospike.Key, value interface{}) func(t *testing.T) {
		return func(t *testing.T) {
			require.NoError(t, client.Put(nil, key, aerospike.BinMap{fields.ParentLanePositions.String(): value}))
		}
	}
	part := lanePartKey(t, store, txid, 0, 1)

	for _, tc := range []struct {
		name   string
		damage func(t *testing.T)
	}{
		{"the bin is not a list", put(master, "positions")},
		{"an entry is not an integer", put(master, []interface{}{1, "two"})},
		{"the marker is malformed", put(master, []interface{}{0, 3})},
		{"a part is missing", func(t *testing.T) {
			_, err := client.Delete(nil, part)
			require.NoError(t, err)
		}},
		{"a part holds no list", put(part, "positions")},
		{"the parts hold fewer entries than the marker names", put(master, []interface{}{0, 3, 6, 0})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeLaneParts(t, client, store, txid, limit, want)
			tc.damage(t)

			requireUnreadable := func(t *testing.T, err error) {
				t.Helper()

				require.ErrorContains(t, err, "could not read the parent lane positions")
				require.True(t, errors.Is(err, errors.ErrStorageError), "%v", err)
				require.False(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
			}

			_, err := store.Get(ctx, txid, named...)
			requireUnreadable(t, err)

			items := decorate(t, named, txid, wide, inline, txid)

			for _, bad := range []*utxo.UnresolvedMetaData{items[0], items[3]} {
				requireUnreadable(t, bad.Err)
				require.Nil(t, bad.Data.ParentLanePositions)
			}

			require.NoError(t, items[1].Err)
			require.Equal(t, wideWant, items[1].Data.ParentLanePositions)
			require.NoError(t, items[2].Err)
			require.Equal(t, inlineWant, items[2].Data.ParentLanePositions)

			got, err := store.Get(ctx, txid, fields.TxInpoints)
			require.NoError(t, err, "a read not naming the list")
			require.Nil(t, got.ParentLanePositions)
		})
	}

	t.Run("an error from a later field is kept", func(t *testing.T) {
		put(master, "positions")(t)
		require.NoError(t, client.Put(nil, master, aerospike.BinMap{fields.Fee.String(): nil}))

		items := decorate(t, []fields.FieldName{fields.ParentLanePositions, fields.Fee}, txid)
		require.ErrorContains(t, items[0].Err, "missing fee")
	})
}
