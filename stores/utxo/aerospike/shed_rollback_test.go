package aerospike_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	as "github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// shedFixture is a parent and, as the validator stores one ahead of the block assembly hand-off, a
// locked transaction that spends one of its outputs.
type shedFixture struct {
	store    *teranode_aerospike.Store
	ctx      context.Context
	parent   *bt.Tx
	tx       *bt.Tx
	spends   []*utxo.Spend
	utxoHash *chainhash.Hash
	height   uint32
}

func newShedFixture(t *testing.T, store *teranode_aerospike.Store, ctx context.Context) *shedFixture {
	t.Helper()

	fx := &shedFixture{store: store, ctx: ctx, parent: uniqueTx(tests.Tx.Clone()), height: store.GetBlockHeight() + 1}

	_, _, err := store.SpendAndCreate(ctx, fx.parent, fx.height, utxo.WithCreateOnly())
	require.NoError(t, err)

	fx.tx = paginatedSpendAndCreateTx(t, fx.parent, 4, 6003, 2)

	_, fx.spends, err = store.SpendAndCreate(ctx, fx.tx, fx.height, utxo.WithLocked(true))
	require.NoError(t, err)

	fx.utxoHash, err = util.UTXOHashFromOutput(fx.parent.TxIDChainHash(), fx.parent.Outputs[4], 4)
	require.NoError(t, err)

	return fx
}

func (fx *shedFixture) key(t *testing.T) *as.Key {
	t.Helper()

	key, err := as.NewKey(fx.store.GetNamespace(), fx.store.GetName(), fx.tx.TxIDChainHash()[:])
	require.NoError(t, err)

	return key
}

// bins returns the bins of the record of the transaction.
func (fx *shedFixture) bins(t *testing.T) as.BinMap {
	t.Helper()

	rec, err := fx.store.GetClient().Get(nil, fx.key(t))
	require.NoError(t, err)

	return rec.Bins
}

// makeStale moves the claim on the record far enough into the past that another actor takes it.
func (fx *shedFixture) makeStale(t *testing.T) {
	t.Helper()

	policy := util.GetAerospikeWritePolicy(fx.store.GetSettings(), 0)
	policy.Expiration = as.TTLDontUpdate
	past := int(time.Now().Unix() - 3*int64(fx.store.SpendRollbackTimeout()/time.Second))

	require.NoError(t, fx.store.GetClient().PutBins(policy, fx.key(t), as.NewBin(fields.HoldUntil.String(), past)))
}

func (fx *shedFixture) requireInput(t *testing.T, spent bool) {
	t.Helper()

	resp, err := fx.store.GetSpend(fx.ctx, &utxo.Spend{TxID: fx.parent.TxIDChainHash(), Vout: 4, UTXOHash: fx.utxoHash})
	require.NoError(t, err)

	if !spent {
		require.Nil(t, resp.SpendingData, "the input is free")

		return
	}

	require.NotNil(t, resp.SpendingData, "the input is spent")
	require.Equal(t, *fx.tx.TxIDChainHash(), *resp.SpendingData.TxID)
}

// requireStored requires the transaction stored, with its input spent by it.
func (fx *shedFixture) requireStored(t *testing.T) {
	t.Helper()

	bins := fx.bins(t)
	require.Nil(t, bins[fields.Creating.String()])
	require.Nil(t, bins[fields.RollingBack.String()])
	fx.requireInput(t, true)
}

func (fx *shedFixture) requireClaimed(t *testing.T) {
	t.Helper()

	bins := fx.bins(t)
	require.Equal(t, true, bins[fields.RollingBack.String()], "the record is rolling back")
	require.Equal(t, true, bins[fields.Busy.String()], "and claimed")
}

func (fx *shedFixture) requireHold(t *testing.T) {
	t.Helper()

	bins := fx.bins(t)
	require.Equal(t, true, bins[fields.Hold.String()])
	require.Nil(t, bins[fields.Busy.String()])
	fx.requireInput(t, false)
}

func (fx *shedFixture) unwind() error {
	return fx.store.DeleteCompleteAndUnspend(fx.ctx, fx.tx.TxIDChainHash(), fx.spends, true)
}

// blockCreate is the create of a block that holds the transaction, given timeout.
func (fx *shedFixture) blockCreate(timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(fx.ctx, timeout)
	defer cancel()

	_, _, err := fx.store.SpendAndCreate(ctx, fx.tx, fx.height, utxo.WithIgnoreLocked(true))

	return err
}

// shedFault loses the writes of one step of a shed rollback, or their answers.
type shedFault struct {
	step   string // claim, free, reversed, hold, or del for the removal of the files
	landed bool   // the write reaches the backend and only its answer is lost
	on     atomic.Bool
}

func (sf *shedFault) arm(t *testing.T, store *teranode_aerospike.Store) {
	t.Helper()

	sf.on.Store(true)

	store.SetShedWriteFn(func(step string, write func() as.Error) as.Error {
		if step != sf.step || !sf.on.Load() {
			return write()
		}

		if sf.landed {
			if err := write(); err != nil {
				return err
			}
		}

		return &as.AerospikeError{ResultCode: types.TIMEOUT}
	})
	t.Cleanup(func() { store.SetShedWriteFn(nil) })

	healthy := store.GetExternalStore()
	store.SetExternalStore(&faultyDelBlobStore{Store: healthy, fault: sf})
	t.Cleanup(func() { store.SetExternalStore(healthy) })
}

type faultyDelBlobStore struct {
	blob.Store
	fault *shedFault
}

func (s *faultyDelBlobStore) Del(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) error {
	if s.fault.step != "del" || !s.fault.on.Load() {
		return s.Store.Del(ctx, key, fileType, opts...)
	}

	if !options.MergeOptions(options.NewStoreOptions(), opts).SingleAttempt {
		return errors.NewProcessingError("the delete of a shed rollback must be sent once")
	}

	if s.fault.landed {
		if err := s.Store.Del(ctx, key, fileType, opts...); err != nil {
			return err
		}
	}

	return errors.NewStorageError("the answer of the delete is lost")
}

// From the claim on, no child can spend an output of the transaction, not even one that ignores
// locks.
func TestShedRollbackRefusesAChildSpendAfterItsClaim(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	fx := newShedFixture(t, store, ctx)

	child := bt.NewTx()
	require.NoError(t, child.From(fx.tx.TxID(), 0, fx.tx.Outputs[0].LockingScript.String(), fx.tx.Outputs[0].Satoshis))
	child.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})
	require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", fx.tx.Outputs[0].Satoshis))

	outputHash, err := util.UTXOHashFromOutput(fx.tx.TxIDChainHash(), fx.tx.Outputs[0], 0)
	require.NoError(t, err)

	var (
		childErr error
		output   *utxo.SpendResponse
		readErr  error
	)

	store.SetShedWriteFn(func(step string, write func() as.Error) as.Error {
		err := write()

		if step == "claim" {
			_, childErr = store.Spend(ctx, child, fx.height, utxo.IgnoreFlags{IgnoreLocked: true})
			output, readErr = store.GetSpend(ctx, &utxo.Spend{TxID: fx.tx.TxIDChainHash(), Vout: 0, UTXOHash: outputHash})
		}

		return err
	})
	t.Cleanup(func() { store.SetShedWriteFn(nil) })

	require.NoError(t, fx.unwind())
	require.ErrorIs(t, childErr, errors.ErrTxCreating, "%v", childErr)
	require.NoError(t, readErr)
	require.Nil(t, output.SpendingData, "the output of the transaction stays unspent")
	fx.requireHold(t)
}

// The claim of a shed rollback is taken only through FinishShedRollback, and a mark reports a
// record it cannot vouch for as missing without extending its life.
func TestShedRollbackRefusals(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	fx := newShedFixture(t, store, ctx)
	hash := fx.tx.TxIDChainHash()

	t.Run("a mark keeps the expiry and reports absent and creating records missing", func(t *testing.T) {
		policy := util.GetAerospikeWritePolicy(store.GetSettings(), 0)
		policy.Expiration = 1000
		require.NoError(t, store.GetClient().PutBins(policy, fx.key(t), as.NewBin(fields.Locked.String(), true)))

		held := newShedFixture(t, store, ctx)
		require.NoError(t, held.unwind())

		missing, err := store.MarkBlockSeen(ctx, []chainhash.Hash{*hash, {1}, *held.tx.TxIDChainHash()})
		require.NoError(t, err)
		require.Equal(t, []bool{false, true, true}, missing)

		rec, err := store.GetClient().Get(nil, fx.key(t))
		require.NoError(t, err)
		require.Equal(t, true, rec.Bins[fields.BlockSeen.String()])
		require.LessOrEqual(t, rec.Expiration, uint32(1000), "the mark keeps the expiry")
		require.Greater(t, rec.Expiration, uint32(900))
		require.Nil(t, held.bins(t)[fields.BlockSeen.String()], "a hold is not marked")
	})

	t.Run("the old rollback calls refuse its token", func(t *testing.T) {
		held := newShedFixture(t, store, ctx)
		require.NoError(t, held.unwind())

		before := held.bins(t)
		attempt, _ := before[fields.Attempt.String()].([]byte)
		heldHash := held.tx.TxIDChainHash()

		took, err := store.TakeRollbackHold(ctx, heldHash, attempt)
		require.NoError(t, err)
		require.False(t, took)
		require.ErrorContains(t, store.ReleaseRollbackHold(ctx, heldHash, attempt), "FinishShedRollback")
		require.ErrorContains(t, store.EndCreateFirstRollback(ctx, heldHash, attempt), "FinishShedRollback")
		require.Equal(t, before, held.bins(t), "the record is unchanged")
	})

	t.Run("an unknown token and an open rollback with no spends are errors", func(t *testing.T) {
		_, err := store.FinishShedRollback(ctx, hash, []byte{1}, nil)
		require.Error(t, err)

		open := newShedFixture(t, store, ctx)
		fault := &shedFault{step: "free"}
		fault.arm(t, store)
		require.Error(t, open.unwind())
		fault.on.Store(false)

		attempt, _ := open.bins(t)[fields.Attempt.String()].([]byte)
		_, err = store.FinishShedRollback(ctx, open.tx.TxIDChainHash(), attempt, nil)
		require.Error(t, err)
		open.requireClaimed(t)
	})
}

// A write of a shed rollback that is lost, or whose answer is, leaves the record claimed, so no block
// can store the transaction until the claim is stale; it stays claimed while the fault persists. The
// rows of the writes that did not land are also the points at which an owner can die.
func TestShedRollbackLostAnswers(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	bound := tSettings.UtxoStore.SpendRollbackTimeout

	for _, step := range []string{"free", "reversed", "del", "hold"} {
		for _, landed := range []bool{true, false} {
			name := step + " write lost"
			if landed {
				name = step + " answer lost"
			}

			// A marker or a hold that landed is not written again, so its lost answer cannot repeat.
			repeats := !landed || (step != "reversed" && step != "hold")

			t.Run(name, func(t *testing.T) {
				fx := newShedFixture(t, store, ctx)
				fault := &shedFault{step: step, landed: landed}
				fault.arm(t, store)

				unwind, ok := utxo.AsUnwindError(fx.unwind())
				require.True(t, ok)
				require.Equal(t, utxo.UnwindUnspendFailed, unwind.Outcome, "%v", unwind)

				// A hold whose answer was lost is in place: the rollback ended.
				if step != "hold" || !landed {
					fx.requireClaimed(t)
					require.Error(t, fx.blockCreate(2*time.Second), "a block waits for the claim")
					fx.requireClaimed(t)
				}

				if repeats {
					fx.makeStale(t)

					// A short rollback bound, so the call gives up by its own deadline, as in a block
					// check, and not by the context of the test.
					tSettings.UtxoStore.SpendRollbackTimeout = 2 * time.Second
					err := fx.blockCreate(time.Minute)
					tSettings.UtxoStore.SpendRollbackTimeout = bound

					require.Error(t, err, "the fault persists")
					require.True(t, errors.IsRetryableError(err), "the block is kept for a retry: %v", err)
					fx.requireClaimed(t)
				}

				fault.on.Store(false)

				if step != "hold" || !landed {
					fx.makeStale(t)
				}

				require.NoError(t, fx.blockCreate(30*time.Second))
				fx.requireStored(t)
			})
		}
	}

	t.Run("claim answer lost", func(t *testing.T) {
		fx := newShedFixture(t, store, ctx)
		(&shedFault{step: "claim", landed: true}).arm(t, store)

		require.NoError(t, fx.unwind(), "the record carries the token of the call, so it carries on")
		fx.requireHold(t)
	})

	t.Run("claim write lost", func(t *testing.T) {
		fx := newShedFixture(t, store, ctx)
		(&shedFault{step: "claim"}).arm(t, store)

		unwind, ok := utxo.AsUnwindError(fx.unwind())
		require.True(t, ok)
		require.Equal(t, utxo.UnwindDeleteUnverified, unwind.Outcome, "%v", unwind)
		fx.requireStored(t)
	})
}

// A shed rollback that ended, or that was left open with a stale claim, does not delay the next create
// of the transaction, in any order. A live claim and the hold of an ordinary attempt still refuse it.
func TestShedRollbackResubmission(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	bound := tSettings.UtxoStore.SpendRollbackTimeout

	// lostFree unwinds with the write that frees the input lost, which leaves the rollback open and claimed.
	lostFree := func(t *testing.T, fx *shedFixture, landed bool) *shedFault {
		fault := &shedFault{step: "free", landed: landed}
		fault.arm(t, store)
		require.Error(t, fx.unwind())

		return fault
	}

	for _, order := range []struct {
		name        string
		createFirst bool
		createOnly  bool
	}{
		{name: "spend first"},
		{name: "create first", createFirst: true},
		{name: "create only", createOnly: true},
	} {
		for _, tc := range []struct {
			name string
			// state leaves the record of the transaction as the resubmission finds it.
			state   func(t *testing.T, fx *shedFixture)
			refused bool
			// atOnce: the refusal does not wait for the claim to end.
			atOnce bool
		}{
			{name: "beside a hold", state: func(t *testing.T, fx *shedFixture) {
				require.NoError(t, fx.unwind())
			}},
			{name: "beside an abandoned rollback", state: func(t *testing.T, fx *shedFixture) {
				fault := lostFree(t, fx, false)
				fx.makeStale(t)
				fault.on.Store(false)
			}},
			{name: "beside an abandoned rollback whose finish fails", refused: true, atOnce: true, state: func(t *testing.T, fx *shedFixture) {
				lostFree(t, fx, false)
				fx.makeStale(t)
			}},
			{name: "beside a rollback still claimed after a lost write", refused: true, state: func(t *testing.T, fx *shedFixture) {
				lostFree(t, fx, false).on.Store(false)
			}},
			{name: "beside a rollback still claimed after a lost answer", refused: true, state: func(t *testing.T, fx *shedFixture) {
				lostFree(t, fx, true).on.Store(false)
			}},
			{name: "beside a hold a live holder has claimed", refused: true, state: func(t *testing.T, fx *shedFixture) {
				require.NoError(t, fx.unwind())

				fault := &shedFault{step: "free"}
				fault.arm(t, store)

				attempt, _ := fx.bins(t)[fields.Attempt.String()].([]byte)
				_, err := store.FinishShedRollback(ctx, fx.tx.TxIDChainHash(), attempt, fx.spends)
				require.Error(t, err)
				fault.on.Store(false)
			}},
			{name: "beside the hold of an ordinary attempt", refused: true, state: func(t *testing.T, fx *shedFixture) {
				require.NoError(t, fx.unwind())

				hash := fx.tx.TxIDChainHash()
				cleared, err := store.ClearCreateFirstHold(ctx, hash, true)
				require.NoError(t, err)
				require.True(t, cleared)

				md, err := store.Create(ctx, fx.tx, fx.height, utxo.WithCreating(true))
				require.NoError(t, err)
				began, err := beginAsCreator(ctx, store, hash, md.Attempt)
				require.NoError(t, err)
				require.True(t, began)
				require.NoError(t, store.ReleaseRollbackHold(ctx, hash, md.Attempt))
				require.NoError(t, store.EndCreateFirstRollback(ctx, hash, md.Attempt))
			}},
		} {
			t.Run(order.name+" "+tc.name, func(t *testing.T) {
				fx := newShedFixture(t, store, ctx)
				tc.state(t, fx)

				before := fx.bins(t)

				var opts []utxo.CreateOption
				if order.createOnly {
					opts = append(opts, utxo.WithCreateOnly())
				}

				tSettings.UtxoStore.UseCreateFirstOrder = order.createFirst

				if tc.refused {
					// A short rollback bound, so a call that waits behind a claim gives up soon.
					tSettings.UtxoStore.SpendRollbackTimeout = 2 * time.Second
				}

				defer func() {
					tSettings.UtxoStore.UseCreateFirstOrder = false
					tSettings.UtxoStore.SpendRollbackTimeout = bound
				}()

				start := time.Now()
				_, _, err := store.SpendAndCreate(ctx, fx.tx, fx.height, opts...)

				if tc.atOnce {
					require.Less(t, time.Since(start), tSettings.UtxoStore.SpendRollbackTimeout)
				}

				switch {
				case tc.refused:
					require.Error(t, err)
					require.True(t, errors.IsRetryableError(err), "%v", err)
					require.NotErrorIs(t, err, errors.ErrTxExists)

					after := fx.bins(t)
					for _, bin := range []fields.FieldName{fields.RollingBack, fields.Hold, fields.Attempt, fields.Busy} {
						require.Equal(t, before[bin.String()], after[bin.String()], "the record stands: %s", bin)
					}
				case order.createOnly:
					require.NoError(t, err)
					require.Nil(t, fx.bins(t)[fields.RollingBack.String()], "the transaction is stored")
					fx.requireInput(t, false)
				default:
					require.NoError(t, err)
					fx.requireStored(t)
				}
			})
		}
	}
}

// A holder whose claim another has taken over can write neither the reversed marker nor the hold,
// nor release the claim.
func TestShedRollbackExpiredHolder(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	for _, step := range []string{"reversed", "hold", "release"} {
		t.Run(step, func(t *testing.T) {
			fx := newShedFixture(t, store, ctx)

			if step == "release" {
				require.NoError(t, fx.unwind())
			}

			var (
				calls    atomic.Int32
				outerErr as.Error
				innerAt  any
			)

			bound := tSettings.UtxoStore.SpendRollbackTimeout

			store.SetShedWriteFn(func(at string, write func() as.Error) as.Error {
				if at != step {
					return write()
				}

				switch calls.Add(1) {
				case 1:
					// Another holder takes the claim over, and stops at the same write. A real taker
					// comes after the claim expired, so its claim ends later than this one: the longer
					// bound gives the same without the wait.
					outerAt := fx.bins(t)[fields.HoldUntil.String()]
					fx.makeStale(t)

					tSettings.UtxoStore.SpendRollbackTimeout = 2 * bound
					defer func() { tSettings.UtxoStore.SpendRollbackTimeout = bound }()

					attempt, _ := fx.bins(t)[fields.Attempt.String()].([]byte)
					_, err := store.FinishShedRollback(ctx, fx.tx.TxIDChainHash(), attempt, fx.spends)
					require.Error(t, err)

					innerAt = fx.bins(t)[fields.HoldUntil.String()]
					require.NotEqual(t, outerAt, innerAt)
					outerErr = write()

					return outerErr
				default:
					return &as.AerospikeError{ResultCode: types.TIMEOUT}
				}
			})
			t.Cleanup(func() { store.SetShedWriteFn(nil) })

			if step == "release" {
				attempt, _ := fx.bins(t)[fields.Attempt.String()].([]byte)
				_, err := store.FinishShedRollback(ctx, fx.tx.TxIDChainHash(), attempt, fx.spends)
				require.NoError(t, err)
			} else {
				require.Error(t, fx.unwind())
			}

			require.Equal(t, int32(2), calls.Load())
			require.Error(t, outerErr, "the write of the expired holder is refused")
			require.True(t, outerErr.Matches(types.FILTERED_OUT), "%v", outerErr)

			bins := fx.bins(t)
			require.Equal(t, innerAt, bins[fields.HoldUntil.String()], "the claim is the other holder's")
			require.Equal(t, true, bins[fields.Busy.String()])

			if step == "reversed" {
				require.Nil(t, bins[fields.Reversed.String()])
			}

			if step == "hold" {
				require.Nil(t, bins[fields.Hold.String()])
			}
		})
	}
}

// The rollback of the partial spends of a spend-first call that finds the record of a shed
// transaction reverses them under its claim.
func TestShedRollbackBesidePartialSpends(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	for _, abandoned := range []bool{false, true} {
		name := "beside a hold"
		if abandoned {
			name = "beside an abandoned rollback"
		}

		t.Run(name, func(t *testing.T) {
			fx := newShedFixture(t, store, ctx)

			if abandoned {
				fault := &shedFault{step: "free"}
				fault.arm(t, store)
				require.Error(t, fx.unwind())
				fx.makeStale(t)
				fault.on.Store(false)
			} else {
				require.NoError(t, fx.unwind())
			}

			spends, err := store.Spend(ctx, fx.tx, fx.height, utxo.IgnoreFlags{})
			require.NoError(t, err)

			store.RollbackPartialSpendsForTest(fx.tx, spends)

			fx.requireHold(t)
		})
	}
}
