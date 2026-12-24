package aerospike_test

import (
	"context"
	"slices"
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
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests/lanecopies"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/prometheus/client_golang/prometheus"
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

	t.Run("a live spend lease refuses the claim", func(t *testing.T) {
		leased := newShedFixture(t, store, ctx)
		leases := map[interface{}]interface{}{"lease": int(time.Now().Unix())}
		policy := util.GetAerospikeWritePolicy(store.GetSettings(), 0)
		policy.Expiration = as.TTLDontUpdate
		require.NoError(t, store.GetClient().PutBins(policy, leased.key(t), as.NewBin(fields.Spenders.String(), leases)))

		unwind, ok := utxo.AsUnwindError(leased.unwind())
		require.True(t, ok)
		require.Equal(t, utxo.UnwindRefused, unwind.Outcome, "%v", unwind)
		require.Nil(t, leased.bins(t)[fields.RollingBack.String()], "nothing is written")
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
		require.True(t, errors.IsRetryableError(err), "a caller that spent nothing reaches this when the rollback is opened again: %v", err)
		open.requireClaimed(t)

		// The token of another attempt has nothing to do on the record, whatever state it is in.
		other, err := utxo.NewShedAttempt()
		require.NoError(t, err)

		step, err := store.FinishShedRollback(ctx, open.tx.TxIDChainHash(), other, nil)
		require.NoError(t, err)
		require.Equal(t, utxo.ShedRollbackBusy, step)
	})

	t.Run("a cancelled caller attempts no write", func(t *testing.T) {
		stored := newShedFixture(t, store, ctx)
		held := newShedFixture(t, store, ctx)
		require.NoError(t, held.unwind())

		attempt, _ := held.bins(t)[fields.Attempt.String()].([]byte)

		cancelled, cancel := context.WithCancel(ctx)
		cancel()

		var steps []string

		store.SetShedWriteFn(func(at string, write func() as.Error) as.Error {
			steps = append(steps, at)

			return write()
		})
		t.Cleanup(func() { store.SetShedWriteFn(nil) })

		unwind, ok := utxo.AsUnwindError(store.DeleteCompleteAndUnspend(cancelled, stored.tx.TxIDChainHash(), stored.spends, true))
		require.True(t, ok)
		require.Empty(t, steps, "no claim is attempted")
		require.Equal(t, utxo.UnwindDeleteFailed, unwind.Outcome, "%v", unwind)

		_, err := store.FinishShedRollback(cancelled, held.tx.TxIDChainHash(), attempt, held.spends)
		require.Empty(t, steps, "no take is attempted")
		require.True(t, errors.IsContextError(err), "%v", err)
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

		// A caller cancelled with the answer reads nothing back, so the claim is not known to be on it.
		cancelled := newShedFixture(t, store, ctx)
		callCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		store.SetShedWriteFn(func(at string, write func() as.Error) as.Error {
			if at != "claim" {
				return write()
			}

			require.NoError(t, write())
			cancel()

			return &as.AerospikeError{ResultCode: types.TIMEOUT}
		})

		unwind, ok := utxo.AsUnwindError(store.DeleteCompleteAndUnspend(callCtx, cancelled.tx.TxIDChainHash(), cancelled.spends, true))
		require.True(t, ok)
		require.Equal(t, utxo.UnwindDeleteUnverified, unwind.Outcome, "%v", unwind)
		cancelled.requireClaimed(t)
	})

	// A namespace that forbids a time to live refuses the take of a hold, which is then sent without one.
	t.Run("a forbidden take of a hold is sent again", func(t *testing.T) {
		fx := newShedFixture(t, store, ctx)
		require.NoError(t, fx.unwind())

		attempt, _ := fx.bins(t)[fields.Attempt.String()].([]byte)
		takes := 0

		policy := util.GetAerospikeWritePolicy(store.GetSettings(), 0)
		policy.Expiration = 30
		require.NoError(t, store.GetClient().Touch(policy, fx.key(t)))

		store.SetShedWriteFn(func(at string, write func() as.Error) as.Error {
			if at == "take" {
				takes++

				if takes == 1 {
					return &as.AerospikeError{ResultCode: types.FAIL_FORBIDDEN}
				}
			}

			return write()
		})
		t.Cleanup(func() { store.SetShedWriteFn(nil) })

		step, err := store.FinishShedRollback(ctx, fx.tx.TxIDChainHash(), attempt, fx.spends)
		require.NoError(t, err)
		require.Equal(t, utxo.ShedRollbackFreed, step)
		require.Equal(t, 2, takes)
		fx.requireHold(t)

		rec, err := store.GetClient().Get(nil, fx.key(t))
		require.NoError(t, err)
		require.LessOrEqual(t, rec.Expiration, uint32(30), "the second take asks for no time to live")
	})

	t.Run("claim write lost", func(t *testing.T) {
		fx := newShedFixture(t, store, ctx)
		(&shedFault{step: "claim"}).arm(t, store)

		unwind, ok := utxo.AsUnwindError(fx.unwind())
		require.True(t, ok)
		require.Equal(t, utxo.UnwindDeleteUnverified, unwind.Outcome, "%v", unwind)
		fx.requireStored(t)
	})

	// The rollback runs on its own time, so running out of it is not the end of the caller's.
	t.Run("the removal of the files outlasts the rollback", func(t *testing.T) {
		fx := newShedFixture(t, store, ctx)
		fault := &shedFault{step: "del"}
		fault.arm(t, store)
		require.Error(t, fx.unwind())
		fx.makeStale(t)
		fault.on.Store(false)

		healthy := store.GetExternalStore()
		blocking := &blockingDelBlobStore{Store: healthy}
		store.SetExternalStore(blocking)
		t.Cleanup(func() { store.SetExternalStore(healthy) })

		existing := &meta.Data{}
		require.NoError(t, store.GetMeta(ctx, fx.tx.TxIDChainHash(), existing))

		tSettings.UtxoStore.SpendRollbackTimeout = 2 * time.Second
		defer func() { tSettings.UtxoStore.SpendRollbackTimeout = bound }()

		ended, err := utxo.SettleTentativeInTheWay(ctx, ulogger.TestLogger{}, store, fx.tx, existing, fx.height)
		require.False(t, ended)
		require.True(t, errors.IsRetryableError(err), "%v", err)
		require.False(t, errors.IsContextError(err), "%v", err)
		fx.requireClaimed(t)

		// A caller with no deadline of its own, as the sweep, is bounded by the end of the claim.
		fx.makeStale(t)
		_, err = store.FinishShedRollback(context.Background(), fx.tx.TxIDChainHash(), existing.Attempt, nil)
		require.Error(t, err)
		require.False(t, blocking.unbounded, "the removal ends with the claim")
	})
}

// blockingDelBlobStore removes no file: each removal ends with its context, or at once, with unbounded
// set, when that has no deadline.
type blockingDelBlobStore struct {
	blob.Store

	unbounded bool
}

func (s *blockingDelBlobStore) Del(ctx context.Context, _ []byte, _ fileformat.FileType, _ ...options.FileOption) error {
	if _, bounded := ctx.Deadline(); !bounded {
		s.unbounded = true

		return errors.NewStorageError("the removal has no deadline")
	}

	<-ctx.Done()

	return errors.NewStorageError("the removal did not answer", ctx.Err())
}

// Outside block context the hold of a shed rollback refuses every create of the transaction until it
// expires. A create in block context takes it over, and finishes a rollback left open, in any order.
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
			state func(t *testing.T, fx *shedFixture)
			// blockStores: a create in block context is accepted. Outside block context none is.
			blockStores bool
			// finishes: a call that spends, outside block context, finishes the rollback to a hold.
			finishes bool
			// atOnce: the refusal outside block context does not wait for the claim to end.
			atOnce bool
		}{
			{name: "beside a hold", blockStores: true, state: func(t *testing.T, fx *shedFixture) {
				require.NoError(t, fx.unwind())
			}},
			{name: "beside an abandoned rollback", blockStores: true, finishes: true, state: func(t *testing.T, fx *shedFixture) {
				fault := lostFree(t, fx, false)
				fx.makeStale(t)
				fault.on.Store(false)
			}},
			{name: "beside an abandoned rollback whose finish fails", atOnce: true, state: func(t *testing.T, fx *shedFixture) {
				lostFree(t, fx, false)
				fx.makeStale(t)
			}},
			{name: "beside a rollback still claimed after a lost write", state: func(t *testing.T, fx *shedFixture) {
				lostFree(t, fx, false).on.Store(false)
			}},
			{name: "beside a rollback still claimed after a lost answer", state: func(t *testing.T, fx *shedFixture) {
				lostFree(t, fx, true).on.Store(false)
			}},
			{name: "beside a hold a live holder has claimed", state: func(t *testing.T, fx *shedFixture) {
				require.NoError(t, fx.unwind())

				fault := &shedFault{step: "free"}
				fault.arm(t, store)

				attempt, _ := fx.bins(t)[fields.Attempt.String()].([]byte)
				_, err := store.FinishShedRollback(ctx, fx.tx.TxIDChainHash(), attempt, fx.spends)
				require.Error(t, err)
				fault.on.Store(false)
			}},
			{name: "beside the hold of an ordinary attempt", blockStores: true, state: func(t *testing.T, fx *shedFixture) {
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
			for _, inBlock := range []bool{false, true} {
				context := " outside block context "
				if inBlock {
					context = " in block context "
				}

				t.Run(order.name+context+tc.name, func(t *testing.T) {
					fx := newShedFixture(t, store, ctx)
					tc.state(t, fx)

					before := fx.bins(t)

					var opts []utxo.CreateOption
					if order.createOnly {
						opts = append(opts, utxo.WithCreateOnly())
					}

					if inBlock {
						opts = append(opts, utxo.WithIgnoreLocked(true))
					}

					refused := !inBlock || !tc.blockStores
					tSettings.UtxoStore.UseCreateFirstOrder = order.createFirst

					if refused {
						// A short rollback bound, so a call that waits behind a claim gives up soon.
						tSettings.UtxoStore.SpendRollbackTimeout = 2 * time.Second
					}

					defer func() {
						tSettings.UtxoStore.UseCreateFirstOrder = false
						tSettings.UtxoStore.SpendRollbackTimeout = bound
					}()

					start := time.Now()
					_, _, err := store.SpendAndCreate(ctx, fx.tx, fx.height, opts...)

					if tc.atOnce && !inBlock {
						require.Less(t, time.Since(start), tSettings.UtxoStore.SpendRollbackTimeout)
					}

					switch {
					case !inBlock && tc.finishes && !order.createOnly:
						require.Error(t, err)
						require.True(t, errors.IsRetryableError(err), "%v", err)
						require.NotErrorIs(t, err, errors.ErrTxExists)
						require.Equal(t, before[fields.Attempt.String()], fx.bins(t)[fields.Attempt.String()])
						fx.requireHold(t)
					case refused:
						require.Error(t, err)
						require.True(t, errors.IsRetryableError(err), "%v", err)
						require.NotErrorIs(t, err, errors.ErrTxExists)

						after := fx.bins(t)
						for _, bin := range []fields.FieldName{fields.RollingBack, fields.Hold, fields.Attempt, fields.Busy} {
							require.Equal(t, before[bin.String()], after[bin.String()], "the record stands: %s", bin)
						}

						// Beside a hold no holder has, the call leaves the input free.
						if before[fields.Hold.String()] == true && before[fields.Busy.String()] == nil {
							fx.requireInput(t, false)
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
}

// createHookStore runs hook once, just before the first Create reaches the store: between the spend
// and the create of a spend-first call. Every store call is the real store's.
type createHookStore struct {
	*teranode_aerospike.Store

	hook func()
}

func (s *createHookStore) Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, error) {
	if hook := s.hook; hook != nil {
		s.hook = nil

		hook()
	}

	return s.Store.Create(ctx, tx, blockHeight, opts...)
}

// A submission that spends while a shed rollback is open has that spend freed by the finish. The hold
// stays, so it cannot then store the transaction over the free input, whatever runs in between.
func TestShedRollbackKeepsItsHoldAgainstASubmissionThatSpentBeforeIt(t *testing.T) {
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, logger)
	t.Cleanup(cleanup)

	fx := newShedFixture(t, store, ctx)
	hash := fx.tx.TxIDChainHash()

	fault := &shedFault{step: "free"}
	fault.arm(t, store)
	require.Error(t, fx.unwind())
	fault.on.Store(false)

	ran := false
	caller := &createHookStore{Store: store, hook: func() {
		ran = true

		fx.requireInput(t, true)
		fx.makeStale(t)

		attempt, _ := fx.bins(t)[fields.Attempt.String()].([]byte)
		finished, err := utxo.FinishRollBackCreating(ctx, logger, store, fx.tx, attempt, false)
		require.NoError(t, err)
		require.True(t, finished)
		fx.requireHold(t)

		// The pruner sweep's step, and a second ordinary submission.
		_, err = store.ClearCreateFirstHold(ctx, hash, false)
		require.NoError(t, err)

		_, _, err = store.SpendAndCreate(ctx, fx.tx, fx.height)
		t.Logf("second submission: %v", err)
	}}

	_, _, err := utxo.SequentialSpendAndCreate(ctx, logger, caller, fx.tx, fx.height, false)
	require.True(t, ran)

	fx.requireHold(t)
	require.Error(t, err)
	require.True(t, errors.IsRetryableError(err), "%v", err)
	require.NotErrorIs(t, err, errors.ErrTxExists)
}

// The claim names its holder and ends at a set time. A holder whose claim another has taken over can
// write neither the reversed marker nor the hold, nor release the claim.
func TestShedRollbackExpiredHolder(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	// holdUntil names a holder, so a take writes none that is not later than the one it finds.
	t.Run("take", func(t *testing.T) {
		fx := newShedFixture(t, store, ctx)
		require.NoError(t, fx.unwind())

		attempt, _ := fx.bins(t)[fields.Attempt.String()].([]byte)
		ahead := int(time.Now().Add(time.Hour).Unix())
		setHoldUntil := func(holdUntil int) {
			policy := util.GetAerospikeWritePolicy(store.GetSettings(), 0)
			policy.Expiration = as.TTLDontUpdate
			require.NoError(t, store.GetClient().PutBins(policy, fx.key(t), as.NewBin(fields.HoldUntil.String(), holdUntil)))
		}

		setHoldUntil(ahead - 1)

		store.SetShedWriteFn(func(at string, write func() as.Error) as.Error {
			if at == "take" {
				// Another holder took the claim and released it after this one read the record, and
				// wrote the holdUntil that this one is about to write.
				setHoldUntil(ahead)
			}

			return write()
		})
		t.Cleanup(func() { store.SetShedWriteFn(nil) })

		step, err := store.FinishShedRollback(ctx, fx.tx.TxIDChainHash(), attempt, fx.spends)
		require.NoError(t, err)
		require.Equal(t, utxo.ShedRollbackBusy, step)

		bins := fx.bins(t)
		require.Equal(t, ahead, bins[fields.HoldUntil.String()])
		require.Nil(t, bins[fields.Busy.String()])
	})

	// Marking the inputs free renews the claim for a full period, which the rest of the rollback has.
	t.Run("the reversed marker renews the claim", func(t *testing.T) {
		fx := newShedFixture(t, store, ctx)

		bound := tSettings.UtxoStore.SpendRollbackTimeout
		tSettings.UtxoStore.SpendRollbackTimeout = 10 * time.Second
		t.Cleanup(func() { tSettings.UtxoStore.SpendRollbackTimeout = bound })

		var claimed, renewed int

		store.SetShedWriteFn(func(at string, write func() as.Error) as.Error {
			err := write()

			switch at {
			case "claim":
				// The claim has its short end by now; what follows is measured in the full period.
				tSettings.UtxoStore.SpendRollbackTimeout = bound
				claimed, _ = fx.bins(t)[fields.HoldUntil.String()].(int)
			case "reversed":
				renewed, _ = fx.bins(t)[fields.HoldUntil.String()].(int)
			}

			return err
		})
		t.Cleanup(func() { store.SetShedWriteFn(nil) })

		require.NoError(t, fx.unwind())
		require.Greater(t, renewed-claimed, int(bound/time.Second)-20, "the claim is renewed from now")
	})

	// holdUntil names the holder, so the marker moves it on even when the claim already ends later.
	t.Run("the reversed marker never keeps the end it finds", func(t *testing.T) {
		fx := newShedFixture(t, store, ctx)

		bound := tSettings.UtxoStore.SpendRollbackTimeout
		t.Cleanup(func() { tSettings.UtxoStore.SpendRollbackTimeout = bound })

		var claimed, renewed any

		store.SetShedWriteFn(func(at string, write func() as.Error) as.Error {
			err := write()

			switch at {
			case "claim":
				tSettings.UtxoStore.SpendRollbackTimeout = bound / 2
				claimed = fx.bins(t)[fields.HoldUntil.String()]
			case "reversed":
				renewed = fx.bins(t)[fields.HoldUntil.String()]
			}

			return err
		})
		t.Cleanup(func() { store.SetShedWriteFn(nil) })

		require.NoError(t, fx.unwind())
		require.Greater(t, renewed, claimed)
	})

	// A record that changed while its files were removed is an error, not a rollback that ended.
	t.Run("the record changes while the files are removed", func(t *testing.T) {
		fx := newShedFixture(t, store, ctx)

		other, err := utxo.NewShedAttempt()
		require.NoError(t, err)

		healthy := store.GetExternalStore()
		store.SetExternalStore(&hookedDelBlobStore{Store: healthy, onDel: func() {
			policy := util.GetAerospikeWritePolicy(store.GetSettings(), 0)
			policy.Expiration = as.TTLDontUpdate
			require.NoError(t, store.GetClient().PutBins(policy, fx.key(t), as.NewBin(fields.Attempt.String(), other)))
		}})
		t.Cleanup(func() { store.SetExternalStore(healthy) })

		unwind, ok := utxo.AsUnwindError(fx.unwind())
		require.True(t, ok, "the rollback did not end")
		require.Equal(t, utxo.UnwindUnspendFailed, unwind.Outcome, "%v", unwind)
		require.Nil(t, fx.bins(t)[fields.Hold.String()])
	})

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

// A take writes only while the record has the token and the state that were read: a step run on any
// other state would undo what another holder did.
func TestShedRollbackTakesOnlyTheStateItRead(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	other, err := utxo.NewShedAttempt()
	require.NoError(t, err)

	for _, tc := range []struct {
		name string
		// failed is the step of the unwind that fails, which leaves the state read; none leaves a hold.
		failed string
		spends bool
		// bin is set to value, nil to remove it, between the read and the take.
		bin   fields.FieldName
		value any
	}{
		{name: "the token changed", failed: "free", spends: true, bin: fields.Attempt, value: other},
		{name: "a hold became an open rollback", spends: true, bin: fields.Hold},
		{name: "a reversed rollback was opened again", failed: "del", bin: fields.Reversed},
		{name: "an open rollback was reversed", failed: "free", spends: true, bin: fields.Reversed, value: true},
		{name: "an open rollback became a hold", failed: "free", spends: true, bin: fields.Hold, value: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newShedFixture(t, store, ctx)

			if tc.failed == "" {
				require.NoError(t, fx.unwind())
			} else {
				fault := &shedFault{step: tc.failed}
				fault.arm(t, store)
				require.Error(t, fx.unwind())
				fx.makeStale(t)
				fault.on.Store(false)
			}

			attempt, _ := fx.bins(t)[fields.Attempt.String()].([]byte)

			var spends []*utxo.Spend
			if tc.spends {
				spends = fx.spends
			}

			var moved as.BinMap

			store.SetShedWriteFn(func(at string, write func() as.Error) as.Error {
				if at == "take" {
					policy := util.GetAerospikeWritePolicy(store.GetSettings(), 0)
					policy.Expiration = as.TTLDontUpdate
					require.NoError(t, store.GetClient().PutBins(policy, fx.key(t), as.NewBin(tc.bin.String(), tc.value)))

					moved = fx.bins(t)
				}

				return write()
			})
			t.Cleanup(func() { store.SetShedWriteFn(nil) })

			step, err := store.FinishShedRollback(ctx, fx.tx.TxIDChainHash(), attempt, spends)
			require.NoError(t, err)
			require.Equal(t, utxo.ShedRollbackBusy, step)
			require.Equal(t, moved, fx.bins(t), "the record is untouched")
		})
	}
}

// The rollback of the partial spends of a spend-first call that finds the record of a shed
// transaction reverses them under its claim.
func TestShedRollbackBesidePartialSpends(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	for name, failed := range map[string]string{
		"beside a hold":                "",
		"beside an abandoned rollback": "free",
		"beside a reversed rollback":   "del",
	} {
		t.Run(name, func(t *testing.T) {
			fx := newShedFixture(t, store, ctx)

			if failed != "" {
				fault := &shedFault{step: failed}
				fault.arm(t, store)
				require.Error(t, fx.unwind())
				fx.makeStale(t)
				fault.on.Store(false)
			} else {
				require.NoError(t, fx.unwind())
			}

			spends, err := store.Spend(ctx, fx.tx, fx.height, utxo.IgnoreFlags{})
			require.NoError(t, err)

			var calls []string

			store.SetShedWriteFn(func(step string, write func() as.Error) as.Error {
				calls = append(calls, step)

				return write()
			})
			t.Cleanup(func() { store.SetShedWriteFn(nil) })
			t.Cleanup(teranode_aerospike.SetBeforeUnspendHook(func() { calls = append(calls, "unspend") }))

			store.RollbackPartialSpendsForTest(fx.tx, spends)

			fx.requireHold(t)

			// Every input is free once the rollback is finished, so nothing may unspend after that:
			// by then a newer copy of the transaction may have spent them.
			if failed != "" {
				require.Contains(t, calls, "hold")
				require.NotContains(t, calls[slices.Index(calls, "hold"):], "unspend", "%v", calls)
			}
		})
	}
}

// A resubmission beside a reversed rollback either spends the inputs again or has spent nothing when it
// finishes the rollback. Whatever then fails, the record says what is left to do.
func TestShedRollbackReversedFreesTheSpendsGiven(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	bound := tSettings.UtxoStore.SpendRollbackTimeout

	block := []utxo.CreateOption{utxo.WithIgnoreLocked(true)}

	for name, tc := range map[string]struct {
		opts []utxo.CreateOption
		// failed is the step that fails while the resubmission runs.
		failed string
		// filesGone removes the external transaction file before the resubmission, so that only a
		// caller that brings the transaction can free an input of an open rollback.
		filesGone bool
		// The resubmission has spent nothing when it finishes the rollback.
		createOnly  bool
		createFirst bool
	}{
		"files cannot be removed, outside block context":  {failed: "del"},
		"files cannot be removed, in block context":       {failed: "del", opts: block},
		"input cannot be freed, outside block context":    {failed: "free"},
		"input cannot be freed, in block context":         {failed: "free", opts: block},
		"create only, files gone, input cannot be freed":  {failed: "free", opts: block, filesGone: true, createOnly: true},
		"create first, files gone, input cannot be freed": {failed: "free", opts: block, filesGone: true, createFirst: true},
	} {
		t.Run(name, func(t *testing.T) {
			tSettings.UtxoStore.ExternalizeAllTransactions = tc.filesGone
			t.Cleanup(func() { tSettings.UtxoStore.ExternalizeAllTransactions = false })

			fx := newShedFixture(t, store, ctx)
			hash := fx.tx.TxIDChainHash()

			// The answer of the first delete is lost. With the files to be gone, that delete landed.
			fault := &shedFault{step: "del", landed: tc.filesGone}
			fault.arm(t, store)
			require.Error(t, fx.unwind())
			require.Equal(t, true, fx.bins(t)[fields.Reversed.String()], "the rollback stopped after the reversed marker")
			fx.makeStale(t)

			if tc.filesGone {
				exists, err := store.GetExternalStore().Exists(ctx, hash[:], fileformat.FileTypeTx)
				require.NoError(t, err)
				require.False(t, exists, "the transaction file is gone")
			}

			fault.step, fault.landed = tc.failed, false

			opts := tc.opts
			if tc.createOnly {
				opts = append(slices.Clone(opts), utxo.WithCreateOnly())
			}

			// A short rollback bound, so a call that waits behind a claim gives up soon.
			tSettings.UtxoStore.SpendRollbackTimeout = 2 * time.Second
			tSettings.UtxoStore.UseCreateFirstOrder = tc.createFirst
			_, _, err := store.SpendAndCreate(ctx, fx.tx, fx.height, opts...)
			tSettings.UtxoStore.SpendRollbackTimeout = bound
			tSettings.UtxoStore.UseCreateFirstOrder = false

			if tc.createOnly || tc.createFirst {
				// The record ends as the stored transaction, or keeps its reversed marker.
				if fx.bins(t)[fields.RollingBack.String()] == nil {
					require.NoError(t, err)

					if tc.createFirst {
						fx.requireInput(t, true)
					}

					return
				}

				require.Equal(t, true, fx.bins(t)[fields.Reversed.String()], "a call that spent nothing does not open the rollback again: %v", err)
			}

			require.Error(t, err, "the fault persists")
			require.True(t, errors.IsRetryableError(err), "%v", err)

			// The sweep's step for the record, once the fault has cleared.
			fault.on.Store(false)
			fx.makeStale(t)

			attempt, _ := fx.bins(t)[fields.Attempt.String()].([]byte)

			if fx.bins(t)[fields.Reversed.String()] == true {
				step, err := store.FinishShedRollback(ctx, hash, attempt, nil)
				require.NoError(t, err)
				require.Equal(t, utxo.ShedRollbackCleaned, step)
			} else {
				finished, err := utxo.FinishRollBackCreating(ctx, ulogger.TestLogger{}, store, fx.tx, attempt, false)
				require.NoError(t, err)
				require.True(t, finished)
			}

			fx.requireHold(t)
		})
	}
}

// Every write of a shed rollback ends by the caller's deadline, or the end of its claim when that is
// sooner: one reached after it is not sent.
func TestShedRollbackSendsNoWriteAfterTheCallersDeadline(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	for _, tc := range []struct {
		step string
		// takeOver runs FinishShedRollback on a hold in place of the unwind.
		takeOver bool
		// claimEnds gives the claim one second, so that it ends before the caller's deadline does.
		claimEnds bool
		// unchanged: what the write that was not sent would have changed.
		unchanged func(t *testing.T, fx *shedFixture)
	}{
		{step: "claim", unchanged: func(t *testing.T, fx *shedFixture) { fx.requireStored(t) }},
		{step: "claim", claimEnds: true, unchanged: func(t *testing.T, fx *shedFixture) { fx.requireStored(t) }},
		{step: "free", unchanged: func(t *testing.T, fx *shedFixture) { fx.requireInput(t, true) }},
		{step: "reversed", unchanged: func(t *testing.T, fx *shedFixture) { require.Nil(t, fx.bins(t)[fields.Reversed.String()]) }},
		{step: "hold", unchanged: func(t *testing.T, fx *shedFixture) { require.Nil(t, fx.bins(t)[fields.Hold.String()]) }},
		{step: "take", takeOver: true, unchanged: func(t *testing.T, fx *shedFixture) { require.Nil(t, fx.bins(t)[fields.Busy.String()]) }},
		{step: "release", takeOver: true, unchanged: func(t *testing.T, fx *shedFixture) { require.Equal(t, true, fx.bins(t)[fields.Busy.String()]) }},
	} {
		name := tc.step
		if tc.claimEnds {
			name += " once the claim has ended"
		}

		t.Run(name, func(t *testing.T) {
			fx := newShedFixture(t, store, ctx)

			var attempt []byte
			if tc.takeOver {
				require.NoError(t, fx.unwind())
				attempt, _ = fx.bins(t)[fields.Attempt.String()].([]byte)
			}

			callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()

			past := func() { <-callCtx.Done() }

			if tc.claimEnds {
				previous := tSettings.UtxoStore.SpendRollbackTimeout
				tSettings.UtxoStore.SpendRollbackTimeout = time.Second
				t.Cleanup(func() { tSettings.UtxoStore.SpendRollbackTimeout = previous })

				past = func() { time.Sleep(1100 * time.Millisecond) }
			}

			var sent as.Error

			store.SetShedWriteFn(func(at string, write func() as.Error) as.Error {
				if at != tc.step {
					return write()
				}

				past()
				sent = write()

				return sent
			})
			t.Cleanup(func() { store.SetShedWriteFn(nil) })

			if tc.takeOver {
				_, err := store.FinishShedRollback(callCtx, fx.tx.TxIDChainHash(), attempt, fx.spends)
				require.Error(t, err)
			} else {
				require.Error(t, store.DeleteCompleteAndUnspend(callCtx, fx.tx.TxIDChainHash(), fx.spends, true))
			}

			require.NotNil(t, sent, "the write is refused")
			require.True(t, sent.Matches(types.TIMEOUT), "%v", sent)
			tc.unchanged(t, fx)
		})
	}
}

// A cancel with no deadline, as the shutdown of the pruner gives, stops a shed rollback: no write is
// sent and no file is removed once it has come.
func TestShedRollbackSendsNoWriteAfterACancel(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	for _, tc := range []struct {
		// after is the step whose write lands before the cancel; first file and files cancel after the
		// removal of the first and of the last file.
		after string
		// takeOver runs FinishShedRollback on a hold whose input has been spent again.
		takeOver  bool
		unchanged func(t *testing.T, fx *shedFixture)
	}{
		{after: "claim", unchanged: func(t *testing.T, fx *shedFixture) { fx.requireInput(t, true) }},
		{after: "free", unchanged: func(t *testing.T, fx *shedFixture) { require.Nil(t, fx.bins(t)[fields.Reversed.String()]) }},
		{after: "reversed", unchanged: func(t *testing.T, fx *shedFixture) { require.Nil(t, fx.bins(t)[fields.Hold.String()]) }},
		{after: "first file", unchanged: func(t *testing.T, fx *shedFixture) { require.Nil(t, fx.bins(t)[fields.Hold.String()]) }},
		{after: "files", unchanged: func(t *testing.T, fx *shedFixture) { require.Nil(t, fx.bins(t)[fields.Hold.String()]) }},
		{after: "take", takeOver: true, unchanged: func(t *testing.T, fx *shedFixture) { fx.requireInput(t, true) }},
		{after: "free", takeOver: true, unchanged: func(t *testing.T, fx *shedFixture) { require.Equal(t, true, fx.bins(t)[fields.Busy.String()]) }},
	} {
		name := "after the " + tc.after
		if tc.takeOver {
			name += " of a hold"
		}

		t.Run(name, func(t *testing.T) {
			fx := newShedFixture(t, store, ctx)

			var attempt []byte
			if tc.takeOver {
				require.NoError(t, fx.unwind())
				attempt, _ = fx.bins(t)[fields.Attempt.String()].([]byte)
				_, err := store.Spend(ctx, fx.tx, fx.height, utxo.IgnoreFlags{})
				require.NoError(t, err)
			}

			callCtx, cancel := context.WithCancel(ctx)
			defer cancel()

			var sentAfter []string

			store.SetShedWriteFn(func(at string, write func() as.Error) as.Error {
				cancelled := callCtx.Err() != nil

				err := write()
				if cancelled && err == nil {
					sentAfter = append(sentAfter, at)
				}

				if at == tc.after {
					cancel()
				}

				return err
			})
			t.Cleanup(func() { store.SetShedWriteFn(nil) })

			healthy := store.GetExternalStore()
			files := &cancellingBlobStore{Store: healthy, ctx: callCtx}

			switch tc.after {
			case "first file":
				files.cancel, files.cancelAfter = cancel, fileformat.FileTypeTx
			case "files":
				files.cancel, files.cancelAfter = cancel, fileformat.FileTypeOutputs
			}

			store.SetExternalStore(files)
			t.Cleanup(func() { store.SetExternalStore(healthy) })

			if tc.takeOver {
				_, err := store.FinishShedRollback(callCtx, fx.tx.TxIDChainHash(), attempt, fx.spends)
				require.Error(t, err)
			} else {
				require.Error(t, store.DeleteCompleteAndUnspend(callCtx, fx.tx.TxIDChainHash(), fx.spends, true))
			}

			require.Error(t, callCtx.Err(), "the call reached the step")
			require.Empty(t, sentAfter, "no write is sent")
			require.Zero(t, files.removedAfter, "no file removal starts")
			tc.unchanged(t, fx)
		})
	}
}

// cancellingBlobStore counts the removals asked for once ctx has ended, and calls cancel, when set,
// after the removal of the cancelAfter file. A record's transaction file goes first, its outputs last.
type cancellingBlobStore struct {
	blob.Store

	ctx          context.Context
	cancel       context.CancelFunc
	cancelAfter  fileformat.FileType
	removedAfter int
}

func (s *cancellingBlobStore) Del(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) error {
	if s.ctx.Err() != nil {
		s.removedAfter++
	}

	err := s.Store.Del(ctx, key, fileType, opts...)

	if s.cancel != nil && fileType == s.cancelAfter {
		s.cancel()
	}

	return err
}

// The spends given to FinishShedRollback are freed in one unspend, so the store reads what that
// needs once. A missing parent among them does not excuse a write that goes on failing.
func TestShedRollbackFreesTheSpendsInOneCall(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	// spentBesideHold leaves a hold beside an input that the transaction has spent again.
	spentBesideHold := func(t *testing.T) (*shedFixture, []byte) {
		fx := newShedFixture(t, store, ctx)
		require.NoError(t, fx.unwind())

		attempt, _ := fx.bins(t)[fields.Attempt.String()].([]byte)
		_, err := store.Spend(ctx, fx.tx, fx.height, utxo.IgnoreFlags{})
		require.NoError(t, err)

		return fx, attempt
	}

	t.Run("one unspend", func(t *testing.T) {
		fx, attempt := spentBesideHold(t)

		calls := 0
		t.Cleanup(teranode_aerospike.SetBeforeUnspendHook(func() { calls++ }))

		// A hold near its end, which the take has to renew and no later write may clear.
		policy := util.GetAerospikeWritePolicy(store.GetSettings(), 0)
		policy.Expiration = 30
		require.NoError(t, store.GetClient().Touch(policy, fx.key(t)))

		step, err := store.FinishShedRollback(ctx, fx.tx.TxIDChainHash(), attempt, []*utxo.Spend{fx.spends[0], fx.spends[0]})
		require.NoError(t, err)
		require.Equal(t, utxo.ShedRollbackFreed, step)
		require.Equal(t, 1, calls)
		fx.requireHold(t)

		rec, err := store.GetClient().Get(nil, fx.key(t))
		require.NoError(t, err)
		require.Greater(t, rec.Expiration, uint32(30), "the take renews the time to live of the hold")
		require.LessOrEqual(t, rec.Expiration, uint32(2*tSettings.UtxoStore.SpendRollbackTimeout/time.Second), "the hold still expires")
	})

	// missingParent is a spend no transaction can have made: the store has no record of its parent.
	missingParent := func(t *testing.T, fx *shedFixture) *utxo.Spend {
		gone := *fx.spends[0]
		gone.TxID = &chainhash.Hash{1}

		return &gone
	}

	// wrongHash names an output of the parent by a UTXO hash it does not have.
	wrongHash := func(t *testing.T, fx *shedFixture) *utxo.Spend {
		other := *fx.spends[0]
		other.Vout = 3
		other.UTXOHash = &chainhash.Hash{2}

		return &other
	}

	// lastOnItsPage is a spend of the only output on the second record of a paginated parent, so that
	// freeing it updates the counter on the first.
	lastOnItsPage := func(t *testing.T, fx *shedFixture) *utxo.Spend {
		lastVout := uint32(tSettings.UtxoStore.UtxoBatchSize) //nolint:gosec // a small setting
		paginated := paginatedSpendAndCreateTx(t, fx.parent, 3, 1000, tSettings.UtxoStore.UtxoBatchSize+1)

		_, _, err := store.SpendAndCreate(ctx, paginated, fx.height)
		require.NoError(t, err)

		spends, err := store.Spend(ctx, paginatedSpendAndCreateTx(t, paginated, lastVout, 1, 1), fx.height, utxo.IgnoreFlags{})
		require.NoError(t, err)

		return spends[0]
	}

	for name, tc := range map[string]struct {
		// first is the spend given ahead of the input of the transaction.
		first func(t *testing.T, fx *shedFixture) *utxo.Spend
		// fails reports whether the write of this number fails.
		fails func(write int) bool
		// second is given in place of the input, and counterFails fails the batch that updates its counter.
		second       func(t *testing.T, fx *shedFixture) *utxo.Spend
		counterFails bool
		freed        bool
	}{
		"a missing parent and a write that goes on failing": {first: missingParent, fails: func(write int) bool { return write%2 == 0 }},
		"a missing parent and a write that fails once":      {first: missingParent, fails: func(write int) bool { return write == 2 }},
		"a missing parent beside a healthy input":           {first: missingParent, freed: true},
		"a UTXO hash mismatch beside a healthy input":       {first: wrongHash, freed: true},
		"a missing parent and a counter update that fails":  {first: missingParent, second: lastOnItsPage, counterFails: true},
	} {
		t.Run(name, func(t *testing.T) {
			fx, attempt := spentBesideHold(t)

			spends := []*utxo.Spend{tc.first(t, fx), fx.spends[0]}
			if tc.second != nil {
				spends[1] = tc.second(t, fx)
			}

			writes := 0
			store.SetShedWriteFn(func(step string, write func() as.Error) as.Error {
				if step != "free" {
					return write()
				}

				writes++
				if tc.fails != nil && tc.fails(writes) {
					return &as.AerospikeError{ResultCode: types.TIMEOUT}
				}

				return write()
			})
			t.Cleanup(func() { store.SetShedWriteFn(nil) })

			if tc.counterFails {
				store.SetBatchOperateFn(func(*as.BatchPolicy, []as.BatchRecordIfc) as.Error {
					return &as.AerospikeError{ResultCode: types.TIMEOUT}
				})
				t.Cleanup(func() { store.SetBatchOperateFn(nil) })
			}

			step, err := store.FinishShedRollback(ctx, fx.tx.TxIDChainHash(), attempt, spends)

			require.Equal(t, len(spends), writes, "each input is written once")

			if tc.freed {
				require.NoError(t, err)
				require.Equal(t, utxo.ShedRollbackFreed, step)
				fx.requireHold(t)

				return
			}

			require.Error(t, err)
			fx.requireInput(t, true)
			require.Equal(t, true, fx.bins(t)[fields.Busy.String()], "the claim is kept")
		})
	}
}

// MarkBlockSeen sends batches the server accepts, and none once its context has ended.
func TestMarkBlockSeenSendsInBatches(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	_, store, ctx, cleanup := initAerospike(t, tSettings, ulogger.TestLogger{})
	t.Cleanup(cleanup)

	fx := newShedFixture(t, store, ctx)

	absent := func(n int) []chainhash.Hash {
		out := make([]chainhash.Hash, n)
		for i := range out {
			out[i] = chainhash.HashH([]byte{byte(i), byte(i >> 8), 0xfe})
		}

		return out
	}

	hashes := append(absent(3), *fx.parent.TxIDChainHash(), *fx.tx.TxIDChainHash())

	for name, tc := range map[string]struct {
		// cancelAfter cancels the context once that many batches were answered; 0 before the call.
		cancelAfter int
		batches     []int
		// stopped is what the error says of the records that were done.
		stopped string
	}{
		"each batch holds at most the limit": {cancelAfter: -1, batches: []int{2, 2, 1}},
		"no batch after the context ends":    {cancelAfter: 1, batches: []int{2}, stopped: "stopped after 2 of 5 records"},
		"no batch with an ended context":     {cancelAfter: 0, stopped: "stopped after 0 of 5 records"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(teranode_aerospike.SetMaxBatchKeys(2))

			callCtx, cancel := context.WithCancel(ctx)
			defer cancel()

			if tc.cancelAfter == 0 {
				cancel()
			}

			var batches []int

			t.Cleanup(store.WrapBatchOperateForTest(func(records []as.BatchRecordIfc) {
				batches = append(batches, len(records))
				if len(batches) == tc.cancelAfter {
					cancel()
				}
			}))

			missing, err := store.MarkBlockSeen(callCtx, hashes)
			require.Equal(t, tc.batches, batches)

			if tc.cancelAfter >= 0 {
				require.ErrorContains(t, err, tc.stopped)
				require.True(t, errors.IsContextError(err), "%v", err)

				return
			}

			require.NoError(t, err)
			require.Equal(t, []bool{true, true, true, false, false}, missing)
		})
	}
}

// MarkBlockSeen raises a loser's delete height, so a pass after it keeps the loser. A claim that
// came first hides the loser, and the transaction then stores again as new.
func TestMarkBlockSeenHoldsALoserFromThePrunerAtLanes(t *testing.T) {
	f := newLanesLosers(t)

	t.Run("a hold before the claim", func(t *testing.T) {
		f.use(t)

		_, loser, position := f.dueLoser(1)
		_, control, _ := f.dueLoser(1)

		f.atPruneHeight(t)

		missing, err := f.store.MarkBlockSeen(f.ctx, []chainhash.Hash{*loser.TxIDChainHash()})
		require.NoError(t, err)
		require.Equal(t, []bool{false}, missing)
		f.agree("MarkBlockSeen")

		deleteAt, _ := f.record(loser, 0)[fields.DeleteAtHeight.String()].(int)
		require.GreaterOrEqual(t, deleteAt, loserPruneHeight+int(f.s.GetUtxoStoreBlockHeightRetention()),
			"MarkBlockSeen raises a loser's delete height a retention ahead")

		f.prune()

		f.requireKept(loser, position, "the held loser")
		f.requireRemoved(control, "control: a loser with no hold")
	})

	t.Run("a claim before the hold", func(t *testing.T) {
		f.use(t)

		_, loser, position := f.dueLoser(1)

		crash := &lanecopies.Crash{Step: "claim", Nth: 1}
		disarm := crash.Arm(t, f.store)

		// The pass may report the removal it could not finish.
		_, _ = f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
		disarm()

		require.True(t, crash.Fired(), "the pass claims the loser in a write of step claim")
		f.agree("the claim")

		missing, err := f.store.MarkBlockSeen(f.ctx, []chainhash.Hash{*loser.TxIDChainHash()})
		require.NoError(t, err)
		require.Equal(t, []bool{true}, missing, "a claimed loser is reported missing")

		// The crashed claimant's hold lapses.
		key, keyErr := as.NewKey(f.store.GetNamespace(), f.store.GetName(), loser.TxIDChainHash().CloneBytes())
		require.NoError(t, keyErr)

		if f.record(loser, 0)[fields.HoldUntil.String()] != nil {
			require.NoError(t, f.client.PutBins(nil, key, as.NewBin(fields.HoldUntil.String(), 1)))
		}

		newPosition := f.position()
		_, _, err = f.store.SpendAndCreate(f.ctx, loser, loserPruneHeight, utxo.WithCreateOnly(), utxo.WithConflicting(true),
			utxo.WithIgnoreLocked(true), utxo.WithLanePosition(newPosition))
		require.NoError(t, err)

		f.agree("storing the loser again")
		require.NotEqual(t, position, newPosition)
		f.requireKept(loser, newPosition, "the loser stored again")
	})
}

// loserOutcomes reads the pruner's count of conflict losers handled with outcome.
func loserOutcomes(t *testing.T, outcome string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != "utxo_pruner_losers_total" {
			continue
		}

		for _, m := range family.GetMetric() {
			for _, label := range m.GetLabel() {
				if label.GetName() == "outcome" && label.GetValue() == outcome {
					return m.GetCounter().GetValue()
				}
			}
		}
	}

	return 0
}

// The claim of a loser is one filtered write: a change to the record between the pruner's reads and
// that write refuses it, and the loser is not claimed. A dry run writes nothing.
func TestPrunerClaimsALoserOnlyAsItReadItAtLanes(t *testing.T) {
	const batchSize = 128

	f := newLanesLosers(t, func(s *settings.Settings) { s.UtxoStore.UtxoBatchSize = batchSize })

	put := func(t *testing.T, tx *bt.Tx, name fields.FieldName, value interface{}) {
		t.Helper()

		key, err := as.NewKey(f.store.GetNamespace(), f.store.GetName(), tx.TxIDChainHash().CloneBytes())
		require.NoError(t, err)

		policy := as.NewWritePolicy(0, as.TTLDontUpdate)
		require.NoError(t, f.client.PutBins(policy, key, as.NewBin(name.String(), value)))
	}

	// drop takes a row's loser out of the way of the passes of later rows.
	drop := func(t *testing.T, loser *bt.Tx) {
		t.Cleanup(func() {
			for recordIdx := range uint32(3) {
				key, err := as.NewKey(f.store.GetNamespace(), f.store.GetName(), uaerospike.CalculateKeySourceInternal(loser.TxIDChainHash(), recordIdx))
				require.NoError(t, err)

				_, err = f.client.Delete(nil, key)
				require.NoError(t, err)
			}
		})
	}

	for _, tc := range []struct {
		name string
		// outputs above the batch size give the loser pages.
		outputs int
		bin     fields.FieldName
		value   func() interface{}
		// again says a later pass must not claim the changed record either.
		again bool
		// removed says the claim does not refuse the change, so the loser goes.
		removed bool
	}{
		{name: "unchanged", removed: true},
		{name: "it won again", bin: fields.Conflicting, value: func() interface{} { return false }, again: true},
		{name: "held past the pass", bin: fields.DeleteAtHeight, value: func() interface{} { return loserPruneHeight + 1 }, again: true},
		{name: "no delete height", bin: fields.DeleteAtHeight, value: func() interface{} { return as.NewNullValue() }, again: true},
		{name: "an output spent", bin: fields.SpentUtxos, value: func() interface{} { return 1 }, again: true},
		{name: "a page of outputs spent", bin: fields.SpentExtraRecs, value: func() interface{} { return 1 }, again: true},
		{name: "a child listed", bin: fields.ConflictingChildren, value: func() interface{} { return []interface{}{make([]byte, 32)} }},
		{name: "creating", bin: fields.Creating, value: func() interface{} { return true }, again: true},
		{name: "rolling back", bin: fields.RollingBack, value: func() interface{} { return true }, again: true},
		{name: "preserved", bin: fields.PreserveUntil, value: func() interface{} { return 100_000 }, again: true},
		{name: "marked childrenFull", bin: fields.ConflictingChildrenFull, value: func() interface{} { return 1 }, again: true},
		{name: "no unminedSince", bin: fields.UnminedSince, value: func() interface{} { return as.NewNullValue() }, removed: true},
		{name: "another position", bin: fields.LanePosition, value: func() interface{} { return int(lane.ToSigned(f.position())) }},
		{name: "a live spend lease", bin: fields.Spenders, again: true, value: func() interface{} {
			return map[interface{}]interface{}{"aa": time.Now().Unix()}
		}},
		{name: "a paged loser's dahVer moved", outputs: batchSize + 1, bin: fields.DAHVersion, value: func() interface{} { return 99 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.use(t)

			_, loser, _ := f.dueLoser(max(tc.outputs, 1))
			drop(t, loser)

			var (
				attempted atomic.Bool
				claimed   as.BinMap
			)

			f.store.SetShedWriteFn(func(step string, write func() as.Error) as.Error {
				if step == "claim" && attempted.CompareAndSwap(false, true) && tc.value != nil {
					put(t, loser, tc.bin, tc.value())
				}

				err := write()
				if step == "claim" && err == nil {
					claimed = f.record(loser, 0)
				}

				return err
			})
			t.Cleanup(func() { f.store.SetShedWriteFn(nil) })

			failed := loserOutcomes(t, "failed")

			requireUnclaimed := func(pass string) {
				bins := f.record(loser, 0)
				require.NotNil(t, bins, pass)

				for _, bin := range []fields.FieldName{fields.LoserSince, fields.Attempt, fields.Hold} {
					require.Nil(t, bins[bin.String()], "%s: the claim is refused, so it writes no %s", pass, bin)
				}

				require.InDelta(t, failed, loserOutcomes(t, "failed"), 0, "%s: a refused claim is not a failure", pass)
			}

			_, err := f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
			require.NoError(t, err)
			require.True(t, attempted.Load(), "the pass claims the loser")

			if tc.removed {
				require.Equal(t, loserPruneHeight, claimed[fields.LoserSince.String()], "the claim keeps its own height")
				f.requireRemoved(loser, "the loser the claim takes")

				return
			}

			requireUnclaimed("the pass that raced")

			if tc.again {
				_, err = f.svc.Prune(f.ctx, loserPruneHeight, "lanes-loser")
				require.NoError(t, err)
				requireUnclaimed("a later pass")
				f.agree("a later pass")
			}
		})
	}

	t.Run("a dry run", func(t *testing.T) {
		f.use(t)

		_, loser, position := f.dueLoser(1)
		drop(t, loser)

		// A second loser a main chain block took, whose delete height a real pass pushes back.
		_, taken, takenPosition := f.dueLoser(1)
		drop(t, taken)

		blocks := loserIndexTaken()
		blocks[1500] = []uint64{takenPosition}
		lanecopies.InstallLaneIndex(t, lanecopies.LaneIndexOptions{Tip: loserIndexTip, Taken: blocks})

		generation := func(tx *bt.Tx) uint32 {
			key, err := as.NewKey(f.store.GetNamespace(), f.store.GetName(), tx.TxIDChainHash().CloneBytes())
			require.NoError(t, err)

			rec, getErr := f.client.Get(nil, key)
			require.NoError(t, getErr)

			return rec.Generation
		}

		before, takenBefore := generation(loser), generation(taken)

		f.s.Pruner.SkipDeletions = true
		t.Cleanup(func() { f.s.Pruner.SkipDeletions = false })

		f.prune()

		f.requireKept(loser, position, "the loser on a dry run")
		require.Equal(t, before, generation(loser), "a dry run writes nothing to the loser")
		require.Equal(t, takenBefore, generation(taken), "a dry run does not push back a loser a block took")

		f.s.Pruner.SkipDeletions = false

		f.prune()

		require.Greater(t, generation(taken), takenBefore, "fixture: a real pass does write to it")
		f.requireKept(taken, takenPosition, "the loser a block took")
	})
}
