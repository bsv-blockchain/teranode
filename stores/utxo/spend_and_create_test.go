package utxo

import (
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

type fakeSequentialStore struct {
	spends     []*Spend
	spendErr   error
	createMeta *meta.Data
	createErr  error
	// unspendErrs is popped once per Unspend call; nil result when exhausted.
	unspendErrs []error

	spendCalls   int
	createCalls  int
	unspendCalls int
	unspentWith  []*Spend
	spendFlags   []IgnoreFlags
	// createOptions are the options the last Create was given.
	createOptions *CreateOptions
}

func (f *fakeSequentialStore) Spend(_ context.Context, _ *bt.Tx, _ uint32, ignoreFlags ...IgnoreFlags) ([]*Spend, error) {
	f.spendCalls++
	f.spendFlags = ignoreFlags

	return f.spends, f.spendErr
}

func (f *fakeSequentialStore) Create(_ context.Context, _ *bt.Tx, _ uint32, opts ...CreateOption) (*meta.Data, error) {
	f.createCalls++
	f.createOptions, _ = ParseCreateOptions(opts...)

	return f.createMeta, f.createErr
}

func (f *fakeSequentialStore) Unspend(_ context.Context, spends []*Spend, _ ...bool) error {
	f.unspendCalls++
	f.unspentWith = spends

	if len(f.unspendErrs) > 0 {
		err := f.unspendErrs[0]
		f.unspendErrs = f.unspendErrs[1:]

		return err
	}

	return nil
}

// unfinishedSequentialStore is a fakeSequentialStore that writes unfinished records. It answers the
// finish of a record the create found, the give-back for one a release deleted, and the report of a
// failed give-back; the other UnfinishedListWriter methods are never called.
type unfinishedSequentialStore struct {
	fakeSequentialStore
	UnfinishedListWriter

	finishErr  error
	reversed   bool
	reverseErr error
	// finishWaits makes the finish wait out its deadline; bound is the store's rollback bound.
	finishWaits bool
	bound       time.Duration
	// cancel ends the caller's context once the create has answered.
	cancel context.CancelFunc

	finishCtxErr  error
	reverseCtxErr error
	// finishBudget and reverseBudget are the time each context had left when its call began.
	finishBudget, reverseBudget time.Duration
	reverseCalls, finishCalls   int
	unchecked                   []chainhash.Hash
}

func (u *unfinishedSequentialStore) Create(ctx context.Context, tx *bt.Tx, h uint32, opts ...CreateOption) (*meta.Data, error) {
	md, err := u.fakeSequentialStore.Create(ctx, tx, h, opts...)
	u.cancel()

	return md, err
}

func (u *unfinishedSequentialStore) SpendRollbackTimeout() time.Duration { return u.bound }

func (u *unfinishedSequentialStore) FinishFoundUnfinished(ctx context.Context, _ *bt.Tx, _ chainhash.Hash) error {
	u.finishCalls++
	u.finishCtxErr = ctx.Err()
	u.finishBudget = budget(ctx)

	if u.finishWaits {
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}

		return errors.NewStorageError("finish timed out", ctx.Err())
	}

	return u.finishErr
}

func (u *unfinishedSequentialStore) ReverseMissing(ctx context.Context, _ *bt.Tx, _ chainhash.Hash, _ uint32) (bool, error) {
	u.reverseCalls++
	u.reverseCtxErr = ctx.Err()
	u.reverseBudget = budget(ctx)

	return u.reversed, u.reverseErr
}

func (u *unfinishedSequentialStore) ReportUncheckedReleases(txids []chainhash.Hash) {
	u.unchecked = append(u.unchecked, txids...)
}

// budget is the time ctx has left, or an hour past any test's bound when it has no deadline.
func budget(ctx context.Context) time.Duration {
	if deadline, ok := ctx.Deadline(); ok {
		return time.Until(deadline)
	}

	return time.Hour
}

// boundedSequentialStore names its own rollback bound.
type boundedSequentialStore struct {
	fakeSequentialStore
	bound time.Duration
}

type laneSequentialStore struct {
	fakeSequentialStore
	LanePositions
}

func TestSequentialSpendAndCreateRejectsInvalidPositionBeforeSpending(t *testing.T) {
	f := &laneSequentialStore{}
	f.SetLanePositionSource(fixedLanePosition(1))
	_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, f, bt.NewTx(), 100,
		WithLanePosition(1<<56))
	require.Error(t, err)
	require.Zero(t, f.spendCalls, "invalid named metadata must fail before the first spend")
	require.Zero(t, f.createCalls)
	require.Zero(t, f.unspendCalls, "there must be nothing to roll back")
}

func (b *boundedSequentialStore) SpendRollbackTimeout() time.Duration { return b.bound }

func shortenUnspendBackoff(t *testing.T) {
	t.Helper()

	orig := unspendRetryBackoffBase
	unspendRetryBackoffBase = time.Millisecond

	t.Cleanup(func() { unspendRetryBackoffBase = orig })
}

func TestSequentialSpendAndCreate(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tx := bt.NewTx()

	// A record the create found is finished, under a context the caller's end does not reach. A
	// failed finish is the call's failure, and probes for a release: a deleted record has the spends given back.
	gone := errors.NewTxNotFoundError("deleted by a release")
	for _, tc := range []struct {
		name                                string
		finishErr, reverseErr               error
		reversed, finishWaits               bool
		want                                error
		wantSpends, wantReverse, wantReport bool
		// createOnly: the call makes no spends. lockHeld: the create met another attempt's creation lock.
		// Neither finishes anything.
		createOnly, lockHeld bool
	}{
		{name: "a found record finished answers that the transaction exists", want: errors.ErrTxExists, wantSpends: true},
		{name: "a found record a settle or a release marked answers that it exists, conflicting", finishErr: errors.NewTxConflictingError("marked"), want: errors.ErrTxConflicting, wantSpends: true},
		{name: "a failed finish of a record still there is returned with the spends", finishErr: errors.NewStorageError("finish failed"), want: errors.ErrProcessing, wantSpends: true, wantReverse: true},
		{name: "a timed-out finish of a record a release deleted has the spends given back", finishErr: errors.NewStorageError("finish timed out"), reversed: true, want: errors.ErrProcessing, wantReverse: true},
		{name: "a finish that uses up its time leaves the probe time of its own", finishWaits: true, reversed: true, want: errors.ErrProcessing, wantReverse: true},
		{name: "a record deleted before its finish has the spends given back, and none returned", finishErr: gone, reversed: true, want: errors.ErrProcessing, wantReverse: true},
		{name: "a record written again before the give-back keeps the spends", finishErr: gone, want: errors.ErrProcessing, wantSpends: true, wantReverse: true},
		{name: "a failed give-back is reported", finishErr: gone, reverseErr: errors.NewStorageError("give-back failed"), want: errors.ErrProcessing, wantSpends: true, wantReverse: true, wantReport: true},
		{name: "a create-only call that finds a record finishes nothing", finishErr: gone, want: errors.ErrTxExists, createOnly: true},
		{name: "a create that met another attempt's creation lock keeps its spends and finishes nothing", finishErr: gone, want: errors.ErrTxExists, wantSpends: true, lockHeld: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			callerCtx, cancel := context.WithCancel(ctx)
			defer cancel()

			createErr := errors.NewTxExistsError("found")
			if tc.lockHeld {
				createErr = MarkCreateLockHeld(errors.NewTxExistsError("creation in progress"))
			}

			u := &unfinishedSequentialStore{
				fakeSequentialStore: fakeSequentialStore{spends: []*Spend{{}}, createErr: createErr},
				finishErr:           tc.finishErr, reversed: tc.reversed, reverseErr: tc.reverseErr, cancel: cancel,
				finishWaits: tc.finishWaits, bound: 50 * time.Millisecond,
			}

			var opts []CreateOption
			if tc.createOnly {
				opts = append(opts, WithCreateOnly())
			}

			_, spends, err := SequentialSpendAndCreate(callerCtx, logger, u, tx, 100, opts...)
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, !tc.createOnly && !tc.lockHeld, u.finishCalls == 1, "finish calls")

			if errors.Is(tc.finishErr, errors.ErrTxConflicting) {
				require.ErrorIs(t, err, errors.ErrTxExists)
			}
			require.NoError(t, u.finishCtxErr, "the finish ran under the caller's ended context")
			require.NoError(t, u.reverseCtxErr, "the probe ran under an ended context")
			require.LessOrEqual(t, u.finishBudget, 50*time.Millisecond, "the finish runs under the store's rollback bound")

			if tc.wantReverse {
				require.LessOrEqual(t, u.reverseBudget, 50*time.Millisecond, "the probe runs under the store's rollback bound")
			}
			require.Equal(t, tc.wantReverse, u.reverseCalls == 1)
			require.Equal(t, tc.wantReport, len(u.unchecked) == 1)
			require.Zero(t, u.unspendCalls, "a found record's spends are never rolled back")

			if tc.wantSpends {
				require.Len(t, spends, 1)
			} else {
				require.Nil(t, spends)
			}
		})
	}

	t.Run("happy path spends then creates", func(t *testing.T) {
		f := &fakeSequentialStore{
			spends:     []*Spend{{}},
			createMeta: &meta.Data{},
		}

		md, spends, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100)
		require.NoError(t, err)
		require.Same(t, f.createMeta, md)
		require.Len(t, spends, 1)
		require.Equal(t, 1, f.spendCalls)
		require.Equal(t, 1, f.createCalls)
		require.Equal(t, 0, f.unspendCalls)
	})

	t.Run("ignore flags are passed to the spend phase", func(t *testing.T) {
		f := &fakeSequentialStore{createMeta: &meta.Data{}}

		_, _, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100,
			WithIgnoreLocked(true), WithSkipUTXOHashCheck(true))
		require.NoError(t, err)
		require.Len(t, f.spendFlags, 1)
		require.True(t, f.spendFlags[0].IgnoreLocked)
		require.True(t, f.spendFlags[0].SkipUTXOHashCheck)
		require.False(t, f.spendFlags[0].IgnoreConflicting)
	})

	t.Run("spend failure returns per-input spends and skips create", func(t *testing.T) {
		spendErr := errors.NewUtxoError("boom")
		f := &fakeSequentialStore{
			spends:   []*Spend{{Err: errors.ErrSpent}},
			spendErr: spendErr,
		}

		md, spends, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100)
		require.ErrorIs(t, err, errors.ErrUtxoError)
		require.Nil(t, md)
		require.Len(t, spends, 1)
		require.Equal(t, 0, f.createCalls)
		require.Equal(t, 0, f.unspendCalls)
	})

	t.Run("create failure rolls back the spends", func(t *testing.T) {
		f := &fakeSequentialStore{
			spends:    []*Spend{{}, {}},
			createErr: errors.NewProcessingError("create blew up"),
		}

		md, spends, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100)
		require.ErrorIs(t, err, errors.ErrProcessing)
		require.Nil(t, md)
		require.Nil(t, spends, "rolled-back spends must not be returned as live")
		require.Equal(t, 1, f.unspendCalls)
		require.Same(t, f.spends[0], f.unspentWith[0])
		require.Len(t, f.unspentWith, 2)
	})

	t.Run("create-only create failure never touches Unspend", func(t *testing.T) {
		f := &fakeSequentialStore{
			createErr: errors.NewProcessingError("create blew up"),
		}

		_, spends, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100, WithCreateOnly())
		require.ErrorIs(t, err, errors.ErrProcessing)
		require.Nil(t, spends)
		require.Equal(t, 0, f.spendCalls)
		require.Equal(t, 0, f.unspendCalls)
	})

	t.Run("rollback outlives the caller's cancel", func(t *testing.T) {
		shortenUnspendBackoff(t)

		cancelledCtx, cancel := context.WithCancel(ctx)
		cancel()

		f := &fakeSequentialStore{
			spends:      []*Spend{{}},
			createErr:   errors.NewProcessingError("create blew up"),
			unspendErrs: []error{errors.NewStorageError("t1")},
		}

		_, spends, err := SequentialSpendAndCreate(cancelledCtx, logger, f, tx, 100)
		require.ErrorIs(t, err, errors.ErrProcessing)
		require.NotContains(t, err.Error(), "reversing", "the rollback must complete under its own context")
		require.Nil(t, spends, "a completed rollback leaves no spends in effect")
		require.Equal(t, 2, f.unspendCalls)
	})

	t.Run("a create whose outcome is unknown keeps the spends", func(t *testing.T) {
		for _, createErr := range []error{
			context.DeadlineExceeded,
			errors.NewContextCanceledError("create did not finish", context.Canceled),
			MarkCreateOutcomeUnknown(errors.NewServiceUnavailableError("store batch did not complete within 1s")),
			errors.NewProcessingError("wrapped", MarkCreateOutcomeUnknown(errors.NewServiceUnavailableError("store batch did not complete within 1s"))),
		} {
			f := &fakeSequentialStore{
				spends:    []*Spend{{}},
				createErr: createErr,
			}

			md, spends, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100)
			require.True(t, IsCreateOutcomeUnknown(err), "%v", err)
			require.Nil(t, md)
			require.Len(t, spends, 1, "the create may still commit, so the spends stay in effect")
			require.Equal(t, 0, f.unspendCalls)
		}
	})

	t.Run("an unmarked service-unavailable create failure rolls back", func(t *testing.T) {
		f := &fakeSequentialStore{
			spends:    []*Spend{{}},
			createErr: errors.NewServiceUnavailableError("store is down"),
		}

		_, spends, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100)
		require.ErrorIs(t, err, errors.ErrServiceUnavailable)
		require.False(t, IsCreateOutcomeUnknown(err))
		require.Nil(t, spends, "a create that definitely failed is rolled back")
		require.Equal(t, 1, f.unspendCalls)
	})

	t.Run("rollback backoff stops at the rollback bound", func(t *testing.T) {
		f := &boundedSequentialStore{
			fakeSequentialStore: fakeSequentialStore{
				spends:      []*Spend{{}},
				createErr:   errors.NewProcessingError("create blew up"),
				unspendErrs: []error{errors.NewStorageError("t1"), errors.NewStorageError("t2"), errors.NewStorageError("t3")},
			},
			bound: time.Millisecond,
		}

		start := time.Now()
		_, spends, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100)
		require.Less(t, time.Since(start), unspendRetryBackoffBase/2, "a backoff past the rollback bound must be cut short")
		require.Error(t, err)
		require.Contains(t, err.Error(), "context cancelled during retry backoff")
		require.Len(t, spends, 1, "a failed rollback returns the spends still in effect")
		require.Equal(t, 1, f.unspendCalls)
	})

	t.Run("create ErrTxExists keeps the spends in place", func(t *testing.T) {
		f := &fakeSequentialStore{
			spends:    []*Spend{{}},
			createErr: errors.NewTxExistsError("already there"),
		}

		md, spends, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100)
		require.ErrorIs(t, err, errors.ErrTxExists)
		require.Nil(t, md)
		require.Len(t, spends, 1)
		require.Equal(t, 0, f.unspendCalls)
	})

	t.Run("rollback retries transient unspend failures", func(t *testing.T) {
		shortenUnspendBackoff(t)

		f := &fakeSequentialStore{
			spends:      []*Spend{{}},
			createErr:   errors.NewProcessingError("create blew up"),
			unspendErrs: []error{errors.NewStorageError("t1"), errors.NewStorageError("t2")},
		}

		_, _, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100)
		require.ErrorIs(t, err, errors.ErrProcessing)
		require.Equal(t, 3, f.unspendCalls)
	})

	t.Run("rollback failure after all retries is reported with the create error", func(t *testing.T) {
		shortenUnspendBackoff(t)

		f := &fakeSequentialStore{
			spends:    []*Spend{{}},
			createErr: errors.NewProcessingError("create blew up"),
			unspendErrs: []error{
				errors.NewStorageError("u1"),
				errors.NewStorageError("u2"),
				errors.NewStorageError("u3"),
			},
		}

		_, _, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100)
		require.Error(t, err)
		require.Equal(t, 3, f.unspendCalls)
		require.Contains(t, err.Error(), "create blew up")
		require.Contains(t, err.Error(), "u3")
	})

	t.Run("create only skips the spend phase", func(t *testing.T) {
		f := &fakeSequentialStore{createMeta: &meta.Data{}}

		md, spends, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100, WithCreateOnly())
		require.NoError(t, err)
		require.Same(t, f.createMeta, md)
		require.Nil(t, spends)
		require.Equal(t, 0, f.spendCalls)
		require.Equal(t, 1, f.createCalls)
	})

	t.Run("spend only skips the create phase", func(t *testing.T) {
		f := &fakeSequentialStore{spends: []*Spend{{}}}

		md, spends, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100, WithSpendOnly())
		require.NoError(t, err)
		require.Nil(t, md)
		require.Len(t, spends, 1)
		require.Equal(t, 1, f.spendCalls)
		require.Equal(t, 0, f.createCalls)
	})

	t.Run("create only and spend only together are rejected", func(t *testing.T) {
		f := &fakeSequentialStore{}

		_, _, err := SequentialSpendAndCreate(ctx, logger, f, tx, 100, WithCreateOnly(), WithSpendOnly())
		require.ErrorIs(t, err, errors.ErrInvalidArgument)
		require.Equal(t, 0, f.spendCalls)
		require.Equal(t, 0, f.createCalls)
	})
}

// laneSpenderStore is a laneSequentialStore whose spend can record the spender's lane position.
// countedLanePosition is a lane position source that counts how often it is asked.
type countedLanePosition struct {
	position uint64
	calls    int
}

func (c *countedLanePosition) Next(context.Context) (uint64, error) {
	c.calls++
	return c.position, nil
}

type laneSpenderStore struct {
	laneSequentialStore
	laneSpendCalls int
	laneSpendPos   uint64
}

func (l *laneSpenderStore) SpendWithLanePosition(_ context.Context, _ *bt.Tx, _ uint32, position uint64, _ IgnoreFlags) ([]*Spend, error) {
	l.laneSpendCalls++
	l.laneSpendPos = position

	return l.spends, l.spendErr
}

// A store that can record the spender's position gets it only when the record has one: with lane
// positions off there is no source and every spend goes through the plain Spend, as before.
func TestSequentialSpendAndCreateRecordsTheSpenderPositionOnlyWithOne(t *testing.T) {
	tx := bt.NewTx()

	t.Run("off", func(t *testing.T) {
		f := &laneSpenderStore{}
		f.createMeta = &meta.Data{}

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, f, tx, 100)
		require.NoError(t, err)
		require.Equal(t, 1, f.spendCalls)
		require.Zero(t, f.laneSpendCalls)
	})

	t.Run("shadow", func(t *testing.T) {
		f := &laneSpenderStore{}
		f.createMeta = &meta.Data{}
		f.SetLanePositionSource(fixedLanePosition(lane.Pack(3, 9)))

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, f, tx, 100)
		require.NoError(t, err)
		require.Zero(t, f.spendCalls)
		require.Equal(t, 1, f.laneSpendCalls)
		require.Equal(t, lane.Pack(3, 9), f.laneSpendPos)
	})

	t.Run("a named position is the one the spend records", func(t *testing.T) {
		f := &laneSpenderStore{}
		f.createMeta = &meta.Data{}
		f.SetLanePositionSource(fixedLanePosition(lane.Pack(3, 9)))

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, f, tx, 100, WithLanePosition(lane.Pack(5, 7)))
		require.NoError(t, err)
		require.Zero(t, f.spendCalls)
		require.Equal(t, 1, f.laneSpendCalls)
		require.Equal(t, lane.Pack(5, 7), f.laneSpendPos, "the caller's position, not one from the source")
	})

	t.Run("spend only with a named position records it and takes nothing", func(t *testing.T) {
		f := &laneSpenderStore{}
		source := &countedLanePosition{position: lane.Pack(3, 9)}
		f.SetLanePositionSource(source)

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, f, tx, 100, WithSpendOnly(), WithLanePosition(lane.Pack(6, 4)))
		require.NoError(t, err)
		require.Zero(t, f.spendCalls)
		require.Equal(t, 1, f.laneSpendCalls)
		require.Equal(t, lane.Pack(6, 4), f.laneSpendPos, "the record's position, which the caller already wrote")
		require.Zero(t, source.calls, "a spend-only call takes no position")
		require.Zero(t, f.createCalls)
	})

	t.Run("spend only with an invalid named position spends nothing", func(t *testing.T) {
		f := &laneSpenderStore{}

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, f, tx, 100, WithSpendOnly(), WithLanePosition(1<<56))
		require.ErrorIs(t, err, errors.ErrInvalidArgument)
		require.Zero(t, f.spendCalls)
		require.Zero(t, f.laneSpendCalls)
	})

	t.Run("spend only with the checkpoint marker records it", func(t *testing.T) {
		f := &laneSpenderStore{}

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, f, tx, 100, WithSpendOnly(), WithLanePosition(lane.CheckpointSpender))
		require.NoError(t, err)
		require.Equal(t, 1, f.laneSpendCalls)
		require.Equal(t, lane.CheckpointSpender, f.laneSpendPos)
	})

	t.Run("a create cannot carry the checkpoint marker", func(t *testing.T) {
		f := &laneSpenderStore{}
		f.createMeta = &meta.Data{}
		f.SetLanePositionSource(fixedLanePosition(lane.Pack(3, 9)))

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, f, tx, 100, WithLanePosition(lane.CheckpointSpender))
		require.ErrorIs(t, err, errors.ErrInvalidArgument)
		require.Zero(t, f.spendCalls)
		require.Zero(t, f.laneSpendCalls)
		require.Zero(t, f.createCalls)
	})

	t.Run("spend only takes no position", func(t *testing.T) {
		f := &laneSpenderStore{}
		f.SetLanePositionSource(fixedLanePosition(lane.Pack(3, 9)))

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, f, tx, 100, WithSpendOnly())
		require.NoError(t, err)
		require.Equal(t, 1, f.spendCalls)
		require.Zero(t, f.laneSpendCalls)
	})
}

// childOf builds a transaction spending vouts[i] of parents[i], one input each.
func childOf(t *testing.T, parents []chainhash.Hash, vouts []uint32) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()

	for i := range parents {
		in := &bt.Input{PreviousTxOutIndex: vouts[i]}
		require.NoError(t, in.PreviousTxIDAdd(&parents[i]))
		tx.Inputs = append(tx.Inputs, in)
	}

	return tx
}

// The parents' lane positions come out in the order subtree.TxInpoints lists the parents, which is
// the order the lane txmeta encoding and the stores' parent position columns use.
func TestParentLanePositionsFollowTxInpointsOrder(t *testing.T) {
	parents := []chainhash.Hash{{3}, {1}, {3}, {2}, {1}}
	tx := childOf(t, parents, []uint32{0, 0, 1, 0, 1})
	inputLanes := []uint64{lane.Pack(3, 1), lane.Pack(1, 1), lane.Pack(3, 1), lane.Pack(2, 1), lane.Pack(1, 1)}

	inpoints, err := subtree.NewTxInpointsFromTx(tx)
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{{3}, {1}, {2}}, inpoints.ParentTxHashes)

	require.Equal(t, []uint64{lane.Pack(3, 1), lane.Pack(1, 1), lane.Pack(2, 1)}, ParentLanePositions(tx, inputLanes))
	require.Nil(t, ParentLanePositions(tx, nil), "lane positions off")
	require.Nil(t, ParentLanePositions(tx, inputLanes[:2]), "one position per input, or none")
	require.Nil(t, ParentLanePositions(tx, []uint64{}))
	require.Nil(t, ParentLanePositions(bt.NewTx(), []uint64{}), "no inputs")

	// A wide transaction takes the set, and must give the same order.
	wide := make([]chainhash.Hash, 0, 3*parentLaneLinearMax)
	vouts := make([]uint32, 0, cap(wide))
	wideLanes := make([]uint64, 0, cap(wide))

	for i := 0; i < cap(wide); i++ {
		p := chainhash.Hash{byte(i % (parentLaneLinearMax + 3))}
		wide = append(wide, p)
		vouts = append(vouts, uint32(i)) //nolint:gosec // i is small
		wideLanes = append(wideLanes, lane.Pack(1, uint64(p[0])+1))
	}

	wideTx := childOf(t, wide, vouts)
	wideInpoints, err := subtree.NewTxInpointsFromTx(wideTx)
	require.NoError(t, err)

	want := make([]uint64, len(wideInpoints.ParentTxHashes))
	for i, p := range wideInpoints.ParentTxHashes {
		want[i] = lane.Pack(1, uint64(p[0])+1)
	}

	require.Equal(t, want, ParentLanePositions(wideTx, wideLanes))
}

// A bulk path spends parents it never read, so the child's copy of their positions comes from what
// its spends answered: whole, in parent order, or not at all.
func TestSequentialSpendAndCreateCopiesTheParentsPositionsFromItsSpends(t *testing.T) {
	parentA, parentB := chainhash.Hash{0xa}, chainhash.Hash{0xb}
	tx := childOf(t, []chainhash.Hash{parentB, parentA, parentB}, []uint32{0, 0, 1})
	posA, posB := lane.Pack(2, 5), lane.Pack(200, 7)

	answered := func(positions ...uint64) []*Spend {
		spends := make([]*Spend, len(positions))
		for i, p := range positions {
			spends[i] = &Spend{ParentLanePosition: p}
		}

		return spends
	}

	tests := []struct {
		name   string
		spends []*Spend
		lanes  bool
		opts   []CreateOption
		want   []uint64
	}{
		{name: "every parent answered", spends: answered(posB, posA, posB), lanes: true, want: []uint64{posB, posA}},
		{name: "one parent answered none", spends: answered(posB, posA, lane.None), lanes: true},
		{name: "fewer spends than inputs", spends: answered(posB, posA), lanes: true},
		{name: "a nil spend", spends: []*Spend{{ParentLanePosition: posB}, nil, {ParentLanePosition: posB}}, lanes: true},
		{name: "the caller's copy is kept", spends: answered(posB, posA, posB), lanes: true,
			opts: []CreateOption{WithParentLanePositions([]uint64{lane.Pack(9, 9), lane.Pack(9, 8)})}, want: []uint64{lane.Pack(9, 9), lane.Pack(9, 8)}},
		{name: "lane positions off", spends: answered(posB, posA, posB)},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := &laneSpenderStore{}
			f.spends = tc.spends
			f.createMeta = &meta.Data{}

			if tc.lanes {
				f.SetLanePositionSource(fixedLanePosition(lane.Pack(3, 9)))
			}

			_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, f, tx, 100, tc.opts...)
			require.NoError(t, err)
			require.Equal(t, 1, f.createCalls)
			require.Equal(t, tc.want, f.createOptions.ParentLanePositions)
		})
	}
}

// adoptingStore is a laneSpenderStore that keeps slot positions: it rewrites them and reads a
// record's own position, counting each call.
type adoptingStore struct {
	laneSpenderStore
	rewrites       [][]SlotLaneRewrite
	rewrittenTo    []uint64
	rewriteErr     error
	recordPosition uint64
	// recordOwed is the slot moves the record lists as owed, which ReadRecordLanes answers.
	recordOwed []uint32
	reads      int
	// settled are the inputs each settle removed, and settledAt the position it named.
	settled   [][]uint32
	settledAt []uint64
	// calls are the store calls in order: create, rewrite, read, settle.
	calls []string
}

func (a *adoptingStore) Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...CreateOption) (*meta.Data, error) {
	a.calls = append(a.calls, "create")

	return a.fakeSequentialStore.Create(ctx, tx, blockHeight, opts...)
}

func (a *adoptingStore) RewriteSlotLanePositions(_ context.Context, rewrites []SlotLaneRewrite) error {
	a.calls = append(a.calls, "rewrite")
	a.rewrites = append(a.rewrites, rewrites)
	a.rewrittenTo = append(a.rewrittenTo, rewrites[0].To)

	return a.rewriteErr
}

func (a *adoptingStore) ReadRecordLanes(context.Context, *chainhash.Hash) (uint64, []uint32, error) {
	a.calls = append(a.calls, "read")
	a.reads++
	return a.recordPosition, a.recordOwed, nil
}

func (a *adoptingStore) SettleSlotLaneMoves(_ context.Context, _ *chainhash.Hash, position uint64, inputs []uint32) error {
	a.calls = append(a.calls, "settle")
	a.settled = append(a.settled, inputs)
	a.settledAt = append(a.settledAt, position)

	return nil
}

// Two validators of one transaction converge on the first input's slot position: the create carries
// it, the other slots are rewritten to it, a taken proposal that differs burns as adopted, and an
// existing record's position wins. With no repeat nothing extra is sent.
func TestSequentialSpendAndCreateAdoptsTheFirstInputsLanePosition(t *testing.T) {
	proposed, other, record := lane.Pack(7, 41_000), lane.Pack(13, 600), lane.Pack(21, 77)

	fresh := func() *Spend { return &Spend{} }
	held := func(position uint64) *Spend { return &Spend{SlotLaneHeld: true, SlotLanePosition: position} }

	newStore := func(t *testing.T, spends ...*Spend) *adoptingStore {
		t.Helper()

		a := &adoptingStore{}
		a.spends = spends
		a.createMeta = &meta.Data{}

		for i, sp := range spends {
			sp.SpendingData = spend.NewSpendingData(&chainhash.Hash{9}, i)
		}
		a.SetLanePositionSource(fixedLanePosition(proposed))
		a.NameLaneBurns("adopttest")

		return a
	}

	tx := childOf(t, []chainhash.Hash{{1}, {2}}, []uint32{0, 0})

	t.Run("happy path: no rewrite, no read, no burn", func(t *testing.T) {
		a := newStore(t, fresh(), fresh())
		burned := burnCount("adopttest", LaneBurnAdopted, CallerUnknown)

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100)
		require.NoError(t, err)
		require.Equal(t, proposed, a.createOptions.LanePosition)
		require.Nil(t, a.createOptions.SlotMovesOwed, "no race, no debt")
		require.Empty(t, a.rewrites)
		require.Zero(t, a.reads)
		require.Equal(t, 1, a.laneSpendCalls)
		require.Equal(t, 1, a.createCalls)
		require.Equal(t, burned, burnCount("adopttest", LaneBurnAdopted, CallerUnknown))
	})

	t.Run("the first input was spent by the other validator", func(t *testing.T) {
		second := fresh()
		a := newStore(t, held(other), second)
		burned := burnCount("adopttest", LaneBurnAdopted, CallerUnknown)

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100)
		require.NoError(t, err)
		require.Equal(t, other, a.createOptions.LanePosition, "the create carries the first input's slot position")
		require.Equal(t, []uint64{other}, a.rewrittenTo)
		require.Equal(t, []SlotLaneRewrite{{Spend: second, From: proposed, To: other}}, a.rewrites[0])
		require.Equal(t, &[]uint32{1}, a.createOptions.SlotMovesOwed, "the create records the move it leaves")
		require.Equal(t, []string{"create", "rewrite", "settle"}, a.calls, "the rewrite never holds the create, and its move is settled after it")
		require.Equal(t, [][]uint32{{1}}, a.settled)
		require.Equal(t, []uint64{other}, a.settledAt)
		require.Zero(t, a.reads, "the create wrote the record, so nothing is read")
		require.Equal(t, burned+1, burnCount("adopttest", LaneBurnAdopted, CallerUnknown), "the proposal burns as adopted")
	})

	t.Run("a later input was spent by the other validator", func(t *testing.T) {
		second := held(other)
		a := newStore(t, fresh(), second)

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100)
		require.NoError(t, err)
		require.Equal(t, proposed, a.createOptions.LanePosition, "this validator's own position")
		require.Equal(t, []SlotLaneRewrite{{Spend: second, From: other, To: proposed}}, a.rewrites[0])
		require.Equal(t, []uint64{proposed}, a.rewrittenTo)
		require.Equal(t, &[]uint32{1}, a.createOptions.SlotMovesOwed)
	})

	t.Run("a retry after a timed-out create adopts its own earlier spends", func(t *testing.T) {
		a := newStore(t, held(other), held(other))

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100)
		require.NoError(t, err)
		require.Equal(t, other, a.createOptions.LanePosition)
		require.Empty(t, a.rewrites, "every slot already agrees")
		require.Nil(t, a.createOptions.SlotMovesOwed, "nothing to move, nothing owed")
	})

	t.Run("a failed rewrite still creates with the adopted position", func(t *testing.T) {
		a := newStore(t, held(other), fresh())
		a.rewriteErr = errors.NewStorageError("down")

		_, spends, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100)
		require.NoError(t, err, "a missed slot keeps its old position; the spends never wait without a record")
		require.Len(t, spends, 2)
		require.Equal(t, 1, a.createCalls)
		require.Equal(t, other, a.createOptions.LanePosition)
		require.Zero(t, a.unspendCalls)
		require.Equal(t, []string{"create", "rewrite"}, a.calls, "a failed move stays owed on the record")
	})

	t.Run("a failed record follow still answers exists", func(t *testing.T) {
		a := newStore(t, held(other), fresh())
		a.createErr = errors.NewTxExistsError("exists")
		a.recordPosition = record
		a.rewriteErr = errors.NewStorageError("down")

		_, spends, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100)
		require.ErrorIs(t, err, errors.ErrTxExists, "callers decide on ErrTxExists")
		require.Len(t, spends, 2)
	})

	t.Run("a spend-only call moves a repeat's slot to the record's position", func(t *testing.T) {
		recordOwn := lane.Pack(5, 5)
		repeat, first := held(other), fresh()
		a := newStore(t, first, repeat)

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100, WithSpendOnly(), WithLanePosition(recordOwn))
		require.NoError(t, err)
		require.Zero(t, a.createCalls)
		require.Equal(t, []uint64{recordOwn}, a.rewrittenTo)
		require.Equal(t, []SlotLaneRewrite{{Spend: repeat, From: other, To: recordOwn}}, a.rewrites[0])
	})

	t.Run("a spend-only call with fresh spends or the checkpoint marker rewrites nothing", func(t *testing.T) {
		a := newStore(t, fresh(), fresh())

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100, WithSpendOnly(), WithLanePosition(lane.Pack(5, 5)))
		require.NoError(t, err)

		b := newStore(t, held(other))
		_, _, err = SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, b, tx, 100, WithSpendOnly(), WithLanePosition(lane.CheckpointSpender))
		require.NoError(t, err)

		require.Empty(t, a.rewrites)
		require.Empty(t, b.rewrites)
	})

	t.Run("an existing record's position wins", func(t *testing.T) {
		a := newStore(t, held(other), fresh())
		a.createErr = errors.NewTxExistsError("exists")
		a.recordPosition = record

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100)
		require.ErrorIs(t, err, errors.ErrTxExists)
		require.Equal(t, []string{"create", "read", "rewrite"}, a.calls)
		require.Equal(t, []uint64{record}, a.rewrittenTo)
		require.Equal(t, []SlotLaneRewrite{{Spend: a.spends[0], From: other, To: record}, {Spend: a.spends[1], From: proposed, To: record}}, a.rewrites[0],
			"every slot follows the record, from what it holds")
	})

	// A record whose creator died before its moves lists them; a later validation repays those its
	// repeats answered, and leaves the rest for one that can.
	t.Run("an existing record's owed moves are settled once its slots follow", func(t *testing.T) {
		a := newStore(t, held(other), fresh())
		a.createErr = errors.NewTxExistsError("exists")
		a.recordPosition = record
		a.recordOwed = []uint32{0, 1}

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100)
		require.ErrorIs(t, err, errors.ErrTxExists)
		require.Equal(t, []string{"create", "read", "rewrite", "settle"}, a.calls)
		require.Equal(t, [][]uint32{{0}}, a.settled, "only the input whose repeat answered its slot")
		require.Equal(t, []uint64{record}, a.settledAt)

		b := newStore(t, held(record), held(record))
		b.createErr = errors.NewTxExistsError("exists")
		b.recordPosition = record
		b.recordOwed = []uint32{1}

		_, _, err = SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, b, tx, 100)
		require.ErrorIs(t, err, errors.ErrTxExists)
		require.Equal(t, []string{"create", "read", "settle"}, b.calls, "a slot already moved is settled with nothing to send")
		require.Equal(t, [][]uint32{{1}}, b.settled)

		c := newStore(t, held(other), held(other))
		c.createErr = errors.NewTxExistsError("exists")
		c.recordPosition = record
		c.recordOwed = []uint32{0, 1}
		c.rewriteErr = errors.NewStorageError("down")

		_, _, err = SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, c, tx, 100)
		require.ErrorIs(t, err, errors.ErrTxExists)
		require.Equal(t, []string{"create", "read", "rewrite"}, c.calls, "a failed move settles nothing")
	})

	// A taken proposal the spends carried into the parents' slots never goes back for reuse, adopted
	// or kept: a fresh slot holds it until the slots follow the record, and for good if that fails.
	for _, tc := range []struct {
		name     string
		spends   []*Spend
		returned []uint64
	}{
		{name: "an adopted proposal is not returned when the record exists", spends: []*Spend{held(other), fresh()}},
		{name: "a kept proposal is not returned when the record exists", spends: []*Spend{fresh(), fresh()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := newStore(t, tc.spends...)
			src := &returningSource{position: proposed}
			a.SetLanePositionSource(src)
			a.createErr = MarkLanePositionUnwritten(errors.NewTxExistsError("exists"))

			_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100)
			require.ErrorIs(t, err, errors.ErrTxExists)
			require.Equal(t, tc.returned, src.returned)
		})
	}

	t.Run("a create whose outcome is unknown moves nothing", func(t *testing.T) {
		a := newStore(t, held(other), fresh())
		a.createErr = context.DeadlineExceeded

		_, spends, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Len(t, spends, 2, "the create may still commit")
		require.Equal(t, []string{"create"}, a.calls, "a retry repeats the spends and moves the slots then")
	})

	t.Run("an existing record that agrees is not rewritten", func(t *testing.T) {
		a := newStore(t, held(other), fresh())
		a.createErr = errors.NewTxExistsError("exists")
		a.recordPosition = other

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100)
		require.ErrorIs(t, err, errors.ErrTxExists)
		require.Equal(t, 1, a.reads)
		require.Equal(t, []uint64{other}, a.rewrittenTo)
	})

	t.Run("an existing record after fresh spends wins too", func(t *testing.T) {
		a := newStore(t, fresh(), fresh())
		a.createErr = errors.NewTxExistsError("exists")
		a.recordPosition = record

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100)
		require.ErrorIs(t, err, errors.ErrTxExists)
		require.Equal(t, 1, a.reads, "a record written without spending first, as a list's first wave writes")
		require.Equal(t, []uint64{record}, a.rewrittenTo)
	})

	t.Run("a pinned position stays", func(t *testing.T) {
		pinned := lane.Pack(5, 5)
		a := newStore(t, held(other), fresh())

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100, WithLanePosition(pinned))
		require.NoError(t, err)
		require.Equal(t, pinned, a.createOptions.LanePosition)
		require.Empty(t, a.rewrites)
	})

	t.Run("a named proposal adopts", func(t *testing.T) {
		a := newStore(t, held(other), fresh())

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, a, tx, 100, WithProposedLanePosition(lane.Pack(5, 5)))
		require.NoError(t, err)
		require.Equal(t, other, a.createOptions.LanePosition)
		require.True(t, a.createOptions.ProposedLanePosition)
		require.Equal(t, []uint64{other}, a.rewrittenTo)
	})

	t.Run("a store that cannot rewrite still creates", func(t *testing.T) {
		l := &laneSpenderStore{}
		l.spends = []*Spend{held(other), fresh()}
		l.createMeta = &meta.Data{}
		l.SetLanePositionSource(fixedLanePosition(proposed))

		_, _, err := SequentialSpendAndCreate(context.Background(), ulogger.TestLogger{}, l, tx, 100)
		require.NoError(t, err)
		require.Equal(t, 1, l.createCalls)
		require.Equal(t, other, l.createOptions.LanePosition)

		require.Error(t, FollowRecordLanePosition(context.Background(), l, []*Spend{held(other)}, proposed))
		require.NoError(t, FollowRecordLanePosition(context.Background(), l, []*Spend{held(other)}, lane.None), "no record position, nothing to follow")
	})
}

// budgetStore is a store with a connection-permit retry budget.
type budgetStore struct {
	MockUtxostore
	budget time.Duration
}

func (s *budgetStore) PermitRetryBudget() time.Duration { return s.budget }

// A settle or a release the validator runs under its transaction's lock retries a call the client
// refused for a connection permit only within the store's budget, found through a decorator.
func TestWithPermitRetryBudget(t *testing.T) {
	cases := []struct {
		name  string
		store Store
		want  time.Duration
	}{
		{name: "a store with a budget", store: &budgetStore{budget: 30 * time.Second}, want: 30 * time.Second},
		{name: "a decorator over a store with a budget", store: &unwrappingStore{inner: &budgetStore{budget: 30 * time.Second}}, want: 30 * time.Second},
		{name: "a store with none retries nothing", store: &MockUtxostore{}, want: 0},
		{name: "a negative budget retries nothing", store: &budgetStore{budget: -time.Second}, want: 0},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := time.Now()
			until, ok := PermitRetryUntil(WithPermitRetryBudget(context.Background(), tc.store))
			after := time.Now()

			require.True(t, ok)
			require.False(t, until.Before(before.Add(tc.want)))
			require.False(t, until.After(after.Add(tc.want)))
		})
	}

	_, ok := PermitRetryUntil(context.Background())
	require.False(t, ok, "a context nobody bounded carries no bound")
}
