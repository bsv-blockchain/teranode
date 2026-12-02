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
