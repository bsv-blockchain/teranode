package aerospike

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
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
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// stuckChain is the main chain the stuck-flag tests judge against: the block IDs on it.
type stuckChain map[uint32]bool

func (c stuckChain) CheckBlockIsInCurrentChain(_ context.Context, blockIDs []uint32) (bool, error) {
	for _, id := range blockIDs {
		if c[id] {
			return true, nil
		}
	}

	return false, nil
}

// stuckRows is the lane index the rows judgement reads: the positions mined on the main chain.
type stuckRows map[uint64]bool

func (r stuckRows) MinedOnMainChain(pos uint64) (bool, string) {
	return r[pos], utxo.StuckFlagNotMined
}

// hookJudge judges with inner and runs after once, after judgement number at: by default the second,
// the one the clear makes under the creation lock, so after runs between it and the writes.
type hookJudge struct {
	inner utxo.StuckFlagJudge
	after func()
	at    int
	calls int
}

func (j *hookJudge) MinedOnMainChain(ctx context.Context, state *utxo.StuckFlagState) (bool, string, error) {
	mined, reason, err := j.inner.MinedOnMainChain(ctx, state)

	at := j.at
	if at == 0 {
		at = 2
	}

	j.calls++
	if j.calls == at && j.after != nil {
		j.after()
	}

	return mined, reason, err
}

func (j *hookJudge) Basis() string { return j.inner.Basis() }

type failingExistsBlobStore struct{ blob.Store }

func (s failingExistsBlobStore) Exists(context.Context, []byte, fileformat.FileType, ...options.FileOption) (bool, error) {
	return false, context.DeadlineExceeded
}

// stuckChild spends one output of parent.
func stuckChild(t *testing.T, parent *bt.Tx, vout uint32) *bt.Tx {
	t.Helper()

	out := parent.Outputs[vout]

	child := bt.NewTx()
	require.NoError(t, child.From(parent.TxIDChainHash().String(), vout, out.LockingScript.String(), out.Satoshis))
	child.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00})
	require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", out.Satoshis-100))

	return child
}

// TestClearStuckFlags pins the Aerospike clear on a transaction of three records (batch size 4, ten
// outputs: the master holds 0-3, page 1 holds 4-7, page 2 holds 8-9) mined in block 7.
func TestClearStuckFlags(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	const (
		blockID     = 7
		createdAt   = 100
		spendHeight = createdAt + 1_000 // the parent spends the zero hash, so it matures as a coinbase
	)

	type fixture struct {
		ctx    context.Context
		store  *Store
		client *uaerospike.Client
		parent *bt.Tx
		hash   chainhash.Hash
		chain  stuckChain
	}

	setFlag := func(t *testing.T, f *fixture, idx uint32, bin string, value interface{}) {
		t.Helper()
		require.NoError(t, f.client.PutBins(nil, recordKey(t, f.store, &f.hash, idx), aerospike.NewBin(bin, value)))
	}

	flags := func(t *testing.T, f *fixture, idx uint32) (locked, creating bool) {
		t.Helper()

		rec, err := f.client.Get(nil, recordKey(t, f.store, &f.hash, idx))
		require.NoError(t, err)

		return binIsTrue(rec.Bins[fields.Locked.String()]), binIsTrue(rec.Bins[fields.Creating.String()])
	}

	spend := func(t *testing.T, f *fixture, vout uint32, ignoreLocked bool) error {
		t.Helper()

		_, err := f.store.Spend(f.ctx, stuckChild(t, f.parent, vout), spendHeight, utxo.IgnoreFlags{IgnoreLocked: ignoreLocked})

		return err
	}

	check := func(t *testing.T, f *fixture, judge utxo.StuckFlagJudge) *utxo.StuckFlagResult {
		t.Helper()

		res, err := utxo.CheckAndClearStuckFlags(f.ctx, f.store, judge, f.hash, utxo.StuckFlagOptions{Caller: "test"})
		require.NoError(t, err)

		return res
	}

	indexes := func(records []utxo.StuckFlagRecord) []uint32 {
		out := make([]uint32, 0, len(records))
		for _, r := range records {
			out = append(out, r.Index)
		}

		return out
	}

	// probeLogs is the store logger of the row whose raw-data probe fails, set before the store starts.
	probeLogs := &warnCapture{}

	cases := []struct {
		name string
		run  func(t *testing.T, f *fixture)
		// logs, when set, is the store's logger from its creation.
		logs *warnCapture
	}{
		{
			// A create killed after clearCreatingFlag cleared page 1, then mined: page 2 and the master
			// refuse every spend, block validation's too, until the check clears them.
			name: "create killed after its first page cleared",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 2, fields.Creating.String(), true)
				setFlag(t, f, 0, fields.Creating.String(), true)

				require.ErrorIs(t, spend(t, f, 9, true), errors.ErrTxCreating, "a block spend of page 2")
				require.ErrorIs(t, spend(t, f, 0, true), errors.ErrTxCreating, "a block spend of the master")

				master, err := f.client.Get(nil, recordKey(t, f.store, &f.hash, 0), fields.LanePosition.String())
				require.NoError(t, err)
				require.NotContains(t, master.Bins, fields.LanePosition.String(), "the master holds no lane position")

				res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
				require.Empty(t, res.Refusal)
				require.Equal(t, []uint32{2, 0}, indexes(res.Cleared), "pages first, the master last")
				require.True(t, res.Cleared[0].Creating)

				page, err := f.client.Get(nil, recordKey(t, f.store, &f.hash, 2), fields.LanePosition.String())
				require.NoError(t, err)
				require.NotContains(t, page.Bins, fields.LanePosition.String(), "the cleared page takes no lane position")

				require.NoError(t, spend(t, f, 9, false), "the mempool spends page 2")
				require.NoError(t, spend(t, f, 0, true), "a block spends the master")
			},
		},
		{
			// The callers' path on the same create: a spend refused CREATING names its parent, a check
			// at shadow writes nothing, and at lanes the check clears and the spend goes through.
			name: "a refused spend's parent checked by its caller",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 2, fields.Creating.String(), true)
				setFlag(t, f, 0, fields.Creating.String(), true)

				spends, err := f.store.Spend(f.ctx, stuckChild(t, f.parent, 9), spendHeight, utxo.IgnoreFlags{IgnoreLocked: true})
				require.ErrorIs(t, err, errors.ErrTxCreating, "a block spend of page 2")

				parents := utxo.RefusedSpendParents(spends)
				require.Equal(t, []chainhash.Hash{f.hash}, parents)

				check := utxo.RefusedSpendCheck{Store: f.store, Step: settings.LaneMigrationShadow, Judge: utxo.BlockIDJudge{Chain: f.chain}, Caller: "test"}
				require.False(t, check.Check(f.ctx, ulogger.TestLogger{}, parents), "shadow never retries")

				_, creating := flags(t, f, 2)
				require.True(t, creating, "shadow writes nothing")

				check.Step = settings.LaneMigrationLanes
				require.True(t, check.Check(f.ctx, ulogger.TestLogger{}, parents))

				require.NoError(t, spend(t, f, 9, true), "the block spends page 2 again")
				require.NoError(t, spend(t, f, 0, false), "the mempool spends the master")
			},
		},
		{
			// A page gets its lane position from the write that clears its creating, so the clear of a
			// stuck page writes the master's.
			name: "a page whose creating is cleared takes the master's lane position",
			run: func(t *testing.T, f *fixture) {
				position := int(lane.ToSigned(lane.Pack(3, 9)))
				setFlag(t, f, 0, fields.LanePosition.String(), position)
				setFlag(t, f, 2, fields.Creating.String(), true)
				setFlag(t, f, 0, fields.Creating.String(), true)

				res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
				require.Equal(t, []uint32{2, 0}, indexes(res.Cleared))

				page, err := f.client.Get(nil, recordKey(t, f.store, &f.hash, 2), fields.LanePosition.String())
				require.NoError(t, err)
				require.Equal(t, position, page.Bins[fields.LanePosition.String()])
			},
		},
		{
			name: "page locked under an unlocked master",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 1, fields.Locked.String(), true)
				require.ErrorIs(t, spend(t, f, 5, false), errors.ErrTxLocked)

				res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
				require.Equal(t, []uint32{1}, indexes(res.Cleared))
				require.True(t, res.Cleared[0].Locked)
				require.False(t, res.Cleared[0].Creating)

				require.NoError(t, spend(t, f, 5, false))
			},
		},
		{
			name: "page stays locked when only the master is unmined after judgement",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 1, fields.Locked.String(), true)

				judge := &hookJudge{inner: utxo.BlockIDJudge{Chain: f.chain}, after: func() {
					_, err := f.store.SetMinedMulti(f.ctx, []*chainhash.Hash{&f.hash}, utxo.MinedBlockInfo{
						BlockID: blockID, BlockHeight: createdAt, UnsetMined: true,
					})
					require.NoError(t, err)
				}}

				res := check(t, f, judge)
				require.Equal(t, utxo.StuckFlagNotMined, res.Refusal)
				require.Empty(t, res.Cleared)

				locked, _ := flags(t, f, 1)
				require.True(t, locked)
				require.ErrorIs(t, spend(t, f, 5, false), errors.ErrTxLocked)
			},
		},
		{
			name: "page stays locked when a locked master is unmined after judgement",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 0, fields.Locked.String(), true)
				setFlag(t, f, 1, fields.Locked.String(), true)

				judge := &hookJudge{inner: utxo.BlockIDJudge{Chain: f.chain}, after: func() {
					_, err := f.store.SetMinedMulti(f.ctx, []*chainhash.Hash{&f.hash}, utxo.MinedBlockInfo{
						BlockID: blockID, BlockHeight: createdAt, UnsetMined: true,
					})
					require.NoError(t, err)
				}}

				res := check(t, f, judge)
				require.Equal(t, utxo.StuckFlagNotMined, res.Refusal)
				require.Empty(t, res.Cleared)

				locked, _ := flags(t, f, 1)
				require.True(t, locked)
			},
		},
		{
			name: "not mined on the main chain is left alone",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 1, fields.Locked.String(), true)
				setFlag(t, f, 0, fields.Creating.String(), true)
				f.chain[blockID] = false

				judge := &hookJudge{inner: utxo.BlockIDJudge{Chain: f.chain}, at: 1, after: func() {
					held, err := f.store.creationLockHeld(f.hash)
					require.NoError(t, err)
					require.False(t, held, "a transaction the check refuses never takes the creation lock")
				}}

				res := check(t, f, judge)
				require.Equal(t, utxo.StuckFlagNotMined, res.Refusal)
				require.Empty(t, res.Cleared)

				locked, _ := flags(t, f, 1)
				_, creating := flags(t, f, 0)
				require.True(t, locked)
				require.True(t, creating)
			},
		},
		{
			// The creating flag of a create-first attempt keeps its outputs from being spent while its
			// inputs may be unspent, so a mined block list does not make it a stuck flag.
			name: "a create-first attempt that has not ended is left alone",
			run: func(t *testing.T, f *fixture) {
				for name, bins := range map[string][]*aerospike.Bin{
					"creating with an attempt token": {aerospike.NewBin(fields.Attempt.String(), []byte{7})},
					"rolling back":                   {aerospike.NewBin(fields.RollingBack.String(), true)},
				} {
					setFlag(t, f, 0, fields.Creating.String(), true)
					require.NoError(t, f.client.PutBins(nil, recordKey(t, f.store, &f.hash, 0), bins...), name)

					res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
					require.Equal(t, utxo.StuckFlagCreateFirst, res.Refusal, name)
					require.Empty(t, res.Cleared, name)

					_, creating := flags(t, f, 0)
					require.True(t, creating, name)
					require.ErrorIs(t, spend(t, f, 0, true), errors.ErrTxCreating, "%s: its outputs stay unspendable", name)

					state, fence, err := f.store.readStuckFlags(f.ctx, f.hash, false)
					require.NoError(t, err, name)
					require.True(t, state.CreateFirst, name)

					err = f.store.clearStuckRecord(f.hash, state.Records[0], time.Now().Add(time.Minute), fence, state.LanePosition)
					require.ErrorAs(t, err, new(*utxo.StuckFlagsChangedError), "%s: the master's write is fenced too", name)

					setFlag(t, f, 0, fields.Attempt.String(), nil)
					setFlag(t, f, 0, fields.RollingBack.String(), nil)
				}
			},
		},
		{
			name: "creation lock held",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 0, fields.Creating.String(), true)

				lockKey, token, err := f.store.acquireLock(&f.hash, 3)
				require.NoError(t, err)

				readOnly, err := utxo.CheckAndClearStuckFlags(f.ctx, f.store, utxo.BlockIDJudge{Chain: f.chain}, f.hash, utxo.StuckFlagOptions{Caller: "test", CheckOnly: true})
				require.NoError(t, err)
				require.Equal(t, utxo.StuckFlagCreationLockHeld, readOnly.Refusal, "a check-only run reads the lock too")

				res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
				require.Equal(t, utxo.StuckFlagCreationLockHeld, res.Refusal)

				require.NoError(t, f.store.releaseLock(lockKey, token))

				res = check(t, f, utxo.BlockIDJudge{Chain: f.chain})
				require.Equal(t, []uint32{0}, indexes(res.Cleared))
			},
		},
		{
			name: "missing page and raw data are reported, not refused",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 1, fields.Creating.String(), true)
				setFlag(t, f, 0, fields.Creating.String(), true)

				_, err := f.client.Delete(nil, recordKey(t, f.store, &f.hash, 2))
				require.NoError(t, err)

				for _, fileType := range []fileformat.FileType{fileformat.FileTypeTx, fileformat.FileTypeOutputs} {
					_ = f.store.externalStore.Del(f.ctx, f.hash[:], fileType)
				}

				res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
				require.Empty(t, res.Refusal)
				require.Equal(t, []uint32{1, 0}, indexes(res.Cleared))
				require.ElementsMatch(t, []string{utxo.StuckFlagMissingPage, utxo.StuckFlagMissingRawData}, res.Warnings)

				_, err = f.client.Get(nil, recordKey(t, f.store, &f.hash, 2))
				require.True(t, err.Matches(types.KEY_NOT_FOUND_ERROR), "the missing page stays missing")
			},
		},
		{
			// A write between the read and the clear moves the record's generation, so the clear fails
			// and the check reads and judges again.
			name: "lock written between the check and the clear",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 1, fields.Locked.String(), true)

				judge := &hookJudge{inner: utxo.BlockIDJudge{Chain: f.chain}, after: func() {
					setFlag(t, f, 1, fields.Locked.String(), true)
				}}

				res := check(t, f, judge)
				require.Equal(t, 4, judge.calls, "each attempt judges before and under the lock, and the changed record is judged again")
				require.Equal(t, []uint32{1}, indexes(res.Cleared))
			},
		},
		{
			// The move-back takes the block off the main chain, then locks the transaction. The clear
			// judged before the move fails on the changed records, and the fresh judgement refuses.
			name: "coinbase move-back racing the clear",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 2, fields.Locked.String(), true)

				judge := &hookJudge{inner: utxo.BlockIDJudge{Chain: f.chain}, after: func() {
					f.chain[blockID] = false
					require.NoError(t, f.store.SetLocked(f.ctx, []chainhash.Hash{f.hash}, true))
				}}

				res := check(t, f, judge)
				require.Equal(t, utxo.StuckFlagNotMined, res.Refusal)

				for idx := uint32(0); idx <= 2; idx++ {
					locked, _ := flags(t, f, idx)
					require.True(t, locked, "record %d keeps the move-back's lock", idx)
				}
			},
		},
		{
			// Page 2 is written, then the master changes and the fresh judgement refuses: the page
			// stays cleared and is reported, and the master keeps its flag.
			name: "page cleared before the master changed",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 2, fields.Locked.String(), true)
				setFlag(t, f, 0, fields.Creating.String(), true)

				judge := &hookJudge{inner: utxo.BlockIDJudge{Chain: f.chain}, after: func() {
					f.chain[blockID] = false
					setFlag(t, f, 0, fields.Creating.String(), true)
				}}

				res := check(t, f, judge)
				require.Equal(t, utxo.StuckFlagNotMined, res.Refusal)
				require.Equal(t, []uint32{2}, indexes(res.Cleared))

				locked, _ := flags(t, f, 2)
				_, creating := flags(t, f, 0)
				require.False(t, locked)
				require.True(t, creating)
			},
		},
		{
			// The clear holds the creation lock from its judgement to its last write, so a create that
			// starts meanwhile is refused, and the lock is free again once the clear is done.
			name: "a create cannot start while the clear holds the creation lock",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 0, fields.Creating.String(), true)

				var createErr error

				judge := &hookJudge{inner: utxo.BlockIDJudge{Chain: f.chain}, after: func() {
					_, _, createErr = f.store.acquireLock(&f.hash, 3)
				}}

				res := check(t, f, judge)
				require.Equal(t, []uint32{0}, indexes(res.Cleared))
				require.ErrorIs(t, createErr, errors.ErrTxExists)

				held, err := f.store.creationLockHeld(f.hash)
				require.NoError(t, err)
				require.False(t, held, "the clear releases its lock")
			},
		},
		{
			// A clear that would write too close to its creation lock's expiry stops, writes nothing,
			// and releases the lock.
			name: "the clear stops before its creation lock expires",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 0, fields.Creating.String(), true)

				margin := stuckFlagLockMargin
				stuckFlagLockMargin = time.Hour

				defer func() { stuckFlagLockMargin = margin }()

				_, err := utxo.CheckAndClearStuckFlags(f.ctx, f.store, utxo.BlockIDJudge{Chain: f.chain}, f.hash, utxo.StuckFlagOptions{Caller: "test"})
				require.ErrorContains(t, err, "the creation lock expires")

				_, creating := flags(t, f, 0)
				require.True(t, creating)

				held, err := f.store.creationLockHeld(f.hash)
				require.NoError(t, err)
				require.False(t, held)

				// A page's clear stops at its master recheck, which has only the time before the margin.
				setFlag(t, f, 0, fields.Creating.String(), nil)
				setFlag(t, f, 1, fields.Locked.String(), true)

				_, err = utxo.CheckAndClearStuckFlags(f.ctx, f.store, utxo.BlockIDJudge{Chain: f.chain}, f.hash, utxo.StuckFlagOptions{Caller: "test"})
				require.ErrorContains(t, err, "no time left to recheck the master")

				locked, _ := flags(t, f, 1)
				require.True(t, locked)
			},
		},
		{
			// Each write's total timeout ends by the lock's expiry, and a lock already expired is refused.
			name: "a write's timeout ends by the creation lock's expiry",
			run: func(t *testing.T, f *fixture) {
				record := utxo.StuckFlagRecord{Index: 0, Creating: true}

				policy, err := f.store.stuckRecordWritePolicy(f.hash, record, time.Now().Add(time.Hour))
				require.NoError(t, err)
				require.Zero(t, policy.MaxRetries, "a retry of a write that landed would read as changed")
				require.Positive(t, policy.TotalTimeout)
				require.LessOrEqual(t, policy.TotalTimeout, time.Hour)

				policy, err = f.store.stuckRecordWritePolicy(f.hash, record, time.Now().Add(50*time.Millisecond))
				require.NoError(t, err)
				require.Positive(t, policy.TotalTimeout)
				require.LessOrEqual(t, policy.TotalTimeout, 50*time.Millisecond)

				_, err = f.store.stuckRecordWritePolicy(f.hash, record, time.Now().Add(-time.Second))
				require.ErrorContains(t, err, "the creation lock expired")

				// The master's recheck before a page write keeps to the lock's expiry and the caller's deadline.
				read, err := f.store.stuckMasterRecheckPolicy(f.ctx, f.hash, nil, time.Now().Add(50*time.Millisecond))
				require.NoError(t, err)
				require.Positive(t, read.TotalTimeout)
				require.LessOrEqual(t, read.TotalTimeout, 50*time.Millisecond)

				shortCtx, cancelShort := context.WithTimeout(f.ctx, 30*time.Millisecond)
				defer cancelShort()

				read, err = f.store.stuckMasterRecheckPolicy(shortCtx, f.hash, nil, time.Now().Add(time.Hour))
				require.NoError(t, err)
				require.Positive(t, read.TotalTimeout)
				require.LessOrEqual(t, read.TotalTimeout, 30*time.Millisecond)

				_, err = f.store.stuckMasterRecheckPolicy(f.ctx, f.hash, nil, time.Now().Add(-time.Second))
				require.ErrorContains(t, err, "no time left to recheck the master")

				// A configured timeout of zero or less means none, so it becomes the time left too.
				require.Equal(t, 5*time.Second, boundedWriteTimeout(0, 5*time.Second))
				require.Equal(t, 5*time.Second, boundedWriteTimeout(-time.Second, 5*time.Second))
				require.Equal(t, 5*time.Second, boundedWriteTimeout(time.Minute, 5*time.Second))
				require.Equal(t, time.Second, boundedWriteTimeout(time.Second, 5*time.Second))
			},
		},
		{
			// A master recheck that returns after the margin has begun leaves the page locked.
			name: "a page stays locked when its master recheck ends inside the margin",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 1, fields.Locked.String(), true)

				margin, ttl := stuckFlagLockMargin, stuckFlagLockTTL
				stuckFlagLockMargin, stuckFlagLockTTL = time.Second, func(int) uint32 { return 3 }

				defer func() { stuckFlagLockMargin, stuckFlagLockTTL = margin, ttl }()

				f.store.stuckFlagRecheckFn = func(policy *aerospike.BasePolicy, key *aerospike.Key, bins ...string) (*aerospike.Record, aerospike.Error) {
					time.Sleep(2500 * time.Millisecond)

					return f.client.Get(nil, key, bins...)
				}

				_, err := utxo.CheckAndClearStuckFlags(f.ctx, f.store, utxo.BlockIDJudge{Chain: f.chain}, f.hash, utxo.StuckFlagOptions{Caller: "test"})
				require.ErrorContains(t, err, "the creation lock expires before record 1")

				locked, _ := flags(t, f, 1)
				require.True(t, locked)
			},
		},
		{
			// The clear's write uses the capped policy: with a one-second lock and no margin, its total
			// timeout is at most a second, below the default write timeout.
			name: "the clear's write is bounded by the creation lock",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 0, fields.Creating.String(), true)

				margin, ttl := stuckFlagLockMargin, stuckFlagLockTTL
				stuckFlagLockMargin, stuckFlagLockTTL = 0, func(int) uint32 { return 1 }

				defer func() { stuckFlagLockMargin, stuckFlagLockTTL = margin, ttl }()

				var timeouts []time.Duration

				f.store.stuckFlagOperateFn = func(policy *aerospike.WritePolicy, key *aerospike.Key, ops ...*aerospike.Operation) (*aerospike.Record, aerospike.Error) {
					timeouts = append(timeouts, policy.TotalTimeout)

					return f.client.Operate(policy, key, ops...)
				}

				res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
				require.Equal(t, []uint32{0}, indexes(res.Cleared))
				require.Len(t, timeouts, 1)
				require.Positive(t, timeouts[0])
				require.LessOrEqual(t, timeouts[0], time.Second)
			},
		},
		{
			// A single-record create takes no creation lock. Deleted and created again unmined during the
			// judgement, the record is back at generation 1, so only the block list tells it apart.
			name: "a single-record transaction re-created at the same generation keeps its lock",
			run: func(t *testing.T, f *fixture) {
				single := txWithOutputs(t, 2)
				singleHash := *single.TxIDChainHash()

				_, err := f.store.Create(f.ctx, single, createdAt, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: createdAt, OnLongestChain: true}), utxo.WithLocked(true))
				require.NoError(t, err)

				generation := func() uint32 {
					key, keyErr := aerospike.NewKey(f.store.namespace, f.store.setName, uaerospike.CalculateKeySourceInternal(&singleHash, 0))
					require.NoError(t, keyErr)

					header, getErr := f.client.GetHeader(nil, key)
					require.NoError(t, getErr)

					return header.Generation
				}

				require.Equal(t, uint32(1), generation())

				judge := &hookJudge{inner: utxo.BlockIDJudge{Chain: f.chain}, after: func() {
					require.NoError(t, f.store.Delete(f.ctx, &singleHash))

					_, createErr := f.store.Create(f.ctx, single, createdAt, utxo.WithLocked(true))
					require.NoError(t, createErr)
					require.Equal(t, uint32(1), generation(), "pre-condition: the same generation as the record judged")
				}}

				res, err := utxo.CheckAndClearStuckFlags(f.ctx, f.store, judge, singleHash, utxo.StuckFlagOptions{Caller: "test"})
				require.NoError(t, err)
				require.Equal(t, utxo.StuckFlagNotMined, res.Refusal)

				meta, err := f.store.Get(f.ctx, &singleHash, fields.Locked)
				require.NoError(t, err)
				require.True(t, meta.Locked)
			},
		},
		{
			// A create that takes the creation lock after the first read, before the clear's own lock,
			// makes the clear refuse as held; nothing is written.
			name: "a create that takes the creation lock first refuses the clear",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 0, fields.Creating.String(), true)

				f.store.lockPutFn = func(policy *aerospike.WritePolicy, key *aerospike.Key, bins ...*aerospike.Bin) aerospike.Error {
					require.NoError(t, f.client.PutBins(policy, key, bins...), "the create takes the lock")

					return f.client.PutBins(policy, key, bins...)
				}

				res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
				require.Equal(t, utxo.StuckFlagCreationLockHeld, res.Refusal)
				require.Empty(t, res.Cleared)

				_, creating := flags(t, f, 0)
				require.True(t, creating)
			},
		},
		{
			name: "a transaction the store does not hold is not found",
			run: func(t *testing.T, f *fixture) {
				res, err := utxo.CheckAndClearStuckFlags(f.ctx, f.store, utxo.BlockIDJudge{Chain: f.chain}, chainhash.Hash{0xee}, utxo.StuckFlagOptions{Caller: "test"})
				require.NoError(t, err)
				require.Equal(t, utxo.StuckFlagNotFound, res.Refusal)
			},
		},
		{
			// A page deleted between the read and its write is not written back: the write fails as
			// changed, and the fresh read reports the page missing.
			name: "a record deleted between the check and the clear is not written again",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 1, fields.Locked.String(), true)

				deleted := false

				f.store.stuckFlagOperateFn = func(policy *aerospike.WritePolicy, key *aerospike.Key, ops ...*aerospike.Operation) (*aerospike.Record, aerospike.Error) {
					if !deleted {
						deleted = true

						_, err := f.client.Delete(nil, key)
						require.NoError(t, err)
					}

					return f.client.Operate(policy, key, ops...)
				}

				res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
				require.Empty(t, res.Refusal)
				require.Empty(t, res.Cleared)
				require.Equal(t, []string{utxo.StuckFlagMissingPage}, res.Warnings)

				_, err := f.client.Get(nil, recordKey(t, f.store, &f.hash, 1))
				require.True(t, err.Matches(types.KEY_NOT_FOUND_ERROR), "the deleted page stays deleted")
			},
		},
		{
			name: "a write the server fails is an error, not a change",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 0, fields.Locked.String(), true)

				f.store.stuckFlagOperateFn = func(*aerospike.WritePolicy, *aerospike.Key, ...*aerospike.Operation) (*aerospike.Record, aerospike.Error) {
					return nil, aerospike.ErrTimeout
				}

				_, err := utxo.CheckAndClearStuckFlags(f.ctx, f.store, utxo.BlockIDJudge{Chain: f.chain}, f.hash, utxo.StuckFlagOptions{Caller: "test"})
				require.ErrorIs(t, err, errors.ErrStorageError)
			},
		},
		{
			// The lock the clear holds lasts as long as its stop rule assumes: the TTL for all three
			// records, not for none.
			name: "the clear's creation lock lasts for every record",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 0, fields.Locked.String(), true)

				lockKey, err := aerospike.NewKey(f.store.namespace, f.store.setName, calculateLockKey(&f.hash))
				require.NoError(t, err)

				var ttl uint32

				f.store.stuckFlagOperateFn = func(policy *aerospike.WritePolicy, key *aerospike.Key, ops ...*aerospike.Operation) (*aerospike.Record, aerospike.Error) {
					header, getErr := f.client.GetHeader(nil, lockKey)
					require.NoError(t, getErr)

					ttl = header.Expiration

					return f.client.Operate(policy, key, ops...)
				}

				res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
				require.Equal(t, []uint32{0}, indexes(res.Cleared))
				require.GreaterOrEqual(t, ttl, calculateLockTTL(3)-2)
			},
		},
		{
			// Only a creating master needs the page count; a locked one without it is cleared.
			name: "a locked master without a page count is cleared",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 0, fields.Locked.String(), true)
				setFlag(t, f, 0, fields.TotalExtraRecs.String(), nil)

				res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
				require.Equal(t, []uint32{0}, indexes(res.Cleared))
			},
		},
		{
			// Raw data is missing only when the blob store has neither file.
			name: "raw data in either file is not missing",
			run: func(t *testing.T, f *fixture) {
				fileTypes := []fileformat.FileType{fileformat.FileTypeTx, fileformat.FileTypeOutputs}

				for _, kept := range fileTypes {
					for _, fileType := range fileTypes {
						_ = f.store.externalStore.Del(f.ctx, f.hash[:], fileType)
					}

					require.NoError(t, f.store.externalStore.Set(f.ctx, f.hash[:], kept, []byte{0x01}))

					res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
					require.NotContains(t, res.Warnings, utxo.StuckFlagMissingRawData, kept)
				}
			},
		},
		{
			name: "a failed raw data probe does not prevent clearing a mined parent",
			logs: probeLogs,
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 1, fields.Locked.String(), true)
				f.store.externalStore = failingExistsBlobStore{Store: f.store.externalStore}

				res := check(t, f, utxo.BlockIDJudge{Chain: f.chain})
				require.Empty(t, res.Refusal)
				require.Equal(t, []uint32{1}, indexes(res.Cleared))
				require.NotContains(t, res.Warnings, utxo.StuckFlagMissingRawData)
				require.True(t, slices.ContainsFunc(probeLogs.Lines(), func(line string) bool {
					return strings.Contains(line, "raw data diagnostic failed")
				}), "the failed probe is logged")
				require.NoError(t, spend(t, f, 5, false))
			},
		},
		{
			// At rows, the judgement reads the lane position. Deleted and created again at another
			// position, unmined there, the record keeps its lock though its generation is the same.
			name: "a transaction re-created at another lane position keeps its lock",
			run: func(t *testing.T, f *fixture) {
				single := txWithOutputs(t, 2)
				singleHash := *single.TxIDChainHash()

				masterKey, keyErr := aerospike.NewKey(f.store.namespace, f.store.setName, uaerospike.CalculateKeySourceInternal(&singleHash, 0))
				require.NoError(t, keyErr)

				createAt := func(position int) uint32 {
					_, createErr := f.store.Create(f.ctx, single, createdAt, utxo.WithLocked(true))
					require.NoError(t, createErr)
					require.NoError(t, f.client.PutBins(nil, masterKey, aerospike.NewBin(fields.LanePosition.String(), position)))

					header, getErr := f.client.GetHeader(nil, masterKey)
					require.NoError(t, getErr)

					return header.Generation
				}

				generation := createAt(1001)

				judge := &hookJudge{inner: utxo.RowJudge{Rows: stuckRows{lane.FromSigned(1001): true}}, after: func() {
					require.NoError(t, f.store.Delete(f.ctx, &singleHash))
					require.Equal(t, generation, createAt(2002), "pre-condition: the same generation as the record judged")
				}}

				res, err := utxo.CheckAndClearStuckFlags(f.ctx, f.store, judge, singleHash, utxo.StuckFlagOptions{Caller: "test"})
				require.NoError(t, err)
				require.Equal(t, utxo.StuckFlagNotMined, res.Refusal)

				meta, err := f.store.Get(f.ctx, &singleHash, fields.Locked)
				require.NoError(t, err)
				require.True(t, meta.Locked)

				// At a mined position the same judgement clears it.
				require.NoError(t, f.client.PutBins(nil, masterKey, aerospike.NewBin(fields.LanePosition.String(), 1001)))

				res, err = utxo.CheckAndClearStuckFlags(f.ctx, f.store, utxo.RowJudge{Rows: stuckRows{lane.FromSigned(1001): true}}, singleHash, utxo.StuckFlagOptions{Caller: "test"})
				require.NoError(t, err)
				require.Equal(t, []uint32{0}, indexes(res.Cleared))
			},
		},
		{
			name: "creating master without a page count fails",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 0, fields.Creating.String(), true)
				setFlag(t, f, 0, fields.TotalExtraRecs.String(), nil)

				_, err := utxo.CheckAndClearStuckFlags(f.ctx, f.store, utxo.BlockIDJudge{Chain: f.chain}, f.hash, utxo.StuckFlagOptions{Caller: "test"})
				require.ErrorIs(t, err, errors.ErrStorageError)
				require.ErrorContains(t, err, "creating but no extra record count")
			},
		},
		{
			name: "creating master with a negative page count fails",
			run: func(t *testing.T, f *fixture) {
				setFlag(t, f, 0, fields.Creating.String(), true)
				setFlag(t, f, 0, fields.TotalExtraRecs.String(), -1)

				_, err := utxo.CheckAndClearStuckFlags(f.ctx, f.store, utxo.BlockIDJudge{Chain: f.chain}, f.hash, utxo.StuckFlagOptions{Caller: "test"})
				require.ErrorIs(t, err, errors.ErrStorageError)
				require.ErrorContains(t, err, "negative extra record count")
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			var (
				store  *Store
				client *uaerospike.Client
			)
			if tc.logs != nil {
				// As setupStoreForLockTest, with the row's logger in place before the store starts.
				store, client = newSharedTestStore(t, tc.logs, test.CreateBaseTestSettings(t), "&externalStore=file://./data/external&block_retention=100")
			} else {
				store, client = setupStoreForLockTest(t)
			}
			store.utxoBatchSize = 4

			parent := txWithOutputs(t, 10)
			_, err := store.Create(ctx, parent, createdAt)
			require.NoError(t, err)

			hash := *parent.TxIDChainHash()

			_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{&hash}, utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: createdAt, OnLongestChain: true})
			require.NoError(t, err)

			tc.run(t, &fixture{ctx: ctx, store: store, client: client, parent: parent, hash: hash, chain: stuckChain{blockID: true}})
		})
	}
}
