package utxoset

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/stretchr/testify/require"
)

// stuckChain is the main chain the stuck-flag tests set: on or off for every block.
type stuckChain struct {
	mu sync.Mutex
	on bool
}

func (c *stuckChain) set(on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.on = on
}

func (c *stuckChain) CheckBlockIsInCurrentChain(context.Context, []uint32) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.on, nil
}

// raceJudge judges with inner, then once runs after between the judgement and the clear, waiting up
// to two seconds for it: a writer the clear's row locks hold back finishes after the clear.
type raceJudge struct {
	inner utxo.StuckFlagJudge
	after func()
	once  sync.Once
}

func (j *raceJudge) MinedOnMainChain(ctx context.Context, state *utxo.StuckFlagState) (bool, string, error) {
	mined, reason, err := j.inner.MinedOnMainChain(ctx, state)

	j.once.Do(func() {
		finished := make(chan struct{})

		go func() {
			j.after()
			close(finished)
		}()

		select {
		case <-finished:
		case <-time.After(2 * time.Second):
		}
	})

	return mined, reason, err
}

func (j *raceJudge) Basis() string { return j.inner.Basis() }

// Stamping deletes a mined transaction's identity row, so a lock of it reaches only its UTXO rows. A
// stuck lock there is cleared, and a coinbase move-back's lock written while the clear holds those
// rows waits for it and survives.
func TestStuckLockClearOnAStampedTransaction(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newUncheckpointedStore(t)

	tx := mkTx(t, 2, 5_000)
	hash := *tx.TxIDChainHash()

	_, err := s.Create(ctx, tx, 99)
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)

	stampThrough(t, s, ctx, 0, map[uint32]uint32{100: 7})
	require.Equal(t, 0, countWhere(t, s, ctx, `SELECT count(*) FROM tx_ident WHERE txid = $1`, hash[:]), "pre-condition: stamped")

	locked := func() bool {
		t.Helper()

		data, getErr := s.Get(ctx, &hash)
		require.NoError(t, getErr)

		return data.Locked
	}

	chain := &stuckChain{on: true}
	opts := utxo.StuckFlagOptions{Caller: "test"}

	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{hash}, true))
	require.True(t, locked())

	res, err := utxo.CheckAndClearStuckFlags(ctx, s, utxo.BlockIDJudge{Chain: chain}, hash, opts)
	require.NoError(t, err)
	require.Len(t, res.Cleared, 1)
	require.False(t, locked())

	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{hash}, true))

	lockErr := make(chan error, 1)
	judge := &raceJudge{inner: utxo.BlockIDJudge{Chain: chain}, after: func() {
		chain.set(false)

		lockErr <- s.SetLocked(ctx, []chainhash.Hash{hash}, true)
	}}

	_, err = utxo.CheckAndClearStuckFlags(ctx, s, judge, hash, opts)
	require.NoError(t, err)
	require.NoError(t, <-lockErr)
	require.True(t, locked(), "the move-back's lock must not be undone")
}

// A clear holds one connection at a time, so it finishes on a pool of one.
func TestStuckLockClearOnAOneConnectionPool(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, _ := newSmallPoolStore(t, 1)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	tx := mkTx(t, 1, 5_000)
	hash := *tx.TxIDChainHash()

	_, err := s.Create(ctx, tx, 99)
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(tx), utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 100, OnLongestChain: true})
	require.NoError(t, err)
	require.NoError(t, s.SetLocked(ctx, []chainhash.Hash{hash}, true))

	res, err := utxo.CheckAndClearStuckFlags(ctx, s, utxo.BlockIDJudge{Chain: &stuckChain{on: true}}, hash, utxo.StuckFlagOptions{Caller: "test"})
	require.NoError(t, err)
	require.Len(t, res.Cleared, 1)
}
