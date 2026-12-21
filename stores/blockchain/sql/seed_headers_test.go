package sql

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/jellydator/ttlcache/v3"
	"github.com/stretchr/testify/require"
)

// seedHeadersCaseTimeout bounds each StoreSeedHeaders case, so a hang fails it by name.
const seedHeadersCaseTimeout = 3 * time.Minute

// seedHeaderOptions are the options the seeder's header pass stores every block with.
func seedHeaderOptions() []options.StoreBlockOption {
	return []options.StoreBlockOption{options.WithMinedSet(true), options.WithSubtreesSet(true), options.WithPersistedAt()}
}

// runSeedHeaderTests runs fn against SQLite and PostgreSQL. newStore opens a store of its own each
// time, with BIP113 on from height 0 and BIP34 on from height 1, so a wrong median time or coinbase
// height shows.
func runSeedHeaderTests(t *testing.T, name string, fn func(t *testing.T, ctx context.Context, newStore func() *SQL)) {
	t.Helper()

	configure := func(tSettings *settings.Settings) {
		params := *tSettings.ChainCfgParams
		params.BIP0034Height = 1
		tSettings.ChainCfgParams = &params
	}

	t.Run(name+"/sqlite", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), seedHeadersCaseTimeout)
		defer cancel()

		fn(t, ctx, func() *SQL { return newMTPTestStoreAt(t, "sqlitememory:///", configure) })
	})

	t.Run(name+"/postgres", func(t *testing.T) {
		if testing.Short() {
			t.Skip("skipping postgres-backed test in -short mode")
		}

		ctx, cancel := context.WithTimeout(t.Context(), seedHeadersCaseTimeout)
		defer cancel()

		fn(t, ctx, func() *SQL {
			connStr, teardown, err := postgres.SetupTestPostgresContainer()
			if err != nil {
				t.Skipf("PostgreSQL container not available: %v", err)
			}

			t.Cleanup(func() { _ = teardown() })

			return newMTPTestStoreAt(t, connStr, configure)
		})
	})
}

// seedHeaderBlock is a block at height on prev whose coinbase pushes coinbaseHeight, in the minimal
// encoding BIP34 needs (heights up to 255).
func seedHeaderBlock(t *testing.T, height, coinbaseHeight uint32, prev *chainhash.Hash, timestamp uint32) *model.Block {
	t.Helper()

	block := makeMTPTestBlock(t, height, prev, timestamp)

	var script []byte

	switch {
	case coinbaseHeight <= 16:
		script = []byte{byte(0x50 + coinbaseHeight)}
	case coinbaseHeight < 128:
		script = []byte{1, byte(coinbaseHeight)}
	default:
		script = []byte{2, byte(coinbaseHeight), byte(coinbaseHeight >> 8)}
	}

	block.CoinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes(script)
	block.Header.HashMerkleRoot = block.CoinbaseTx.TxIDChainHash()

	return block
}

// seedHeaderChain builds blocks at heights 1 to count on the store's genesis block. Timestamps jump
// about, so a median taken over the wrong blocks differs from the right one. shift moves every
// timestamp, which makes a second chain of other hashes. wrongCoinbaseAt, when not 0, is a height
// whose coinbase pushes another height.
func seedHeaderChain(t *testing.T, ctx context.Context, s *SQL, count, shift, wrongCoinbaseAt uint32) []*model.Block {
	t.Helper()

	genesis, _, err := s.GetBestBlockHeader(ctx)
	require.NoError(t, err)

	chain := make([]*model.Block, 0, count)
	prev := genesis.Hash()

	for height := uint32(1); height <= count; height++ {
		coinbaseHeight := height
		if height == wrongCoinbaseAt {
			coinbaseHeight = height + 1
		}

		block := seedHeaderBlock(t, height, coinbaseHeight, prev, 1_600_000_000+shift+(height*37)%101)
		chain = append(chain, block)
		prev = block.Hash()
	}

	return chain
}

// burnBlockIDs spends n block IDs the way the seeder test fixture does, so a block's ID differs from its height.
func burnBlockIDs(t *testing.T, ctx context.Context, s *SQL, n int) {
	t.Helper()

	for i := range n {
		_, err := s.AssignBlockID(ctx, &chainhash.Hash{0xAB, byte(i)})
		require.NoError(t, err)
	}

	_, err := s.ClearBlockIDReservations(ctx)
	require.NoError(t, err)
}

// dumpSeedBlocks is every row of blocks, by id, with every column but the insertion time. The two
// time columns the options set are shown as whether they are set.
func dumpSeedBlocks(t *testing.T, ctx context.Context, s *SQL) []string {
	t.Helper()

	rows, err := s.db.QueryContext(ctx, `
		SELECT id, parent_id, version, hash, previous_hash, merkle_root, block_time, n_bits, nonce, height, chain_work,
			tx_count, size_in_bytes, subtree_count, subtrees, coinbase_tx, invalid, mined_set, subtrees_set, peer_id,
			persisted_at IS NOT NULL, processed_at IS NOT NULL, median_time_past, coinbase_bump, on_main_chain, mined_set_gen
		FROM blocks ORDER BY id`)
	require.NoError(t, err)

	defer rows.Close()

	columns, err := rows.Columns()
	require.NoError(t, err)

	var out []string

	for rows.Next() {
		values := make([]any, len(columns))
		pointers := make([]any, len(columns))

		for i := range values {
			pointers[i] = &values[i]
		}

		require.NoError(t, rows.Scan(pointers...))

		out = append(out, fmt.Sprint(values...))
	}

	require.NoError(t, rows.Err())

	return out
}

// requireMedians checks the median time past saved for every block of chain from height 11 on
// against the median of the 11 timestamps before it, taken here from the chain itself.
func requireMedians(t *testing.T, ctx context.Context, s *SQL, chain []*model.Block) {
	t.Helper()

	genesis, err := s.GetBlockByID(ctx, 0)
	require.NoError(t, err)

	timestamps := append([]uint32{genesis.Header.Timestamp}, make([]uint32, len(chain))...)
	for i, block := range chain {
		timestamps[i+1] = block.Header.Timestamp
	}

	for height := 11; height < len(timestamps); height++ {
		window := append([]uint32(nil), timestamps[height-11:height]...)
		sort.Slice(window, func(i, j int) bool { return window[i] < window[j] })

		_, meta, err := s.GetBlockHeader(ctx, chain[height-1].Hash())
		require.NoError(t, err)
		require.Equal(t, window[5], meta.MedianTimePast, "median time past of height %d", height)
	}
}

// storeSeedRun stores blocks through StoreSeedHeaders, batch blocks at a time, and requires each call to store.
func storeSeedRun(t *testing.T, ctx context.Context, s *SQL, blocks []*model.Block, batch int) {
	t.Helper()

	for start := 0; start < len(blocks); start += batch {
		stored, err := s.StoreSeedHeaders(ctx, blocks[start:min(start+batch, len(blocks))], "headers", seedHeaderOptions()...)
		require.NoError(t, err)
		require.True(t, stored, "the run from block %d is stored", start)
	}
}

func storeBlocksOneByOne(t *testing.T, ctx context.Context, s *SQL, blocks []*model.Block) {
	t.Helper()

	for _, block := range blocks {
		_, _, err := s.StoreBlock(ctx, block, "headers", seedHeaderOptions()...)
		require.NoError(t, err)
	}
}

func blockRowCount(t *testing.T, s *SQL) int {
	t.Helper()

	return countRows(t, s, `SELECT COUNT(*) FROM blocks`)
}

// A chain stored in runs of 15 blocks has the rows StoreBlock gives the same chain stored one block
// at a time, the median times included, with the block IDs not matching the heights.
func TestStoreSeedHeadersWritesWhatStoreBlockWrites(t *testing.T) {
	runSeedHeaderTests(t, "same rows", func(t *testing.T, ctx context.Context, newStore func() *SQL) {
		single, batched := newStore(), newStore()
		chain := seedHeaderChain(t, ctx, single, 60, 0, 0)

		burnBlockIDs(t, ctx, single, 5)
		burnBlockIDs(t, ctx, batched, 5)

		storeBlocksOneByOne(t, ctx, single, chain)
		storeSeedRun(t, ctx, batched, chain, 15)

		require.Equal(t, dumpSeedBlocks(t, ctx, single), dumpSeedBlocks(t, ctx, batched))
		requireMedians(t, ctx, batched, chain)

		_, meta, err := batched.GetBlockHeader(ctx, chain[0].Hash())
		require.NoError(t, err)
		require.NotEqual(t, uint32(1), meta.ID, "a block's ID is not its height")
	})
}

// After runs, the best block is the last one stored, a middle block is on the current chain, and a
// block stored by StoreBlock in between, and runs after it, have the right medians.
func TestStoreSeedHeadersLeavesTheStoreUsable(t *testing.T) {
	runSeedHeaderTests(t, "usable", func(t *testing.T, ctx context.Context, newStore func() *SQL) {
		s := newStore()
		chain := seedHeaderChain(t, ctx, s, 40, 0, 0)

		burnBlockIDs(t, ctx, s, 5)

		storeSeedRun(t, ctx, s, chain[:20], 10)

		best, bestMeta, err := s.GetBestBlockHeader(ctx)
		require.NoError(t, err)
		require.Equal(t, chain[19].Hash(), best.Hash())
		require.EqualValues(t, bestMeta.ID, s.maxBlockID.Load(), "the chain check knows the run's last block")

		_, meta, err := s.GetBlockHeader(ctx, chain[9].Hash())
		require.NoError(t, err)

		inChain, err := s.CheckBlockIsInCurrentChain(ctx, []uint32{meta.ID})
		require.NoError(t, err)
		require.True(t, inChain)

		storeBlocksOneByOne(t, ctx, s, chain[20:25])
		storeSeedRun(t, ctx, s, chain[25:], 10)

		best, _, err = s.GetBestBlockHeader(ctx)
		require.NoError(t, err)
		require.Equal(t, chain[39].Hash(), best.Hash())
		requireMedians(t, ctx, s, chain)
	})
}

// A run that cannot be stored this way is answered false and writes nothing, and the options a run
// cannot take are an error.
func TestStoreSeedHeadersRefusesWhatItCannotStore(t *testing.T) {
	tests := []struct {
		name string
		// run builds the run to store from the chain, with chain[:3] stored by StoreBlock first.
		run     func(t *testing.T, ctx context.Context, s *SQL, chain []*model.Block) []*model.Block
		opts    []options.StoreBlockOption
		wantErr string
	}{
		{
			name: "a gap in the run",
			run: func(_ *testing.T, _ context.Context, _ *SQL, chain []*model.Block) []*model.Block {
				return []*model.Block{chain[3], chain[5]}
			},
		},
		{
			name: "a run that starts above the best block",
			run: func(_ *testing.T, _ context.Context, _ *SQL, chain []*model.Block) []*model.Block {
				return chain[4:8]
			},
		},
		{
			name: "a run that starts on a side branch",
			run: func(t *testing.T, ctx context.Context, s *SQL, chain []*model.Block) []*model.Block {
				return []*model.Block{seedHeaderBlock(t, 3, 3, chain[1].Hash(), 1_500_000_000)}
			},
		},
		{
			name: "a hash with a reservation in memory and in the table",
			run: func(t *testing.T, ctx context.Context, s *SQL, chain []*model.Block) []*model.Block {
				_, err := s.AssignBlockID(ctx, chain[5].Hash())
				require.NoError(t, err)

				return chain[3:8]
			},
		},
		{
			name: "a hash with a reservation in the table only",
			run: func(t *testing.T, ctx context.Context, s *SQL, chain []*model.Block) []*model.Block {
				_, err := s.AssignBlockID(ctx, chain[5].Hash())
				require.NoError(t, err)

				s.blockIDReservations.DeleteAll()

				return chain[3:8]
			},
		},
		{
			name:    "a block ID in the options",
			run:     func(_ *testing.T, _ context.Context, _ *SQL, chain []*model.Block) []*model.Block { return chain[3:6] },
			opts:    []options.StoreBlockOption{options.WithID(9)},
			wantErr: "no block ID",
		},
		{
			name:    "the invalid option",
			run:     func(_ *testing.T, _ context.Context, _ *SQL, chain []*model.Block) []*model.Block { return chain[3:6] },
			opts:    []options.StoreBlockOption{options.WithInvalid(true)},
			wantErr: "no invalid option",
		},
	}

	for _, test := range tests {
		runSeedHeaderTests(t, test.name, func(t *testing.T, ctx context.Context, newStore func() *SQL) {
			s := newStore()
			chain := seedHeaderChain(t, ctx, s, 10, 0, 0)
			storeBlocksOneByOne(t, ctx, s, chain[:3])

			run := test.run(t, ctx, s, chain)
			before := dumpSeedBlocks(t, ctx, s)

			stored, err := s.StoreSeedHeaders(ctx, run, "headers", append(seedHeaderOptions(), test.opts...)...)

			if test.wantErr != "" {
				require.ErrorContains(t, err, test.wantErr)
			} else {
				require.NoError(t, err)
			}

			require.False(t, stored)
			require.Equal(t, before, dumpSeedBlocks(t, ctx, s), "nothing is written")
		})
	}
}

// Blocks already stored are left out of a run, so a run that restarts over a stored prefix stores
// the rest, and a run that is stored already is answered true and writes nothing.
func TestStoreSeedHeadersSkipsStoredBlocks(t *testing.T) {
	runSeedHeaderTests(t, "stored prefix", func(t *testing.T, ctx context.Context, newStore func() *SQL) {
		s := newStore()
		chain := seedHeaderChain(t, ctx, s, 25, 0, 0)

		burnBlockIDs(t, ctx, s, 5)
		storeSeedRun(t, ctx, s, chain[:7], 7)

		// The hook runs inside the call, after the commit. A forked-set node must hold the rebuild guard
		// there, and a reservation another caller made meanwhile must not outlive the stored block.
		last := *chain[24].Hash()
		hooks, guards := 0, int32(0)
		s.storedHook = func() {
			hooks++
			guards = s.mainChainRebuilding.Load()
			s.blockIDReservations.Set(last, 999, ttlcache.DefaultTTL)
		}
		s.useInMemoryChainCheck = true

		storeSeedRun(t, ctx, s, chain, 25)

		s.useInMemoryChainCheck = false

		require.Equal(t, 26, blockRowCount(t, s))
		require.Equal(t, 1, hooks, "one write for the run")
		require.EqualValues(t, 1, guards, "the guard is held during the run")
		require.Zero(t, s.mainChainRebuilding.Load(), "and released after it")
		require.Nil(t, s.blockIDReservations.Get(last))

		storeSeedRun(t, ctx, s, chain[:25], 25)
		require.Equal(t, 26, blockRowCount(t, s))
		require.Equal(t, 1, hooks, "a stored run writes nothing")

		requireMedians(t, ctx, s, chain)
	})
}

// A block that fails the run leaves none of the run stored, and the same IDs given again to another
// chain, as SQLite does after a rollback, carry that chain's own median times.
func TestStoreSeedHeadersFailureLeavesNothing(t *testing.T) {
	runSeedHeaderTests(t, "failure", func(t *testing.T, ctx context.Context, newStore func() *SQL) {
		s := newStore()
		bad := seedHeaderChain(t, ctx, s, 30, 500, 18)
		good := seedHeaderChain(t, ctx, s, 30, 0, 0)

		burnBlockIDs(t, ctx, s, 5)

		before := dumpSeedBlocks(t, ctx, s)

		stored, err := s.StoreSeedHeaders(ctx, bad, "headers", seedHeaderOptions()...)
		require.ErrorContains(t, err, "coinbase transaction height")
		require.False(t, stored)
		require.Equal(t, before, dumpSeedBlocks(t, ctx, s), "no block of the run is stored")

		storeSeedRun(t, ctx, s, good, 30)
		requireMedians(t, ctx, s, good)
	})
}
