package sql

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/usql"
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
		run  func(t *testing.T, ctx context.Context, s *SQL, chain []*model.Block) []*model.Block
		opts []options.StoreBlockOption
		// wantErr is a substring of the error; wantErrIs, when set, is the type it must have and wantErrNames the block it must name.
		wantErr      string
		wantErrIs    error
		wantErrNames func(chain []*model.Block) *model.Block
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
			name: "a block in the run that is stored already, off its chain",
			run: func(t *testing.T, ctx context.Context, s *SQL, chain []*model.Block) []*model.Block {
				// A row of the hash of chain[5] under no chain: the run cannot reach it by walking its parents.
				_, err := s.db.ExecContext(ctx, `INSERT INTO blocks (parent_id, version, hash, previous_hash, merkle_root, block_time, n_bits, nonce, height, chain_work, tx_count, size_in_bytes, subtree_count, subtrees, coinbase_tx, peer_id)
					SELECT parent_id, version, $1, previous_hash, merkle_root, block_time, n_bits, nonce, height, chain_work, tx_count, size_in_bytes, subtree_count, subtrees, coinbase_tx, peer_id FROM blocks WHERE id = 0`, chain[5].Hash()[:])
				require.NoError(t, err)

				return chain[3:8]
			},
			wantErr:      "block already exists in the database",
			wantErrIs:    errors.ErrBlockExists,
			wantErrNames: func(chain []*model.Block) *model.Block { return chain[5] },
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
			name: "a hash with a reservation in memory only",
			run: func(_ *testing.T, _ context.Context, s *SQL, chain []*model.Block) []*model.Block {
				s.blockIDReservations.Set(*chain[5].Hash(), 999, ttlcache.DefaultTTL)

				return chain[3:8]
			},
		},
		{
			name: "a best block that another node invalidated since it was cached",
			run: func(t *testing.T, ctx context.Context, s *SQL, chain []*model.Block) []*model.Block {
				id, _, err := s.getBestBlockID(ctx)
				require.NoError(t, err)

				_, err = s.db.ExecContext(ctx, `UPDATE blocks SET invalid = true WHERE id = $1`, id)
				require.NoError(t, err)

				return chain[3:8]
			},
		},
		{
			// Hashed first, so the header's hash is cached and the missing parent hash is read only here.
			name: "a block with no parent hash",
			run: func(t *testing.T, _ context.Context, _ *SQL, chain []*model.Block) []*model.Block {
				orphan := seedHeaderBlock(t, 4, 4, chain[3].Hash(), 1_500_000_400)
				orphan.Hash()
				orphan.Header.HashPrevBlock = nil

				return []*model.Block{chain[3], orphan}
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

			if test.wantErrIs != nil {
				require.ErrorIs(t, err, test.wantErrIs)
			}

			if test.wantErrNames != nil {
				require.ErrorContains(t, err, test.wantErrNames(chain).Hash().String(), "the error names the block")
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
		require.ErrorContains(t, err, bad[17].Hash().String(), "the error names the block that failed")
		require.False(t, stored)
		require.Equal(t, before, dumpSeedBlocks(t, ctx, s), "no block of the run is stored")
		require.Zero(t, s.blockTimestampCache.Len(), "the median cache holds nothing of the rolled-back run")

		storeSeedRun(t, ctx, s, good, 30)
		requireMedians(t, ctx, s, good)
	})
}

// A call waits for slowPathMu, which every write to the chain takes, and leaves it free when it returns.
func TestStoreSeedHeadersWaitsForTheSlowPathMutex(t *testing.T) {
	runSeedHeaderTests(t, "slow path mutex", func(t *testing.T, ctx context.Context, newStore func() *SQL) {
		s := newStore()
		chain := seedHeaderChain(t, ctx, s, 5, 0, 0)

		s.slowPathMu.Lock()

		done := make(chan error, 1)

		go func() {
			stored, err := s.StoreSeedHeaders(ctx, chain, "headers", seedHeaderOptions()...)
			if err == nil && !stored {
				err = errors.NewProcessingError("the run was not stored")
			}

			done <- err
		}()

		select {
		case err := <-done:
			s.slowPathMu.Unlock()
			require.Failf(t, "the call did not wait for slowPathMu", "returned %v", err)
		case <-time.After(300 * time.Millisecond):
		}

		s.slowPathMu.Unlock()

		require.NoError(t, <-done)
		require.Equal(t, 6, blockRowCount(t, s))
		require.True(t, s.slowPathMu.TryLock(), "the call left slowPathMu free")
		s.slowPathMu.Unlock()
	})
}

// Each read a run makes before its transaction that fails is the error of that read, and nothing is
// stored: a later statement that fails the same way does not stand in for it.
func TestStoreSeedHeadersStatementFailures(t *testing.T) {
	renameColumn := func(table, from, to string) func(t *testing.T, s *SQL) {
		return func(t *testing.T, s *SQL) {
			t.Helper()

			_, err := s.db.Exec(`ALTER TABLE ` + table + ` RENAME COLUMN ` + from + ` TO ` + to)
			require.NoError(t, err)
		}
	}

	renameTable := func(from, to string) func(t *testing.T, s *SQL) {
		return func(t *testing.T, s *SQL) {
			t.Helper()

			_, err := s.db.Exec(`ALTER TABLE ` + from + ` RENAME TO ` + to)
			require.NoError(t, err)
		}
	}

	for _, tc := range []struct {
		name string
		// fail makes one read fail, undo puts the schema back so the store can be read.
		fail, undo func(t *testing.T, s *SQL)
		// want is the text of the failing read's error. A typed read names itself and is a storage
		// error; the parent read's error comes back as the driver gave it.
		want                     string
		wantSQLite, wantPostgres string
		typed                    bool
	}{
		{name: "the read of the stored prefix", fail: renameColumn("blocks", "hash", "hash_gone"), undo: renameColumn("blocks", "hash_gone", "hash"), want: "failed to look up block id by hash", typed: true},
		{name: "the read of the best block", fail: renameColumn("blocks", "chain_work", "chain_work_gone"), undo: renameColumn("blocks", "chain_work_gone", "chain_work"), want: "getBestBlockID query failed", typed: true},
		{name: "the read of the reservations", fail: renameTable("block_id_reservations", "reservations_gone"), undo: renameTable("reservations_gone", "block_id_reservations"), want: "failed to look up the durable block-id reservations of a run of blocks", typed: true},
		{name: "the read of the parent", fail: renameColumn("blocks", "height", "height_gone"), undo: renameColumn("blocks", "height_gone", "height"), wantSQLite: "no such column", wantPostgres: "does not exist"},
		{name: "the read of the parent's ancestors", fail: renameColumn("blocks", "block_time", "block_time_gone"), undo: renameColumn("blocks", "block_time_gone", "block_time"), want: "failed to walk parent chain", typed: true},
	} {
		runSeedHeaderTests(t, tc.name, func(t *testing.T, ctx context.Context, newStore func() *SQL) {
			s := newStore()
			chain := seedHeaderChain(t, ctx, s, 10, 0, 0)
			storeBlocksOneByOne(t, ctx, s, chain[:3])
			s.ResetResponseCache()

			before := dumpSeedBlocks(t, ctx, s)

			tc.fail(t, s)

			want := tc.want
			if want == "" {
				want = tc.wantSQLite
				if s.engine == util.Postgres {
					want = tc.wantPostgres
				}
			}

			stored, err := s.StoreSeedHeaders(ctx, chain[3:8], "headers", seedHeaderOptions()...)
			require.ErrorContains(t, err, want)
			require.False(t, stored)

			var typed *errors.Error
			require.Equal(t, tc.typed, errors.As(err, &typed), "typed: %v", err)

			if tc.typed {
				require.ErrorIs(t, err, errors.ErrStorageError)
			}

			tc.undo(t, s)
			require.Equal(t, before, dumpSeedBlocks(t, ctx, s), "nothing is written")
		})
	}
}

// A run clears the median cache of what it was not given, reads the parent's ancestors once, and
// leaves the best block ID cache holding the run's last block.
func TestStoreSeedHeadersKeepsTheCachesRight(t *testing.T) {
	runSeedHeaderTests(t, "caches", func(t *testing.T, ctx context.Context, newStore func() *SQL) {
		s := newStore()
		chain := seedHeaderChain(t, ctx, s, 30, 0, 0)

		storeSeedRun(t, ctx, s, chain[:15], 15)

		const strayID = 999_999

		s.blockTimestampCache.Add(strayID, 0, 7)
		walks := s.parentWalkQueries.Load()

		storeSeedRun(t, ctx, s, chain[15:], 15)

		require.Nil(t, s.blockTimestampCache.Ancestors(strayID, 1), "an entry the run was not given is dropped")
		require.Equal(t, walks+1, s.parentWalkQueries.Load(), "the parent's 11 blocks are read once, and the run reads no more")

		_, meta, err := s.GetBlockHeader(ctx, chain[29].Hash())
		require.NoError(t, err)

		queries := s.bestBlockIDQueries.Load()

		id, hash, err := s.getBestBlockID(ctx)
		require.NoError(t, err)
		require.Equal(t, meta.ID, id)
		require.Equal(t, chain[29].Hash(), hash)

		if s.cacheTTL > 0 {
			require.Equal(t, queries, s.bestBlockIDQueries.Load(), "the run leaves the best block cached")
		}
	})
}

// On SQLite a store whose first block has no parent row (blocks.parent_id is NULL) takes a run from
// that block, reading as many ancestors as exist, one.
func TestStoreSeedHeadersFromABlockWithNoParentRow(t *testing.T) {
	runSeedHeaderTests(t, "no parent row", func(t *testing.T, ctx context.Context, newStore func() *SQL) {
		s := newStore()
		if s.engine == util.Postgres {
			t.Skip("blocks.parent_id is NOT NULL on Postgres, where the first block is its own parent")
		}

		chain := seedHeaderChain(t, ctx, s, 5, 0, 0)

		_, err := s.db.ExecContext(ctx, `UPDATE blocks SET parent_id = NULL WHERE id = 0`)
		require.NoError(t, err)

		storeSeedRun(t, ctx, s, chain, 5)
		require.Equal(t, 6, blockRowCount(t, s))
	})
}

// On PostgreSQL a commit that fails with a duplicate-key error leaves nothing stored, an empty median
// cache and an error naming the run's first block; a deadlock at the first insert is retried and the run stored.
func TestStoreSeedHeadersTransactionFailures(t *testing.T) {
	runSeedHeaderTests(t, "transaction failures", func(t *testing.T, ctx context.Context, newStore func() *SQL) {
		s := newStore()
		if s.engine != util.Postgres {
			t.Skip("SQLite has no constraint that is checked at commit")
		}

		chain := seedHeaderChain(t, ctx, s, 10, 0, 0)
		before := dumpSeedBlocks(t, ctx, s)

		_, err := s.db.ExecContext(ctx, `CREATE FUNCTION injected_commit_failure() RETURNS trigger AS 'BEGIN RAISE EXCEPTION ''injected commit failure'' USING ERRCODE = ''unique_violation''; END' LANGUAGE plpgsql`)
		require.NoError(t, err)

		_, err = s.db.ExecContext(ctx, `CREATE CONSTRAINT TRIGGER injected_commit_failure AFTER INSERT ON blocks DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION injected_commit_failure()`)
		require.NoError(t, err)

		stored, err := s.StoreSeedHeaders(ctx, chain[:5], "headers", seedHeaderOptions()...)
		require.ErrorIs(t, err, errors.ErrBlockExists)
		require.ErrorContains(t, err, chain[0].Hash().String(), "the error names the first block of the run")
		require.False(t, stored)
		require.Zero(t, s.blockTimestampCache.Len())

		_, err = s.db.ExecContext(ctx, `DROP TRIGGER injected_commit_failure ON blocks`)
		require.NoError(t, err)
		require.Equal(t, before, dumpSeedBlocks(t, ctx, s), "nothing is written")

		// The first insert statement raises a deadlock; the sequence is not rolled back, so it counts the retry.
		for _, q := range []string{
			`CREATE SEQUENCE block_conflicts`,
			`CREATE FUNCTION conflict_once() RETURNS trigger AS 'BEGIN IF nextval(''block_conflicts'') = 1 THEN RAISE EXCEPTION ''injected conflict'' USING ERRCODE = ''deadlock_detected''; END IF; RETURN NULL; END' LANGUAGE plpgsql`,
			`CREATE TRIGGER conflict_once BEFORE INSERT ON blocks FOR EACH STATEMENT EXECUTE FUNCTION conflict_once()`,
		} {
			_, err = s.db.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}

		// Retries are off on PostgreSQL unless postgres_retryEnabled is set.
		s.db.SetRetryConfig(usql.RetryConfig{MaxAttempts: 3, BaseDelay: time.Millisecond, Enabled: true})

		storeSeedRun(t, ctx, s, chain[:5], 5)
		require.Equal(t, 6, blockRowCount(t, s), "the run is stored")
		require.Greater(t, countRows(t, s, `SELECT last_value FROM block_conflicts`), 1, "the insert ran again after the conflict")
	})
}
