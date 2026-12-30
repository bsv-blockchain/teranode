package sql

import (
	"context"
	"net/url"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSQLGetBlockByHeight(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)

	t.Run("block 0 - genesis block", func(t *testing.T) {
		storeURL, err := url.Parse("sqlitememory:///")
		require.NoError(t, err)

		s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
		require.NoError(t, err)

		block, err := s.GetBlockByHeight(context.Background(), 0)
		require.NoError(t, err)

		assertRegtestGenesis(t, block.Header)

		// block
		assert.Equal(t, uint64(1), block.TransactionCount)
		assert.Len(t, block.Subtrees, 0)
	})

	t.Run("blocks ", func(t *testing.T) {
		storeURL, err := url.Parse("sqlitememory:///")
		require.NoError(t, err)

		s, err := New(ulogger.TestLogger{}, storeURL, tSettings)
		require.NoError(t, err)

		id, _, err := s.StoreBlock(context.Background(), block1, "")
		require.NoError(t, err)

		block1.ID = uint32(id) //nolint:gosec

		id, _, err = s.StoreBlock(context.Background(), block2, "")
		require.NoError(t, err)

		block2.ID = uint32(id) //nolint:gosec

		block, err := s.GetBlockByHeight(context.Background(), 1)
		require.NoError(t, err)

		assert.Equal(t, block1.String(), block.String())

		block, err = s.GetBlockByHeight(context.Background(), 2)
		require.NoError(t, err)

		assert.Equal(t, block2.String(), block.String())
	})
}

// A row fetch that fails part way ends rows.Next() like the last row does. Every list read must
// report it, and must not cache the rows it had already read.
func TestBlockReads_AFailedRowFetchIsAStoreFault(t *testing.T) {
	hasLen := func(want int) func(t *testing.T, result any) {
		return func(t *testing.T, result any) {
			t.Helper()
			require.Len(t, result, want)
		}
	}

	for _, tc := range []struct {
		name    string
		match   string
		prepare func(t *testing.T, ctx context.Context, store *SQL)
		call    func(ctx context.Context, store *SQL) (any, error)
		check   func(t *testing.T, result any)
	}{
		{
			name:  "GetBlockHeaderIDs",
			match: "b.height > $1 - $2",
			call: func(ctx context.Context, store *SQL) (any, error) {
				return store.GetBlockHeaderIDs(ctx, block3.Hash(), 10)
			},
			check: hasLen(4),
		},
		{
			name:  "GetBlockGraphData",
			match: "ORDER BY 1 ASC",
			call: func(ctx context.Context, store *SQL) (any, error) {
				return store.GetBlockGraphData(ctx, 0)
			},
			check: func(t *testing.T, result any) {
				t.Helper()

				data, ok := result.(*model.BlockDataPoints)
				require.True(t, ok)
				require.Len(t, data.DataPoints, 2)
			},
		},
		{
			name:  "GetSuitableBlock",
			match: "block_chain AS",
			call: func(ctx context.Context, store *SQL) (any, error) {
				return store.GetSuitableBlock(ctx, block3.Hash())
			},
			check: func(t *testing.T, result any) {
				t.Helper()

				suitable, ok := result.(*model.SuitableBlock)
				require.True(t, ok)
				require.Equal(t, block2.Hash().CloneBytes(), suitable.Hash)
			},
		},
		{
			name:  "GetBlocksSubtreesNotSet",
			match: "subtrees_set = false",
			call: func(ctx context.Context, store *SQL) (any, error) {
				return store.GetBlocksSubtreesNotSet(ctx)
			},
			check: hasLen(3),
		},
		{
			name:  "GetBlocksMinedNotSet",
			match: "mined_set = false",
			prepare: func(t *testing.T, ctx context.Context, store *SQL) {
				t.Helper()

				for _, block := range []*model.Block{block1, block2, block3} {
					require.NoError(t, store.SetBlockSubtreesSet(ctx, block.Hash()))
				}
			},
			call: func(ctx context.Context, store *SQL) (any, error) {
				return store.GetBlocksMinedNotSet(ctx)
			},
			check: hasLen(3),
		},
		{
			name:  "GetLastNBlocks",
			match: "b.inserted_at",
			call: func(ctx context.Context, store *SQL) (any, error) {
				return store.GetLastNBlocks(ctx, 10, false, 0)
			},
			check: hasLen(4),
		},
		{
			name:  "GetLastNInvalidBlocks",
			match: "WHERE invalid = true",
			prepare: func(t *testing.T, ctx context.Context, store *SQL) {
				t.Helper()

				_, err := store.InvalidateBlock(ctx, block2.Hash())
				require.NoError(t, err)
			},
			call: func(ctx context.Context, store *SQL) (any, error) {
				return store.GetLastNInvalidBlocks(ctx, 10)
			},
			check: hasLen(2),
		},
		{
			name:  "GetBlocks",
			match: "start_block AS",
			call: func(ctx context.Context, store *SQL) (any, error) {
				return store.GetBlocks(ctx, block3.Hash(), 10)
			},
			check: hasLen(4),
		},
		{
			name:  "GetBlocksByHeight",
			match: "b.height <= $2",
			call: func(ctx context.Context, store *SQL) (any, error) {
				return store.GetBlocksByHeight(ctx, 0, 3)
			},
			check: hasLen(4),
		},
		{
			name:  "FindBlocksContainingSubtree",
			match: "instr(b.subtrees, $1)",
			call: func(ctx context.Context, store *SQL) (any, error) {
				return store.FindBlocksContainingSubtree(ctx, subtree, 0)
			},
			check: hasLen(3),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			store, fault := newFaultingStore(t)

			storeBlocks(t, store, block1, block2, block3)

			if tc.prepare != nil {
				tc.prepare(t, ctx, store)
			}

			// The second fetch fails, so one row has been read.
			fault.armFetch(tc.match, 2)

			for attempt := 1; attempt <= 2; attempt++ {
				result, err := tc.call(ctx, store)
				require.ErrorIs(t, err, errors.ErrStorageError, "attempt %d", attempt)
				require.Nil(t, result, "attempt %d", attempt)
				require.Equal(t, attempt, fault.fireCount(), "the fetch fault must have fired")
			}

			fault.disarm()

			result, err := tc.call(ctx, store)
			require.NoError(t, err)
			tc.check(t, result)
		})
	}
}

// TestGetBlockByHeight_ARowsErrorIsAStoreFault: a database error while reading
// the result ends rows.Next() exactly as an empty result does. Read as a miss, it
// reached getblockbyheight as -8 "Block height out of range" for a height the
// node may hold.
func TestGetBlockByHeight_ARowsErrorIsAStoreFault(t *testing.T) {
	t.Run("a database error while reading is a store fault", func(t *testing.T) {
		s, mock, err := createMockSQL()
		require.NoError(t, err)
		defer s.db.Close()

		mock.ExpectQuery("SELECT").WillReturnRows(
			sqlmock.NewRows([]string{"id"}).AddRow(1).RowError(0, errors.NewError("driver: bad connection")))

		_, err = s.GetBlockByHeight(context.Background(), 99)
		require.ErrorIs(t, err, errors.ErrStorageError)
		require.NotErrorIs(t, err, errors.ErrBlockNotFound)
	})

	t.Run("an empty result is still a miss", func(t *testing.T) {
		s, mock, err := createMockSQL()
		require.NoError(t, err)
		defer s.db.Close()

		mock.ExpectQuery("SELECT").WillReturnRows(sqlmock.NewRows([]string{"id"}))

		_, err = s.GetBlockByHeight(context.Background(), 99)
		require.ErrorIs(t, err, errors.ErrBlockNotFound)
	})
}
