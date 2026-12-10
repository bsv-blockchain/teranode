package sql

import (
	"context"
	"database/sql"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStore_SetMinedMultiChunk_Success(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := CreateTestHashes(3)
	minedInfo := CreateTestMinedBlockInfo()

	SetupSetMinedMultiChunkMocks(mock, hashes, minedInfo)

	ctx := context.Background()
	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, 3, len(result))
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestStore_SetMinedMultiChunk_ContextCancelled_BeforeStart(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, _ := CreateMockStore(logger)

	hashes := CreateTestHashes(2)
	minedInfo := CreateTestMinedBlockInfo()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// database/sql.BeginTx checks ctx.Err() before calling driver, so no
	// mock expectations are needed — the call returns context.Canceled immediately.
	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	assert.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, result)
}

func TestStore_SetMinedMultiChunk_ContextCancelled_DuringExecution(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := CreateTestHashes(2)
	minedInfo := CreateTestMinedBlockInfo()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel() // clean up; cancellation effect is simulated by the mock error below

	// Allow BeginTx to succeed, then simulate cancellation during the first query
	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT hash FROM transactions WHERE hash IN`).
		WillReturnError(context.Canceled)
	mock.ExpectRollback()

	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	assert.Error(t, err)
	assert.Nil(t, result)
}

func TestStore_SetMinedMultiChunk_BeginTransactionError(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := CreateTestHashes(2)
	minedInfo := CreateTestMinedBlockInfo()

	mock.ExpectBegin().WillReturnError(sql.ErrConnDone)

	ctx := context.Background()
	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	assert.Error(t, err)
	assert.Equal(t, sql.ErrConnDone, err)
	assert.Nil(t, result)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestStore_SetMinedMultiChunk_CheckExistsError(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := CreateTestHashes(2)
	minedInfo := CreateTestMinedBlockInfo()

	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT hash FROM transactions WHERE hash IN`).
		WillReturnError(sql.ErrNoRows)
	mock.ExpectRollback()

	ctx := context.Background()
	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "SQL error checking transaction existence")
	assert.Nil(t, result)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestStore_SetMinedMultiChunk_InsertBlockIDsError(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := CreateTestHashes(2)
	minedInfo := CreateTestMinedBlockInfo()

	mock.ExpectBegin()
	existsRows := sqlmock.NewRows([]string{"hash"})
	for _, h := range hashes {
		existsRows.AddRow(h[:])
	}
	mock.ExpectQuery(`SELECT hash FROM transactions WHERE hash IN`).
		WillReturnRows(existsRows)
	mock.ExpectExec(`INSERT INTO block_ids`).
		WillReturnError(sql.ErrConnDone)
	mock.ExpectRollback()

	ctx := context.Background()
	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "SQL error inserting block_ids")
	assert.Nil(t, result)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestStore_SetMinedMultiChunk_UpdateError(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := CreateTestHashes(2)
	minedInfo := CreateTestMinedBlockInfo()

	mock.ExpectBegin()
	existsRows := sqlmock.NewRows([]string{"hash"})
	for _, h := range hashes {
		existsRows.AddRow(h[:])
	}
	mock.ExpectQuery(`SELECT hash FROM transactions WHERE hash IN`).
		WillReturnRows(existsRows)
	mock.ExpectExec(`INSERT INTO block_ids`).
		WillReturnResult(sqlmock.NewResult(0, int64(len(hashes))))
	mock.ExpectExec(`UPDATE transactions`).
		WillReturnError(sql.ErrTxDone)
	mock.ExpectRollback()

	ctx := context.Background()
	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "SQL error updating transactions")
	assert.Nil(t, result)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestStore_SetMinedMultiChunk_GetBlockIDsError(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := CreateTestHashes(2)
	minedInfo := CreateTestMinedBlockInfo()

	mock.ExpectBegin()
	existsRows := sqlmock.NewRows([]string{"hash"})
	for _, h := range hashes {
		existsRows.AddRow(h[:])
	}
	mock.ExpectQuery(`SELECT hash FROM transactions WHERE hash IN`).
		WillReturnRows(existsRows)
	mock.ExpectExec(`INSERT INTO block_ids`).
		WillReturnResult(sqlmock.NewResult(0, int64(len(hashes))))
	mock.ExpectExec(`UPDATE transactions`).
		WillReturnResult(sqlmock.NewResult(0, int64(len(hashes))))
	mock.ExpectQuery(`SELECT t\.hash, b\.block_id FROM transactions t`).
		WillReturnError(sql.ErrConnDone)
	mock.ExpectRollback()

	ctx := context.Background()
	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "SQL error fetching block IDs")
	assert.Nil(t, result)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestStore_SetMinedMultiChunk_CommitError(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := CreateTestHashes(2)
	minedInfo := CreateTestMinedBlockInfo()

	mock.ExpectBegin()
	existsRows := sqlmock.NewRows([]string{"hash"})
	for _, h := range hashes {
		existsRows.AddRow(h[:])
	}
	mock.ExpectQuery(`SELECT hash FROM transactions WHERE hash IN`).
		WillReturnRows(existsRows)
	mock.ExpectExec(`INSERT INTO block_ids`).
		WillReturnResult(sqlmock.NewResult(0, int64(len(hashes))))
	mock.ExpectExec(`UPDATE transactions`).
		WillReturnResult(sqlmock.NewResult(0, int64(len(hashes))))

	blockIDRows := sqlmock.NewRows([]string{"hash", "block_id"})
	for _, h := range hashes {
		blockIDRows.AddRow(h[:], uint32(minedInfo.BlockID))
	}
	mock.ExpectQuery(`SELECT t\.hash, b\.block_id FROM transactions t`).
		WillReturnRows(blockIDRows)
	mock.ExpectCommit().WillReturnError(sql.ErrTxDone)

	ctx := context.Background()
	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "SQL error committing SetMinedMulti transaction")
	assert.Nil(t, result)
	assert.NoError(t, mock.ExpectationsWereMet())
}

func TestStore_SetMinedMultiChunk_RollbackError(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := CreateTestHashes(2)
	minedInfo := CreateTestMinedBlockInfo()

	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT hash FROM transactions WHERE hash IN`).
		WillReturnError(sql.ErrConnDone)
	mock.ExpectRollback().WillReturnError(sql.ErrConnDone)

	ctx := context.Background()
	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	assert.Error(t, err)
	assert.Contains(t, err.Error(), "SQL error checking transaction existence")
	assert.Nil(t, result)
}

func TestStore_SetMinedMulti_EmptyHashes(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := []*chainhash.Hash{}
	minedInfo := CreateTestMinedBlockInfo()

	ctx := context.Background()
	result, err := store.SetMinedMulti(ctx, hashes, minedInfo)

	assert.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, 0, len(result))
	assert.NoError(t, mock.ExpectationsWereMet())
}

// TestStore_SetMinedMultiChunk_NoExistingTransactions verifies the
// SetMinedMulti postcondition (see stores/utxo/Interface.go): when !UnsetMined
// and ANY submitted hash is missing from the transactions table the store MUST
// return TxNotFoundError rather than silently dropping the hash from the
// returned map. This brings the SQL backend into parity with the Aerospike
// KEY_NOT_FOUND handling, which also marks the error as reporting only missing records.
func TestStore_SetMinedMultiChunk_NoExistingTransactions(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := CreateTestHashes(2)
	minedInfo := CreateTestMinedBlockInfo() // UnsetMined: false

	mock.ExpectBegin()
	existsRows := sqlmock.NewRows([]string{"hash"})
	mock.ExpectQuery(`SELECT hash FROM transactions WHERE hash IN`).
		WillReturnRows(existsRows)
	mock.ExpectCommit() // nothing to mark, and the missing hashes are reported after the commit

	ctx := context.Background()
	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "transaction not found")
	assert.True(t, errors.Is(err, errors.ErrTxNotFound), "must wrap ErrTxNotFound so callers can branch on it")
	require.True(t, utxo.SetMinedOnlyMissing(err), "the only failures are missing records")
	require.Empty(t, result)
	assert.NoError(t, mock.ExpectationsWereMet())
}

// TestStore_SetMinedMultiChunk_NoExistingTransactions_UnsetMined verifies the
// counterpart to the postcondition: when UnsetMined is true the store tolerates
// missing rows (the tx is already gone, so unset-mined is a no-op).
func TestStore_SetMinedMultiChunk_NoExistingTransactions_UnsetMined(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := CreateTestHashes(2)
	minedInfo := CreateTestMinedBlockInfo()
	minedInfo.UnsetMined = true

	mock.ExpectBegin()
	existsRows := sqlmock.NewRows([]string{"hash"})
	mock.ExpectQuery(`SELECT hash FROM transactions WHERE hash IN`).
		WillReturnRows(existsRows)
	mock.ExpectCommit()

	ctx := context.Background()
	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	require.NoError(t, err)
	assert.NotNil(t, result)
	assert.Equal(t, 0, len(result))
	assert.NoError(t, mock.ExpectationsWereMet())
}

// TestStore_SetMinedMultiChunk_PartiallyMissing covers the partial-miss case:
// some submitted hashes exist in transactions and some don't. The postcondition
// must still fail closed, but as on Aerospike the existing subset is marked and
// committed, and the error says only records are missing.
func TestStore_SetMinedMultiChunk_PartiallyMissing(t *testing.T) {
	logger := ulogger.TestLogger{}
	store, mock := CreateMockStore(logger)
	defer func() { _ = mock.ExpectationsWereMet() }()

	hashes := CreateTestHashes(3)
	minedInfo := CreateTestMinedBlockInfo() // UnsetMined: false

	// Only the first hash exists; hashes[1] and hashes[2] do not.
	SetupSetMinedMultiChunkMocks(mock, hashes[:1], minedInfo)

	ctx := context.Background()
	result, err := store.setMinedMultiChunk(ctx, hashes, minedInfo)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "transaction not found")
	assert.True(t, errors.Is(err, errors.ErrTxNotFound))
	require.True(t, utxo.SetMinedOnlyMissing(err), "the only failures are missing records")
	require.Equal(t, map[chainhash.Hash][]uint32{*hashes[0]: {minedInfo.BlockID}}, result)
	assert.NoError(t, mock.ExpectationsWereMet())
}

// A hash with no row fails SetMinedMulti, but the rows that exist are still marked, in its chunk and
// in the chunks after it, and the error says only records are missing.
func TestSetMinedMultiMarksTheRestBesideAMissingRecord(t *testing.T) {
	forEachBackend(t, func(t *testing.T, ctx context.Context, store *Store) {
		first, last := newTwoOutputParent(t, 41), newTwoOutputParent(t, 42)

		for _, tx := range []*bt.Tx{first, last} {
			_, err := store.Create(ctx, tx, 1000)
			require.NoError(t, err)
		}

		hashes := []*chainhash.Hash{first.TxIDChainHash()}
		for i := 0; len(hashes) < maxINClauseSize; i++ {
			hashes = append(hashes, &chainhash.Hash{0xDE, 0xAD, byte(i), byte(i >> 8)})
		}

		hashes = append(hashes, last.TxIDChainHash()) // alone in the second chunk

		info := utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 1001, OnLongestChain: true}

		blockIDs, err := store.SetMinedMulti(ctx, hashes, info)
		require.ErrorIs(t, err, errors.ErrTxNotFound)
		require.True(t, utxo.SetMinedOnlyMissing(err), "%v", err)

		for _, tx := range []*bt.Tx{first, last} {
			require.Contains(t, blockIDs[*tx.TxIDChainHash()], uint32(7))

			stored, getErr := store.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs)
			require.NoError(t, getErr)
			require.Contains(t, stored.BlockIDs, uint32(7), "the existing record is marked")
		}
	})
}

func TestCreateTestHashes(t *testing.T) {
	hashes := CreateTestHashes(5)
	require.Equal(t, 5, len(hashes))

	hashSet := make(map[chainhash.Hash]bool)
	for _, hash := range hashes {
		require.NotNil(t, hash)
		require.False(t, hashSet[*hash], "Hash should be unique")
		hashSet[*hash] = true
	}
}

func TestCreateTestMinedBlockInfo(t *testing.T) {
	info := CreateTestMinedBlockInfo()
	require.Equal(t, uint32(1), info.BlockID)
	require.Equal(t, uint32(100), info.BlockHeight)
	require.Equal(t, 0, info.SubtreeIdx)
	require.Equal(t, false, info.UnsetMined)
}

// SetupSetMinedMultiChunkMocks configures mock expectations for a successful setMinedMultiChunk call.
func SetupSetMinedMultiChunkMocks(mock sqlmock.Sqlmock, hashes []*chainhash.Hash, minedInfo utxo.MinedBlockInfo) {
	mock.ExpectBegin()

	// Step 1: Check existence
	existsRows := sqlmock.NewRows([]string{"hash"})
	for _, h := range hashes {
		existsRows.AddRow(h[:])
	}
	mock.ExpectQuery(`SELECT hash FROM transactions WHERE hash IN`).
		WillReturnRows(existsRows)

	// Step 2: Insert block_ids
	mock.ExpectExec(`INSERT INTO block_ids`).
		WillReturnResult(sqlmock.NewResult(0, int64(len(hashes))))

	// Step 3: Update transactions
	mock.ExpectExec(`UPDATE transactions`).
		WillReturnResult(sqlmock.NewResult(0, int64(len(hashes))))

	// Step 4: Fetch block_ids (row per hash, no array_agg)
	blockIDRows := sqlmock.NewRows([]string{"hash", "block_id"})
	for _, h := range hashes {
		blockIDRows.AddRow(h[:], uint32(minedInfo.BlockID))
	}
	mock.ExpectQuery(`SELECT t\.hash, b\.block_id FROM transactions t`).
		WillReturnRows(blockIDRows)

	mock.ExpectCommit()
}
