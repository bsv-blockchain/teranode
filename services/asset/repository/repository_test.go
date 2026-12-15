package repository_test

import (
	"context"
	"encoding/binary"
	"io"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/asset/repository"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func getMemoryStore(t *testing.T) blob.Store {
	memoryURL, err := url.Parse("memory://")
	require.NoError(t, err)

	txStore, err := blob.NewStore(ulogger.TestLogger{}, memoryURL)
	require.NoError(t, err)

	return txStore
}

func TestTransaction(t *testing.T) {
	var subtreeStore blob.Store

	var blockStore blob.Store

	txStore := getMemoryStore(t)

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	settings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// Put a transaction into the transaction store
	tx, err := bt.NewTxFromString("0100000001ec3269622c145e065cac62fb47215583ac20efaed38869b5bef2e51fb76875f2010000006a473044022011fbfc7d09cf2e279fe137a1d37f06a94f41671d879f66db5387764522a8e20002205d4bf825a7c9e04468ceb452400ea1e09c19e70af1cb48a00012cb267423bb8b41210262142850483b6728b8ecd299e4d0c8cf30ea0636f66205166814e52d73b64b4bffffffff0200000000000000000a006a075354554b2e434f7ba23401000000001976a91454cba8da8701174e34aac2bb31d42a88e2c302d088ac00000000")
	require.NoError(t, err)

	txHash := tx.TxIDChainHash()

	err = txStore.Set(context.Background(), txHash.CloneBytes(), fileformat.FileTypeTx, tx.Bytes())
	require.NoError(t, err)

	// Create a new repository
	repo, err := repository.NewRepository(ulogger.TestLogger{}, tSettings, utxoStore, txStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
	require.NoError(t, err)

	// Get the transaction from the repository
	b, err := repo.GetTransaction(context.Background(), txHash)
	require.NoError(t, err)

	tx2, err := bt.NewTxFromBytes(b)
	require.NoError(t, err)

	assert.Equal(t, tx.TxID(), tx2.TxID())
}

// TestGetUtxoNilUTXOHash exercises Repository.GetUtxo with spend.UTXOHash == nil
// (the fast path used by POST /api/v1/utxos and GET /api/v1/utxo). The repository
// wrapper used to log spend.UTXOHash.String() unconditionally, which panicked on
// nil. The test exercises the real Repository against a sqlitememory utxo store
// so a regression would crash the test — the asset/repository.Mock does not
// invoke this code path.
func TestGetUtxoNilUTXOHash(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///nilhash")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	require.NoError(t, err)

	// Extended-format tx (the SQL utxo store needs input fees to satisfy
	// GetFees during Create). Same fixture used in stores/utxo/sql/sql_test.go.
	tx, err := bt.NewTxFromString("010000000000000000ef01032e38e9c0a84c6046d687d10556dcacc41d275ec55fc00779ac88fdf357a18700000000" +
		"8c493046022100c352d3dd993a981beba4a63ad15c209275ca9470abfcd57da93b58e4eb5dce82022100840792bc1f456062819f15d33ee7055cf7b5" +
		"ee1af1ebcc6028d9cdb1c3af7748014104f46db5e9d61a9dc27b8d64ad23e7383a4e6ca164593c2527c038c0857eb67ee8e825dca65046b82c933158" +
		"6c82e0fd1f633f25f87c161bc6f8a630121df2b3d3ffffffff00f2052a010000001976a91471d7dd96d9edda09180fe9d57a477b5acc9cad1188ac02" +
		"00e32321000000001976a914c398efa9c392ba6013c5e04ee729755ef7f58b3288ac000fe208010000001976a914948c765a6914d43f2a7ac177da2c" +
		"2f6b52de3d7c88ac00000000")
	require.NoError(t, err)

	_, err = utxoStore.Create(ctx, tx, 0)
	require.NoError(t, err)

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	repo, err := repository.NewRepository(ulogger.TestLogger{}, tSettings, utxoStore, nil, blockchainClient, nil, nil, nil, nil, nil)
	require.NoError(t, err)

	resp, err := repo.GetUtxo(ctx, &utxo.Spend{
		TxID:     tx.TxIDChainHash(),
		Vout:     1,
		UTXOHash: nil,
	})
	require.NoError(t, err)
	require.NotNil(t, resp)
}

func TestGetSubtreeTransactions(t *testing.T) {
	t.Run("GetSubtreeTransactions form subtree store", func(t *testing.T) {
		txns, subtreeHash, repo := setupSubtreeData(t)

		// Get the transactions from the repository
		txMap, releaseSubtreeTxs, err := repo.GetSubtreeTransactions(context.Background(), subtreeHash)
		require.NoError(t, err)

		defer releaseSubtreeTxs()
		assert.Len(t, txMap, 2)

		for _, txHash := range txns {
			tx, ok := txMap[txHash]
			require.True(t, ok, "transaction %s not found in subtree transactions", txHash.String())

			assert.Equal(t, txHash, *tx.TxIDChainHash(), "transaction hash mismatch for %s", txHash.String())
		}
	})

	// the blockStore has been disabled for now because it the transactions in it are not extended
	// t.Run("GetSubtreeTransactions form block store", func(t *testing.T) {
	// 	txns, subtreeHash, repo := setupSubtreeData(t)
	//
	// 	err := repo.SubtreeStore.Del(t.Context(), subtreeHash.CloneBytes(), fileformat.FileTypeSubtreeData)
	// 	require.NoError(t, err)
	//
	// 	// Get the transactions from the repository
	// 	txMap, err := repo.GetSubtreeTransactions(context.Background(), subtreeHash)
	// 	require.NoError(t, err)
	// 	assert.Len(t, txMap, 2)
	//
	// 	for _, txHash := range txns {
	// 		tx, ok := txMap[txHash]
	// 		require.True(t, ok, "transaction %s not found in subtree transactions", txHash.String())
	//
	// 		assert.Equal(t, txHash, *tx.TxIDChainHash(), "transaction hash mismatch for %s", txHash.String())
	// 	}
	// })
}

func TestSubtree(t *testing.T) {
	txns, key, repo := setupSubtreeData(t)

	// Get the subtree node bytes from the repository
	st, err := repo.GetSubtree(context.Background(), key)
	require.NoError(t, err)

	b, err := st.SerializeNodes()
	require.NoError(t, err)

	subtreeNodes := make([]chainhash.Hash, len(b)/32)
	for i := 0; i < len(b); i += 32 {
		subtreeNodes[i/32] = chainhash.Hash(b[i : i+32])
	}

	subtree2, err := subtree.NewTreeByLeafCount(len(b) / 32)
	require.NoError(t, err)

	for _, hash := range subtreeNodes {
		err = subtree2.AddNode(hash, 0, 0)
		require.NoError(t, err)
	}

	assert.Equal(t, txns[0], subtree2.Nodes[0].Hash)
	assert.Equal(t, txns[1], subtree2.Nodes[1].Hash)
}

func TestSubtreeReader(t *testing.T) {
	txns, key, repo := setupSubtreeData(t)

	// Get the subtree node bytes from the repository
	reader, err := repo.GetSubtreeTxIDsReader(context.Background(), key)
	require.NoError(t, err)
	defer reader.Close()

	b, err := subtree.DeserializeNodesFromReader(reader)
	require.NoError(t, err)

	subtreeNodes := make([]chainhash.Hash, len(b)/32)
	for i := 0; i < len(b); i += 32 {
		subtreeNodes[i/32] = chainhash.Hash(b[i : i+32])
	}

	subtree2, err := subtree.NewTreeByLeafCount(len(b) / 32)
	require.NoError(t, err)

	for _, hash := range subtreeNodes {
		err = subtree2.AddNode(hash, 0, 0)
		require.NoError(t, err)
	}

	assert.Equal(t, txns[0], subtree2.Nodes[0].Hash)
	assert.Equal(t, txns[1], subtree2.Nodes[1].Hash)
}

func TestSubtreeNodeHashesReader(t *testing.T) {
	txns, key, repo := setupSubtreeData(t)

	reader, err := repo.GetSubtreeNodeHashesReader(context.Background(), key)
	require.NoError(t, err)
	defer reader.Close()

	b, err := io.ReadAll(reader)
	require.NoError(t, err)

	require.Len(t, b, len(txns)*chainhash.HashSize)
	for i, txHash := range txns {
		assert.Equal(t, txHash, chainhash.Hash(b[i*chainhash.HashSize:(i+1)*chainhash.HashSize]))
	}
}

func TestSubtreeNodeHashesReader_InvalidHeader(t *testing.T) {
	ctx := context.Background()
	subtreeStore := getMemoryStore(t)
	key := chainhash.HashH([]byte("short-subtree"))

	err := subtreeStore.Set(ctx, key.CloneBytes(), fileformat.FileTypeSubtree, []byte{0x01, 0x02, 0x03})
	require.NoError(t, err)

	repo := &repository.Repository{SubtreeStore: subtreeStore}

	reader, err := repo.GetSubtreeNodeHashesReader(ctx, &key)
	require.Error(t, err)
	assert.Nil(t, reader)
	assert.Contains(t, err.Error(), "unable to read subtree root information")
}

func TestGetSubtreeNodesPage(t *testing.T) {
	txns, key, repo := setupSubtreeData(t)

	nodes, totalNodes, err := repo.GetSubtreeNodesPage(context.Background(), key, 1, 1)
	require.NoError(t, err)

	require.Len(t, nodes, 1)
	assert.Equal(t, len(txns), totalNodes)
	assert.Equal(t, txns[1], nodes[0].Hash)
	assert.Equal(t, uint64(1), nodes[0].Fee)
	assert.Equal(t, uint64(0), nodes[0].SizeInBytes)
}

func TestGetSubtreePage(t *testing.T) {
	txns, key, repo := setupSubtreeData(t)

	subtreePage, offset, totalNodes, err := repo.GetSubtreePage(context.Background(), key, 1, 1)
	require.NoError(t, err)

	assert.Equal(t, 1, offset)
	assert.Equal(t, len(txns), totalNodes)
	assert.Equal(t, 1, subtreePage.Length())
	assert.Equal(t, 1, subtreePage.Height)
	assert.Equal(t, uint64(2), subtreePage.Fees)
	assert.Equal(t, txns[1], subtreePage.Nodes[0].Hash)
	assert.Empty(t, subtreePage.ConflictingNodes)
}

func TestGetSubtreePage_OffsetPastEndReturnsEmptyPage(t *testing.T) {
	txns, key, repo := setupSubtreeData(t)

	subtreePage, offset, totalNodes, err := repo.GetSubtreePage(context.Background(), key, 99, 1)
	require.NoError(t, err)

	assert.Equal(t, 99, offset)
	assert.Equal(t, len(txns), totalNodes)
	assert.Empty(t, subtreePage.Nodes)
	assert.Empty(t, subtreePage.ConflictingNodes)
}

func setupSubtreeData(t *testing.T) ([]chainhash.Hash, *chainhash.Hash, *repository.Repository) {
	itemsPerSubtree := 2

	st, err := subtree.NewTreeByLeafCount(itemsPerSubtree)
	require.NoError(t, err)

	subtreeData := subtree.NewSubtreeData(st)

	txns := make([]chainhash.Hash, itemsPerSubtree)

	tx := &bt.Tx{
		Inputs:   []*bt.Input{},
		Outputs:  []*bt.Output{},
		Version:  0,
		LockTime: 0,
	}

	for i := 0; i < itemsPerSubtree; i++ {
		txx := tx.Clone()
		txx.Version = uint32(i)  // nolint:gosec
		txx.LockTime = uint32(i) // nolint:gosec

		txns[i] = *txx.TxIDChainHash()

		err := st.AddNode(txns[i], 1, 0)
		require.NoError(t, err)

		err = subtreeData.AddTx(txx, i)
		require.NoError(t, err)
	}

	blockStore := getMemoryStore(t)
	subtreeStore := getMemoryStore(t)
	txStore := getMemoryStore(t)

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	settings := test.CreateBaseTestSettings(t)

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)

	utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
	require.NoError(t, err)
	tSettings := test.CreateBaseTestSettings(t)

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
	require.NoError(t, err)

	// Put the subtree into the subtree store
	key := st.RootHash()

	value, err := st.Serialize()
	require.NoError(t, err)

	err = subtreeStore.Set(context.Background(), key.CloneBytes(), fileformat.FileTypeSubtree, value)
	require.NoError(t, err)

	subtreeDataBytes, err := subtreeData.Serialize()
	require.NoError(t, err)

	err = subtreeStore.Set(context.Background(), key.CloneBytes(), fileformat.FileTypeSubtreeData, subtreeDataBytes)
	require.NoError(t, err)

	// write the length of the subtree data as the first 4 bytes of the subtree data file in the block store
	subtreeDataLen := uint32(len(subtreeDataBytes)) //nolint:gosec
	subtreeDataLenBytes := make([]byte, 4)
	binary.LittleEndian.PutUint32(subtreeDataLenBytes, subtreeDataLen)

	blockStoreSubtreeDataBytes := append(subtreeDataLenBytes, subtreeDataBytes...)
	err = blockStore.Set(context.Background(), key.CloneBytes(), fileformat.FileTypeSubtreeData, blockStoreSubtreeDataBytes)
	require.NoError(t, err)

	// Create a new repository
	repo, err := repository.NewRepository(ulogger.TestLogger{}, tSettings, utxoStore, txStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
	require.NoError(t, err)

	return txns, key, repo
}

// func Test_GetFullBlock(t *testing.T) {
// 	// setup
// 	ctx := Setup(t)
// 	block := mockBlock(ctx, t)
// 	_, err := ctx.server.store.StoreBlock(context.Background(), block, "")
// 	require.NoError(t, err)

// 	// test
// 	response, err := ctx.server.GetFullBlock(context.Background(), &blockchain_api.GetBlockRequest{Hash: block.Header.Hash().CloneBytes()})
// 	require.NoError(t, err)
// 	require.NotNil(t, response)

// 	buf := bytes.NewBuffer(response.FullBlockBytes)

// 	// version, 4 bytes
// 	version := binary.LittleEndian.Uint32(buf.Next(4))
// 	assert.Equal(t, block.Header.Version, version)

// 	// hashPrevBlock, 32 bytes
// 	hashPrevBlock, _ := chainhash.NewHash(buf.Next(32))
// 	assert.Equal(t, block.Header.HashPrevBlock, hashPrevBlock)

// 	// hashMerkleRoot, 32 bytes
// 	hashMerkleRoot, _ := chainhash.NewHash(buf.Next(32))
// 	assert.Equal(t, block.Header.HashMerkleRoot, hashMerkleRoot)

// 	// timestamp, 4 bytes
// 	timestamp := binary.LittleEndian.Uint32(buf.Next(4))
// 	assert.Equal(t, block.Header.Timestamp, timestamp)

// 	// difficulty, 4 bytes
// 	difficulty := model.NewNBitFromSlice(buf.Next(4))
// 	assert.Equal(t, block.Header.Bits, difficulty)

// 	// nonce, 4 bytes
// 	nonce := binary.LittleEndian.Uint32(buf.Next(4))
// 	assert.Equal(t, block.Header.Nonce, nonce)

// 	// transaction count, varint
// 	transactionCount, _ := binary.ReadUvarint(buf)
// 	assert.Equal(t, block.TransactionCount, transactionCount)

// 	// check the coinbase transaction
// 	txBytes := buf.Bytes()
// 	coinbaseTx, size, err := bt.NewTxFromStream(txBytes)
// 	require.NoError(t, err)
// 	require.NotNil(t, coinbaseTx)
// 	assert.Equal(t, block.CoinbaseTx.Size(), size)

// 	// check the 2nd tx
// 	tx, size2, err := bt.NewTxFromStream(txBytes[size:])
// 	require.NoError(t, err)
// 	require.NotNil(t, tx)

//		require.Equal(t, size+size2, len(txBytes))
//	}
func TestRepository_GetBlockByHash(t *testing.T) {
	t.Run("GetBlockByHash returns block", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		settings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
		require.NoError(t, err)

		txStore := getMemoryStore(t)
		subtreeStore := getMemoryStore(t)
		blockStore := getMemoryStore(t)

		blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, settings)
		require.NoError(t, err)
		blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
		require.NoError(t, err)

		repo, err := repository.NewRepository(logger, settings, utxoStore, txStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
		require.NoError(t, err)

		blockHash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")

		// This will return an error as no block exists
		block, err := repo.GetBlockByHash(ctx, blockHash)
		assert.Error(t, err)
		assert.Nil(t, block)
		assert.Contains(t, err.Error(), "BLOCK_NOT_FOUND")
	})
}

func TestRepository_GetLastNBlocks(t *testing.T) {
	t.Run("GetLastNBlocks with various parameters", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		settings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
		require.NoError(t, err)

		txStore := getMemoryStore(t)
		subtreeStore := getMemoryStore(t)
		blockStore := getMemoryStore(t)

		blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, settings)
		require.NoError(t, err)
		blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
		require.NoError(t, err)

		repo, err := repository.NewRepository(logger, settings, utxoStore, txStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
		require.NoError(t, err)

		// Test with different parameters
		blocks, err := repo.GetLastNBlocks(ctx, 10, false, 0)
		assert.NoError(t, err)
		assert.NotNil(t, blocks)

		// Test with include orphans
		blocks, err = repo.GetLastNBlocks(ctx, 5, true, 0)
		assert.NoError(t, err)
		assert.NotNil(t, blocks)

		// Test with from height
		blocks, err = repo.GetLastNBlocks(ctx, 3, false, 100)
		assert.NoError(t, err)
		assert.NotNil(t, blocks)
	})
}

func TestRepository_GetBlocks(t *testing.T) {
	t.Run("GetBlocks with hash and count", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		settings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
		require.NoError(t, err)

		txStore := getMemoryStore(t)
		subtreeStore := getMemoryStore(t)
		blockStore := getMemoryStore(t)

		blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, settings)
		require.NoError(t, err)
		blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
		require.NoError(t, err)

		repo, err := repository.NewRepository(logger, settings, utxoStore, txStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
		require.NoError(t, err)

		blockHash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")

		blocks, err := repo.GetBlocks(ctx, blockHash, 5)
		assert.NoError(t, err)
		assert.NotNil(t, blocks)
	})
}

func TestRepository_GetBlockHeaders(t *testing.T) {
	t.Run("GetBlockHeaders with hash and count", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		settings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
		require.NoError(t, err)

		txStore := getMemoryStore(t)
		subtreeStore := getMemoryStore(t)
		blockStore := getMemoryStore(t)

		blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, settings)
		require.NoError(t, err)
		blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
		require.NoError(t, err)

		repo, err := repository.NewRepository(logger, settings, utxoStore, txStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
		require.NoError(t, err)

		blockHash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")

		headers, metas, err := repo.GetBlockHeaders(ctx, blockHash, 10)
		// Might not error, but will return empty results
		if err != nil {
			// If error, headers and metas should be nil
			assert.Nil(t, headers)
			assert.Nil(t, metas)
		} else {
			// If no error, headers and metas should be empty
			assert.Empty(t, headers)
			assert.Empty(t, metas)
		}
	})
}

func TestRepository_GetBlockHeadersToCommonAncestor(t *testing.T) {
	t.Run("GetBlockHeadersToCommonAncestor finds common ancestor", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		settings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
		require.NoError(t, err)

		txStore := getMemoryStore(t)
		subtreeStore := getMemoryStore(t)
		blockStore := getMemoryStore(t)

		blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, settings)
		require.NoError(t, err)
		blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
		require.NoError(t, err)

		repo, err := repository.NewRepository(logger, settings, utxoStore, txStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
		require.NoError(t, err)

		blockHash1, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
		blockHash2, _ := chainhash.NewHashFromStr("fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210")

		hashes := []*chainhash.Hash{blockHash1, blockHash2}

		headers, metas, err := repo.GetBlockHeadersToCommonAncestor(ctx, blockHash1, hashes, 10)
		// Will error because no blocks exist
		assert.Error(t, err)
		assert.Nil(t, headers)
		assert.Nil(t, metas)
	})
}

func TestRepository_GetBlockHeadersFromCommonAncestor(t *testing.T) {
	t.Run("GetBlockHeadersFromCommonAncestor returns headers", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		settings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
		require.NoError(t, err)

		txStore := getMemoryStore(t)
		subtreeStore := getMemoryStore(t)
		blockStore := getMemoryStore(t)

		blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, settings)
		require.NoError(t, err)
		blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
		require.NoError(t, err)

		repo, err := repository.NewRepository(logger, settings, utxoStore, txStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
		require.NoError(t, err)

		blockHash1, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
		blockHash2, _ := chainhash.NewHashFromStr("fedcba9876543210fedcba9876543210fedcba9876543210fedcba9876543210")

		hashes := []chainhash.Hash{*blockHash1, *blockHash2}

		headers, metas, err := repo.GetBlockHeadersFromCommonAncestor(ctx, blockHash1, hashes, 10)
		// Will error because no blocks exist
		assert.Error(t, err)
		assert.Nil(t, headers)
		assert.Nil(t, metas)
	})
}

func TestRepository_GetBlockHeadersFromHeight(t *testing.T) {
	t.Run("GetBlockHeadersFromHeight returns headers starting at height", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		settings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
		require.NoError(t, err)

		txStore := getMemoryStore(t)
		subtreeStore := getMemoryStore(t)
		blockStore := getMemoryStore(t)

		blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, settings)
		require.NoError(t, err)
		blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
		require.NoError(t, err)

		repo, err := repository.NewRepository(logger, settings, utxoStore, txStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
		require.NoError(t, err)

		headers, metas, err := repo.GetBlockHeadersFromHeight(ctx, 100, 10)
		assert.NoError(t, err)
		assert.NotNil(t, headers)
		// metas might be empty slice
		assert.True(t, metas == nil || len(metas) == 0)
	})
}

func TestRepository_GetSubtreeData(t *testing.T) {
	t.Run("GetSubtreeData with various scenarios", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		settings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
		require.NoError(t, err)

		txStore := getMemoryStore(t)
		subtreeStore := getMemoryStore(t)
		blockStore := getMemoryStore(t)

		blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, settings)
		require.NoError(t, err)
		blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
		require.NoError(t, err)

		repo, err := repository.NewRepository(logger, settings, utxoStore, txStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
		require.NoError(t, err)

		// Create a simple subtree
		st, err := subtree.NewTreeByLeafCount(2)
		require.NoError(t, err)

		tx1 := &bt.Tx{Version: 1, LockTime: 0}
		tx2 := &bt.Tx{Version: 2, LockTime: 0}

		hash1 := tx1.TxIDChainHash()
		hash2 := tx2.TxIDChainHash()

		err = st.AddNode(*hash1, 0, 0)
		require.NoError(t, err)
		err = st.AddNode(*hash2, 0, 0)
		require.NoError(t, err)

		subtreeData := subtree.NewSubtreeData(st)
		err = subtreeData.AddTx(tx1, 0)
		require.NoError(t, err)
		err = subtreeData.AddTx(tx2, 1)
		require.NoError(t, err)

		subtreeHash := st.RootHash()
		subtreeDataBytes, err := subtreeData.Serialize()
		require.NoError(t, err)

		// Store both subtree and subtree data (GetSubtreeData needs both)
		subtreeBytes, err := st.Serialize()
		require.NoError(t, err)
		err = subtreeStore.Set(ctx, subtreeHash.CloneBytes(), fileformat.FileTypeSubtree, subtreeBytes)
		require.NoError(t, err)
		err = subtreeStore.Set(ctx, subtreeHash.CloneBytes(), fileformat.FileTypeSubtreeData, subtreeDataBytes)
		require.NoError(t, err)

		// Get subtree data
		retrievedData, err := repo.GetSubtreeData(ctx, subtreeHash)
		assert.NoError(t, err)
		assert.NotNil(t, retrievedData)
	})
}

func TestRepository_GetSubtreeHead(t *testing.T) {
	t.Run("GetSubtreeHead returns structured data", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		settings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
		require.NoError(t, err)

		txStore := getMemoryStore(t)
		subtreeStore := getMemoryStore(t)
		blockStore := getMemoryStore(t)

		blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, settings)
		require.NoError(t, err)
		blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
		require.NoError(t, err)

		repo, err := repository.NewRepository(logger, settings, utxoStore, txStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
		require.NoError(t, err)

		// Create a simple subtree
		st, err := subtree.NewTreeByLeafCount(4)
		require.NoError(t, err)

		for i := 0; i < 4; i++ {
			tx := &bt.Tx{Version: uint32(i), LockTime: uint32(i)}
			hash := tx.TxIDChainHash()
			err = st.AddNode(*hash, 0, 0)
			require.NoError(t, err)
		}

		subtreeHash := st.RootHash()
		subtreeBytes, err := st.Serialize()
		require.NoError(t, err)

		// Store subtree
		err = subtreeStore.Set(ctx, subtreeHash.CloneBytes(), fileformat.FileTypeSubtree, subtreeBytes)
		require.NoError(t, err)

		// Get subtree head
		result, numNodes, err := repo.GetSubtreeHead(ctx, subtreeHash)
		assert.NoError(t, err)
		assert.NotNil(t, result)
		assert.Equal(t, 4, numNodes) // We added 4 nodes to the subtree
	})
}

func TestRepository_ErrorHandling(t *testing.T) {
	t.Run("handles missing transaction", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		settings := test.CreateBaseTestSettings(t)

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
		require.NoError(t, err)

		txStore := getMemoryStore(t)
		subtreeStore := getMemoryStore(t)
		blockStore := getMemoryStore(t)

		blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, settings)
		require.NoError(t, err)
		blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
		require.NoError(t, err)

		repo, err := repository.NewRepository(logger, settings, utxoStore, txStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
		require.NoError(t, err)

		// Try to get non-existent transaction
		txHash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
		data, err := repo.GetTransaction(ctx, txHash)
		assert.Error(t, err)
		assert.Nil(t, data)
	})

	t.Run("handles store errors gracefully", func(t *testing.T) {
		ctx := context.Background()
		logger := ulogger.NewErrorTestLogger(t)
		settings := test.CreateBaseTestSettings(t)

		// Create mock store that returns errors
		errorStore := &mockErrorStore{}

		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, logger, settings, utxoStoreURL)
		require.NoError(t, err)

		subtreeStore := getMemoryStore(t)
		blockStore := getMemoryStore(t)

		blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, settings)
		require.NoError(t, err)
		blockchainClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, blockChainStore, nil, nil)
		require.NoError(t, err)

		repo, err := repository.NewRepository(logger, settings, utxoStore, errorStore, blockchainClient, nil, subtreeStore, blockStore, nil, nil)
		require.NoError(t, err)

		// Try to get transaction from error store
		txHash, _ := chainhash.NewHashFromStr("0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef")
		data, err := repo.GetTransaction(ctx, txHash)
		assert.Error(t, err)
		assert.Nil(t, data)
	})
}

// mockErrorStore is a blob.Store that always returns errors
type mockErrorStore struct{}

func (m *mockErrorStore) Get(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) ([]byte, error) {
	return nil, errors.NewStorageError("mock error")
}

func (m *mockErrorStore) GetReader(ctx context.Context, key []byte, fileType fileformat.FileType) (io.ReadCloser, error) {
	return nil, errors.NewStorageError("mock error")
}

func (m *mockErrorStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	return nil, errors.NewStorageError("mock error")
}

func (m *mockErrorStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	return errors.NewStorageError("mock error")
}

func (m *mockErrorStore) Del(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) error {
	return errors.NewStorageError("mock error")
}

func (m *mockErrorStore) KeyExists(ctx context.Context, key []byte, fileType fileformat.FileType) bool {
	return false
}

func (m *mockErrorStore) Exists(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (bool, error) {
	return false, errors.NewStorageError("mock error")
}

func (m *mockErrorStore) Health(ctx context.Context, includeMetrics bool) (int, string, error) {
	return 500, "error", errors.NewStorageError("mock error")
}

func (m *mockErrorStore) SetFromReader(ctx context.Context, key []byte, fileType fileformat.FileType, reader io.ReadCloser, opts ...options.FileOption) error {
	return errors.NewStorageError("mock error")
}

func (m *mockErrorStore) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, height uint32, opts ...options.FileOption) error {
	return errors.NewStorageError("mock error")
}

func (m *mockErrorStore) SetCurrentBlockHeight(height uint32) {
}

func (m *mockErrorStore) Close(ctx context.Context) error {
	return nil
}

// GetTxBlockRefs asks the UTXO store for exactly the block IDs, block heights and unmined height, so a
// store that would otherwise load the transaction body with its metadata (Aerospike) does not read it,
// and an unmined spender is known as unmined (Aerospike's default read has no UnminedSince).
func TestRepository_GetTxBlockRefs_requestsOnlyThePlacementFields(t *testing.T) {
	repo, mockUtxoStore, _ := newRepoWithMockedUtxoStore(t)

	hash, err := chainhash.NewHashFromStr("0202020202020202020202020202020202020202020202020202020202020202")
	require.NoError(t, err)

	want := []fields.FieldName{fields.BlockIDs, fields.BlockHeights, fields.UnminedSince}
	mockUtxoStore.On("Get", mock.Anything, hash, want).
		Return(&meta.Data{BlockIDs: []uint32{8}, BlockHeights: []uint32{870}, UnminedSince: 0}, nil)

	got, err := repo.GetTxBlockRefs(context.Background(), hash)
	require.NoError(t, err)
	require.Equal(t, []uint32{8}, got.BlockIDs)
	require.Equal(t, []uint32{870}, got.BlockHeights)
	require.Nil(t, got.Tx)
	mockUtxoStore.AssertExpectations(t)
}

// Only a measured transaction within the wire budget may trigger a second,
// body-bearing read. Flags and placement still matter without the body.
func TestRepository_GetTxFundingRecord_requestsTheStatusFields(t *testing.T) {
	hash := chainhash.HashH([]byte{3})
	probe := []fields.FieldName{fields.SizeInBytes, fields.IsCoinbase, fields.BlockIDs, fields.BlockHeights,
		fields.UnminedSince, fields.Conflicting, fields.Locked}
	body := append([]fields.FieldName{fields.Tx, fields.BoundedTx}, probe...)
	require.Equal(t, body, repository.TxFundingRecordFields)

	for _, tc := range []struct {
		name     string
		size     uint64
		readBody bool
	}{
		{"unknown", 0, false},
		{"small", 100, true},
		{"at limit", fields.MaxBoundedTxBytes, true},
		{"over limit", fields.MaxBoundedTxBytes + 1, false},
		{"overflow", ^uint64(0), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, store, _ := newRepoWithMockedUtxoStore(t)
			data := &meta.Data{SizeInBytes: tc.size, IsCoinbase: true, UnminedSince: 800, Locked: true}
			store.On("Get", mock.Anything, &hash, probe).Return(data, nil).Once()
			if tc.readBody {
				full := *data
				full.Tx = bt.NewTx()
				store.On("Get", mock.Anything, &hash, body).Return(&full, nil).Once()
			}
			got, err := repo.GetTxFundingRecord(t.Context(), &hash)
			require.NoError(t, err)
			require.Equal(t, tc.readBody, got.Tx != nil)
			require.True(t, got.IsCoinbase)
			require.True(t, got.Locked)
			require.Equal(t, uint32(800), got.UnminedSince)
			store.AssertExpectations(t)
		})
	}
}

// A stalled detached read must release its permit even if the store only
// returns when its context expires.
func TestRepository_GetTxFundingRecord_detachedReadTimeout(t *testing.T) {
	repo, store, _ := newRepoWithMockedUtxoStoreWith(t, func(s *settings.Settings) {
		s.Asset.ConcurrencyGetTransactionMeta = 1
		s.Asset.FundingDetachedReadTimeout = 50 * time.Millisecond
	})
	hash := chainhash.HashH([]byte{4})
	store.On("Get", mock.Anything, &hash, mock.Anything).Return(&meta.Data{SizeInBytes: 100}, nil).Once()
	store.On("Get", mock.Anything, &hash, repository.TxFundingRecordFields).Run(func(args mock.Arguments) {
		ctx := args.Get(0).(context.Context)
		select {
		case <-ctx.Done():
			require.ErrorIs(t, ctx.Err(), context.DeadlineExceeded)
		case <-time.After(3 * time.Second):
			t.Fatal("missing funding read deadline")
		}
	}).Return(nil, context.DeadlineExceeded).Once()
	_, err := repo.GetTxFundingRecord(t.Context(), &hash)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	store.On("Get", mock.Anything, &hash, mock.Anything).Return(&meta.Data{}, nil).Once()
	_, err = repo.GetTxFundingRecord(ctx, &hash)
	require.NoError(t, err)
	store.AssertExpectations(t)
}

// GetTxFundingRecord loads the transaction body, so it takes the GetTransactionMeta permit: with
// asset_concurrency_get_transaction_meta set, the bound holds for these reads across all requests.
func TestRepository_GetTxFundingRecord_takesTheTransactionMetaPermit(t *testing.T) {
	repo, mockUtxoStore, _ := newRepoWithMockedUtxoStoreWith(t, func(s *settings.Settings) {
		s.Asset.ConcurrencyGetTransactionMeta = 2
	})

	var inFlight, peak atomic.Int32

	mockUtxoStore.On("Get", mock.Anything, mock.Anything, mock.Anything).Run(func(mock.Arguments) {
		cur := inFlight.Add(1)

		for {
			p := peak.Load()
			if cur <= p || peak.CompareAndSwap(p, cur) {
				break
			}
		}

		time.Sleep(5 * time.Millisecond)
		inFlight.Add(-1)
	}).Return(&meta.Data{}, nil)

	var wg sync.WaitGroup

	errs := make([]error, 12)

	for i := range errs {
		wg.Add(1)

		go func(i int) {
			defer wg.Done()

			hash := chainhash.HashH([]byte{byte(i)})
			_, errs[i] = repo.GetTxFundingRecord(context.Background(), &hash)
		}(i)
	}

	wg.Wait()

	for _, err := range errs {
		require.NoError(t, err)
	}

	require.Equal(t, int32(2), peak.Load(), "at most two funding reads may run at once, and the limit is reached")
}

// A store can return from a cancelled read while its batch and external-blob work carries on under its
// own context. The permit is the process-wide bound, so GetTxFundingRecord must hold it until the store
// has finished, whatever happens to the caller's context.
func TestRepository_GetTxFundingRecord_holdsThePermitUntilTheStoreHasFinished(t *testing.T) {
	repo, mockUtxoStore, _ := newRepoWithMockedUtxoStoreWith(t, func(s *settings.Settings) {
		s.Asset.ConcurrencyGetTransactionMeta = 1
	})

	entered, release := make(chan struct{}), make(chan struct{})

	mockUtxoStore.On("Get", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		close(entered)

		// Like Aerospike's get(): return as soon as the context is cancelled.
		select {
		case <-args.Get(0).(context.Context).Done():
		case <-release:
		}
	}).Return(&meta.Data{SizeInBytes: 100}, nil).Once()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	hash := chainhash.HashH([]byte{1})
	done := make(chan error, 1)

	go func() {
		_, err := repo.GetTxFundingRecord(ctx, &hash)
		done <- err
	}()

	<-entered
	cancel()

	select {
	case <-done:
		t.Fatal("GetTxFundingRecord returned, and freed its permit, before the store finished the read")
	case <-time.After(150 * time.Millisecond):
	}

	close(release)
	require.ErrorIs(t, <-done, context.Canceled)
	mockUtxoStore.AssertExpectations(t)
}

// The wait for the permit honours the caller's context; only the read, once the permit is taken, is
// detached from it.
func TestRepository_GetTxFundingRecord_permitWaitHonoursTheCallersContext(t *testing.T) {
	repo, mockUtxoStore, _ := newRepoWithMockedUtxoStoreWith(t, func(s *settings.Settings) {
		s.Asset.ConcurrencyGetTransactionMeta = 1
	})

	entered, release := make(chan struct{}), make(chan struct{})

	mockUtxoStore.On("Get", mock.Anything, mock.Anything, mock.Anything).Run(func(mock.Arguments) {
		close(entered)
		<-release
	}).Return(&meta.Data{}, nil)

	first := chainhash.HashH([]byte{1})
	firstDone := make(chan error, 1)

	go func() {
		_, err := repo.GetTxFundingRecord(context.Background(), &first)
		firstDone <- err
	}()

	<-entered

	ctx, cancel := context.WithCancel(context.Background())
	second := chainhash.HashH([]byte{2})
	secondDone := make(chan error, 1)

	go func() {
		_, err := repo.GetTxFundingRecord(ctx, &second)
		secondDone <- err
	}()

	cancel()

	select {
	case err := <-secondDone:
		require.Error(t, err, "a cancelled wait for the permit fails")
	case <-time.After(5 * time.Second):
		t.Fatal("the permit wait ignored the caller's cancellation")
	}

	close(release)
	require.NoError(t, <-firstDone)
	mockUtxoStore.AssertNumberOfCalls(t, "Get", 1)
}

func TestRepository_GetTxFundingRecordUsesDetachedCeiling(t *testing.T) {
	repo, store, _ := newRepoWithMockedUtxoStoreWith(t, func(s *settings.Settings) {
		s.Asset.ConcurrencyGetTransactionMeta = 1
		s.Asset.FundingDetachedReadTimeout = 10 * time.Minute
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	store.On("Get", mock.MatchedBy(func(readCtx context.Context) bool {
		got, ok := readCtx.Deadline()
		return ok && time.Until(got) > 9*time.Minute && time.Until(got) <= 10*time.Minute
	}), mock.Anything, mock.Anything).Return(&meta.Data{}, nil).Once()

	_, err := repo.GetTxFundingRecord(ctx, &chainhash.Hash{})
	require.NoError(t, err)
	store.AssertExpectations(t)
}
