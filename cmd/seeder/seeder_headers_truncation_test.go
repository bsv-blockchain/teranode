package seeder

import (
	"bytes"
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// dummyBlockIndexBytes serialises a structurally-valid, but otherwise
// meaningless, BlockIndex record at the given height. Used to build
// synthetic .utxo-headers files without needing a real chain-linked block:
// the truncation tests below only need the *earlier* record(s) to parse
// successfully and the *last* record to be cut short - the content of a
// fully-written record is otherwise irrelevant to what's under test.
func dummyBlockIndexBytes(t *testing.T, height uint32) []byte {
	t.Helper()

	bi := &utxopersister.BlockIndex{
		Hash:    &chainhash.Hash{},
		Height:  height,
		TxCount: 1,
		BlockHeader: &model.BlockHeader{
			HashPrevBlock:  &chainhash.Hash{},
			HashMerkleRoot: &chainhash.Hash{},
		},
	}

	var buf bytes.Buffer
	require.NoError(t, bi.Serialise(&buf))

	return buf.Bytes()
}

// writeUtxoHeadersFile assembles a .utxo-headers file byte for byte in the
// layout WriteHeadersToStore writes (services/utxopersister/UTXOSet.go): file
// header, tip hash (32 bytes), tip height (4 bytes), then the given raw
// per-block record bytes concatenated verbatim - a caller can pass a
// deliberately truncated final record to simulate a cut-off snapshot.
func writeUtxoHeadersFile(t *testing.T, tipHeight uint32, records ...[]byte) string {
	t.Helper()

	header := fileformat.NewHeader(fileformat.FileTypeUtxoHeaders)

	data := make([]byte, 0)
	data = append(data, header.Bytes()...)

	var tipHash chainhash.Hash
	tipHash[0] = 0xee
	data = append(data, tipHash[:]...)

	heightBytes := make([]byte, 4)
	binary.LittleEndian.PutUint32(heightBytes, tipHeight)
	data = append(data, heightBytes...)

	for _, r := range records {
		data = append(data, r...)
	}

	path := filepath.Join(t.TempDir(), "truncated.utxo-headers")
	require.NoError(t, os.WriteFile(path, data, 0o600))

	return path
}

// TestProcessHeaders_TruncatedFile_ReturnsError is the regression test for the
// silent-truncation bug in processHeaders's utxo-headers read loop: cutting a
// file off mid-record - here, 10 bytes into the second block's 32-byte hash
// field - must fail the import outright rather than being misread as a clean
// end-of-records boundary. NewUTXOHeaderFromReader wraps the resulting short
// read (io.ErrUnexpectedEOF) into a *errors.Error whose rendered message
// contains "unexpected EOF"; the old `errors.Is(err, io.EOF)` check matched it
// via this package's substring-matching Is() fallback (io.EOF's message "EOF"
// is a substring of "unexpected EOF"), silently treating the truncated
// snapshot as a complete, successful import of just the genesis header.
func TestProcessHeaders_TruncatedFile_ReturnsError(t *testing.T) {
	genesisRecord := dummyBlockIndexBytes(t, 0)
	secondRecord := dummyBlockIndexBytes(t, 1)

	// The header file claims a tip height of 1 (2 records: heights 0 and 1),
	// but only the genesis record is written in full - the second record is
	// cut off 10 bytes into its 32-byte hash field.
	path := writeUtxoHeadersFile(t, 1, genesisRecord, secondRecord[:10])

	store := newTestBlockchainStore(t)

	err := processHeaders(context.Background(), ulogger.TestLogger{}, store, path)
	require.ErrorContains(t, err, "record count mismatch",
		"the record-count validation must be what rejects the file")
	require.ErrorContains(t, err, path,
		"the message must name the headers file the operator has to look at")
}

// TestProcessHeaders_BoundaryAlignedCut_ReturnsError covers the case a
// mid-record cut cannot: a file cut exactly on a record boundary produces a
// genuinely clean io.EOF, indistinguishable from a complete file by any
// error-inspection fix. Only the record-count check catches it.
func TestProcessHeaders_BoundaryAlignedCut_ReturnsError(t *testing.T) {
	genesisRecord := dummyBlockIndexBytes(t, 0)

	// The header claims a tip height of 1 (2 records: heights 0 and 1), but
	// only the genesis record is present - cut cleanly on a record boundary
	// rather than mid-record.
	path := writeUtxoHeadersFile(t, 1, genesisRecord)

	store := newTestBlockchainStore(t)

	err := processHeaders(context.Background(), ulogger.TestLogger{}, store, path)
	require.ErrorContains(t, err, "record count mismatch",
		"a boundary-aligned cut yields a clean io.EOF and must be caught by the record-count check")
	require.ErrorContains(t, err, path,
		"the message must name the headers file the operator has to look at")
	// Only genesis was read and genesis is never stored, so no block was persisted.
	require.ErrorContains(t, err, "the 0 blocks stored so far",
		"the count must be the blocks actually stored, not the records read")

	// Blocks read before the cut are held in a batch that is not full; they are stored before the
	// check, so the count includes them.
	lowerSeedHeadersBatch(t, 4)

	realStore := newTestBlockchainStore(t)
	records, _ := headerChainRecords(t, realStore, 5)

	path = writeUtxoHeadersFile(t, 8, records...)
	err = processHeaders(context.Background(), ulogger.TestLogger{}, realStore, path)
	require.ErrorContains(t, err, "record count mismatch")
	require.ErrorContains(t, err, "the 5 blocks stored so far", "the batch held at the end of the file is stored first")
}

// lowerSeedHeadersBatch sets the number of headers processHeaders stores at a time for the test.
func lowerSeedHeadersBatch(t *testing.T, size int) {
	t.Helper()

	saved := seedHeadersBatch
	seedHeadersBatch = size

	t.Cleanup(func() { seedHeadersBatch = saved })
}

// headerChainRecords builds the records of a headers file for heights 0 to count on store's genesis
// block, and the blocks of heights 1 to count.
func headerChainRecords(t *testing.T, store blockchain_store.Store, count uint32) ([][]byte, []*model.Block) {
	t.Helper()

	genesis, err := store.GetBlockByID(context.Background(), 0)
	require.NoError(t, err)

	genesisRecord, err := blockToIndexBytes(t, genesis, genesis.Header.Hash())
	require.NoError(t, err)

	records := [][]byte{genesisRecord}
	blocks := make([]*model.Block, 0, count)
	prev := genesis.Header.Hash()

	for height := uint32(1); height <= count; height++ {
		coinbase := makeCoinbaseTx(t, byte(height), byte(height>>8))
		block := &model.Block{
			Header: &model.BlockHeader{Version: 1, Timestamp: 1700000000 + height, Nonce: height, HashPrevBlock: prev,
				HashMerkleRoot: coinbase.TxIDChainHash(), Bits: genesis.Header.Bits},
			CoinbaseTx:       coinbase,
			TransactionCount: 3,
			Height:           height,
		}

		record, recordErr := blockToIndexBytes(t, block, block.Header.Hash())
		require.NoError(t, recordErr)

		records = append(records, record)
		blocks = append(blocks, block)
		prev = block.Header.Hash()
	}

	return records, blocks
}

// countingHeaderStore counts the blocks that reach StoreBlock; a store with no StoreSeedHeaders
// of its own, as a wrapper that embeds blockchain.Store is.
type countingHeaderStore struct {
	blockchain_store.Store
	storeBlockCalls int
}

func (c *countingHeaderStore) StoreBlock(ctx context.Context, block *model.Block, peerID string, opts ...blockchainoptions.StoreBlockOption) (uint64, uint32, error) {
	c.storeBlockCalls++

	return c.Store.StoreBlock(ctx, block, peerID, opts...)
}

// batchingHeaderStore passes StoreSeedHeaders on to the SQL store under it, or answers refuse, or
// answers that a block exists, and counts the runs.
type batchingHeaderStore struct {
	*countingHeaderStore
	refuse      bool
	blockExists bool
	failWith    error
	runs        int
}

func (b *batchingHeaderStore) StoreSeedHeaders(ctx context.Context, blocks []*model.Block, peerID string, opts ...blockchainoptions.StoreBlockOption) (bool, error) {
	b.runs++

	if b.refuse {
		return false, nil
	}

	if b.blockExists {
		return false, errors.NewBlockExistsError("a block of the run is stored")
	}

	if b.failWith != nil {
		return false, b.failWith
	}

	return b.Store.(seedHeaderStorer).StoreSeedHeaders(ctx, blocks, peerID, opts...)
}

// processHeaders stores a re-run over a prefix that ends part way through a batch, whether the store
// takes a run, refuses it, answers that a block exists, or has no StoreSeedHeaders, and ends with every
// block stored once.
func TestProcessHeaders_StoresInBatchesAndResumesOverAStoredPrefix(t *testing.T) {
	lowerSeedHeadersBatch(t, 4)

	tests := []struct {
		name        string
		wrap        func(store blockchain_store.Store) (blockchain_store.Store, func() (storeBlockCalls, runs int))
		wantBatched bool
	}{
		{
			name: "a store that takes a run",
			wrap: func(store blockchain_store.Store) (blockchain_store.Store, func() (int, int)) {
				wrapped := &batchingHeaderStore{countingHeaderStore: &countingHeaderStore{Store: store}}

				return wrapped, func() (int, int) { return wrapped.storeBlockCalls, wrapped.runs }
			},
			wantBatched: true,
		},
		{
			name: "a store that refuses the run",
			wrap: func(store blockchain_store.Store) (blockchain_store.Store, func() (int, int)) {
				wrapped := &batchingHeaderStore{countingHeaderStore: &countingHeaderStore{Store: store}, refuse: true}

				return wrapped, func() (int, int) { return wrapped.storeBlockCalls, wrapped.runs }
			},
		},
		{
			name: "a store whose run answers that a block exists",
			wrap: func(store blockchain_store.Store) (blockchain_store.Store, func() (int, int)) {
				wrapped := &batchingHeaderStore{countingHeaderStore: &countingHeaderStore{Store: store}, blockExists: true}

				return wrapped, func() (int, int) { return wrapped.storeBlockCalls, wrapped.runs }
			},
		},
		{
			name: "a store with no StoreSeedHeaders",
			wrap: func(store blockchain_store.Store) (blockchain_store.Store, func() (int, int)) {
				wrapped := &countingHeaderStore{Store: store}

				return wrapped, func() (int, int) { return wrapped.storeBlockCalls, 0 }
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			inner := newTestBlockchainStore(t)
			store, counts := test.wrap(inner)
			records, blocks := headerChainRecords(t, inner, 14)

			// The first run stops after 6 blocks, part way through its second batch of 4.
			firstRun := writeUtxoHeadersFile(t, 6, records[:7]...)
			require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, store, firstRun))

			// The second run reads all 14: its first batch is stored already, its second half so, and
			// the rest is stored in batches of 4 and a last batch of 2.
			secondRun := writeUtxoHeadersFile(t, 14, records...)
			require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, store, secondRun))

			for height, block := range blocks {
				stored, err := inner.GetBlockByID(ctx, uint64(height+1))
				require.NoError(t, err)
				require.Equal(t, block.Hash().String(), stored.Hash().String(), "height %d", height+1)

				_, meta, err := inner.GetBlockHeader(ctx, block.Hash())
				require.NoError(t, err)
				require.Equal(t, uint64(3), meta.TxCount)
			}

			best, _, err := inner.GetBestBlockHeader(ctx)
			require.NoError(t, err)
			require.Equal(t, blocks[13].Hash().String(), best.Hash().String())

			storeBlockCalls, runs := counts()
			if test.wantBatched {
				require.Zero(t, storeBlockCalls, "every block goes in a run")
				require.Equal(t, 6, runs, "two runs for the first file and four for the second, the first of them stored already")
			} else {
				require.Positive(t, storeBlockCalls, "the blocks go through StoreBlock")
			}
		})
	}
}

// A run that fails with an error other than ErrBlockExists stops the header pass: the blocks do not
// go on to StoreBlock, one at a time.
func TestProcessHeaders_StopsWhenARunFails(t *testing.T) {
	inner := newTestBlockchainStore(t)
	store := &batchingHeaderStore{countingHeaderStore: &countingHeaderStore{Store: inner}, failWith: errors.NewStorageError("the run failed")}
	records, _ := headerChainRecords(t, inner, 6)

	err := processHeaders(context.Background(), ulogger.TestLogger{}, store, writeUtxoHeadersFile(t, 6, records...))
	require.ErrorContains(t, err, "failed to add blocks")
	require.ErrorContains(t, err, "the run failed")
	require.Zero(t, store.storeBlockCalls)
	require.Equal(t, 1, store.runs)
}

// TestProcessHeaders_V1File_FinishesCleanly guards the V1 (no-coinbase) path
// against the new record-count validation: processHeaders still supports V1
// utxo-headers files, and the invariant applies identically to both formats.
func TestProcessHeaders_V1File_FinishesCleanly(t *testing.T) {
	ctx := context.Background()
	store := newTestBlockchainStore(t)

	genesis, err := store.GetBlockByID(ctx, 0)
	require.NoError(t, err)

	genesisRecord, err := blockToIndexBytesV1(t, genesis, genesis.Header.Hash())
	require.NoError(t, err)

	coinbase := makeCoinbaseTx(t, 1, 1)
	root := coinbase.TxIDChainHash()

	block1 := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1700000001,
			Nonce:          1,
			HashPrevBlock:  genesis.Header.Hash(),
			HashMerkleRoot: root,
			Bits:           genesis.Header.Bits,
		},
		CoinbaseTx:       coinbase,
		TransactionCount: 1,
		Height:           1,
	}
	block1Hash := block1.Header.Hash()

	block1Record, err := blockToIndexBytesV1(t, block1, block1Hash)
	require.NoError(t, err)

	path := writeV1UtxoHeadersFile(t, 1, genesisRecord, block1Record)

	require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, store, path))

	stored, err := store.GetBlockByID(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, block1Hash.String(), stored.Header.Hash().String())
}

// TestLoadCoinbaseTxs_TruncatedFile_ReturnsError is the same regression, for
// loadCoinbaseTxs's independent utxo-headers read loop.
func TestLoadCoinbaseTxs_TruncatedFile_ReturnsError(t *testing.T) {
	firstRecord := dummyBlockIndexBytes(t, 0)
	secondRecord := dummyBlockIndexBytes(t, 1)

	path := writeUtxoHeadersFile(t, 1, firstRecord, secondRecord[:10])

	_, err := loadCoinbaseTxs(ulogger.TestLogger{}, path)
	require.ErrorContains(t, err, "record count mismatch",
		"the record-count validation must be what rejects the file")
	require.ErrorContains(t, err, "likely truncated",
		"reading fewer records than promised must be diagnosed as truncation")
	require.ErrorContains(t, err, path,
		"the message must name the headers file the operator has to look at")
}

// TestLoadCoinbaseTxs_ExtraRecords_ReportsCountMismatchNotTruncation: more
// records than tipHeight+1 is a mismatch too, and the error must not describe
// it as truncation.
func TestLoadCoinbaseTxs_ExtraRecords_ReportsCountMismatchNotTruncation(t *testing.T) {
	path := writeUtxoHeadersFile(t, 0, dummyBlockIndexBytes(t, 0), dummyBlockIndexBytes(t, 1))

	_, err := loadCoinbaseTxs(ulogger.TestLogger{}, path)
	require.ErrorContains(t, err, "expected 1 records (heights 0..0), read 2")
	// The phrase, not the bare word: the message now names the headers file,
	// and writeUtxoHeadersFile calls it "truncated.utxo-headers", so matching
	// "truncated" alone would hit the path rather than the diagnosis.
	require.NotContains(t, err.Error(), "likely truncated")
}

// TestLoadCoinbaseTxs_TruncatedFile_ReturnsPartialMap is the regression test
// for the caller-visible fallout of the truncation fix: loadCoinbaseTxs must
// still hand back whatever coinbases it read before hitting the truncation,
// not discard them. Before this fix, the function returned (nil, err) on
// truncation, and the sole caller (processUTXOs) replaced that with a
// completely empty map on any error - so a headers file truncated after the
// first several blocks lost every coinbase input, not just the ones past the
// cut. Returning the partial map alongside the error preserves the
// pre-truncation-fix best-effort behaviour (use whatever was read) while
// still surfacing the truncation via a non-nil error.
func TestLoadCoinbaseTxs_TruncatedFile_ReturnsPartialMap(t *testing.T) {
	store := newTestBlockchainStore(t)
	ctx := context.Background()

	genesis, err := store.GetBlockByID(ctx, 0)
	require.NoError(t, err)

	genesisRecord, err := blockToIndexBytes(t, genesis, genesis.Header.Hash())
	require.NoError(t, err)

	coinbase1 := makeCoinbaseTx(t, 1, 1)
	block1 := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1700000001,
			Nonce:          1,
			HashPrevBlock:  genesis.Header.Hash(),
			HashMerkleRoot: coinbase1.TxIDChainHash(),
			Bits:           genesis.Header.Bits,
		},
		CoinbaseTx:       coinbase1,
		TransactionCount: 1,
		Height:           1,
	}
	block1Record, err := blockToIndexBytes(t, block1, block1.Header.Hash())
	require.NoError(t, err)

	coinbase2 := makeCoinbaseTx(t, 2, 2)
	block2 := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1700000002,
			Nonce:          2,
			HashPrevBlock:  block1.Header.Hash(),
			HashMerkleRoot: coinbase2.TxIDChainHash(),
			Bits:           genesis.Header.Bits,
		},
		CoinbaseTx:       coinbase2,
		TransactionCount: 1,
		Height:           2,
	}
	block2Record, err := blockToIndexBytes(t, block2, block2.Header.Hash())
	require.NoError(t, err)

	// The file claims a tip height of 2 (3 records: heights 0, 1, 2), but
	// block2's record is cut off 10 bytes into its hash field - block1's
	// coinbase was fully read before the truncation hits.
	path := writeUtxoHeadersFile(t, 2, genesisRecord, block1Record, block2Record[:10])

	coinbaseTxs, err := loadCoinbaseTxs(ulogger.TestLogger{}, path)
	require.Error(t, err, "a truncated utxo-headers file must still be reported as an error")
	require.NotNil(t, coinbaseTxs, "the partial map read before truncation must not be discarded")

	got, ok := coinbaseTxs[*coinbase1.TxIDChainHash()]
	require.True(t, ok, "block1's coinbase was fully read before the truncation and must survive in the partial map")
	require.Equal(t, coinbase1.TxIDChainHash().String(), got.TxIDChainHash().String())

	_, ok = coinbaseTxs[*coinbase2.TxIDChainHash()]
	require.False(t, ok, "block2's coinbase was never fully read and must not appear")
}

// TestLoadCoinbaseTxs_UndecodableRecord_ReturnsPartialMap is the
// regression test for the decode/IO-error exit distinct from truncation: a
// final record that is read in full (unlike the mid-record cuts above, which
// hit io.ErrUnexpectedEOF and are caught by the record-count check) but whose
// coinbase bytes fail to decode as a transaction. Before the fix this path
// discarded every coinbase read so far; it must now hand back the partial map,
// just like the count-mismatch path does.
func TestLoadCoinbaseTxs_UndecodableRecord_ReturnsPartialMap(t *testing.T) {
	store := newTestBlockchainStore(t)
	ctx := context.Background()

	genesis, err := store.GetBlockByID(ctx, 0)
	require.NoError(t, err)

	genesisRecord, err := blockToIndexBytes(t, genesis, genesis.Header.Hash())
	require.NoError(t, err)

	coinbase1 := makeCoinbaseTx(t, 1, 1)
	block1 := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1700000001,
			Nonce:          1,
			HashPrevBlock:  genesis.Header.Hash(),
			HashMerkleRoot: coinbase1.TxIDChainHash(),
			Bits:           genesis.Header.Bits,
		},
		CoinbaseTx:       coinbase1,
		TransactionCount: 1,
		Height:           1,
	}
	block1Record, err := blockToIndexBytes(t, block1, block1.Header.Hash())
	require.NoError(t, err)

	// A fully-present final record: 32 (hash) + 4 (height) + 8 (txCount) + 80
	// (block header) bytes, followed by a coinbase length of 4 and four bytes
	// that are not a decodable transaction. This reaches the non-EOF error
	// exit in the read loop, unlike the mid-record cuts used by the truncation
	// tests above.
	badRecord := append([]byte{}, block1Record[:124]...)
	badRecord = append(badRecord, 0x04, 0x00, 0x00, 0x00, 0xde, 0xad, 0xbe, 0xef)

	path := writeUtxoHeadersFile(t, 2, genesisRecord, block1Record, badRecord)

	coinbaseTxs, err := loadCoinbaseTxs(ulogger.TestLogger{}, path)
	require.Error(t, err, "an undecodable record must still be reported as an error")
	require.NotNil(t, coinbaseTxs, "the partial map read before the undecodable record must not be discarded")

	got, ok := coinbaseTxs[*coinbase1.TxIDChainHash()]
	require.True(t, ok, "block1's coinbase was fully read before the undecodable record and must survive in the partial map")
	require.Equal(t, coinbase1.TxIDChainHash().String(), got.TxIDChainHash().String())
}

// TestProcessHeaders_CompleteFile_FinishesCleanly is the positive-path
// counterpart to the truncation regression test above: a well-formed,
// complete utxo-headers file (tip height matches the number of records
// actually written) must import cleanly, with every non-genesis header
// stored - guarding against the new record-count validation rejecting a
// legitimate, complete snapshot.
func TestProcessHeaders_CompleteFile_FinishesCleanly(t *testing.T) {
	ctx := context.Background()
	store := newTestBlockchainStore(t)

	genesis, err := store.GetBlockByID(ctx, 0)
	require.NoError(t, err)

	genesisRecord, err := blockToIndexBytes(t, genesis, genesis.Header.Hash())
	require.NoError(t, err)

	coinbase := makeCoinbaseTx(t, 1, 1)
	root := coinbase.TxIDChainHash()

	block1 := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1700000001,
			Nonce:          1,
			HashPrevBlock:  genesis.Header.Hash(),
			HashMerkleRoot: root,
			Bits:           genesis.Header.Bits,
		},
		CoinbaseTx:       coinbase,
		TransactionCount: 1,
		Height:           1,
	}
	block1Hash := block1.Header.Hash()

	block1Record, err := blockToIndexBytes(t, block1, block1Hash)
	require.NoError(t, err)

	path := writeUtxoHeadersFile(t, 1, genesisRecord, block1Record)

	require.NoError(t, processHeaders(ctx, ulogger.TestLogger{}, store, path))

	stored, err := store.GetBlockByID(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, block1Hash.String(), stored.Header.Hash().String())
}

// blockToIndexBytes serialises a model.Block into the BlockIndex wire format
// processHeaders/loadCoinbaseTxs read back, mirroring what WriteHeadersToStore
// produces for a real block.
func blockToIndexBytes(t *testing.T, block *model.Block, hash *chainhash.Hash) ([]byte, error) {
	t.Helper()

	bi := &utxopersister.BlockIndex{
		Hash:        hash,
		Height:      block.Height,
		TxCount:     block.TransactionCount,
		BlockHeader: block.Header,
		CoinbaseTx:  block.CoinbaseTx,
	}

	var buf bytes.Buffer
	if err := bi.Serialise(&buf); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

// blockToIndexBytesV1 serialises a model.Block into the legacy V1 BlockIndex
// wire format: hash, height, tx count and block header only - no coinbase
// length/data fields at all. NewUTXOHeaderFromReader(reader, isV1=true) never
// reads a coinbase field, so a V1 record carries none, unlike
// BlockIndex.Serialise (which always writes a V2-shaped record).
func blockToIndexBytesV1(t *testing.T, block *model.Block, hash *chainhash.Hash) ([]byte, error) {
	t.Helper()

	var buf bytes.Buffer

	if _, err := buf.Write(hash[:]); err != nil {
		return nil, err
	}

	var heightBytes [4]byte
	binary.LittleEndian.PutUint32(heightBytes[:], block.Height)

	if _, err := buf.Write(heightBytes[:]); err != nil {
		return nil, err
	}

	var txCountBytes [8]byte
	binary.LittleEndian.PutUint64(txCountBytes[:], block.TransactionCount)

	if _, err := buf.Write(txCountBytes[:]); err != nil {
		return nil, err
	}

	if err := block.Header.ToWireBlockHeader().Serialize(&buf); err != nil {
		return nil, err
	}

	return buf.Bytes(), nil
}

// writeV1UtxoHeadersFile is writeUtxoHeadersFile's V1 counterpart: it emits
// the legacy "U-H-1.0 " magic instead of the V2 default NewHeader produces, so
// the read loop takes the isV1 branch.
func writeV1UtxoHeadersFile(t *testing.T, tipHeight uint32, records ...[]byte) string {
	t.Helper()

	data := make([]byte, 0)
	data = append(data, []byte("U-H-1.0 ")...)

	var tipHash chainhash.Hash
	tipHash[0] = 0xee
	data = append(data, tipHash[:]...)

	heightBytes := make([]byte, 4)
	binary.LittleEndian.PutUint32(heightBytes, tipHeight)
	data = append(data, heightBytes...)

	for _, r := range records {
		data = append(data, r...)
	}

	path := filepath.Join(t.TempDir(), "v1.utxo-headers")
	require.NoError(t, os.WriteFile(path, data, 0o600))

	return path
}

// TestLoadCoinbaseTxs_CompleteFile_FinishesCleanly is the positive-path
// counterpart to TestLoadCoinbaseTxs_TruncatedFile_ReturnsError: a complete
// V2 utxo-headers file must still yield its coinbase transactions without
// the new record-count validation rejecting it.
func TestLoadCoinbaseTxs_CompleteFile_FinishesCleanly(t *testing.T) {
	store := newTestBlockchainStore(t)
	ctx := context.Background()

	genesis, err := store.GetBlockByID(ctx, 0)
	require.NoError(t, err)

	genesisRecord, err := blockToIndexBytes(t, genesis, genesis.Header.Hash())
	require.NoError(t, err)

	coinbase := makeCoinbaseTx(t, 1, 1)
	root := coinbase.TxIDChainHash()

	block1 := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1700000001,
			Nonce:          1,
			HashPrevBlock:  genesis.Header.Hash(),
			HashMerkleRoot: root,
			Bits:           genesis.Header.Bits,
		},
		CoinbaseTx:       coinbase,
		TransactionCount: 1,
		Height:           1,
	}
	block1Hash := block1.Header.Hash()

	block1Record, err := blockToIndexBytes(t, block1, block1Hash)
	require.NoError(t, err)

	path := writeUtxoHeadersFile(t, 1, genesisRecord, block1Record)

	coinbaseTxs, err := loadCoinbaseTxs(ulogger.TestLogger{}, path)
	require.NoError(t, err)

	got, ok := coinbaseTxs[*coinbase.TxIDChainHash()]
	require.True(t, ok, "block1's coinbase must be recovered")
	require.Equal(t, coinbase.TxIDChainHash().String(), got.TxIDChainHash().String())
}
