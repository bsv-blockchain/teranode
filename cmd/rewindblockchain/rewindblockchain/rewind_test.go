package rewindblockchain

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	gosubtree "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxoaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	utxofields "github.com/bsv-blockchain/teranode/stores/utxo/fields"
	storelogger "github.com/bsv-blockchain/teranode/stores/utxo/logger"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	testAerospike "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

// -----------------------------------------------------------------------------
// Helpers
// -----------------------------------------------------------------------------

// makeCoinbaseTx builds a unique coinbase-style tx by taking a base hex and
// replacing a handful of bytes in the scriptsig's arbitrary-data region. All
// tests run with ChainCfgParams.ChainCfgParams = RegressionNetParams and
// block.Header.Version = 1, so BIP34 height validation is skipped entirely.
// Nevertheless we encode the height for tidiness and keep each coinbase's
// txid distinct by varying the 12-byte "nonce" region.
func makeCoinbaseTx(t *testing.T, heightByte byte, nonceSalt byte) *bt.Tx {
	t.Helper()
	// Layout of the coinbase scriptsig taken from stores/blockchain/sql/sql_test.go:
	//   17 030X00 00 2f6d312d65752f <12 bytes extraNonce>
	// We flip heightByte in position 6 and a byte of the extraNonce to vary txid.
	base := "01000000010000000000000000000000000000000000000000000000000000000000000000" +
		"ffffffff17030100002f6d312d65752f29c267ffea1adb87f33b398fffffffff" +
		"03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88ac" +
		"aa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588ac" +
		"aa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac" +
		"00000000"

	b, err := hex.DecodeString(base)
	require.NoError(t, err)

	// The scriptsig starts at offset 42 (after version 4 + tx_in_count 1 +
	// prev hash 32 + prev idx 4 + script len 1 = 42). Script opcodes at
	// script[0..3] = "03 XX 00 00" push the 3-byte height.
	//
	// The 2f6d312d65752f string starts at script offset 4, length 7 (= /m1-eu/).
	// The 12-byte extraNonce follows from script offset 11 to script offset 22.
	//
	// In the byte stream above, script starts at byte 42.
	const scriptStart = 42
	b[scriptStart+1] = heightByte // height byte (low byte of 3-byte push)
	b[scriptStart+11] = nonceSalt // first byte of extraNonce
	b[scriptStart+22] = nonceSalt ^ 0xff

	tx, err := bt.NewTxFromBytes(b)
	require.NoError(t, err)

	return tx
}

// makeRegularTx builds a unique "regular" (non-coinbase) extended-format tx by
// mutating a byte in the canonical extended-format hex used elsewhere in the
// repo. The extended format encodes previous outputs inline, which is what
// PreviousOutputsDecorate relies on for Unspend during rewind.
func makeRegularTx(t *testing.T, salt byte) *bt.Tx {
	t.Helper()
	// Canonical extended-format tx hex from stores/utxo/sql/sql_test.go:77-82.
	// Byte offset math: Version(4) + EF marker (6 "0000000000ef") = 10 bytes of
	// preamble, then input_count (1) at 10, then the first input's previous
	// tx hash (32 bytes) starts at 11. Replacing a byte in this prev-hash
	// region changes which UTXO the tx claims to spend, producing a brand-new
	// txid without breaking parsing.
	base := "010000000000000000ef01032e38e9c0a84c6046d687d10556dcacc41d275ec55fc00779ac88fdf357a18700000000" +
		"8c493046022100c352d3dd993a981beba4a63ad15c209275ca9470abfcd57da93b58e4eb5dce82022100840792bc1f456062819f15d33ee7055cf7b5" +
		"ee1af1ebcc6028d9cdb1c3af7748014104f46db5e9d61a9dc27b8d64ad23e7383a4e6ca164593c2527c038c0857eb67ee8e825dca65046b82c933158" +
		"6c82e0fd1f633f25f87c161bc6f8a630121df2b3d3ffffffff00f2052a010000001976a91471d7dd96d9edda09180fe9d57a477b5acc9cad1188ac02" +
		"00e32321000000001976a914c398efa9c392ba6013c5e04ee729755ef7f58b3288ac000fe208010000001976a914948c765a6914d43f2a7ac177da2c" +
		"2f6b52de3d7c88ac00000000"

	b, err := hex.DecodeString(base)
	require.NoError(t, err)

	// Flip a byte in the prev-tx-hash region (bytes 11..43). Using offset 20
	// lands us cleanly inside the 32-byte hash so only the parent reference
	// changes — no structural re-parsing needed.
	b[20] ^= salt

	tx, err := bt.NewTxFromBytes(b)
	require.NoError(t, err)

	return tx
}

// makeSubtreeAndStore builds a single subtree with a coinbase placeholder at
// index 0 and the supplied tx hashes appended, serializes it, writes the
// serialized bytes to the blob store under the subtree root hash, and returns
// the root hash. Callers use the returned hash as the block's Subtrees entry.
func makeSubtreeAndStore(t *testing.T, ctx context.Context, store interface {
	Set(ctx context.Context, key []byte, ft fileformat.FileType, value []byte, opts ...blobOption) error
}, nodes []subtreeNode) *chainhash.Hash {
	t.Helper()

	// height 2 = 4-leaf tree (coinbase placeholder + up to 3 tx nodes).
	st, err := gosubtree.NewTree(2)
	require.NoError(t, err)
	require.NoError(t, st.AddCoinbaseNode())

	for _, n := range nodes {
		require.NoError(t, st.AddNode(n.hash, n.fee, n.size))
	}

	serialized, err := st.Serialize()
	require.NoError(t, err)

	root := st.RootHash()
	require.NotNil(t, root)

	require.NoError(t, store.Set(ctx, root[:], fileformat.FileTypeSubtree, serialized))

	return root
}

// subtreeNode bundles the three values AddNode takes so we can pass slices.
type subtreeNode struct {
	hash chainhash.Hash
	fee  uint64
	size uint64
}

// blobOption is a minimal interface alias so we don't pull the options
// package into the helper signature just for the (unused) opts variadic.
type blobOption interface{}

// setBlockAssemblerState encodes a target height + header into the
// LE-uint32|header-bytes format that Rewind's preflight reads.
func setBlockAssemblerState(ctx context.Context, store blockchain_store.Store, height uint32, header *model.BlockHeader) error {
	headerBytes := header.Bytes()
	payload := make([]byte, 4, 4+len(headerBytes))
	binary.LittleEndian.PutUint32(payload, height)
	payload = append(payload, headerBytes...)
	return store.SetState(ctx, "BlockAssembler", payload)
}

// -----------------------------------------------------------------------------
// Integration test
// -----------------------------------------------------------------------------

// TestRewindBlockchain_Integration exercises the full Rewind pipeline against
// sqlitememory blockchain + UTXO stores and an in-memory blob store. The
// fixture builds a 4-block main chain with a losing fork at height 3, seeds
// unmined and conflicting txs, seeds a multi-block tx referenced by both a
// surviving block and a deleted fork block, then runs Rewind(target=2) and
// asserts.
func TestRewindBlockchain_Integration(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	tSettings := test.CreateBaseTestSettings(t)
	// Make sure UTXO batcher fires synchronously in-test (mirrors the setup in
	// stores/utxo/sql/sql_test.go).
	tSettings.BatcherDrainMode = true

	// -------------------------------------------------------------------
	// 1. Build stores
	// -------------------------------------------------------------------
	bcURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)
	bcStore, err := blockchainsql.New(logger, bcURL, tSettings)
	require.NoError(t, err)

	utxoURL, err := url.Parse("sqlitememory:///rewind-utxo")
	require.NoError(t, err)
	utxoStore, err := utxosql.New(ctx, logger, tSettings, utxoURL)
	require.NoError(t, err)

	subtreeStore := memory.New()

	// -------------------------------------------------------------------
	// 2. Build coinbase + regular txs
	// -------------------------------------------------------------------
	coinbase1 := makeCoinbaseTx(t, 0x01, 0x01)    // block height 1
	coinbase2 := makeCoinbaseTx(t, 0x02, 0x02)    // block height 2
	coinbase3 := makeCoinbaseTx(t, 0x03, 0x03)    // block height 3
	coinbase4 := makeCoinbaseTx(t, 0x04, 0x04)    // block height 4
	coinbase3alt := makeCoinbaseTx(t, 0x03, 0x13) // fork block at height 3

	// Ensure distinct txids.
	seen := map[string]struct{}{}
	for _, tx := range []*bt.Tx{coinbase1, coinbase2, coinbase3, coinbase4, coinbase3alt} {
		seen[tx.TxID()] = struct{}{}
	}
	require.Len(t, seen, 5, "coinbases should have 5 distinct txids")

	// utxoParent is a single synthetic "root" transaction that we put into the
	// UTXO store before any other regular tx. Every regular tx in this test
	// has its input[0].PreviousTxID rewritten to point at utxoParent.
	//
	// Rewind's Unspend path now tolerates both ErrTxNotFound and ErrNotFound
	// (tx_delete.go isNotFound), so the Rewind pipeline itself no longer
	// requires a real parent row. We still need utxoParent because the SQL
	// UTXO store's WithConflicting Create path inserts into conflicting_children
	// using a subquery on the parent's transactions.id — without a real parent
	// row, the insert fails the transaction_id NOT NULL constraint during
	// seeding (long before Rewind runs). See stores/utxo/sql/sql.go:1231.
	utxoParent := makeRegularTx(t, 0xA0)

	// One "regular" (non-coinbase) tx per block's subtree. Each must have a
	// unique txid so UTXO store Create doesn't collide.
	regTx1 := makeRegularTx(t, 0x01)
	regTx2 := makeRegularTx(t, 0x02)
	regTx3 := makeRegularTx(t, 0x03)
	regTx4 := makeRegularTx(t, 0x04)

	// The "multi-blockID" tx: will be mined into both block2 (surviving) and
	// block3alt (deleted on rewind target=2). After rewind, BlockIDs should
	// contain only the surviving block2 id.
	multiBlockTx := makeRegularTx(t, 0x05)

	// Unmined + conflicting txs.
	unmined1 := makeRegularTx(t, 0x10)
	unmined2 := makeRegularTx(t, 0x11)
	conflictingTx := makeRegularTx(t, 0x20)

	// Retarget every regular tx's first input at utxoParent, and bump each
	// SequenceNumber so that after the shared PreviousTxID the resulting
	// txids remain distinct. Do this BEFORE building subtrees — subtrees
	// embed the tx hashes, which change as a result.
	retargets := []*bt.Tx{regTx1, regTx2, regTx3, regTx4, multiBlockTx, unmined1, unmined2, conflictingTx}
	for i, tx := range retargets {
		require.NotEmpty(t, tx.Inputs, "tx has no inputs")
		require.NoError(t, tx.Inputs[0].PreviousTxIDAdd(utxoParent.TxIDChainHash()))
		tx.Inputs[0].SequenceNumber = 0xFFFF0000 + uint32(i)
	}

	// Sanity: all retargeted txs have distinct ids + different from utxoParent.
	txidSet := map[string]struct{}{utxoParent.TxID(): {}}
	for _, tx := range retargets {
		txidSet[tx.TxID()] = struct{}{}
	}
	require.Len(t, txidSet, 1+len(retargets), "retargeted txs must have distinct txids")

	// -------------------------------------------------------------------
	// 3. Build subtrees and write them to the blob store
	// -------------------------------------------------------------------
	subtreeStoreAdapter := blobStoreSet{store: subtreeStore}

	subtree1Root := makeSubtreeAndStore(t, ctx, subtreeStoreAdapter, []subtreeNode{
		{hash: *regTx1.TxIDChainHash(), fee: 1, size: uint64(regTx1.Size())},
	})

	// block2's subtree contains the multiBlockTx so that when block2 survives
	// the rewind and we trim BlockIDs on multiBlockTx, we can later verify the
	// surviving blockID matches block2's.
	subtree2Root := makeSubtreeAndStore(t, ctx, subtreeStoreAdapter, []subtreeNode{
		{hash: *regTx2.TxIDChainHash(), fee: 1, size: uint64(regTx2.Size())},
		{hash: *multiBlockTx.TxIDChainHash(), fee: 1, size: uint64(multiBlockTx.Size())},
	})

	subtree3Root := makeSubtreeAndStore(t, ctx, subtreeStoreAdapter, []subtreeNode{
		{hash: *regTx3.TxIDChainHash(), fee: 1, size: uint64(regTx3.Size())},
	})

	subtree4Root := makeSubtreeAndStore(t, ctx, subtreeStoreAdapter, []subtreeNode{
		{hash: *regTx4.TxIDChainHash(), fee: 1, size: uint64(regTx4.Size())},
	})

	// block3alt references the multiBlockTx — this is the trigger for the
	// "trim BlockIDs, don't delete" branch in phase 2.
	subtree3altRoot := makeSubtreeAndStore(t, ctx, subtreeStoreAdapter, []subtreeNode{
		{hash: *multiBlockTx.TxIDChainHash(), fee: 1, size: uint64(multiBlockTx.Size())},
	})

	// -------------------------------------------------------------------
	// 4. Build blocks and store them
	// -------------------------------------------------------------------
	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	// Previous block hash for block1 = regtest genesis, computed from
	// RegressionNetParams.GenesisHash.
	genesisHash := tSettings.ChainCfgParams.GenesisHash

	block1 := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1700000001,
			Nonce:          1,
			HashPrevBlock:  genesisHash,
			HashMerkleRoot: subtree1Root,
			Bits:           *bits,
		},
		CoinbaseTx:       coinbase1,
		TransactionCount: 2,
		Subtrees:         []*chainhash.Hash{subtree1Root},
	}

	block2 := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1700000002,
			Nonce:          2,
			HashPrevBlock:  block1.Hash(),
			HashMerkleRoot: subtree2Root,
			Bits:           *bits,
		},
		CoinbaseTx:       coinbase2,
		TransactionCount: 3,
		Subtrees:         []*chainhash.Hash{subtree2Root},
	}

	block3 := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1700000003,
			Nonce:          3,
			HashPrevBlock:  block2.Hash(),
			HashMerkleRoot: subtree3Root,
			Bits:           *bits,
		},
		CoinbaseTx:       coinbase3,
		TransactionCount: 2,
		Subtrees:         []*chainhash.Hash{subtree3Root},
	}

	block4 := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1700000004,
			Nonce:          4,
			HashPrevBlock:  block3.Hash(),
			HashMerkleRoot: subtree4Root,
			Bits:           *bits,
		},
		CoinbaseTx:       coinbase4,
		TransactionCount: 2,
		Subtrees:         []*chainhash.Hash{subtree4Root},
	}

	// Losing fork: branches off block2.
	block3alt := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			Timestamp:      1700000013,
			Nonce:          13,
			HashPrevBlock:  block2.Hash(),
			HashMerkleRoot: subtree3altRoot,
			Bits:           *bits,
		},
		CoinbaseTx:       coinbase3alt,
		TransactionCount: 2,
		Subtrees:         []*chainhash.Hash{subtree3altRoot},
	}

	// Sanity: block3 and block3alt must have different hashes.
	require.NotEqual(t, block3.Hash().String(), block3alt.Hash().String())

	// Store blocks. Main chain has highest cumulative work so block4 is tip.
	block1ID, _, err := bcStore.StoreBlock(ctx, block1, "peer", blockchainoptions.WithMinedSet(true))
	require.NoError(t, err)

	block2ID, _, err := bcStore.StoreBlock(ctx, block2, "peer", blockchainoptions.WithMinedSet(true))
	require.NoError(t, err)

	block3ID, _, err := bcStore.StoreBlock(ctx, block3, "peer", blockchainoptions.WithMinedSet(true))
	require.NoError(t, err)

	block4ID, _, err := bcStore.StoreBlock(ctx, block4, "peer", blockchainoptions.WithMinedSet(true))
	require.NoError(t, err)

	// Fork stored *after* the main chain; its cumulative work ties with block3
	// on the main chain but since block3 was first, it remains the winning
	// side. Storing after is fine: we don't care which side is "main" per-se,
	// we just need block3alt to be enumerated by ListBlockRefsAboveHeight(2).
	block3altID, _, err := bcStore.StoreBlock(ctx, block3alt, "peer", blockchainoptions.WithMinedSet(true))
	require.NoError(t, err)

	// Best block should be block4 (height 4).
	_, bestMetaPre, err := bcStore.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(4), bestMetaPre.Height)

	// -------------------------------------------------------------------
	// 5. Seed the UTXO store
	// -------------------------------------------------------------------
	// utxoParent — the synthetic parent every regular tx points at. Mined
	// into block1 so it isn't scooped up by the unmined iterator during
	// Phase 1 of Rewind. Its presence satisfies the SQL store's
	// conflicting_children FK constraint when we later create conflictingTx.
	_, err = utxoStore.Create(ctx, utxoParent, 0, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: uint32(block1ID), BlockHeight: 1, SubtreeIdx: 0}))
	require.NoError(t, err)

	// Coinbases (mined into their respective blocks).
	_, err = utxoStore.Create(ctx, coinbase1, 0, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: uint32(block1ID), BlockHeight: 1, SubtreeIdx: 0}))
	require.NoError(t, err)
	_, err = utxoStore.Create(ctx, coinbase2, 0, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: uint32(block2ID), BlockHeight: 2, SubtreeIdx: 0}))
	require.NoError(t, err)
	_, err = utxoStore.Create(ctx, coinbase3, 0, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: uint32(block3ID), BlockHeight: 3, SubtreeIdx: 0}))
	require.NoError(t, err)
	_, err = utxoStore.Create(ctx, coinbase4, 0, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: uint32(block4ID), BlockHeight: 4, SubtreeIdx: 0}))
	require.NoError(t, err)
	_, err = utxoStore.Create(ctx, coinbase3alt, 0, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: uint32(block3altID), BlockHeight: 3, SubtreeIdx: 0}))
	require.NoError(t, err)

	// Regular block txs.
	_, err = utxoStore.Create(ctx, regTx1, 0, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: uint32(block1ID), BlockHeight: 1, SubtreeIdx: 0}))
	require.NoError(t, err)
	_, err = utxoStore.Create(ctx, regTx2, 0, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: uint32(block2ID), BlockHeight: 2, SubtreeIdx: 0}))
	require.NoError(t, err)
	_, err = utxoStore.Create(ctx, regTx3, 0, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: uint32(block3ID), BlockHeight: 3, SubtreeIdx: 0}))
	require.NoError(t, err)
	_, err = utxoStore.Create(ctx, regTx4, 0, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: uint32(block4ID), BlockHeight: 4, SubtreeIdx: 0}))
	require.NoError(t, err)

	// Multi-blockID tx: mined into both block2 (survives) and block3alt (deleted).
	_, err = utxoStore.Create(ctx, multiBlockTx, 0,
		utxo.WithMinedBlockInfo(
			utxo.MinedBlockInfo{BlockID: uint32(block2ID), BlockHeight: 2, SubtreeIdx: 0},
			utxo.MinedBlockInfo{BlockID: uint32(block3altID), BlockHeight: 3, SubtreeIdx: 0},
		),
	)
	require.NoError(t, err)

	// Sanity: multi-block tx has both IDs.
	mbMetaBefore, err := utxoStore.Get(ctx, multiBlockTx.TxIDChainHash(), utxofields.BlockIDs)
	require.NoError(t, err)
	require.ElementsMatch(t, []uint32{uint32(block2ID), uint32(block3altID)}, mbMetaBefore.BlockIDs)

	// Unmined txs (no MinedBlockInfo -> unmined_since is populated).
	_, err = utxoStore.Create(ctx, unmined1, 0)
	require.NoError(t, err)
	_, err = utxoStore.Create(ctx, unmined2, 0)
	require.NoError(t, err)

	_, err = utxoStore.Create(ctx, conflictingTx, 0, utxo.WithConflicting(true))
	require.NoError(t, err)

	// -------------------------------------------------------------------
	// 6. Seed FSM + state keys
	// -------------------------------------------------------------------
	require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))

	// BlockAssembler state — even though opts.TargetHeight will override,
	// Rewind still reads it via GetBlockHeader in Phase 3 indirectly via
	// the target header. Setting it to the current tip keeps the preflight
	// happy if TargetHeight were < 0.
	require.NoError(t, setBlockAssemblerState(ctx, bcStore, 4, block4.Header))

	// BlockPersisterHeight: 4 bytes LE of the current tip so Phase 3 rewrites
	// it to target.
	bpPayload := make([]byte, 4)
	binary.LittleEndian.PutUint32(bpPayload, 4)
	require.NoError(t, bcStore.SetState(ctx, "BlockPersisterHeight", bpPayload))

	// -------------------------------------------------------------------
	// 7. Run Rewind(target=2)
	// -------------------------------------------------------------------
	var stdout bytes.Buffer

	// Verify=true exercises Phase 4 end-to-end. DeleteBlock now invalidates
	// the block-timestamp / response / chain-walk caches and triggers the
	// off-chain-set rebuild (mirroring InvalidateBlock), so GetBestBlockHeader
	// inside Phase 4 reflects the new tip without any manual cache flush.
	// A deleted block's subtree can also have kept-aside conflicting txs next to it.
	require.NoError(t, subtreeStore.Set(ctx, subtree3Root[:], fileformat.FileTypeSubtreeConflicting, []byte{0x01}))
	// And lane bitmaps, at utxostore_laneMigration shadow.
	require.NoError(t, subtreeStore.Set(ctx, subtree3Root[:], fileformat.FileTypeSubtreeLaneBitmaps, []byte{0x01}))
	// And each block's proof file.
	for _, b := range []*model.Block{block2, block3, block4, block3alt} {
		require.NoError(t, subtreeStore.Set(ctx, b.Hash()[:], fileformat.FileTypeLaneProof, []byte{0x01}))
	}

	opts := Options{
		TargetHeight: 2,
		AssumeYes:    true,
		Verify:       true,
		Stdin:        strings.NewReader(""),
		Stdout:       &stdout,
		Stores: &Stores{
			Blockchain: bcStore,
			UTXO:       utxoStore,
			Subtree:    subtreeStore,
		},
	}

	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	stats, err := Rewind(ctx, logger, tSettings, opts)
	require.NoError(t, err)
	require.NotNil(t, stats)

	// -------------------------------------------------------------------
	// 8. Assertions
	// -------------------------------------------------------------------

	// (1) Best block height is target.
	bestHeader, bestMeta, err := bcStore.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(2), bestMeta.Height, "best block height should match target")
	require.Equal(t, block2.Hash().String(), bestHeader.Hash().String(), "best block hash should be block2")

	// (2) Blocks above target are gone.
	_, err = bcStore.GetBlockByHeight(ctx, 3)
	require.Error(t, err, "block at height 3 should be absent after rewind")
	_, err = bcStore.GetBlockByHeight(ctx, 4)
	require.Error(t, err, "block at height 4 should be absent after rewind")

	// block3alt (fork) should also be gone — look it up by hash directly.
	_, _, err = bcStore.GetBlock(ctx, block3alt.Hash())
	require.Error(t, err, "fork block should be absent after rewind")

	// (3, 4) Coinbases and regular txs from deleted blocks are gone from UTXO store.
	for _, tx := range []*bt.Tx{coinbase3, coinbase4, coinbase3alt, regTx3, regTx4} {
		_, err := utxoStore.Get(ctx, tx.TxIDChainHash())
		require.Error(t, err, "tx %s from deleted block should be gone", tx.TxID())
		require.True(t, errors.Is(err, errors.ErrTxNotFound), "expected ErrTxNotFound for %s, got %v", tx.TxID(), err)
	}

	// Surviving blocks' txs still present.
	_, err = utxoStore.Get(ctx, coinbase1.TxIDChainHash())
	require.NoError(t, err, "block1 coinbase should survive")
	_, err = utxoStore.Get(ctx, coinbase2.TxIDChainHash())
	require.NoError(t, err, "block2 coinbase should survive")
	_, err = utxoStore.Get(ctx, regTx1.TxIDChainHash())
	require.NoError(t, err, "block1 regular tx should survive")
	_, err = utxoStore.Get(ctx, regTx2.TxIDChainHash())
	require.NoError(t, err, "block2 regular tx should survive")

	// (5) Multi-blockID tx is still present; BlockIDs trimmed to just block2.
	mbMetaAfter, err := utxoStore.Get(ctx, multiBlockTx.TxIDChainHash(), utxofields.BlockIDs)
	require.NoError(t, err, "multi-blockID tx must survive the rewind")
	require.ElementsMatch(t, []uint32{uint32(block2ID)}, mbMetaAfter.BlockIDs,
		"multi-blockID tx should keep only block2's ID after rewind")

	// (6) Unmined txs are gone.
	for _, tx := range []*bt.Tx{unmined1, unmined2} {
		_, err := utxoStore.Get(ctx, tx.TxIDChainHash())
		require.Error(t, err, "unmined tx %s should be purged", tx.TxID())
		require.True(t, errors.Is(err, errors.ErrTxNotFound))
	}

	// (7) Conflicting tx is gone.
	_, err = utxoStore.Get(ctx, conflictingTx.TxIDChainHash())
	require.Error(t, err, "conflicting tx should be purged")
	require.True(t, errors.Is(err, errors.ErrTxNotFound))

	// (8) Subtree blobs for deleted blocks are absent.
	for name, h := range map[string]*chainhash.Hash{
		"subtree3":    subtree3Root,
		"subtree4":    subtree4Root,
		"subtree3alt": subtree3altRoot,
	} {
		exists, err := subtreeStore.Exists(ctx, h[:], fileformat.FileTypeSubtree)
		require.NoError(t, err)
		require.False(t, exists, "subtree blob %s should be deleted from blob store", name)
	}

	exists, err := subtreeStore.Exists(ctx, subtree3Root[:], fileformat.FileTypeSubtreeConflicting)
	require.NoError(t, err)
	require.False(t, exists, "kept-aside conflicting txs of subtree3 should be deleted from blob store")

	exists, err = subtreeStore.Exists(ctx, subtree3Root[:], fileformat.FileTypeSubtreeLaneBitmaps)
	require.NoError(t, err)
	require.False(t, exists, "lane bitmaps of subtree3 should be deleted from blob store")

	for name, b := range map[string]*model.Block{"block3": block3, "block4": block4, "block3alt": block3alt} {
		exists, err = subtreeStore.Exists(ctx, b.Hash()[:], fileformat.FileTypeLaneProof)
		require.NoError(t, err)
		require.False(t, exists, "the proof file of %s should be deleted from blob store", name)
	}

	exists, err = subtreeStore.Exists(ctx, block2.Hash()[:], fileformat.FileTypeLaneProof)
	require.NoError(t, err)
	require.True(t, exists, "the proof file of block2 should survive the rewind")

	// Surviving subtree blobs remain.
	for name, h := range map[string]*chainhash.Hash{
		"subtree1": subtree1Root,
		"subtree2": subtree2Root,
	} {
		exists, err := subtreeStore.Exists(ctx, h[:], fileformat.FileTypeSubtree)
		require.NoError(t, err)
		require.True(t, exists, "subtree blob %s should survive the rewind", name)
	}

	// (9) state[BlockAssembler] decodes to target height with target header.
	baBytes, err := bcStore.GetState(ctx, "BlockAssembler")
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(baBytes), 4+80, "BlockAssembler state too short")
	gotHeight := binary.LittleEndian.Uint32(baBytes[:4])
	require.Equal(t, uint32(2), gotHeight, "BlockAssembler height should be target")
	gotHeader, err := model.NewBlockHeaderFromBytes(baBytes[4:])
	require.NoError(t, err)
	require.Equal(t, block2.Hash().String(), gotHeader.Hash().String(), "BlockAssembler header should be block2's")

	// (10) state[BlockPersisterHeight] decodes to LE(target).
	bpBytes, err := bcStore.GetState(ctx, "BlockPersisterHeight")
	require.NoError(t, err)
	require.Len(t, bpBytes, 4)
	require.Equal(t, uint32(2), binary.LittleEndian.Uint32(bpBytes),
		"BlockPersisterHeight should be rewritten to target")

	// (11) Stats counters plausible.
	require.GreaterOrEqual(t, stats.BlocksDeleted, 3, "expected >= 3 blocks deleted (block3, block4, block3alt)")
	require.GreaterOrEqual(t, stats.TxsDeleted, 2, "expected >= 2 txs deleted (deleted coinbases + regular txs)")
	require.GreaterOrEqual(t, stats.UnminedPurged, 2, "expected >= 2 unmined txs purged")
	require.GreaterOrEqual(t, stats.ConflictingPurged, 1, "expected >= 1 conflicting tx purged")
	require.GreaterOrEqual(t, stats.TxsBlockIDsTrimmed, 1, "expected >= 1 tx block-id trim (multiBlockTx)")
	require.GreaterOrEqual(t, stats.SubtreesDeleted, 3, "expected >= 3 subtree blobs deleted")

	// UTXO store internal block height got set to target (Phase 0).
	require.Equal(t, uint32(2), utxoStore.GetBlockHeight(), "utxo store internal height should be target")
}

// -----------------------------------------------------------------------------
// blobStoreSet is a tiny adapter so makeSubtreeAndStore doesn't have to
// import the blob options package. It exposes only the single method the
// helper uses, and its Set method discards the variadic opts (defaults work).
// -----------------------------------------------------------------------------

type blobStoreSet struct {
	store *memory.Memory
}

func (b blobStoreSet) Set(ctx context.Context, key []byte, ft fileformat.FileType, value []byte, _ ...blobOption) error {
	return b.store.Set(ctx, key, ft, value)
}

// -----------------------------------------------------------------------------
// Branch-coverage tests: DryRun / ForceNotIdle / ForceDeep
//
// These exercise the four preflight branches and the rewind.go DryRun early
// return that the main integration test (which sets FSM=IDLE, depth=2,
// DryRun=false) does not reach.
// -----------------------------------------------------------------------------

// buildLinearChain stores n minimal blocks above genesis and returns the
// resulting block list (block[0] is height 1, block[n-1] is height n).
// Blocks share the supplied bits, each gets a unique coinbase, and the
// per-block subtree exists only as a hash — StoreBlock does not validate the
// blob is present in any subtree store, and preflight does not read subtrees.
func buildLinearChain(t *testing.T, ctx context.Context, bcStore blockchain_store.Store, n int, bits *model.NBit, genesisHash *chainhash.Hash) []*model.Block {
	t.Helper()
	require.LessOrEqual(t, n, 255, "buildLinearChain capped at 255 by 1-byte heightByte")

	blocks := make([]*model.Block, 0, n)
	prevHash := genesisHash
	for i := 1; i <= n; i++ {
		heightByte := byte(i)
		coinbase := makeCoinbaseTx(t, heightByte, heightByte)

		// Single-tx merkle root = coinbase txid. Reuse the same hash for the
		// block's single Subtrees entry: preflight only enumerates block refs,
		// it never opens these subtree blobs.
		root := coinbase.TxIDChainHash()

		block := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				Timestamp:      uint32(1700000000 + i),
				Nonce:          uint32(i),
				HashPrevBlock:  prevHash,
				HashMerkleRoot: root,
				Bits:           *bits,
			},
			CoinbaseTx:       coinbase,
			TransactionCount: 1,
			Subtrees:         []*chainhash.Hash{root},
		}
		_, _, err := bcStore.StoreBlock(ctx, block, "peer", blockchainoptions.WithMinedSet(true))
		require.NoError(t, err, "StoreBlock height %d", i)

		blocks = append(blocks, block)
		prevHash = block.Hash()
	}
	return blocks
}

// newTestStores builds a fresh sqlitememory blockchain store + nil-tolerant
// UTXO/subtree stubs suitable for tests whose Rewind call exits inside
// preflight or via DryRun before phase 1.
func newTestStores(t *testing.T, ctx context.Context) (blockchain_store.Store, utxo.Store, *memory.Memory, *settings.Settings) {
	t.Helper()
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BatcherDrainMode = true

	bcURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)
	bcStore, err := blockchainsql.New(logger(), bcURL, tSettings)
	require.NoError(t, err)

	utxoURL, err := url.Parse("sqlitememory:///rewind-utxo")
	require.NoError(t, err)
	utxoStore, err := utxosql.New(ctx, logger(), tSettings, utxoURL)
	require.NoError(t, err)

	return bcStore, utxoStore, memory.New(), tSettings
}

func logger() ulogger.Logger { return ulogger.TestLogger{} }

// TestRewindBlockchain_DryRun verifies that DryRun=true exits before any
// Phase 0+ mutation: stats stay zero, the tip block is still present, and
// the UTXO store's internal block height is unchanged.
func TestRewindBlockchain_DryRun(t *testing.T) {
	ctx := context.Background()
	bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)
	genesisHash := tSettings.ChainCfgParams.GenesisHash

	blocks := buildLinearChain(t, ctx, bcStore, 4, bits, genesisHash)
	require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))

	preHeight := utxoStore.GetBlockHeight()

	stats, err := Rewind(ctx, logger(), tSettings, Options{
		TargetHeight: 2,
		DryRun:       true,
		AssumeYes:    true,
		Stores: &Stores{
			Blockchain: bcStore,
			UTXO:       utxoStore,
			Subtree:    subtreeStore,
		},
	})
	require.NoError(t, err)
	require.NotNil(t, stats)
	require.Zero(t, stats.BlocksDeleted, "DryRun must not delete blocks")
	require.Zero(t, stats.TxsDeleted, "DryRun must not delete txs")
	require.Equal(t, preHeight, utxoStore.GetBlockHeight(), "DryRun must not touch UTXO store height")

	// Tip block still present at original height.
	_, bestMeta, err := bcStore.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(4), bestMeta.Height, "DryRun must not delete the tip")
	// Sanity: the 4th block (tip) is still retrievable.
	_, _, err = bcStore.GetBlock(ctx, blocks[3].Hash())
	require.NoError(t, err)
}

// TestRewindBlockchain_ForceNotIdle covers both branches of the FSM gate:
// rejection when FSM!=IDLE without --force-not-idle, and acceptance when
// the flag is supplied. The accepted branch uses DryRun=true to short-circuit
// after preflight so we don't need a UTXO/subtree fixture.
func TestRewindBlockchain_ForceNotIdle(t *testing.T) {
	t.Run("rejected when flag not set", func(t *testing.T) {
		ctx := context.Background()
		bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)
		buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
		require.NoError(t, bcStore.SetFSMState(ctx, "RUNNING"))

		_, err = Rewind(ctx, logger(), tSettings, Options{
			TargetHeight: 2,
			DryRun:       true,
			AssumeYes:    true,
			Stores: &Stores{
				Blockchain: bcStore,
				UTXO:       utxoStore,
				Subtree:    subtreeStore,
			},
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "FSM state")
		require.Contains(t, err.Error(), "--force-not-idle")
	})

	t.Run("accepted when flag set", func(t *testing.T) {
		ctx := context.Background()
		bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)
		buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
		require.NoError(t, bcStore.SetFSMState(ctx, "RUNNING"))

		stats, err := Rewind(ctx, logger(), tSettings, Options{
			TargetHeight: 2,
			DryRun:       true,
			AssumeYes:    true,
			ForceNotIdle: true,
			Stores: &Stores{
				Blockchain: bcStore,
				UTXO:       utxoStore,
				Subtree:    subtreeStore,
			},
		})
		require.NoError(t, err, "ForceNotIdle should let preflight pass")
		require.NotNil(t, stats)
		require.Zero(t, stats.BlocksDeleted, "DryRun must not delete blocks")
	})
}

// TestRewindBlockchain_ForceDeep covers both branches of the depth gate:
// rejection when tip-target > coinbaseMaturity (100) without --force-deep,
// and acceptance when the flag is supplied. Uses 102 minimal blocks so
// depth = 102-1 = 101 > 100. Accepted branch short-circuits via DryRun.
func TestRewindBlockchain_ForceDeep(t *testing.T) {
	const chainHeight = 102

	t.Run("rejected when flag not set", func(t *testing.T) {
		ctx := context.Background()
		bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)
		buildLinearChain(t, ctx, bcStore, chainHeight, bits, tSettings.ChainCfgParams.GenesisHash)
		require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))

		_, err = Rewind(ctx, logger(), tSettings, Options{
			TargetHeight: 1,
			DryRun:       true,
			AssumeYes:    true,
			Stores: &Stores{
				Blockchain: bcStore,
				UTXO:       utxoStore,
				Subtree:    subtreeStore,
			},
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "rewind depth")
		require.Contains(t, err.Error(), "--force-deep")
	})

	t.Run("accepted when flag set", func(t *testing.T) {
		ctx := context.Background()
		bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)
		buildLinearChain(t, ctx, bcStore, chainHeight, bits, tSettings.ChainCfgParams.GenesisHash)
		require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))

		stats, err := Rewind(ctx, logger(), tSettings, Options{
			TargetHeight: 1,
			DryRun:       true,
			AssumeYes:    true,
			ForceDeep:    true,
			Stores: &Stores{
				Blockchain: bcStore,
				UTXO:       utxoStore,
				Subtree:    subtreeStore,
			},
		})
		require.NoError(t, err, "ForceDeep should let preflight pass")
		require.NotNil(t, stats)
		require.Zero(t, stats.BlocksDeleted, "DryRun must not delete blocks")
	})
}

// errOnGetStateStore wraps a blockchain.Store and overrides GetState to
// return a configurable error. All other methods delegate to the embedded
// store. Used to simulate genuine storage failures distinct from
// ErrNotFound / sql.ErrNoRows.
type errOnGetStateStore struct {
	blockchain_store.Store
	getStateErr error
	// onlyKey, when non-empty, limits the injected failure to that one state
	// key. Without it a test cannot tell "the persister read aborted preflight"
	// from "the first read of any key aborted preflight".
	onlyKey string
}

func (e *errOnGetStateStore) GetState(ctx context.Context, key string) ([]byte, error) {
	if e.getStateErr != nil && (e.onlyKey == "" || e.onlyKey == key) {
		return nil, e.getStateErr
	}
	return e.Store.GetState(ctx, key)
}

// TestResetBlockPersisterHeight_RealErrorPropagates covers the branch in
// phase3_finalize.go where GetState returns a non-NotFound error. Previously
// any error was silently swallowed as "missing key" — the new code must
// distinguish sql.ErrNoRows / errors.ErrNotFound from real failures and
// surface the latter.
func TestResetBlockPersisterHeight_RealErrorPropagates(t *testing.T) {
	ctx := context.Background()
	bcStore, _, _, _ := newTestStores(t, ctx)

	simulated := errors.NewStorageError("simulated db read failure")
	wrapped := &errOnGetStateStore{Store: bcStore, getStateErr: simulated}

	e := &env{
		logger:          logger(),
		blockchainStore: wrapped,
	}
	pf := &preflightResult{target: 1}

	err := e.resetBlockPersisterHeight(ctx, pf)
	require.Error(t, err)
	require.Contains(t, err.Error(), "failed to read state")
	require.True(t, errors.Is(err, simulated), "real error must propagate, not be swallowed as missing")
}

// TestConfirmPrompt exercises the y/N gate in isolation. confirmPrompt only
// reads Options.Stdin and writes Options.Stdout, so no stores or chain fixture
// are required.
func TestConfirmPrompt(t *testing.T) {
	pf := &preflightResult{tip: 1749337, target: 1749330}

	newEnv := func(stdin string, out *bytes.Buffer) *env {
		return &env{
			logger: logger(),
			opts: Options{
				Stdin:  strings.NewReader(stdin),
				Stdout: out,
			},
		}
	}

	t.Run("accepts affirmative answers", func(t *testing.T) {
		// "y" without a trailing newline is the regression guard: ReadString
		// returns ("y", io.EOF) and must still count as a yes.
		for _, in := range []string{"y\n", "yes\n", "Y\n", "YES\n", " y \n", "y"} {
			var out bytes.Buffer

			require.NoError(t, newEnv(in, &out).confirmPrompt(pf), "input %q must be accepted", in)
			require.Contains(t, out.String(), "DESTRUCTIVE", "input %q must still print the warning", in)
			require.Contains(t, out.String(), "1749330", "input %q must print the target height", in)
		}
	})

	t.Run("rejects negative and unrecognised answers", func(t *testing.T) {
		for _, in := range []string{"n\n", "no\n", "\n", "maybe\n"} {
			var out bytes.Buffer

			err := newEnv(in, &out).confirmPrompt(pf)
			require.Error(t, err, "input %q must be rejected", in)
			require.Contains(t, err.Error(), "aborted by user", "input %q", in)
		}
	})

	t.Run("names the remedy when stdin is closed", func(t *testing.T) {
		var out bytes.Buffer

		err := newEnv("", &out).confirmPrompt(pf)
		require.Error(t, err)
		require.Contains(t, err.Error(), "--assume-yes",
			"an operator hitting EOF on a non-TTY must be told how to proceed")
	})

	t.Run("names the remedy when stdin is absent", func(t *testing.T) {
		var out bytes.Buffer

		e := &env{logger: logger(), opts: Options{Stdout: &out}}

		err := e.confirmPrompt(pf)
		require.Error(t, err)
		require.Contains(t, err.Error(), "--assume-yes")
	})
}

// setPersisterHeight seeds state["BlockPersisterHeight"] with an LE uint32,
// the format services/blockpersister/Server.go writes.
func setPersisterHeight(t *testing.T, ctx context.Context, store blockchain_store.Store, height uint32) {
	t.Helper()
	payload := make([]byte, 4)
	binary.LittleEndian.PutUint32(payload, height)
	require.NoError(t, store.SetState(ctx, "BlockPersisterHeight", payload))
}

// countingSetStateStore wraps a blockchain.Store and counts SetState calls per
// key. Needed because a value assertion cannot distinguish "skipped the write"
// from "wrote LE(target)" when the stored height already equals the target —
// both leave the same bytes behind. The call count can.
type countingSetStateStore struct {
	blockchain_store.Store
	setStateCalls map[string]int
}

func newCountingSetStateStore(inner blockchain_store.Store) *countingSetStateStore {
	return &countingSetStateStore{Store: inner, setStateCalls: make(map[string]int)}
}

func (c *countingSetStateStore) SetState(ctx context.Context, key string, data []byte) error {
	c.setStateCalls[key]++
	return c.Store.SetState(ctx, key, data)
}

// TestResetBlockPersisterHeight_NeverMovesForward covers issue #1340: the tool
// used to write LE(target) unconditionally, which raised the recorded persister
// height on nodes whose persister was behind the target (normal after a
// resync). Raising it makes the pruner treat unpersisted blocks as persisted.
func TestResetBlockPersisterHeight_NeverMovesForward(t *testing.T) {
	ctx := context.Background()

	t.Run("below target is left untouched", func(t *testing.T) {
		bcStore, _, _, _ := newTestStores(t, ctx)
		setPersisterHeight(t, ctx, bcStore, 422492)
		spy := newCountingSetStateStore(bcStore)

		e := &env{logger: logger(), blockchainStore: spy}
		require.NoError(t, e.resetBlockPersisterHeight(ctx, &preflightResult{target: 1749334}))

		require.Zero(t, spy.setStateCalls[blockPersisterHeightKey], "no write may be issued at all")

		got, err := bcStore.GetState(ctx, "BlockPersisterHeight")
		require.NoError(t, err)
		require.Len(t, got, 4)
		require.Equal(t, uint32(422492), binary.LittleEndian.Uint32(got),
			"persister height behind the target must not be moved forward")
	})

	t.Run("equal to target is left untouched", func(t *testing.T) {
		bcStore, _, _, _ := newTestStores(t, ctx)
		setPersisterHeight(t, ctx, bcStore, 7)
		spy := newCountingSetStateStore(bcStore)

		e := &env{logger: logger(), blockchainStore: spy}
		require.NoError(t, e.resetBlockPersisterHeight(ctx, &preflightResult{target: 7}))

		// The call count is the only assertion that can fail here: skipping the
		// write and rewriting LE(7) both leave 7 in the store.
		require.Zero(t, spy.setStateCalls[blockPersisterHeightKey], "no write may be issued at the equality boundary")

		got, err := bcStore.GetState(ctx, "BlockPersisterHeight")
		require.NoError(t, err)
		require.Equal(t, uint32(7), binary.LittleEndian.Uint32(got))
	})

	t.Run("above target is rewritten down", func(t *testing.T) {
		bcStore, _, _, _ := newTestStores(t, ctx)
		setPersisterHeight(t, ctx, bcStore, 10)
		spy := newCountingSetStateStore(bcStore)

		e := &env{logger: logger(), blockchainStore: spy}
		require.NoError(t, e.resetBlockPersisterHeight(ctx, &preflightResult{target: 4}))

		require.Equal(t, 1, spy.setStateCalls[blockPersisterHeightKey], "exactly one write down to the target")

		got, err := bcStore.GetState(ctx, "BlockPersisterHeight")
		require.NoError(t, err)
		require.Len(t, got, 4)
		require.Equal(t, uint32(4), binary.LittleEndian.Uint32(got),
			"persister height ahead of the target must be rewritten down to it")
	})

	t.Run("payload shorter than 4 bytes is left untouched", func(t *testing.T) {
		bcStore, _, _, _ := newTestStores(t, ctx)
		require.NoError(t, bcStore.SetState(ctx, "BlockPersisterHeight", []byte{0x01, 0x02}))
		spy := newCountingSetStateStore(bcStore)

		e := &env{logger: logger(), blockchainStore: spy}
		require.NoError(t, e.resetBlockPersisterHeight(ctx, &preflightResult{target: 4}),
			"an undecodable payload must not fail the run")

		require.Zero(t, spy.setStateCalls[blockPersisterHeightKey])

		got, err := bcStore.GetState(ctx, "BlockPersisterHeight")
		require.NoError(t, err)
		require.Equal(t, []byte{0x01, 0x02}, got,
			"cannot prove a write would be downward, so leave the value alone")
	})

	t.Run("empty payload is left untouched", func(t *testing.T) {
		bcStore, _, _, _ := newTestStores(t, ctx)
		require.NoError(t, bcStore.SetState(ctx, "BlockPersisterHeight", []byte{}))
		spy := newCountingSetStateStore(bcStore)

		e := &env{logger: logger(), blockchainStore: spy}
		require.NoError(t, e.resetBlockPersisterHeight(ctx, &preflightResult{target: 4}))

		require.Zero(t, spy.setStateCalls[blockPersisterHeightKey])

		got, err := bcStore.GetState(ctx, "BlockPersisterHeight")
		require.NoError(t, err)
		require.Empty(t, got, "a present-but-empty row is as undecodable as a short one")
	})

	t.Run("absent key stays absent", func(t *testing.T) {
		bcStore, _, _, _ := newTestStores(t, ctx)
		spy := newCountingSetStateStore(bcStore)

		e := &env{logger: logger(), blockchainStore: spy}
		require.NoError(t, e.resetBlockPersisterHeight(ctx, &preflightResult{target: 4}))

		require.Zero(t, spy.setStateCalls[blockPersisterHeightKey])

		_, err := bcStore.GetState(ctx, "BlockPersisterHeight")
		require.Error(t, err, "the tool must not create the key when it was never set")
	})
}

// TestPreflight_CapturesBlockPersisterHeight checks that preflight records the
// pre-run persister height so Phase 4 has a baseline to compare against.
func TestPreflight_CapturesBlockPersisterHeight(t *testing.T) {
	ctx := context.Background()
	bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
	require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))
	setPersisterHeight(t, ctx, bcStore, 1)

	e := &env{
		logger:          logger(),
		settings:        tSettings,
		blockchainStore: bcStore,
		utxoStore:       utxoStore,
		subtreeStore:    subtreeStore,
		opts:            Options{TargetHeight: 2, AssumeYes: true},
		stats:           &Stats{},
		concurrency:     1,
	}

	pf, err := e.preflight(ctx)
	require.NoError(t, err)
	require.True(t, pf.persisterHeightKnown, "a decodable key must be reported as known")
	require.Equal(t, uint32(1), pf.persisterHeight)
}

// TestPreflight_MissingBlockPersisterHeightIsNotKnown checks the absent-key
// path: preflight succeeds and reports the value as unknown.
func TestPreflight_MissingBlockPersisterHeightIsNotKnown(t *testing.T) {
	ctx := context.Background()
	bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
	require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))

	e := &env{
		logger:          logger(),
		settings:        tSettings,
		blockchainStore: bcStore,
		utxoStore:       utxoStore,
		subtreeStore:    subtreeStore,
		opts:            Options{TargetHeight: 2, AssumeYes: true},
		stats:           &Stats{},
		concurrency:     1,
	}

	pf, err := e.preflight(ctx)
	require.NoError(t, err)
	require.False(t, pf.persisterHeightKnown)
	require.Zero(t, pf.persisterHeight)
}

// TestPreflight_BlockPersisterHeightReadErrorFailsFast checks that a genuine
// storage failure on the state read aborts during preflight, before Phase 0
// touches any store — rather than surfacing in Phase 3 with phases 0-2 already
// applied. The injected failure is scoped to the persister key so the test
// cannot pass by aborting on some other state read.
func TestPreflight_BlockPersisterHeightReadErrorFailsFast(t *testing.T) {
	ctx := context.Background()
	bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
	require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))

	simulated := errors.NewStorageError("simulated db read failure")
	wrapped := &errOnGetStateStore{Store: bcStore, getStateErr: simulated, onlyKey: blockPersisterHeightKey}

	e := &env{
		logger:          logger(),
		settings:        tSettings,
		blockchainStore: wrapped,
		utxoStore:       utxoStore,
		subtreeStore:    subtreeStore,
		opts:            Options{TargetHeight: 2, AssumeYes: true},
		stats:           &Stats{},
		concurrency:     1,
	}

	_, err = e.preflight(ctx)
	require.Error(t, err)
	require.True(t, errors.Is(err, simulated), "real read failure must abort preflight, got %v", err)
}

// TestPhase4Verify_BlockPersisterHeightIncrease asserts the --verify guard
// catches a persister height that went up during the run. The fixture points
// the target at the existing tip so the best-block checks pass and only the
// persister comparison decides the outcome.
func TestPhase4Verify_BlockPersisterHeightIncrease(t *testing.T) {
	ctx := context.Background()

	t.Run("increase fails verify", func(t *testing.T) {
		bcStore, _, _, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)

		blocks := buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
		setPersisterHeight(t, ctx, bcStore, 2)

		e := &env{logger: logger(), blockchainStore: bcStore}
		pf := &preflightResult{
			target:               4,
			targetHash:           blocks[3].Hash(),
			persisterHeight:      1,
			persisterHeightKnown: true,
		}

		err = e.phase4Verify(ctx, pf)
		require.Error(t, err)
		require.Contains(t, err.Error(), "increased from 1 to 2")
	})

	t.Run("unchanged passes verify", func(t *testing.T) {
		bcStore, _, _, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)

		blocks := buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
		setPersisterHeight(t, ctx, bcStore, 1)

		e := &env{logger: logger(), blockchainStore: bcStore}
		pf := &preflightResult{
			target:               4,
			targetHash:           blocks[3].Hash(),
			persisterHeight:      1,
			persisterHeightKnown: true,
		}

		require.NoError(t, e.phase4Verify(ctx, pf))
	})

	t.Run("unreadable before and set after fails verify", func(t *testing.T) {
		bcStore, _, _, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)

		blocks := buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
		setPersisterHeight(t, ctx, bcStore, 9999)

		e := &env{logger: logger(), blockchainStore: bcStore}
		pf := &preflightResult{
			target:               4,
			targetHash:           blocks[3].Hash(),
			persisterHeightKnown: false,
		}

		// An unreadable baseline is still a baseline: this tool never creates the
		// key, so a value appearing across the run is an anomaly, not a no-op.
		err = e.phase4Verify(ctx, pf)
		require.Error(t, err)
		require.Contains(t, err.Error(), "was unreadable before the run and is now 9999")
	})

	t.Run("force-not-idle downgrades a concurrent increase to a warning", func(t *testing.T) {
		bcStore, _, _, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)

		blocks := buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
		setPersisterHeight(t, ctx, bcStore, 2)

		log := &capturingLogger{}
		e := &env{logger: log, blockchainStore: bcStore, opts: Options{ForceNotIdle: true}}
		pf := &preflightResult{
			target:               4,
			targetHash:           blocks[3].Hash(),
			persisterHeight:      1,
			persisterHeightKnown: true,
		}

		// With the node left running, block persister raises this key itself. A
		// hard failure here would condemn a run that actually succeeded, after
		// every mutation is already applied.
		require.NoError(t, e.phase4Verify(ctx, pf))
		require.Contains(t, log.warnText(), "--force-not-idle")
	})

	t.Run("value lost during the run is reported as lost, not as zero", func(t *testing.T) {
		bcStore, _, _, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)

		blocks := buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
		require.NoError(t, bcStore.SetState(ctx, "BlockPersisterHeight", []byte{0x01, 0x02}))

		log := &capturingLogger{}
		e := &env{logger: log, blockchainStore: bcStore}
		pf := &preflightResult{
			target:               4,
			targetHash:           blocks[3].Hash(),
			persisterHeight:      422492,
			persisterHeightKnown: true,
		}

		require.NoError(t, e.phase4Verify(ctx, pf))
		require.Contains(t, log.warnText(), "is no longer readable")
		require.NotContains(t, log.infoText(), "=0 did not increase",
			"an unreadable value must never be reported as a live 0")
	})
}

// TestRewind_PersisterHeightBelowTargetLeftAlone runs the whole pipeline with
// --verify against a node whose persister sits far behind the target — the
// issue #1340 shape. Target equals the tip, so no blocks are deleted and the
// run exercises Phase 0/1/3/4 wiring end to end.
func TestRewind_PersisterHeightBelowTargetLeftAlone(t *testing.T) {
	ctx := context.Background()
	bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	blocks := buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
	require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))
	require.NoError(t, setBlockAssemblerState(ctx, bcStore, 4, blocks[3].Header))
	setPersisterHeight(t, ctx, bcStore, 1)

	stats, err := Rewind(ctx, logger(), tSettings, Options{
		TargetHeight: 4,
		AssumeYes:    true,
		Verify:       true,
		Stores: &Stores{
			Blockchain: bcStore,
			UTXO:       utxoStore,
			Subtree:    subtreeStore,
		},
	})
	require.NoError(t, err)
	require.NotNil(t, stats)
	require.Zero(t, stats.BlocksDeleted)

	got, err := bcStore.GetState(ctx, "BlockPersisterHeight")
	require.NoError(t, err)
	require.Len(t, got, 4)
	require.Equal(t, uint32(1), binary.LittleEndian.Uint32(got),
		"a lagging persister height must survive a full rewind run untouched")
}

// capturingLogger records Infof/Warnf output so tests can assert on the
// operator-facing diagnostics. On the skip path the log IS the deliverable —
// the tool deliberately changes nothing — so it is worth asserting on.
type capturingLogger struct {
	ulogger.TestLogger
	mu    sync.Mutex
	infos []string
	warns []string
}

func (c *capturingLogger) Infof(format string, args ...interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.infos = append(c.infos, fmt.Sprintf(format, args...))
}

func (c *capturingLogger) Warnf(format string, args ...interface{}) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.warns = append(c.warns, fmt.Sprintf(format, args...))
}

func (c *capturingLogger) infoText() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return strings.Join(c.infos, "\n")
}

func (c *capturingLogger) warnText() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return strings.Join(c.warns, "\n")
}

// TestBlockPersisterGroundTruth derives the persister's real position from the
// blocks table instead of trusting the state key — the same derivation block
// persister itself uses on startup.
func TestBlockPersisterGroundTruth(t *testing.T) {
	ctx := context.Background()

	t.Run("lowest unpersisted block minus one", func(t *testing.T) {
		bcStore, _, _, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)

		blocks := buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
		require.NoError(t, bcStore.SetBlockPersistedAt(ctx, blocks[0].Hash()))
		require.NoError(t, bcStore.SetBlockPersistedAt(ctx, blocks[1].Hash()))

		e := &env{logger: logger(), blockchainStore: bcStore}
		height, known := e.blockPersisterGroundTruth(ctx)
		require.True(t, known)
		require.Equal(t, uint32(2), height, "blocks 1-2 persisted, lowest pending is 3, so the real position is 2")
	})

	t.Run("nothing pending is not a baseline", func(t *testing.T) {
		bcStore, _, _, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)

		blocks := buildLinearChain(t, ctx, bcStore, 2, bits, tSettings.ChainCfgParams.GenesisHash)
		for _, b := range blocks {
			require.NoError(t, bcStore.SetBlockPersistedAt(ctx, b.Hash()))
		}

		e := &env{logger: logger(), blockchainStore: bcStore}
		_, known := e.blockPersisterGroundTruth(ctx)
		require.False(t, known, "with no pending block there is nothing to compare against")
	})
}

// TestPreflight_WarnsOnInflatedAndLaggingPersisterHeight covers the two
// operator-facing diagnostics: a key already inflated past the real position by
// an earlier buggy run (issue 1340 leaves exactly this state behind, and the
// fixed tool cannot repair it), and a persister lagging the target far enough
// that the rewind will not change where it resumes.
func TestPreflight_WarnsOnInflatedAndLaggingPersisterHeight(t *testing.T) {
	ctx := context.Background()

	newEnv := func(t *testing.T, bcStore blockchain_store.Store, utxoStore utxo.Store, subtreeStore *memory.Memory, tSettings *settings.Settings, log *capturingLogger, target int64) *env {
		return &env{
			logger:          log,
			settings:        tSettings,
			blockchainStore: bcStore,
			utxoStore:       utxoStore,
			subtreeStore:    subtreeStore,
			opts:            Options{TargetHeight: target, AssumeYes: true},
			stats:           &Stats{},
			concurrency:     1,
		}
	}

	t.Run("inflated key is called out", func(t *testing.T) {
		bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)

		blocks := buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
		require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))
		require.NoError(t, bcStore.SetBlockPersistedAt(ctx, blocks[0].Hash()))
		// Real position is 1, but the key claims 4 — the shape a pre-fix run leaves.
		setPersisterHeight(t, ctx, bcStore, 4)

		log := &capturingLogger{}
		pf, err := newEnv(t, bcStore, utxoStore, subtreeStore, tSettings, log, 3).preflight(ctx)
		require.NoError(t, err)
		require.Equal(t, uint32(4), pf.persisterHeight)

		require.Contains(t, log.warnText(), "is ahead of the real block persister position 1",
			"an inflated key must be reported, not silently accepted")
	})

	t.Run("large lag is called out", func(t *testing.T) {
		bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)

		buildLinearChain(t, ctx, bcStore, 150, bits, tSettings.ChainCfgParams.GenesisHash)
		require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))
		// Nothing persisted at all: real position 0, target 149 — a 149-block lag.
		setPersisterHeight(t, ctx, bcStore, 0)

		log := &capturingLogger{}
		_, err = newEnv(t, bcStore, utxoStore, subtreeStore, tSettings, log, 149).preflight(ctx)
		require.NoError(t, err)

		require.Contains(t, log.warnText(), "blocks behind the target",
			"a persister lagging past coinbase maturity must warn")
	})

	t.Run("healthy persister stays quiet and the decision is logged", func(t *testing.T) {
		bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)

		blocks := buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
		require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))
		for _, b := range blocks[:3] {
			require.NoError(t, bcStore.SetBlockPersistedAt(ctx, b.Hash()))
		}
		// Real position 3, key agrees, target 2 → the write-down case.
		setPersisterHeight(t, ctx, bcStore, 3)

		log := &capturingLogger{}
		_, err = newEnv(t, bcStore, utxoStore, subtreeStore, tSettings, log, 2).preflight(ctx)
		require.NoError(t, err)

		require.Empty(t, log.warnText(), "a healthy, slightly-ahead persister is not an anomaly")
		require.Contains(t, log.infoText(), "it will be rewritten down to the target",
			"the preflight log must state the decision, not just the numbers")
	})
}

// -----------------------------------------------------------------------------
// Production store construction (resolveStores)
// -----------------------------------------------------------------------------

// newFileStoreSettings points all three stores at throwaway backends: real
// file:// subtree storage in a temp dir, in-memory SQL for the other two. The
// subtree URL deliberately carries no query parameters, matching the resolved
// config on a real deployment (subtreestore=file:///data/.../subtreestore),
// where the node's default hashPrefix=2 applies.
func newFileStoreSettings(t *testing.T, subtreeQuery string) (*settings.Settings, *url.URL) {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)

	bcURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)
	tSettings.BlockChain.StoreURL = bcURL

	utxoURL, err := url.Parse("sqlitememory:///resolve-stores-utxo")
	require.NoError(t, err)
	tSettings.UtxoStore.UtxoStore = utxoURL

	raw := "file://" + t.TempDir()
	if subtreeQuery != "" {
		raw += "?" + subtreeQuery
	}

	subtreeURL, err := url.Parse(raw)
	require.NoError(t, err)
	tSettings.SubtreeValidation.SubtreeStore = subtreeURL

	return tSettings, subtreeURL
}

// TestResolveStores_SubtreeStoreReadsWhatTheNodeWrote is the regression test for
// the bug where the tool opened the subtree store without options.WithHashPrefix.
// blob.NewStore does not parse hashPrefix from the URL query (stores/blob/factory.go
// reads only batch, logger, sizeInBytes, writeKeys), so without the option
// Options.HashPrefix stayed 0, CalculatePrefix returned "", and the tool resolved
// flat filenames while the node wrote hash-sharded ones. Every read missed with
// NOT_FOUND and Phase 2 could not rewind any file:// deployment.
//
// The existing Rewind tests all inject memory.New() via Options.Stores, which
// bypasses resolveStores entirely — so none of them could catch this.
func TestResolveStores_SubtreeStoreReadsWhatTheNodeWrote(t *testing.T) {
	ctx := context.Background()
	tSettings, subtreeURL := newFileStoreSettings(t, "")

	hash := chainhash.HashH([]byte("subtree-hashprefix-regression"))
	payload := []byte("subtree bytes")

	// Write through a store built the way the daemon builds it
	// (daemon/daemon_stores.go:454-479): hashPrefix 2, so the blob lands in a
	// two-character shard directory.
	nodeStore, err := blob.NewStore(logger(), subtreeURL, options.WithHashPrefix(2))
	require.NoError(t, err)
	require.NoError(t, nodeStore.Set(ctx, hash[:], fileformat.FileTypeSubtree, payload))

	// Confirm the fixture really is sharded — otherwise this test would pass
	// against a flat layout too and prove nothing.
	shard := filepath.Join(subtreeURL.Path, hash.String()[:2])
	require.DirExists(t, shard, "fixture must be hash-sharded for this test to mean anything")

	// The tool's own construction path must find it.
	stores, ownedByUs, err := resolveStores(ctx, logger(), tSettings, Options{})
	require.NoError(t, err)
	require.True(t, ownedByUs, "resolveStores opened these, so the caller owns closing them")

	// ownedByUs is the close-me signal; honour it.
	t.Cleanup(func() {
		require.NoError(t, stores.Subtree.Close(ctx))
	})

	exists, err := stores.Subtree.Exists(ctx, hash[:], fileformat.FileTypeSubtree)
	require.NoError(t, err)
	require.True(t, exists,
		"resolveStores must open the subtree store with the node's hashPrefix; "+
			"without it every subtree read misses and Phase 2 cannot rewind")

	got, err := stores.Subtree.Get(ctx, hash[:], fileformat.FileTypeSubtree)
	require.NoError(t, err)
	require.Equal(t, payload, got)

	// And the deletion Phase 2 performs must land on the same path.
	require.NoError(t, stores.Subtree.Del(ctx, hash[:], fileformat.FileTypeSubtree))

	exists, err = stores.Subtree.Exists(ctx, hash[:], fileformat.FileTypeSubtree)
	require.NoError(t, err)
	require.False(t, exists, "Del must remove the sharded blob, not a flat path that never existed")
}

// TestNewSubtreeStore_FlatLayoutMissesShardedBlob pins the mechanism itself, so
// the regression above cannot be "fixed" by something that merely happens to
// work. A store opened without the option — the old behaviour — cannot see a
// blob the node wrote.
func TestNewSubtreeStore_FlatLayoutMissesShardedBlob(t *testing.T) {
	ctx := context.Background()
	_, subtreeURL := newFileStoreSettings(t, "")

	hash := chainhash.HashH([]byte("flat-vs-sharded"))

	nodeStore, err := blob.NewStore(logger(), subtreeURL, options.WithHashPrefix(2))
	require.NoError(t, err)
	require.NoError(t, nodeStore.Set(ctx, hash[:], fileformat.FileTypeSubtree, []byte("x")))

	flatStore, err := blob.NewStore(logger(), subtreeURL)
	require.NoError(t, err)

	exists, err := flatStore.Exists(ctx, hash[:], fileformat.FileTypeSubtree)
	require.NoError(t, err)
	require.False(t, exists,
		"a store opened without WithHashPrefix looks at a flat path — this is the bug, "+
			"and blob.NewStore never reads hashPrefix from the URL query")
}

// TestSubtreeHashPrefix covers the tool's own prefix resolution directly.
//
// This deliberately does NOT assert on file layout. The file backend parses
// ?hashPrefix for itself and applies it after the store options
// (stores/blob/file/file.go:446-453), so a layout-based test passes whether or
// not this code resolves anything — it cannot discriminate. Asserting on the
// resolved value pins the tool's logic for every backend, including s3, which
// does not read the query at all.
func TestSubtreeHashPrefix(t *testing.T) {
	t.Run("defaults to the daemon's 2 when the URL carries no query", func(t *testing.T) {
		// This is every shipped subtreestore setting: a bare file:// URL.
		u, err := url.Parse("file:///data/teranode/subtreestore")
		require.NoError(t, err)

		prefix, err := subtreeHashPrefix(u)
		require.NoError(t, err)
		require.Equal(t, 2, prefix, "must match daemon.GetSubtreeStore's default")
	})

	t.Run("honours an explicit ?hashPrefix", func(t *testing.T) {
		for _, tc := range []struct {
			query string
			want  int
		}{
			{"hashPrefix=4", 4},
			{"hashPrefix=0", 0},
			{"hashPrefix=-2", -2}, // negative means suffix; parity with the daemon
		} {
			u, err := url.Parse("file:///data/teranode/subtreestore?" + tc.query)
			require.NoError(t, err)

			prefix, err := subtreeHashPrefix(u)
			require.NoError(t, err)
			require.Equal(t, tc.want, prefix, "query %q", tc.query)
		}
	})

	t.Run("rejects a non-numeric ?hashPrefix", func(t *testing.T) {
		u, err := url.Parse("file:///data/teranode/subtreestore?hashPrefix=banana")
		require.NoError(t, err)

		_, err = subtreeHashPrefix(u)
		require.Error(t, err)
		// Assert on this tool's message, not the substring "hashPrefix": the file
		// backend also rejects "banana" with a message containing that word, so a
		// looser assertion would pass even with this parse deleted.
		require.Contains(t, err.Error(), "subtreestore hashPrefix config error")
	})
}

// TestNewSubtreeStore_RejectsBadHashPrefix checks the error surfaces through the
// constructor rather than being swallowed or replaced by the backend's own.
func TestNewSubtreeStore_RejectsBadHashPrefix(t *testing.T) {
	tSettings, _ := newFileStoreSettings(t, "hashPrefix=banana")

	_, err := newSubtreeStore(logger(), tSettings)
	require.Error(t, err)
	require.Contains(t, err.Error(), "subtreestore hashPrefix config error")
}

// TestNewSubtreeStore_RejectsNilURL covers the guard added with this fix:
// blob.NewStore dereferences storeURL.Scheme before any nil check, so an
// unconfigured subtreestore used to panic.
func TestNewSubtreeStore_RejectsNilURL(t *testing.T) {
	tSettings, _ := newFileStoreSettings(t, "")
	tSettings.SubtreeValidation.SubtreeStore = nil

	_, err := newSubtreeStore(logger(), tSettings)
	require.Error(t, err)
	require.Contains(t, err.Error(), "not configured")
}

// stampedUTXOStore stands in for a UTXO store that writes blocks permanently at a fixed depth,
// for the boundary the preflight refuses to cross. The sql store underneath answers everything
// else; the stamp, which the sql store does not have, is supplied here. Its floors and depth are
// fixed values, not a real stamp: a rewind reads only those two.
type stampedUTXOStore struct {
	utxo.Store

	fence uint32
	depth uint32
}

func (s stampedUTXOStore) Stamper() pruner.Stamper { return s }

func (s stampedUTXOStore) Floors(context.Context) (pruner.StampFloors, error) {
	return pruner.StampFloors{StampFence: s.fence, StampCompleteFloor: s.fence}, nil
}

func (s stampedUTXOStore) StampDepth() uint32 { return s.depth }

func (stampedUTXOStore) WindowBlocks() uint32 { return 96 }

// OpenDrain is refused: a rewind never opens a drain.
func (stampedUTXOStore) OpenDrain(context.Context) (pruner.StampDrain, pruner.StampFloors, error) {
	return nil, pruner.StampFloors{}, errors.NewProcessingError("a rewind never opens a stamp drain")
}

// TestRewindBlockchain_RefusesToExposeAStampedHeight: with a stamp fence of 96 and a stamp depth
// of 96, the highest stamped height is 95 and the lowest safe target is 191. A target below
// that is refused with no override, --force-deep included; the boundary target is accepted (and
// short-circuits through DryRun). The numbers are a third of mainnet's because the chain
// builder here holds at most 255 blocks; the rule is the same arithmetic.
func TestRewindBlockchain_RefusesToExposeAStampedHeight(t *testing.T) {
	const chainHeight = 200

	run := func(t *testing.T, target int64) error {
		ctx := context.Background()
		bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

		bits, err := model.NewNBitFromString("207fffff")
		require.NoError(t, err)
		buildLinearChain(t, ctx, bcStore, chainHeight, bits, tSettings.ChainCfgParams.GenesisHash)
		require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))

		_, err = Rewind(ctx, logger(), tSettings, Options{
			TargetHeight: target,
			DryRun:       true,
			AssumeYes:    true,
			ForceDeep:    true,
			Stores: &Stores{
				Blockchain: bcStore,
				UTXO:       stampedUTXOStore{Store: utxoStore, fence: 96, depth: 96},
				Subtree:    subtreeStore,
			},
		})

		return err
	}

	t.Run("refused one below the boundary", func(t *testing.T) {
		err := run(t, 190)
		require.Error(t, err)
		require.Contains(t, err.Error(), "highest stamped height 95")
		require.Contains(t, err.Error(), "lowest safe target is 191")
		require.NotContains(t, err.Error(), "--force-deep", "there is no override")
	})

	t.Run("accepted at the boundary", func(t *testing.T) {
		require.NoError(t, run(t, 191))
	})
}

// TestRewindBlockchain_RefusesToExposeAStampedHeightThroughTheLoggingWrapper: a store opened with
// logging=true reaches the tool wrapped in stores/utxo/logger. The wrapper forwards Stamper like
// any other method, so the preflight still reads the stamp boundary and refuses the target.
func TestRewindBlockchain_RefusesToExposeAStampedHeightThroughTheLoggingWrapper(t *testing.T) {
	const chainHeight = 200

	ctx := context.Background()
	bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)
	buildLinearChain(t, ctx, bcStore, chainHeight, bits, tSettings.ChainCfgParams.GenesisHash)
	require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))

	wrapped := storelogger.New(ctx, logger(), stampedUTXOStore{Store: utxoStore, fence: 96, depth: 96})

	_, err = Rewind(ctx, logger(), tSettings, Options{
		TargetHeight: 190,
		DryRun:       true,
		AssumeYes:    true,
		ForceDeep:    true,
		Stores: &Stores{
			Blockchain: bcStore,
			UTXO:       wrapped,
			Subtree:    subtreeStore,
		},
	})
	require.Error(t, err, "the logging wrapper hid the stamp boundary from the preflight")
	require.Contains(t, err.Error(), "lowest safe target is 191")
}

// TestRewindBlockchain_SQLStoreHasNoStampBoundary: the plain sql store is asked for its stamp the
// same way as any other and answers pruner.NoStamp, whose zero fence means nothing is stamped.
// The preflight reads that as no boundary and permits a deep target, as it always has for a
// store without a stamp. Without the zero-fence test, fence - 1 + depth wraps to the top of
// uint32 and every target would be refused.
func TestRewindBlockchain_SQLStoreHasNoStampBoundary(t *testing.T) {
	const chainHeight = 200

	ctx := context.Background()
	bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

	require.Equal(t, pruner.NoStamp, utxoStore.Stamper(), "the sql store has nothing to stamp")

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)
	buildLinearChain(t, ctx, bcStore, chainHeight, bits, tSettings.ChainCfgParams.GenesisHash)
	require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))

	_, err = Rewind(ctx, logger(), tSettings, Options{
		TargetHeight: 1,
		DryRun:       true,
		AssumeYes:    true,
		ForceDeep:    true,
		Stores: &Stores{
			Blockchain: bcStore,
			UTXO:       utxoStore,
			Subtree:    subtreeStore,
		},
	})
	require.NoError(t, err)
}

// TestRewind_ClearsBlockIDReservations checks that a rewind which deletes blocks
// also clears every durable block-id reservation. A reservation that outlived the
// rewind would let a child keep an id reserved before its deleted parent was stored
// again under a new, higher id, so the child would land below its parent, which
// StoreBlock refuses. The node is stopped while the tool runs, so the durable table
// is the only reservation state the next start sees; the in-memory map of the store
// instance used here is not checked because the tool runs as its own process.
func TestRewind_ClearsBlockIDReservations(t *testing.T) {
	ctx := context.Background()
	bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

	storeChainWithPendingChild(t, ctx, bcStore, tSettings, nil)

	stats, err := Rewind(ctx, logger(), tSettings, Options{
		TargetHeight: 2,
		AssumeYes:    true,
		Stores: &Stores{
			Blockchain: bcStore,
			UTXO:       utxoStore,
			Subtree:    subtreeStore,
		},
	})
	require.NoError(t, err)
	require.Equal(t, 2, stats.BlocksDeleted, "the rewind must delete blocks for the reservations to matter")
	require.Zero(t, countBlockIDReservations(t, ctx, bcStore), "a rewind that deletes blocks must clear every reservation")
}

// TestRewind_ClearsBlockIDReservationsBeforeAFailure checks that phase 2 clears the
// reservations before it deletes the first block, so a run that fails part-way
// never leaves deleted blocks beside surviving reservations. The tip names a
// subtree with no blob in the subtree store, so rewindOneBlock fails on its first
// block, on GetSubtrees.
func TestRewind_ClearsBlockIDReservationsBeforeAFailure(t *testing.T) {
	ctx := context.Background()
	bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

	missingSubtree := chainhash.HashH([]byte("subtree with no blob"))
	storeChainWithPendingChild(t, ctx, bcStore, tSettings, &missingSubtree)

	_, err := Rewind(ctx, logger(), tSettings, Options{
		TargetHeight: 2,
		AssumeYes:    true,
		Stores: &Stores{
			Blockchain: bcStore,
			UTXO:       utxoStore,
			Subtree:    subtreeStore,
		},
	})
	require.Error(t, err)
	require.Contains(t, err.Error(), "GetSubtrees", "the run must fail inside phase 2, after it starts")
	require.Zero(t, countBlockIDReservations(t, ctx, bcStore), "phase 2 must clear the reservations before it deletes any block")
}

// At shadow, a proof file the subtree store fails to delete stops the rewind before it changes
// anything of the block's, so a rerun reads the block again. With lanes off the rewind still
// deletes a proof file left from shadow, and goes on when a delete fails.
func TestRewind_KeepsTheBlockWhenItsProofFileCannotBeDeleted(t *testing.T) {
	for _, migration := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationShadow} {
		t.Run(string(migration), func(t *testing.T) { rewindWithProofDeleteFailing(t, migration) })
	}
}

func rewindWithProofDeleteFailing(t *testing.T, migration settings.LaneMigration) {
	ctx := context.Background()
	bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)
	tSettings.UtxoStore.LaneMigration = migration

	// The tip's own subtree: only its coinbase placeholder.
	st, err := gosubtree.NewTreeByLeafCount(1)
	require.NoError(t, err)
	require.NoError(t, st.AddCoinbaseNode())

	stBytes, err := st.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, st.RootHash()[:], fileformat.FileTypeSubtree, stBytes))

	storeChainWithPendingChild(t, ctx, bcStore, tSettings, st.RootHash())

	tipHeader, tipBefore, err := bcStore.GetBestBlockHeader(ctx)
	require.NoError(t, err)

	run := func(subtree blob.Store) (*Stats, error) {
		return Rewind(ctx, logger(), tSettings, Options{
			TargetHeight: 2,
			AssumeYes:    true,
			Stores:       &Stores{Blockchain: bcStore, UTXO: utxoStore, Subtree: subtree},
		})
	}

	if !migration.Stamps() {
		// A proof file left by an earlier run at shadow: the tip's parent's is deleted, the tip's
		// delete fails and the rewind goes on.
		tipHash := tipHeader.Hash()
		parentHash := tipHeader.HashPrevBlock
		require.NoError(t, subtreeStore.Set(ctx, parentHash[:], fileformat.FileTypeLaneProof, []byte{0x01}))

		failing := proofDelFailsStore{Store: subtreeStore, dels: new(int), only: tipHash}
		stats, err := run(failing)
		require.NoError(t, err, "with lanes off a failed proof file delete does not stop the rewind")
		require.Equal(t, 2, stats.BlocksDeleted)
		require.Equal(t, 2, *failing.dels, "each rewound block's proof file delete is tried")

		exists, err := subtreeStore.Exists(ctx, parentHash[:], fileformat.FileTypeLaneProof)
		require.NoError(t, err)
		require.False(t, exists, "a proof file left from shadow is deleted with lanes off")

		return
	}

	// A rerun while the delete still fails is refused the same way.
	for range 2 {
		_, err = run(proofDelFailsStore{Store: subtreeStore, dels: new(int)})
		require.ErrorContains(t, err, "deleting the proof file")

		_, tipAfter, err := bcStore.GetBestBlockHeader(ctx)
		require.NoError(t, err)
		require.Equal(t, tipBefore.Height, tipAfter.Height, "the block whose proof file stayed is not deleted")

		exists, err := subtreeStore.Exists(ctx, st.RootHash()[:], fileformat.FileTypeSubtree)
		require.NoError(t, err)
		require.True(t, exists, "the block's subtree file stays for the rerun to read")
	}

	stats, err := run(subtreeStore)
	require.NoError(t, err)
	require.Equal(t, 2, stats.BlocksDeleted, "the rerun deletes the blocks, with no proof file to find")
}

// proofDelFailsStore counts every delete of a proof file in dels, and fails it: every one, or with
// only set, only that block's.
type proofDelFailsStore struct {
	blob.Store

	dels *int
	only *chainhash.Hash
}

func (s proofDelFailsStore) Del(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) error {
	if fileType == fileformat.FileTypeLaneProof {
		*s.dels++

		if s.only == nil || bytes.Equal(key, s.only[:]) {
			return errors.NewStorageError("the subtree store is read-only")
		}
	}

	return s.Store.Del(ctx, key, fileType, opts...)
}

// TestClearBlockIDReservations_StoreAndForceNotIdle covers the two edges of the
// clear: a store that keeps no reservations is refused rather than skipped, and
// with --force-not-idle the operator is warned that a running node's in-memory
// reservations are out of the tool's reach.
func TestClearBlockIDReservations_StoreAndForceNotIdle(t *testing.T) {
	ctx := context.Background()

	t.Run("a store that cannot clear is refused", func(t *testing.T) {
		bcStore, _, _, _ := newTestStores(t, ctx)
		wrapped := &errOnGetStateStore{Store: bcStore}

		e := &env{logger: logger(), blockchainStore: wrapped}

		err := e.clearBlockIDReservations(ctx)
		require.Error(t, err)
		require.Contains(t, err.Error(), "cannot clear block id reservations")
	})

	t.Run("force-not-idle warns about the running node's memory", func(t *testing.T) {
		bcStore, _, _, _ := newTestStores(t, ctx)

		pending := chainhash.HashH([]byte("reserved while the node runs"))
		_, err := bcStore.AssignBlockID(ctx, &pending)
		require.NoError(t, err)

		log := &capturingLogger{}
		e := &env{logger: log, blockchainStore: bcStore, opts: Options{ForceNotIdle: true}}

		require.NoError(t, e.clearBlockIDReservations(ctx))
		require.Zero(t, countBlockIDReservations(t, ctx, bcStore))
		require.Contains(t, log.warnText(), "--force-not-idle")
		require.Contains(t, log.infoText(), "cleared 1 block id reservations")
	})
}

// storeChainWithPendingChild stores four blocks on genesis and reserves an id for
// a child of the tip that is never stored. Only the tip may name a subtree, and
// that subtree has no blob unless the caller writes one; the others name none, so
// phase 2 can delete them without subtree blobs.
func storeChainWithPendingChild(t *testing.T, ctx context.Context, bcStore blockchain_store.Store, tSettings *settings.Settings, tipSubtree *chainhash.Hash) {
	t.Helper()

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	prevHash := tSettings.ChainCfgParams.GenesisHash
	var blocks []*model.Block
	for i := 1; i <= 4; i++ {
		coinbase := makeCoinbaseTx(t, byte(i), byte(i))
		block := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				Timestamp:      uint32(1700000000 + i),
				Nonce:          uint32(i),
				HashPrevBlock:  prevHash,
				HashMerkleRoot: coinbase.TxIDChainHash(),
				Bits:           *bits,
			},
			CoinbaseTx:       coinbase,
			TransactionCount: 1,
		}
		if i == 4 && tipSubtree != nil {
			block.Subtrees = []*chainhash.Hash{tipSubtree}
		}
		_, _, err = bcStore.StoreBlock(ctx, block, "peer", blockchainoptions.WithMinedSet(true))
		require.NoError(t, err, "StoreBlock height %d", i)

		blocks = append(blocks, block)
		prevHash = block.Hash()
	}

	require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))
	require.NoError(t, setBlockAssemblerState(ctx, bcStore, 4, blocks[3].Header))

	// A child of the tip that was reserved but never stored.
	pendingChild := chainhash.HashH([]byte("reserved before the rewind"))
	_, err = bcStore.AssignBlockID(ctx, &pendingChild)
	require.NoError(t, err)
	require.Equal(t, 1, countBlockIDReservations(t, ctx, bcStore))
}

func countBlockIDReservations(t *testing.T, ctx context.Context, store blockchain_store.Store) int {
	t.Helper()

	var count int
	require.NoError(t, store.GetDB().QueryRowContext(ctx, `SELECT COUNT(*) FROM block_id_reservations`).Scan(&count))

	return count
}

// inputsNotRecorded answers Get for one transaction without its inputs, as the aerospike store does
// for a record trimmed or stored without its body below the checkpoint.
type inputsNotRecorded struct {
	utxo.Store
	target chainhash.Hash
}

func (s inputsNotRecorded) Get(ctx context.Context, hash *chainhash.Hash, fields ...utxofields.FieldName) (*meta.Data, error) {
	data, err := s.Store.Get(ctx, hash, fields...)
	if err == nil && data != nil && data.Tx != nil && *hash == s.target {
		stripped := data.Tx.Clone()
		stripped.Inputs = nil
		data.Tx = stripped
	}

	return data, err
}

// Below the checkpoint, a transaction whose parents' spends cannot be undone, or a block whose
// transactions cannot be listed, must stop the rewind before it writes anything, in a dry run too.
func TestRewind_RefusesATransactionWithoutRecordedInputsBeforeAnyChange(t *testing.T) {
	for _, tc := range []struct {
		dryRun, subtreeMissing bool
	}{{false, false}, {true, false}, {false, true}} {
		t.Run(fmt.Sprintf("dryRun=%v subtreeMissing=%v", tc.dryRun, tc.subtreeMissing), func(t *testing.T) {
			ctx := context.Background()
			bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)

			params := *tSettings.ChainCfgParams
			params.Checkpoints = []chaincfg.Checkpoint{{Height: 10, Hash: &chainhash.Hash{1}}}
			tSettings.ChainCfgParams = &params

			bits, err := model.NewNBitFromString("207fffff")
			require.NoError(t, err)

			kept := makeRegularTx(t, 0x31)
			stripped := makeRegularTx(t, 0x32)

			// The rewind deletes in reverse, so without the check it would delete kept and
			// then stop at stripped.
			adapter := blobStoreSet{store: subtreeStore}
			root1 := makeSubtreeAndStore(t, ctx, adapter, nil)
			root2 := makeSubtreeAndStore(t, ctx, adapter, []subtreeNode{
				{hash: *stripped.TxIDChainHash(), fee: 1, size: uint64(stripped.Size())},
				{hash: *kept.TxIDChainHash(), fee: 1, size: uint64(kept.Size())},
			})

			block1 := &model.Block{
				Header:           &model.BlockHeader{Version: 1, Timestamp: 1700000001, Nonce: 1, HashPrevBlock: tSettings.ChainCfgParams.GenesisHash, HashMerkleRoot: root1, Bits: *bits},
				CoinbaseTx:       makeCoinbaseTx(t, 0x01, 0x41),
				TransactionCount: 1,
				Subtrees:         []*chainhash.Hash{root1},
			}
			block2 := &model.Block{
				Header:           &model.BlockHeader{Version: 1, Timestamp: 1700000002, Nonce: 2, HashPrevBlock: block1.Hash(), HashMerkleRoot: root2, Bits: *bits},
				CoinbaseTx:       makeCoinbaseTx(t, 0x02, 0x42),
				TransactionCount: 3,
				Subtrees:         []*chainhash.Hash{root2},
			}

			_, _, err = bcStore.StoreBlock(ctx, block1, "peer", blockchainoptions.WithMinedSet(true))
			require.NoError(t, err)
			block2ID, _, err := bcStore.StoreBlock(ctx, block2, "peer", blockchainoptions.WithMinedSet(true))
			require.NoError(t, err)
			require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))

			for _, tx := range []*bt.Tx{kept, stripped} {
				_, _, err = utxoStore.SpendAndCreate(ctx, tx, 0, utxo.WithCreateOnly(), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: uint32(block2ID), BlockHeight: 2, SubtreeIdx: 0})) //nolint:gosec // test block id
				require.NoError(t, err)
			}

			if tc.subtreeMissing {
				require.NoError(t, subtreeStore.Del(ctx, root2[:], fileformat.FileTypeSubtree))
			}

			preHeight := utxoStore.GetBlockHeight()

			_, err = Rewind(ctx, logger(), tSettings, Options{
				TargetHeight: 1,
				DryRun:       tc.dryRun,
				AssumeYes:    true,
				Stores:       &Stores{Blockchain: bcStore, UTXO: inputsNotRecorded{Store: utxoStore, target: *stripped.TxIDChainHash()}, Subtree: subtreeStore},
			})
			require.ErrorContains(t, err, "nothing was changed")

			if !tc.subtreeMissing {
				require.ErrorIs(t, err, errors.ErrProcessing)
				require.Contains(t, err.Error(), stripped.TxIDChainHash().String())
			}

			_, err = utxoStore.Get(ctx, kept.TxIDChainHash())
			require.NoError(t, err, "the other transaction of the block must not be deleted")
			require.Equal(t, preHeight, utxoStore.GetBlockHeight(), "the UTXO store's height must not move")

			_, _, err = bcStore.GetBlock(ctx, block2.Hash())
			require.NoError(t, err, "the block must not be deleted")
		})
	}
}

// A record without recorded inputs that the preflight check does not read, such as one seeded from a
// UTXO snapshot, is still refused before its parents or its record are touched.
func TestDeleteTxWithParents_RefusesATransactionWithoutRecordedInputs(t *testing.T) {
	ctx := context.Background()
	_, utxoStore, _, tSettings := newTestStores(t, ctx)

	tx := makeRegularTx(t, 0x33)
	_, _, err := utxoStore.SpendAndCreate(ctx, tx, 0, utxo.WithCreateOnly(), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 2}))
	require.NoError(t, err)

	e := &env{logger: logger(), settings: tSettings, utxoStore: inputsNotRecorded{Store: utxoStore, target: *tx.TxIDChainHash()}, stats: &Stats{}}
	pf := &preflightResult{deleteByID: map[uint32]struct{}{7: {}}}

	_, err = e.deleteTxWithParents(ctx, tx.TxIDChainHash(), pf, newRemovalCollector(), false)
	require.ErrorIs(t, err, errors.ErrProcessing)

	_, err = utxoStore.Get(ctx, tx.TxIDChainHash())
	require.NoError(t, err, "the record must not be deleted")
}

// countingLaneSource hands out positions 1, 2, 3 and so on in lane 3, as a validator's lease would.
type countingLaneSource struct{ taken uint64 }

func (s *countingLaneSource) Next(context.Context) (uint64, error) {
	s.taken++

	return lane.Pack(3, s.taken), nil
}

// newUtxosetStore is a utxoset store on its own database at mode, and that database's address. At
// lanes it opens at shadow, which turns lane positions on in the store, installs the lane schema as
// prepare-lane-schema does, and reopens with tSettings, which the store keeps.
func newUtxosetStore(t *testing.T, ctx context.Context, tSettings *settings.Settings, mode settings.LaneMigration) (utxo.Store, string) {
	t.Helper()

	dsn, cleanup, err := tpostgres.SetupTestPostgresContainer()
	test.SkipIfContainerUnavailable(t, err)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cleanup() })

	u, err := url.Parse(dsn)
	require.NoError(t, err)

	// One create or read at a time would otherwise wait out the batch window each time.
	tSettings.UtxoStore.StoreBatcherSize = 1
	tSettings.UtxoStore.GetBatcherSize = 1
	tSettings.UtxoStore.LaneMigration = mode

	if mode == settings.LaneMigrationLanes {
		shadow := *tSettings
		shadow.UtxoStore.LaneMigration = settings.LaneMigrationShadow

		s, err := utxoset.New(ctx, logger(), &shadow, u)
		require.NoError(t, err)
		require.NoError(t, s.PrepareLaneSchema(ctx))
		require.NoError(t, s.Close(ctx))
	}

	s, err := utxoset.New(ctx, logger(), tSettings, u)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	if mode == settings.LaneMigrationLanes {
		// Strict lane input refuses a spend of a parent without a lane position.
		s.SetLanePositionSource(&countingLaneSource{})
		requireLanePositions(t, ctx, s)
	}

	return s, dsn
}

// requireLanePositions creates and deletes one transaction to require that s records a lane position.
// The unmined iterator reads it only from a store opened at shadow or later.
func requireLanePositions(t *testing.T, ctx context.Context, s *utxoset.Store) {
	t.Helper()

	probe := makeRegularTx(t, 0xEE)
	_, _, err := s.SpendAndCreate(ctx, probe, 1, utxo.WithCreateOnly())
	require.NoError(t, err)

	it, err := s.GetUnminedTxIterator()
	require.NoError(t, err)

	batch, err := it.Next(ctx)
	require.NoError(t, err)
	require.Len(t, batch, 1)
	require.True(t, lane.Valid(batch[0].LanePosition), "the store records no lane position")
	require.NoError(t, it.Close())
	require.NoError(t, s.Delete(ctx, probe.TxIDChainHash()))
}

type rewindBackend struct {
	name string
	// atomic is whether the store deletes a transaction and restores its parents in one transaction.
	atomic bool
	// open returns the store, its settings and, for utxoset, its database's address.
	open func(t *testing.T, ctx context.Context) (utxo.Store, *settings.Settings, string)
}

// rewindBackends are the UTXO stores the deleting code of the rewind is tested on.
var rewindBackends = []rewindBackend{
	{name: "sqlite", open: func(t *testing.T, ctx context.Context) (utxo.Store, *settings.Settings, string) {
		_, s, _, tSettings := newTestStores(t, ctx)

		return s, tSettings, ""
	}},
	{name: "utxoset", atomic: true, open: func(t *testing.T, ctx context.Context) (utxo.Store, *settings.Settings, string) {
		tSettings := test.CreateBaseTestSettings(t)
		s, dsn := newUtxosetStore(t, ctx, tSettings, settings.LaneMigrationOff)

		return s, tSettings, dsn
	}},
	{name: "utxoset at lanes", atomic: true, open: func(t *testing.T, ctx context.Context) (utxo.Store, *settings.Settings, string) {
		tSettings := test.CreateBaseTestSettings(t)
		s, dsn := newUtxosetStore(t, ctx, tSettings, settings.LaneMigrationLanes)

		return s, tSettings, dsn
	}},
}

// Deleting a transaction must free every parent output it spent and must clear its parents'
// conflicting-children entries with the delete, so no stop leaves a parent naming a deleted child. A
// parent already gone is tolerated, but not by a store that deletes and restores in one transaction.
func TestDeleteTxWithParents_ClearsEveryParentBeforeTheDelete(t *testing.T) {
	cases := []struct {
		name          string
		conflicting   bool
		parentTwoGone bool
		removeFails   bool
		hashMismatch  bool
	}{
		{name: "a plain child"},
		{name: "one parent already gone", parentTwoGone: true},
		{name: "conflicting, collector never flushed", conflicting: true},
		{name: "conflicting, the removal fails", conflicting: true, removeFails: true},
		{name: "a parent's UTXO hash does not match", hashMismatch: true},
	}

	for _, backend := range rewindBackends {
		for _, tc := range cases {
			t.Run(backend.name+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				utxoStore, tSettings, _ := backend.open(t, ctx)

				parents := []*bt.Tx{makeRegularTx(t, 0x41), makeRegularTx(t, 0x42)}
				for _, p := range parents {
					_, _, err := utxoStore.SpendAndCreate(ctx, p, 1, utxo.WithCreateOnly(), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 5, BlockHeight: 1}))
					require.NoError(t, err)
				}

				child := bt.NewTx()
				for _, p := range parents {
					require.NoError(t, child.From(p.TxIDChainHash().String(), 0, p.Outputs[0].LockingScript.String(), p.Outputs[0].Satoshis))
				}

				for _, in := range child.Inputs {
					in.UnlockingScript = bscript.NewFromBytes([]byte{0x51})
				}

				child.AddOutput(&bt.Output{Satoshis: 1000, LockingScript: parents[0].Outputs[0].LockingScript})

				_, _, err := utxoStore.SpendAndCreate(ctx, child, 2, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: 2}), utxo.WithConflicting(tc.conflicting))
				require.NoError(t, err)

				if tc.parentTwoGone {
					require.NoError(t, utxoStore.Delete(ctx, parents[1].TxIDChainHash()))
				}

				if tc.conflicting {
					data, getErr := utxoStore.Get(ctx, parents[0].TxIDChainHash(), utxofields.ConflictingChildren)
					require.NoError(t, getErr)
					require.Contains(t, data.ConflictingChildren, *child.TxIDChainHash(), "setup: the parent names the conflicting child")
				}

				recorder := &callOrder{Store: utxoStore}
				if tc.removeFails {
					recorder.removeErr = errors.NewStorageError("removal refused")
				}

				if tc.hashMismatch {
					recorder.unspendErr = errors.NewUtxoHashMismatchError("parent record damaged")
				}

				if tc.conflicting {
					// Read while the child still exists: the sql store's read hides an entry naming a deleted child.
					recorder.beforeDelete = func() {
						for _, p := range parents {
							data, getErr := utxoStore.Get(ctx, p.TxIDChainHash(), utxofields.ConflictingChildren)
							require.NoError(t, getErr)
							require.NotContains(t, data.ConflictingChildren, *child.TxIDChainHash(), "a parent still names the child when it is deleted")
						}
					}
				}
				var recorded utxo.Store = recorder

				atomic := backend.atomic
				if atomic {
					recorded = &atomicCallOrder{callOrder: recorder}
				}

				e := &env{logger: logger(), settings: tSettings, utxoStore: recorded, stats: &Stats{}}
				pf := &preflightResult{deleteByID: map[uint32]struct{}{7: {}}}

				deleted, err := e.deleteTxWithParents(ctx, child.TxIDChainHash(), pf, newRemovalCollector(), false)

				if atomic && tc.parentTwoGone {
					var shortfall *utxo.SpendRestoreShortfallError

					require.True(t, errors.As(err, &shortfall), "%v", err)
					require.NotErrorIs(t, err, errors.ErrTxNotFound)
					require.NotErrorIs(t, err, errors.ErrNotFound)

					_, err = utxoStore.Get(ctx, child.TxIDChainHash())
					require.NoError(t, err, "the child stays for an operator to look at")

					return
				}

				if tc.hashMismatch {
					require.ErrorIs(t, err, errors.ErrUtxoHashMismatch)

					if atomic {
						require.Equal(t, []string{"DeleteWithParentRefs"}, recorder.calls)
					} else {
						require.Empty(t, recorder.calls, "a hash mismatch must stop the delete")
					}

					_, err = utxoStore.Get(ctx, child.TxIDChainHash())
					require.NoError(t, err, "the child stays for an operator to look at")

					return
				}

				if tc.removeFails {
					require.ErrorIs(t, err, errors.ErrStorageError)

					if atomic {
						require.Equal(t, []string{"DeleteWithParentRefs"}, recorder.calls)
					} else {
						require.Equal(t, []string{"RemoveFromConflictingChildren"}, recorder.calls, "a failed removal must stop the delete")
					}

					_, err = utxoStore.Get(ctx, child.TxIDChainHash())
					require.NoError(t, err, "the child stays for a re-run")

					return
				}

				require.NoError(t, err)
				require.Equal(t, 1, deleted)

				_, err = utxoStore.Get(ctx, child.TxIDChainHash())
				require.ErrorIs(t, err, errors.ErrTxNotFound, "the child must be deleted")

				for i, parent := range parents {
					if i == 1 && tc.parentTwoGone {
						continue
					}

					utxoHash, hashErr := util.UTXOHashFromInput(child.Inputs[i])
					require.NoError(t, hashErr)

					res, spendErr := utxoStore.GetSpend(ctx, &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 0, UTXOHash: utxoHash})
					require.NoError(t, spendErr)
					require.Equal(t, int(utxo.Status_OK), res.Status, "the surviving parent's output must be free")
				}

				switch {
				case atomic:
					require.Equal(t, []string{"DeleteWithParentRefs"}, recorder.calls, "one call deletes, restores and removes")
				case tc.conflicting:
					require.Equal(t, []string{"RemoveFromConflictingChildren", "Delete"}, recorder.calls, "the parents' entries must go before the record, with no flush")
				default:
					require.Equal(t, []string{"Delete"}, recorder.calls)
				}

				if tc.conflicting {
					require.Equal(t, 2, e.stats.ParentConflictsCleaned)

					for _, p := range parents {
						data, getErr := utxoStore.Get(ctx, p.TxIDChainHash(), utxofields.ConflictingChildren)
						require.NoError(t, getErr)
						require.NotContains(t, data.ConflictingChildren, *child.TxIDChainHash())
					}
				}
			})
		}
	}
}

// callOrder records the order of the deleting calls made through it, runs beforeDelete, when set,
// just before a delete, and fails each removal with removeErr and each unspend with unspendErr
// when they are set.
type callOrder struct {
	utxo.Store
	calls        []string
	beforeDelete func()
	removeErr    error
	unspendErr   error
}

// Unwrap lets utxo.As see what the wrapped store can do, as it does through the node's wrappers.
func (c *callOrder) Unwrap() utxo.Store { return c.Store }

func (c *callOrder) Unspend(ctx context.Context, spends []*utxo.Spend, flagAsLocked ...bool) error {
	if c.unspendErr != nil {
		return c.unspendErr
	}

	return c.Store.Unspend(ctx, spends, flagAsLocked...)
}

func (c *callOrder) Delete(ctx context.Context, hash *chainhash.Hash) error {
	c.calls = append(c.calls, "Delete")

	if c.beforeDelete != nil {
		c.beforeDelete()
	}

	return c.Store.Delete(ctx, hash)
}

// atomicCallOrder is callOrder over a store that deletes and restores in one call: it records and
// faults that call with the same settings.
type atomicCallOrder struct{ *callOrder }

func (c *atomicCallOrder) DeleteWithParentRefs(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend, removals []utxo.ConflictingChildRemoval) error {
	c.calls = append(c.calls, "DeleteWithParentRefs")

	if c.unspendErr != nil {
		return c.unspendErr
	}

	if c.removeErr != nil && len(removals) > 0 {
		return c.removeErr
	}

	deleter, ok := utxo.As[utxo.ParentRefsDeleter](c.Store)
	if !ok {
		return errors.NewProcessingError("store cannot delete with parent refs")
	}

	return deleter.DeleteWithParentRefs(ctx, hash, spends, removals)
}

func (c *callOrder) RemoveFromConflictingChildren(ctx context.Context, removals []utxo.ConflictingChildRemoval) error {
	c.calls = append(c.calls, "RemoveFromConflictingChildren")

	if c.removeErr != nil {
		return c.removeErr
	}

	return c.Store.RemoveFromConflictingChildren(ctx, removals)
}

// The lane reader rewindblockchain builds reads the SQL store itself, not a blockchain client.
var _ lanereader.Source = (*blockchainsql.SQL)(nil)

// At lanes no mined write runs, so a rewind keeps a transaction only if the lane rows of a chain it
// keeps list its position, the target's or a surviving valid fork's, and unspends the rest.
func TestRewind_AtLanesJudgesByTheLaneRows(t *testing.T) {
	for _, backend := range []struct {
		name string
		open func(t *testing.T, tSettings *settings.Settings) utxo.Store
	}{
		{"utxoset", func(t *testing.T, tSettings *settings.Settings) utxo.Store {
			s, _ := newUtxosetStore(t, t.Context(), tSettings, settings.LaneMigrationLanes)

			return s
		}},
		{"aerospike", openLanesAerospikeStore},
	} {
		for _, tc := range []string{"uncut", "cut after the first block", "refused", "no lane rows at the target", "no lane rows at a fork tip", "99 blocks below the highest block is accepted", "deeper than 99 blocks is refused", "deeper than 100 blocks gets the lanes refusal", "the lane depth is accepted", "past the lane depth is refused", "a block above the tip counts towards the depth", "a fork that joins below the window", "a two-block fork inside the window", "a kept block holds a spender of a rewound transaction", "a second rewind cannot reach below what the pruner worked at", "a target below the newest floor anchor is refused", "a floor less than the lane depth below the tip does not refuse", "an unreadable lane floor stops the rewind", "a record from before the switch loses its deleted block ID"} {
			t.Run(backend.name+" "+tc, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
				t.Cleanup(cancel)

				shape := map[string]lanesRewindShape{
					"no lane rows at the target": {noRows: 2},
					"no lane rows at a fork tip": {noRows: 6},
					// Tips at heights 101, 102 and 103: 99, 100 and 101 blocks above height 2.
					"99 blocks below the highest block is accepted":              {emptyBlocks: 97},
					"deeper than 99 blocks is refused":                           {emptyBlocks: 98},
					"deeper than 100 blocks gets the lanes refusal":              {emptyBlocks: 99},
					"a block above the tip counts towards the depth":             {invalidAbove: true},
					"a fork that joins below the window":                         {noRows: 9, deepFork: true, shortTip: true},
					"a two-block fork inside the window":                         {deepFork: true},
					"a kept block holds a spender of a rewound transaction":      {keptSpender: true},
					"a record from before the switch loses its deleted block ID": {beforeSwitch: true},
				}[tc]

				if shape.keptSpender && backend.name == "aerospike" {
					t.Skip("aerospike has no ParentRefsDeleter, so the rewind does not walk spenders")
				}

				f := newLanesRewindFixture(t, ctx, backend.open, shape)

				// The retention, and so the lane depth, the rewind runs with where the store's 10 would
				// not do. At 288 the lane depth is above 99.
				if retention, ok := map[string]uint32{
					"99 blocks below the highest block is accepted":                  288,
					"deeper than 99 blocks is refused":                               288,
					"deeper than 100 blocks gets the lanes refusal":                  288,
					"the lane depth is accepted":                                     2,
					"past the lane depth is refused":                                 1,
					"a block above the tip counts towards the depth":                 2,
					"a fork that joins below the window":                             1,
					"a second rewind cannot reach below what the pruner worked at":   1,
					"a floor less than the lane depth below the tip does not refuse": 288,
				}[tc]; ok {
					f.settings.GlobalBlockHeightRetention = retention
					require.Equal(t, retention, f.settings.LaneDepth())
				}

				// Every record is present and spends its output, as before the rewind.
				untouched := map[string]string{
					"A": "present, spends its output", "B": "present, spends its output",
					"C": "present, spends its output", "D": "present, spends its output",
					"E": "present, spends its output", "F": "present, spends its output",
					"G": "present, spends its output",
				}

				requireNothingChanged := func(tipHeight uint32) {
					require.Equal(t, uint32(10), f.store.GetBlockHeight(), "phase 0 did not run")
					require.Equal(t, untouched, f.state(t, ctx))

					_, tip, err := f.chain.GetBestBlockHeader(ctx)
					require.NoError(t, err)
					require.Equal(t, tipHeight, tip.Height)
				}

				switch tc {
				case "uncut":
					coinbases := append(append([]*chainhash.Hash{}, f.keptCoinbases...), f.rewoundCoinbases...)

					stats, err := f.rewind(t, ctx, f.chain, handsOutCoinbases{Store: f.store, coinbases: coinbases})
					require.NoError(t, err)
					require.Equal(t, 4, stats.UnminedPurged, "phase 1 purges B, C, E and G and leaves the coinbases to phase 2")

				case "cut after the first block":
					stats, err := f.rewind(t, ctx, &cutAfterFirstDelete{SQL: f.chain}, f.store)
					require.ErrorContains(t, err, "cut after the first delete")
					require.Equal(t, 1, stats.BlocksDeleted)

					// An operator's rerun is a new process, which opens the blockchain store again.
					require.NoError(t, f.chain.Close(ctx))
					f.openChain(t)

					_, err = f.rewind(t, ctx, f.chain, f.store)
					require.NoError(t, err)

				case "refused":
					// D survives, so only B, which does not, is refused for its missing inputs.
					_, err := f.rewind(t, ctx, f.chain, inputsNotRecorded{
						Store:  inputsNotRecorded{Store: f.store, target: *f.txs["B"].TxIDChainHash()},
						target: *f.txs["D"].TxIDChainHash(),
					})
					require.ErrorContains(t, err, "no recorded inputs")
					require.ErrorContains(t, err, f.txs["B"].TxID())
					require.NotContains(t, err.Error(), f.txs["D"].TxID())

					// A record the index cannot judge stops the rewind rather than being deleted.
					_, err = f.rewind(t, ctx, f.chain, noLanePosition{Store: f.store, target: *f.txs["B"].TxIDChainHash()})
					require.ErrorContains(t, err, "no_position")
					require.ErrorContains(t, err, f.txs["B"].TxID())

					require.Equal(t, untouched, f.state(t, ctx))

					_, tip, err := f.chain.GetBestBlockHeader(ctx)
					require.NoError(t, err)
					require.Equal(t, uint32(4), tip.Height)

					return

				case "no lane rows at the target", "no lane rows at a fork tip":
					// No checkpoint, so only the lane index's own check can stop the run in preflight.
					f.settings.ChainCfgParams.Checkpoints = nil

					_, err := f.rewind(t, ctx, f.chain, f.store)
					require.ErrorContains(t, err, "nothing was changed")
					require.ErrorContains(t, err, lanereader.KindNoRows)

					refusedAt := "at the target block"
					if tc == "no lane rows at a fork tip" {
						refusedAt = "at the fork block " + f.forkTip.String()
					}

					require.ErrorContains(t, err, refusedAt)
					requireNothingChanged(4)

					return

				case "a second rewind cannot reach below what the pruner worked at":
					// The pruner's floors are anchored at height 3, the lane depth below the tip of 4.
					f.storeFloor(t, ctx, lane.CoinbaseLane, 3)
					f.storeFloor(t, ctx, 1, 3)

					// A target at the anchor is allowed.
					f.target = 3
					_, err := f.rewind(t, ctx, f.chain, f.store)
					require.NoError(t, err)

					// The pruner has deleted E, fully spent, which block 3 holds.
					require.NoError(t, f.store.Delete(ctx, f.txs["E"].TxIDChainHash()))
					before, height := f.state(t, ctx), f.store.GetBlockHeight()

					f.target = 2
					for _, dryRun := range []bool{true, false} {
						for _, forceDeep := range []bool{false, true} {
							f.dryRun, f.forceDeep = dryRun, forceDeep

							_, err = f.rewind(t, ctx, f.chain, f.store)
							require.ErrorContains(t, err, "target 2 is below the newest lane floor anchor 3 at utxostore_laneMigration lanes",
								"dry run %t, force deep %t", dryRun, forceDeep)
							require.ErrorContains(t, err, "nothing was changed")
						}
					}

					require.Equal(t, before, f.state(t, ctx))
					require.Equal(t, height, f.store.GetBlockHeight())

					_, tip, err := f.chain.GetBestBlockHeader(ctx)
					require.NoError(t, err)
					require.Equal(t, uint32(3), tip.Height)

					return

				case "an unreadable lane floor stops the rewind":
					_, err := f.rewind(t, ctx, unreadableFloors{f.chain}, f.store)
					require.ErrorIs(t, err, errors.ErrStorageError)
					require.ErrorContains(t, err, "could not read the newest lane floors; nothing was changed")
					requireNothingChanged(4)

					return

				case "deeper than 99 blocks is refused", "deeper than 100 blocks gets the lanes refusal", "past the lane depth is refused", "a block above the tip counts towards the depth", "a target below the newest floor anchor is refused":
					want := map[string]struct {
						refusal string
						tip     uint32
					}{
						"deeper than 99 blocks is refused":               {"rewind depth 100 (highest stored block 102, target 2) exceeds the limit of 99 blocks", 102},
						"deeper than 100 blocks gets the lanes refusal":  {"rewind depth 101 (highest stored block 103, target 2) exceeds the limit of 99 blocks", 103},
						"past the lane depth is refused":                 {"rewind depth 2 (highest stored block 4, target 2) exceeds the limit of 1 blocks", 4},
						"a block above the tip counts towards the depth": {"rewind depth 3 (highest stored block 5, target 2) exceeds the limit of 2 blocks", 4},
						// Within the depth limit: only the floor anchored at height 3 refuses it.
						"a target below the newest floor anchor is refused": {"target 2 is below the newest lane floor anchor 3 at utxostore_laneMigration lanes", 4},
					}[tc]

					if tc == "a target below the newest floor anchor is refused" {
						f.storeFloor(t, ctx, lane.CoinbaseLane, 1)
						f.storeFloor(t, ctx, 1, 3)
					}

					// No --force-deep lifts it, and a dry run is refused too.
					for _, dryRun := range []bool{true, false} {
						for _, forceDeep := range []bool{false, true} {
							f.dryRun, f.forceDeep = dryRun, forceDeep

							_, err := f.rewind(t, ctx, f.chain, f.store)
							require.ErrorContains(t, err, want.refusal, "dry run %t, force deep %t", dryRun, forceDeep)
							require.ErrorContains(t, err, "nothing was changed; --force-deep does not apply at lanes")
						}
					}

					requireNothingChanged(want.tip)

					return

				case "99 blocks below the highest block is accepted", "the lane depth is accepted", "a record from before the switch loses its deleted block ID":
					_, err := f.rewind(t, ctx, f.chain, f.store)
					require.NoError(t, err)

				case "a floor less than the lane depth below the tip does not refuse":
					// As a floor writer that anchored closer to the tip than the lane depth leaves it: the
					// anchor plus the lane depth is above every stored block. A target at the anchor is allowed.
					f.storeFloor(t, ctx, lane.CoinbaseLane, 1)
					f.storeFloor(t, ctx, 1, 2)

					_, err := f.rewind(t, ctx, f.chain, f.store)
					require.NoError(t, err)

				case "a fork that joins below the window":
					// At lane depth 1 the window is height 2 alone, and the fork's first block, at
					// height 1, is outside it. The tip is at height 3, as deep as lane depth 1 rewinds.
					_, err := f.rewind(t, ctx, f.chain, f.store)
					require.NoError(t, err)

				case "a two-block fork inside the window":
					_, err := f.rewind(t, ctx, f.chain, f.store)
					require.NoError(t, err)

				case "a kept block holds a spender of a rewound transaction":
					_, err := f.rewind(t, ctx, f.chain, f.store)

					for _, name := range []string{"S", "B"} {
						_, getErr := f.store.Get(ctx, f.txs[name].TxIDChainHash())
						require.NoError(t, getErr, "%s must still be stored", name)
					}

					require.ErrorContains(t, err, "is in a block the rewind keeps")

					return
				}

				want := map[string]string{
					"A": "present, spends its output", // mined at the target
					"B": "gone, output unspent",       // mined only above the target
					"C": "gone, output unspent",       // never mined
					"D": "present, spends its output", // mined at the target and in a fork block above it
					"E": "gone, output unspent",       // mined only above the target
					"F": "present, spends its output", // mined only in a fork block at the target
					"G": "gone, output unspent",       // mined only in an invalid fork block at the target
				}
				switch tc {
				case "a fork that joins below the window":
					want["H"] = "gone, output unspent" // only in the fork that leaves the window
				case "a two-block fork inside the window":
					want["H"] = "present, spends its output" // mined only in the fork's second block
				}

				require.Equal(t, want, f.state(t, ctx))

				if shape.beforeSwitch {
					data, err := f.store.Get(ctx, f.txs["D"].TxIDChainHash(), utxofields.BlockIDs)
					require.NoError(t, err)
					require.Equal(t, []uint32{f.keptBlockID}, data.BlockIDs, "D names no deleted block")
				}

				for _, coinbase := range f.keptCoinbases {
					_, err := f.store.Get(ctx, coinbase)
					require.NoError(t, err)
				}

				for _, coinbase := range f.rewoundCoinbases {
					_, err := f.store.Get(ctx, coinbase)
					require.ErrorIs(t, err, errors.ErrTxNotFound)
				}

				_, tip, err := f.chain.GetBestBlockHeader(ctx)
				require.NoError(t, err)
				require.Equal(t, uint32(2), tip.Height)
			})
		}
	}
}

// Pins that the lane index is built at the target: built at the tip, it cannot judge the fork block
// at height 2, which the rewind keeps, and the rewind is refused.
func TestRewind_AtLanesReadsAForkFarBelowTheTip(t *testing.T) {
	backend := rewindBackends[2]
	require.Equal(t, "utxoset at lanes", backend.name)

	c := newRewindChain(t, t.Context(), backend)
	c.settings.GlobalBlockHeightRetention = 288
	require.Equal(t, uint32(288), c.settings.LaneDepth())

	list := func(blockID uint32, position uint64) {
		laneNumber, inLane := lane.Unpack(position)
		rows, err := lane.BuildMapRows(laneNumber, roaring64.BitmapOf(inLane))
		require.NoError(t, err)
		require.NoError(t, c.bc.InsertLaneMapRows(c.ctx, blockID, rows))
	}

	root, err := c.utxoStore.Get(c.ctx, c.root.TxIDChainHash(), utxofields.LanePosition)
	require.NoError(t, err)
	list(c.id1, root.LanePosition)

	forkTx := spender(t, 1, outpoint{c.root, 0})
	c.create(forkTx, 2, utxo.WithLanePosition(lane.Pack(1, 5)))
	_, forkID := c.block(c.block1, forkTx)
	list(forkID, lane.Pack(1, 5))

	// The tip is at height 299, so the target is 99 below it and the fork block, at height 2, 297.
	tip, anchorID := c.block1, c.id1
	for height := 2; height <= 299; height++ {
		var id uint32

		tip, id = c.block(tip)
		if height == 11 {
			anchorID = id
		}
	}

	// Floors above every row's position, so a walk from the tip stops at them and not at an older row.
	lateRows, err := c.bc.LaneLateRows(c.ctx)
	require.NoError(t, err)

	rootLane, _ := lane.Unpack(root.LanePosition)
	require.NoError(t, c.bc.InsertLaneFloors(c.ctx, anchorID, lateRows, []lane.Floor{
		{Lane: lane.CoinbaseLane, Position: 10_000}, {Lane: 1, Position: 10_000}, {Lane: rootLane, Position: 10_000},
	}))

	c.target = 200
	stats, err := c.rewind(c.utxoStore)
	require.NoError(t, err)
	require.Equal(t, 99, stats.BlocksDeleted)

	data, err := c.utxoStore.Get(c.ctx, c.root.TxIDChainHash(), utxofields.Utxos)
	require.NoError(t, err)
	require.NotNil(t, data.SpendingDatas[0])
	require.Equal(t, forkTx.TxIDChainHash(), data.SpendingDatas[0].TxID)
	c.requireStored(forkTx)
}

// outpoint names one output a test transaction spends.
type outpoint struct {
	tx   *bt.Tx
	vout uint32
}

// spender builds a transaction that spends from and has nOut outputs.
func spender(t *testing.T, nOut int, from ...outpoint) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	for _, o := range from {
		require.NoError(t, tx.From(o.tx.TxIDChainHash().String(), o.vout, o.tx.Outputs[o.vout].LockingScript.String(), o.tx.Outputs[o.vout].Satoshis))
	}

	for _, in := range tx.Inputs {
		in.UnlockingScript = bscript.NewFromBytes([]byte{0x51})
	}

	for range nOut {
		tx.AddOutput(&bt.Output{Satoshis: 1000, LockingScript: from[0].tx.Outputs[from[0].vout].LockingScript})
	}

	return tx
}

// rewindChain is a chain and a UTXO store for runs of Rewind. Block 1 holds root, a mined
// transaction with two unspent outputs, and a run rewinds to target.
type rewindChain struct {
	t         *testing.T
	ctx       context.Context
	bc        blockchain_store.Store
	utxoStore utxo.Store
	subtrees  *memory.Memory
	settings  *settings.Settings
	blocks    int
	dsn       string
	// target is the height a run rewinds to.
	target uint32

	block1 *model.Block
	id1    uint32
	root   *bt.Tx
}

func newRewindChain(t *testing.T, ctx context.Context, backend rewindBackend) *rewindChain {
	t.Helper()

	utxoStore, tSettings, dsn := backend.open(t, ctx)

	bcURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)
	bc, err := blockchainsql.New(logger(), bcURL, tSettings)
	require.NoError(t, err)
	require.NoError(t, bc.SetFSMState(ctx, "IDLE"))

	c := &rewindChain{t: t, ctx: ctx, bc: bc, utxoStore: utxoStore, subtrees: memory.New(), settings: tSettings, dsn: dsn, target: 1, root: makeRegularTx(t, 0x51)}
	c.block1, c.id1 = c.block(nil)
	c.create(c.root, 1, utxo.WithCreateOnly(), c.minedIn(c.id1, 1))

	return c
}

// block stores a block on parent, or on genesis when parent is nil, listing txs.
func (c *rewindChain) block(parent *model.Block, txs ...*bt.Tx) (*model.Block, uint32) {
	c.t.Helper()
	c.blocks++

	nodes := make([]subtreeNode, len(txs))
	for i, tx := range txs {
		nodes[i] = subtreeNode{hash: *tx.TxIDChainHash(), fee: 1, size: uint64(tx.Size())} //nolint:gosec // size is non-negative
	}

	coinbase := makeCoinbaseTx(c.t, byte(c.blocks), byte(c.blocks>>8))
	root := coinbase.TxIDChainHash()

	var subtrees []*chainhash.Hash

	// A block of the coinbase alone has no subtree.
	if len(txs) > 0 {
		root = makeSubtreeAndStore(c.t, c.ctx, blobStoreSet{store: c.subtrees}, nodes)
		subtrees = []*chainhash.Hash{root}
	}

	previous := c.settings.ChainCfgParams.GenesisHash

	if parent != nil {
		previous = parent.Hash()
	}

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(c.t, err)

	block := &model.Block{
		Header:           &model.BlockHeader{Version: 1, Timestamp: 1700000000 + uint32(c.blocks), Nonce: uint32(c.blocks), HashPrevBlock: previous, HashMerkleRoot: root, Bits: *bits}, //nolint:gosec // a small count
		CoinbaseTx:       coinbase,
		TransactionCount: uint64(len(txs)) + 1,
		Subtrees:         subtrees,
	}

	id, _, err := c.bc.StoreBlock(c.ctx, block, "peer", blockchainoptions.WithMinedSet(true))
	require.NoError(c.t, err)

	return block, uint32(id) //nolint:gosec // test block id
}

func (c *rewindChain) minedIn(blockID, height uint32) utxo.CreateOption {
	return utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: height})
}

// create stores tx, spending its inputs unless an option says otherwise.
func (c *rewindChain) create(tx *bt.Tx, height uint32, opts ...utxo.CreateOption) {
	c.t.Helper()

	_, _, err := c.utxoStore.SpendAndCreate(c.ctx, tx, height, opts...)
	require.NoError(c.t, err)
}

// expireSpends drops the undo rows of every spend made so far by a transaction no longer recently
// mined or waiting, as the pruner does in time.
func (c *rewindChain) expireSpends() {
	c.t.Helper()

	store, ok := utxo.As[*utxoset.Store](c.utxoStore)
	require.True(c.t, ok)
	require.NoError(c.t, store.SetBlockHeight(2_000))

	_, err := store.DropSpendJournalPartitionsBelow(c.ctx, 1_000)
	require.NoError(c.t, err)
}

// pruneBodies runs the pruner at a height where the bodies of transactions stored so far are past
// their retention, which keeps only those of transactions marked as waiting.
func (c *rewindChain) pruneBodies() {
	c.t.Helper()

	store, ok := utxo.As[*utxoset.Store](c.utxoStore)
	require.True(c.t, ok)
	require.NoError(c.t, store.SetBlockHeight(4_000))

	service, err := store.GetPrunerService()
	require.NoError(c.t, err)

	_, err = service.Prune(c.ctx, 4_000, "")
	require.NoError(c.t, err)
}

// rewind runs Rewind down to target over store.
func (c *rewindChain) rewind(store utxo.Store) (*Stats, error) {
	return Rewind(c.ctx, logger(), c.settings, Options{
		TargetHeight: int64(c.target),
		AssumeYes:    true,
		Stores:       &Stores{Blockchain: c.bc, UTXO: store, Subtree: c.subtrees},
	})
}

func (c *rewindChain) requireGone(txs ...*bt.Tx) {
	c.t.Helper()

	for _, tx := range txs {
		_, err := c.utxoStore.Get(c.ctx, tx.TxIDChainHash())
		require.ErrorIs(c.t, err, errors.ErrTxNotFound, "%s must be deleted", tx.TxIDChainHash())
	}
}

func (c *rewindChain) requireStored(txs ...*bt.Tx) {
	c.t.Helper()

	for _, tx := range txs {
		_, err := c.utxoStore.Get(c.ctx, tx.TxIDChainHash())
		require.NoError(c.t, err, "%s must still be stored", tx.TxIDChainHash())
	}
}

// requireRootFree requires that nothing is recorded as spending root and that its first output can be
// spent.
func (c *rewindChain) requireRootFree() {
	c.t.Helper()

	data, err := c.utxoStore.Get(c.ctx, c.root.TxIDChainHash(), utxofields.Utxos)
	require.NoError(c.t, err)

	for _, spending := range data.SpendingDatas {
		require.Nil(c.t, spending, "a spend of root was left behind")
	}

	c.create(spender(c.t, 3, outpoint{c.root, 0}), c.target+1)
}

// requireNoUndoRows requires that the undo journal is empty, on a store that keeps one.
func (c *rewindChain) requireNoUndoRows() {
	c.t.Helper()

	if c.dsn == "" {
		return
	}

	conn, err := pgx.Connect(c.ctx, c.dsn)
	require.NoError(c.t, err)

	defer func() { require.NoError(c.t, conn.Close(c.ctx)) }()

	var rows int

	require.NoError(c.t, conn.QueryRow(c.ctx, "SELECT count(*) FROM spend_journal").Scan(&rows))
	require.Zero(c.t, rows, "undo rows were left behind")
}

// offeringStore offers phase 1 the listed transactions, in that order, in place of the store's own
// iterators, whose order is not defined.
type offeringStore struct {
	utxo.Store
	unmined, conflicting []*bt.Tx
	markNamesUnknown     bool
	markErr              error
}

func (s *offeringStore) Unwrap() utxo.Store { return s.Store }

func (s *offeringStore) MarkTransactionsOnLongestChain(ctx context.Context, hashes []chainhash.Hash, onLongestChain bool) error {
	if s.markErr != nil {
		return s.markErr
	}

	if s.markNamesUnknown {
		hashes = append(hashes, chainhash.Hash{0x01})
	}

	return s.Store.MarkTransactionsOnLongestChain(ctx, hashes, onLongestChain)
}

func (s *offeringStore) GetUnminedTxIterator() (utxo.UnminedTxIterator, error) {
	return &offered{txs: s.unmined}, nil
}

func (s *offeringStore) GetConflictingTxIterator() (utxo.UnminedTxIterator, error) {
	return &offered{txs: s.conflicting}, nil
}

// offered is a UnminedTxIterator over one batch of transactions.
type offered struct{ txs []*bt.Tx }

func (o *offered) Next(context.Context) ([]*utxo.UnminedTransaction, error) {
	batch := make([]*utxo.UnminedTransaction, 0, len(o.txs))
	for _, tx := range o.txs {
		batch = append(batch, &utxo.UnminedTransaction{Node: &gosubtree.Node{Hash: *tx.TxIDChainHash()}})
	}

	o.txs = nil

	return batch, nil
}

func (o *offered) Err() error   { return nil }
func (o *offered) Close() error { return nil }

// deleteFaults fails the delete of the transactions fault names an error for.
type deleteFaults struct {
	utxo.Store
	fault func(hash chainhash.Hash) error
}

func (s *deleteFaults) Unwrap() utxo.Store { return s.Store }

func (s *deleteFaults) Delete(ctx context.Context, hash *chainhash.Hash) error {
	if err := s.fault(*hash); err != nil {
		return err
	}

	return s.Store.Delete(ctx, hash)
}

// atomicDeleteFaults is deleteFaults over a store that deletes and restores in one call.
type atomicDeleteFaults struct{ *deleteFaults }

func (s atomicDeleteFaults) DeleteWithParentRefs(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend, removals []utxo.ConflictingChildRemoval) error {
	if err := s.fault(*hash); err != nil {
		return err
	}

	deleter, ok := utxo.As[utxo.ParentRefsDeleter](s.Store)
	if !ok {
		return errors.NewProcessingError("store cannot delete with parent refs")
	}

	return deleter.DeleteWithParentRefs(ctx, hash, spends, removals)
}

func failDeleteOf(store utxo.Store, target *bt.Tx, err error) utxo.Store {
	faults := &deleteFaults{Store: store, fault: func(hash chainhash.Hash) error {
		if hash == *target.TxIDChainHash() {
			return err
		}

		return nil
	}}

	if _, ok := utxo.As[utxo.ParentRefsDeleter](store); ok {
		return atomicDeleteFaults{faults}
	}

	return faults
}

// Delete removes the undo rows of the deleted transaction's outputs, so the rewind must delete the
// spenders of a transaction before it, whichever phase or block offers it first.
func TestRewind_DeletesSpendersBeforeTheTransactionTheySpend(t *testing.T) {
	const longChain = 3_000

	cases := []struct {
		name string
		// walked limits the case to the stores that walk a transaction's spenders.
		walked bool
		// setup stores the transactions and the blocks above block 1. gone are the transactions the
		// rewind must delete, and unmined and conflicting what phase 1 is offered.
		setup func(c *rewindChain) (gone, unmined, conflicting []*bt.Tx)
		// inPhase1 is how many of gone phase 1 deletes.
		inPhase1 int
	}{
		{name: "a parent offered before its child", inPhase1: 2, setup: func(c *rewindChain) ([]*bt.Tx, []*bt.Tx, []*bt.Tx) {
			parent := spender(c.t, 2, outpoint{c.root, 0})
			child := spender(c.t, 1, outpoint{parent, 0})
			c.create(parent, 2)
			c.create(child, 2)
			c.block(c.block1)

			return []*bt.Tx{parent, child}, []*bt.Tx{parent, child}, nil
		}},
		{name: "an unmined parent with a conflicting child, which the other pass offers", inPhase1: 2, setup: func(c *rewindChain) ([]*bt.Tx, []*bt.Tx, []*bt.Tx) {
			parent := spender(c.t, 2, outpoint{c.root, 0})
			loser := spender(c.t, 1, outpoint{parent, 0})
			c.create(parent, 2)
			c.create(loser, 2, utxo.WithCreateOnly(), utxo.WithConflicting(true))
			c.block(c.block1)

			return []*bt.Tx{parent, loser}, []*bt.Tx{parent}, []*bt.Tx{loser}
		}},
		{name: "a diamond", inPhase1: 4, setup: func(c *rewindChain) ([]*bt.Tx, []*bt.Tx, []*bt.Tx) {
			top := spender(c.t, 2, outpoint{c.root, 0})
			left := spender(c.t, 1, outpoint{top, 0})
			right := spender(c.t, 1, outpoint{top, 1})
			bottom := spender(c.t, 1, outpoint{left, 0}, outpoint{right, 0})

			all := []*bt.Tx{top, left, right, bottom}
			for _, tx := range all {
				c.create(tx, 2)
			}

			c.block(c.block1)

			return all, all, nil
		}},
		{name: "a child that also spends its sibling", walked: true, inPhase1: 3, setup: func(c *rewindChain) ([]*bt.Tx, []*bt.Tx, []*bt.Tx) {
			top := spender(c.t, 2, outpoint{c.root, 0})
			first := spender(c.t, 1, outpoint{top, 1})
			second := spender(c.t, 1, outpoint{top, 0}, outpoint{first, 0})

			all := []*bt.Tx{top, first, second}
			for _, tx := range all {
				c.create(tx, 2)
			}

			c.block(c.block1)

			return all, []*bt.Tx{top}, nil
		}},
		{name: "a fork block at the tip holds the parent, the main block below it the child too", setup: func(c *rewindChain) ([]*bt.Tx, []*bt.Tx, []*bt.Tx) {
			parent := spender(c.t, 2, outpoint{c.root, 0})
			child := spender(c.t, 1, outpoint{parent, 0})

			block2, id2 := c.block(c.block1, parent, child)
			c.block(block2)
			_, forkID := c.block(block2, parent)

			c.create(parent, 2, c.minedIn(id2, 2), c.minedIn(forkID, 3))
			c.create(child, 2, c.minedIn(id2, 2))

			return []*bt.Tx{parent, child}, nil, nil
		}},
		// Waiting at 400, so the drop below 864 carries their undo rows; mined at 1,005 afterwards, in a
		// main block holding both and a fork block holding the parent alone.
		{name: "carried undo rows, then a fork block at the tip holds the parent", walked: true, setup: func(c *rewindChain) ([]*bt.Tx, []*bt.Tx, []*bt.Tx) {
			store, ok := utxo.As[*utxoset.Store](c.utxoStore)
			require.True(c.t, ok)

			parent := spender(c.t, 2, outpoint{c.root, 0})
			child := spender(c.t, 1, outpoint{parent, 0})

			require.NoError(c.t, store.SetBlockHeight(400))
			c.create(parent, 400)
			c.create(child, 400)

			require.NoError(c.t, store.SetBlockHeight(1_005))
			dropped, err := store.DropSpendJournalPartitionsBelow(c.ctx, 864)
			require.NoError(c.t, err)
			require.Positive(c.t, dropped)

			tip := c.block1
			for range 1_003 {
				tip, _ = c.block(tip)
			}

			c.target = 1_004
			main, mainID := c.block(tip, parent, child)
			fork, forkID := c.block(tip, parent)

			refs, err := c.bc.ListBlockRefsAboveHeight(c.ctx, c.target)
			require.NoError(c.t, err)
			require.Len(c.t, refs, 2)
			require.Equal(c.t, []chainhash.Hash{*fork.Hash(), *main.Hash()}, []chainhash.Hash{*refs[0].Hash, *refs[1].Hash}, "the rewind takes the fork block first")

			// At lanes the store refuses the mined write, so the blocks are recorded as a node did before
			// it moved to lanes.
			mode := c.settings.UtxoStore.LaneMigration
			if mode.StopsMinedWrites() {
				c.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			}

			_, err = c.utxoStore.SetMinedMulti(c.ctx, []*chainhash.Hash{parent.TxIDChainHash(), child.TxIDChainHash()},
				utxo.MinedBlockInfo{BlockID: mainID, BlockHeight: 1_005, OnLongestChain: true})
			require.NoError(c.t, err)
			_, err = c.utxoStore.SetMinedMulti(c.ctx, []*chainhash.Hash{parent.TxIDChainHash()},
				utxo.MinedBlockInfo{BlockID: forkID, BlockHeight: 1_005})
			require.NoError(c.t, err)

			c.settings.UtxoStore.LaneMigration = mode

			return []*bt.Tx{parent, child}, nil, nil
		}},
		// A coinbase is deleted without looking for its spenders: blocks are rewound from the tip down.
		{name: "a rewound coinbase spent in a higher rewound block", setup: func(c *rewindChain) ([]*bt.Tx, []*bt.Tx, []*bt.Tx) {
			block2, id2 := c.block(c.block1)
			coinbase := block2.CoinbaseTx
			c.create(coinbase, 2, utxo.WithCreateOnly(), c.minedIn(id2, 2))

			child := spender(c.t, 1, outpoint{coinbase, 0})
			_, id3 := c.block(block2, child)
			c.create(child, 200, c.minedIn(id3, 3))

			return []*bt.Tx{child, coinbase}, nil, nil
		}},
		{name: "a long unmined chain offered root first", walked: true, inPhase1: longChain, setup: func(c *rewindChain) ([]*bt.Tx, []*bt.Tx, []*bt.Tx) {
			chain := make([]*bt.Tx, 0, longChain)
			from := outpoint{c.root, 0}

			for range longChain {
				tx := spender(c.t, 1, from)
				c.create(tx, 2)
				chain = append(chain, tx)
				from = outpoint{tx, 0}
			}

			c.block(c.block1)

			return chain, chain, nil
		}},
	}

	for _, backend := range rewindBackends {
		for _, tc := range cases {
			t.Run(backend.name+"/"+tc.name, func(t *testing.T) {
				c := newRewindChain(t, context.Background(), backend)

				if tc.walked && !backend.atomic {
					t.Skip("the store does not walk a transaction's spenders")
				}

				gone, unmined, conflicting := tc.setup(c)

				stats, err := c.rewind(&offeringStore{Store: c.utxoStore, unmined: unmined, conflicting: conflicting})
				require.NoError(t, err)
				require.Equal(t, len(gone), stats.TxsDeleted, "each transaction is counted once")
				require.Equal(t, tc.inPhase1, stats.UnminedPurged+stats.ConflictingPurged)

				c.requireGone(gone...)
				c.requireNoUndoRows()

				again, err := c.rewind(c.utxoStore)
				require.NoError(t, err)
				require.Zero(t, again.TxsDeleted+again.BlocksDeleted, "a rerun finds nothing to do")

				c.requireRootFree()
			})
		}
	}
}

// lanesRewindShape is how a fixture's chain differs from the plain one.
type lanesRewindShape struct {
	noRows      byte   // no lane rows for the block whose coinbase has this salt
	emptyBlocks uint32 // coinbase-only blocks above block 4
	deepFork    bool   // a two-block fork from genesis whose second block alone holds H
	keptSpender bool   // block 2 also holds S, which spends B
	shortTip    bool   // no block 4, so the tip is at height 3 and B is in no block
	// invalidAbove is an invalid block at height 5, above the best tip.
	invalidAbove bool
	// beforeSwitch gives D the block IDs of block 2 and of the fork block above it.
	beforeSwitch bool
}

// lanesRewindFixture is a chain at lanes to rewind to height 2. Block 1's coinbase funds A to H,
// each spending the output of its letter's index.
type lanesRewindFixture struct {
	settings         *settings.Settings
	chainSettings    *settings.Settings
	chainURL         *url.URL
	chain            *blockchainsql.SQL
	store            utxo.Store
	subtrees         *memory.Memory
	funding          *bt.Tx
	txs              map[string]*bt.Tx
	keptCoinbases    []*chainhash.Hash
	rewoundCoinbases []*chainhash.Hash
	// forkTip is the valid fork block at height 2, off the target's chain.
	forkTip *chainhash.Hash
	// keptBlockID is block 2's ID.
	keptBlockID uint32
	// forceDeep and dryRun are the rewind's options; a chain with empty blocks starts with forceDeep.
	forceDeep bool
	dryRun    bool
	// target is the height the rewind goes down to, 2 unless a case moves it.
	target uint32
}

// openChain opens the blockchain store on the fixture's database file.
func (f *lanesRewindFixture) openChain(t *testing.T) {
	t.Helper()

	chain, err := blockchainsql.New(logger(), f.chainURL, f.chainSettings)
	require.NoError(t, err)

	// A write right after New can meet the write lock of the rebuild New starts.
	require.NoError(t, chain.WaitForMainChainRebuild(t.Context()))

	// A test that closed this store and opened another must not close it twice.
	t.Cleanup(func() {
		if f.chain == chain {
			_ = chain.Close(context.Background())
		}
	})

	f.chain = chain
}

func newLanesRewindFixture(t *testing.T, ctx context.Context,
	open func(t *testing.T, tSettings *settings.Settings) utxo.Store, shape lanesRewindShape) *lanesRewindFixture {
	t.Helper()

	off := test.CreateBaseTestSettings(t)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, off, nil) })

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BatcherDrainMode = true
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	tSettings.DataFolder = t.TempDir()

	f := &lanesRewindFixture{store: open(t, tSettings), subtrees: memory.New(), txs: map[string]*bt.Tx{}, target: 2}

	// A checkpoint above the chain makes the rewind check recorded inputs. Only the rewind's copy of
	// the settings has it, not the store's.
	rewindSettings := *tSettings
	params := *tSettings.ChainCfgParams
	params.Checkpoints = []chaincfg.Checkpoint{{Height: 10, Hash: &chainhash.Hash{1}}}
	rewindSettings.ChainCfgParams = &params
	f.settings = &rewindSettings

	bcURL, err := url.Parse("sqlite:///lanesrewind")
	require.NoError(t, err)

	f.chainURL, f.chainSettings = bcURL, tSettings
	f.openChain(t)

	coinbase := func(salt byte, outputs int) *bt.Tx {
		tx := bt.NewTx()
		require.NoError(t, tx.From(strings.Repeat("0", 64), 0xffffffff, "", 0))
		tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, salt, 0x00, 0x00, salt})

		for range outputs {
			require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000))
		}

		require.True(t, tx.IsCoinbase())

		return tx
	}

	f.funding = coinbase(1, 8)

	names := []string{"A", "B", "C", "D", "E", "F", "G"}
	if shape.deepFork {
		names = append(names, "H")
	}

	for vout, name := range names {
		tx := bt.NewTx()
		require.NoError(t, tx.FromUTXOs(&bt.UTXO{
			TxIDHash:      f.funding.TxIDChainHash(),
			Vout:          uint32(vout),
			LockingScript: f.funding.Outputs[vout].LockingScript,
			Satoshis:      f.funding.Outputs[vout].Satoshis,
		}))
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500))
		f.txs[name] = tx
	}

	if shape.keptSpender {
		f.txs["S"] = spender(t, 1, outpoint{f.txs["B"], 0})
	}

	positions := map[string]uint64{"A": 1, "B": 2, "C": 3, "D": 4, "E": 5, "F": 6, "G": 7, "H": 8, "S": 9}

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	// block stores a block above parent with the named transactions, its lane map rows, and its
	// coinbase's record, with no mined write, as at lanes.
	block := func(parent *chainhash.Hash, height uint32, cb *bt.Tx, names ...string) *model.Block {
		b := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				Timestamp:      1700000000 + height,
				Nonce:          uint32(cb.Inputs[0].UnlockingScript.Bytes()[1]),
				HashPrevBlock:  parent,
				HashMerkleRoot: cb.TxIDChainHash(),
				Bits:           *bits,
			},
			CoinbaseTx:       cb,
			TransactionCount: uint64(len(names) + 1),
		}

		var taken []uint64

		if len(names) > 0 {
			nodes := make([]subtreeNode, 0, len(names))
			for _, name := range names {
				nodes = append(nodes, subtreeNode{hash: *f.txs[name].TxIDChainHash(), fee: 1, size: uint64(f.txs[name].Size())})
				taken = append(taken, positions[name])
			}

			root := makeSubtreeAndStore(t, ctx, blobStoreSet{store: f.subtrees}, nodes)
			b.Header.HashMerkleRoot = root
			b.Subtrees = []*chainhash.Hash{root}
		}

		id, _, err := f.chain.StoreBlock(ctx, b, "peer", blockchainoptions.WithMinedSet(true))
		require.NoError(t, err)

		b.ID = uint32(id) //nolint:gosec // a block id fits uint32

		rows, err := lane.BuildMapRows(lane.CoinbaseLane, roaring64.BitmapOf(id))
		require.NoError(t, err)

		if len(taken) > 0 {
			txRows, err := lane.BuildMapRows(1, roaring64.BitmapOf(taken...))
			require.NoError(t, err)

			rows = append(txRows, rows...)
		}

		if cb.Inputs[0].UnlockingScript.Bytes()[1] != shape.noRows {
			require.NoError(t, f.chain.InsertLaneMapRows(ctx, uint32(id), rows))
		}

		_, _, err = f.store.SpendAndCreate(ctx, cb, height, utxo.WithCreateOnly(),
			utxo.WithCaller(utxo.CallerBlockAssembly), utxo.WithLanePosition(lane.CoinbasePosition(uint32(id))))
		require.NoError(t, err)

		record, err := f.store.Get(ctx, cb.TxIDChainHash(), utxofields.UnminedSince)
		require.NoError(t, err)
		require.NotZero(t, record.UnminedSince, "no mined write clears a coinbase's unmined marker at lanes")

		return b
	}

	cb2, cb3, cb4, cbFork := coinbase(2, 1), coinbase(3, 1), coinbase(4, 1), coinbase(5, 1)

	block1 := block(tSettings.ChainCfgParams.GenesisHash, 1, f.funding)
	inBlock2 := []string{"A", "D"}
	if shape.keptSpender {
		inBlock2 = append(inBlock2, "S")
	}

	block2 := block(block1.Hash(), 2, cb2, inBlock2...)
	block3 := block(block2.Hash(), 3, cb3, "E")

	var block4 *model.Block
	if !shape.shortTip {
		block4 = block(block3.Hash(), 4, cb4, "B")
	}

	if shape.invalidAbove {
		_, err = f.chain.InvalidateBlock(ctx, block(block4.Hash(), 5, coinbase(10, 1)).Hash())
		require.NoError(t, err)
	}

	forkAbove := block(block2.Hash(), 3, cbFork, "D")
	f.keptBlockID = block2.ID

	cbF, cbG := coinbase(6, 1), coinbase(7, 1)
	f.forkTip = block(block1.Hash(), 2, cbF, "F").Hash()

	_, err = f.chain.InvalidateBlock(ctx, block(block1.Hash(), 2, cbG, "G").Hash())
	require.NoError(t, err)

	f.keptCoinbases = []*chainhash.Hash{f.funding.TxIDChainHash(), cb2.TxIDChainHash(), cbF.TxIDChainHash(), cbG.TxIDChainHash()}
	f.rewoundCoinbases = []*chainhash.Hash{cb3.TxIDChainHash(), cb4.TxIDChainHash(), cbFork.TxIDChainHash()}

	if shape.deepFork {
		cbDeep, cbDeepTip := coinbase(8, 1), coinbase(9, 1)
		deep := block(tSettings.ChainCfgParams.GenesisHash, 1, cbDeep)
		block(deep.Hash(), 2, cbDeepTip, "H")

		f.keptCoinbases = append(f.keptCoinbases, cbDeep.TxIDChainHash(), cbDeepTip.TxIDChainHash())
	}

	if shape.emptyBlocks > 0 {
		f.forceDeep = true
		f.extend(t, ctx, block4, shape.emptyBlocks, *bits)
	}

	require.NoError(t, f.store.SetBlockHeight(10))

	create := func(name string) {
		_, _, err := f.store.SpendAndCreate(ctx, f.txs[name], 3, utxo.WithLanePosition(lane.Pack(1, positions[name])))
		require.NoError(t, err, name)
	}

	for name := range f.txs {
		if name != "S" {
			create(name)
		}
	}

	// S spends B, so B's record comes first.
	if shape.keptSpender {
		create("S")
	}

	if shape.beforeSwitch {
		// utxoset refuses the mined write at lanes, so the write is made at shadow, as a node did before it moved.
		dHash := f.txs["D"].TxIDChainHash()
		tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

		for _, info := range []utxo.MinedBlockInfo{
			{BlockID: block2.ID, BlockHeight: 2, OnLongestChain: true},
			{BlockID: forkAbove.ID, BlockHeight: 3},
		} {
			_, err = f.store.SetMinedMulti(ctx, []*chainhash.Hash{dHash}, info)
			require.NoError(t, err)
		}

		tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

		data, err := f.store.Get(ctx, dHash, utxofields.BlockIDs)
		require.NoError(t, err)
		require.ElementsMatch(t, []uint32{block2.ID, forkAbove.ID}, data.BlockIDs)
	}

	require.NoError(t, f.chain.SetFSMState(ctx, "IDLE"))

	return f
}

// rewind runs the CLI's entry point down to target, and fails the test if it does not return.
func (f *lanesRewindFixture) rewind(t *testing.T, ctx context.Context, chain blockchain_store.Store, store utxo.Store) (*Stats, error) {
	t.Helper()

	var (
		stats *Stats
		err   error
	)

	done := make(chan struct{})

	go func() {
		defer close(done)

		stats, err = Rewind(ctx, logger(), f.settings, Options{
			TargetHeight: int64(f.target),
			AssumeYes:    true,
			Verify:       true,
			ForceDeep:    f.forceDeep,
			DryRun:       f.dryRun,
			Stores:       &Stores{Blockchain: chain, UTXO: store, Subtree: f.subtrees},
		})
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Minute):
		t.Fatal("the rewind did not return")
	}

	return stats, err
}

// extend stores count coinbase-only blocks above parent, at height 4, with no records.
func (f *lanesRewindFixture) extend(t *testing.T, ctx context.Context, parent *model.Block, count uint32, bits model.NBit) {
	t.Helper()

	for i := range count {
		height := 5 + i

		cb := f.funding.Clone()
		cb.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, byte(height), byte(height >> 8), 0x00, 0x0a})

		b := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				Timestamp:      1700000000 + height,
				HashPrevBlock:  parent.Hash(),
				HashMerkleRoot: cb.TxIDChainHash(),
				Bits:           bits,
			},
			CoinbaseTx:       cb,
			TransactionCount: 1,
		}

		_, _, err := f.chain.StoreBlock(ctx, b, "peer", blockchainoptions.WithMinedSet(true))
		require.NoError(t, err)

		parent = b
	}
}

// storeFloor stores a lane's floor anchored at the main-chain block at height, settling no position,
// as the pruner's floor writer anchors one the lane depth below its tip.
func (f *lanesRewindFixture) storeFloor(t *testing.T, ctx context.Context, laneNumber uint8, height uint32) {
	t.Helper()

	block, err := f.chain.GetBlockByHeight(ctx, height)
	require.NoError(t, err)

	_, meta, err := f.chain.GetBlockHeader(ctx, block.Hash())
	require.NoError(t, err)

	lateRows, err := f.chain.LaneLateRows(ctx)
	require.NoError(t, err)
	require.NoError(t, f.chain.InsertLaneFloors(ctx, meta.ID, lateRows, []lane.Floor{{Lane: laneNumber, Position: 1}}))
}

// unreadableFloors is the SQL store with the read of the newest lane floors failing.
type unreadableFloors struct{ *blockchainsql.SQL }

func (unreadableFloors) NewestLaneFloors(context.Context, uint32) ([]lane.StoredFloor, error) {
	return nil, errors.NewStorageError("floors unreadable")
}

// state is each transaction's record and what holds the output it spends.
func (f *lanesRewindFixture) state(t *testing.T, ctx context.Context) map[string]string {
	t.Helper()

	state := map[string]string{}

	for vout, name := range []string{"A", "B", "C", "D", "E", "F", "G", "H"} {
		if f.txs[name] == nil {
			continue
		}

		hash := f.txs[name].TxIDChainHash()

		record := "present"
		if _, err := f.store.Get(ctx, hash); err != nil {
			require.ErrorIs(t, err, errors.ErrTxNotFound, name)

			record = "gone"
		}

		utxoHash, err := util.UTXOHashFromOutput(f.funding.TxIDChainHash(), f.funding.Outputs[vout], uint32(vout))
		require.NoError(t, err)

		spend, err := f.store.GetSpend(ctx, &utxo.Spend{TxID: f.funding.TxIDChainHash(), Vout: uint32(vout), UTXOHash: utxoHash})
		require.NoError(t, err, name)

		switch {
		case spend.SpendingData == nil:
			state[name] = record + ", output unspent"
		case spend.SpendingData.TxID.IsEqual(hash):
			state[name] = record + ", spends its output"
		default:
			state[name] = record + ", output spent by another"
		}
	}

	return state
}

func openLanesAerospikeStore(t *testing.T, tSettings *settings.Settings) utxo.Store {
	t.Helper()

	aerospikeURL, cleanup, err := testAerospike.InitAerospikeContainer()
	test.SkipIfContainerUnavailable(t, err)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cleanup() })

	u, err := url.Parse(aerospikeURL)
	require.NoError(t, err)

	s, err := utxoaerospike.New(context.Background(), logger(), tSettings, u)
	require.NoError(t, err)

	return s
}

// cutAfterFirstDelete is the SQL store with GetBlock failing once a block has been deleted, so a
// rewind stops before it reaches the second block's subtree files.
type cutAfterFirstDelete struct {
	*blockchainsql.SQL

	deletes int
}

func (s *cutAfterFirstDelete) DeleteBlock(ctx context.Context, hash *chainhash.Hash) error {
	err := s.SQL.DeleteBlock(ctx, hash)
	if err == nil {
		s.deletes++
	}

	return err
}

func (s *cutAfterFirstDelete) GetBlock(ctx context.Context, hash *chainhash.Hash) (*model.Block, uint32, error) {
	if s.deletes > 0 {
		return nil, 0, errors.NewStorageError("cut after the first delete")
	}

	return s.SQL.GetBlock(ctx, hash)
}

// noLanePosition reads target's record without its lane position.
type noLanePosition struct {
	utxo.Store

	target chainhash.Hash
}

func (s noLanePosition) Get(ctx context.Context, hash *chainhash.Hash, fields ...utxofields.FieldName) (*meta.Data, error) {
	data, err := s.Store.Get(ctx, hash, fields...)
	if err == nil && data != nil && *hash == s.target {
		copied := *data
		copied.LanePosition = lane.None
		data = &copied
	}

	return data, err
}

// handsOutCoinbases is a store whose unmined iterator returns the coinbases too, and which reads
// them without their body, so only the record's coinbase flag says what they are.
type handsOutCoinbases struct {
	utxo.Store

	coinbases []*chainhash.Hash
}

func (s handsOutCoinbases) Get(ctx context.Context, hash *chainhash.Hash, fields ...utxofields.FieldName) (*meta.Data, error) {
	data, err := s.Store.Get(ctx, hash, fields...)
	if err == nil && data != nil && data.Tx != nil && data.Tx.IsCoinbase() {
		copied := *data
		copied.Tx = nil
		data = &copied
	}

	return data, err
}

func (s handsOutCoinbases) GetUnminedTxIterator() (utxo.UnminedTxIterator, error) {
	inner, err := s.Store.GetUnminedTxIterator()
	if err != nil {
		return nil, err
	}

	batch := make([]*utxo.UnminedTransaction, 0, len(s.coinbases))
	for _, hash := range s.coinbases {
		batch = append(batch, &utxo.UnminedTransaction{Node: &gosubtree.Node{Hash: *hash}})
	}

	return &firstBatchIterator{UnminedTxIterator: inner, first: batch}, nil
}

// firstBatchIterator returns first before the batches of the iterator it wraps.
type firstBatchIterator struct {
	utxo.UnminedTxIterator

	first []*utxo.UnminedTransaction
}

func (it *firstBatchIterator) Next(ctx context.Context) ([]*utxo.UnminedTransaction, error) {
	if batch := it.first; len(batch) > 0 {
		it.first = nil

		return batch, nil
	}

	return it.UnminedTxIterator.Next(ctx)
}

// A rewind stopped by a failed delete leaves a state a rerun completes from, and a rerun under the
// same fault leaves it as it was.
func TestRewind_RerunAfterAFailedDeleteCompletes(t *testing.T) {
	for _, backend := range rewindBackends {
		t.Run(backend.name, func(t *testing.T) {
			c := newRewindChain(t, context.Background(), backend)

			parent := spender(t, 2, outpoint{c.root, 0})
			child := spender(t, 1, outpoint{parent, 0})
			c.create(parent, 2)
			c.create(child, 2)
			c.block(c.block1)

			offering := &offeringStore{Store: c.utxoStore, unmined: []*bt.Tx{parent, child}}
			faulty := failDeleteOf(offering, parent, errors.NewStorageError("injected"))

			for range 2 {
				_, err := c.rewind(faulty)
				require.ErrorContains(t, err, "injected")

				c.requireStored(parent)

				if backend.atomic {
					c.requireGone(child)
				} else {
					c.requireStored(child)
				}
			}

			_, err := c.rewind(offering)
			require.NoError(t, err)

			c.requireGone(parent, child)
			c.requireRootFree()
		})
	}
}

// A store that deletes and restores in one transaction stops the rewind on a spend it cannot account
// for. It keeps a conflicting transaction instead, met in the conflicting pass or as a spender of one
// being deleted: an old loser's coin was taken by another so long ago that nothing records it.
func TestRewind_ASpendThatCannotBeAccountedFor(t *testing.T) {
	// takeRootLongAgo mines a spender of root's first output and lets its undo row expire.
	takeRootLongAgo := func(c *rewindChain) *bt.Tx {
		winner := spender(c.t, 1, outpoint{c.root, 0})
		c.create(winner, 1, c.minedIn(c.id1, 1))
		c.expireSpends()

		return winner
	}

	createLoser := func(c *rewindChain, loser *bt.Tx, opts ...utxo.CreateOption) {
		c.create(loser, 2_000, append(opts, utxo.WithCreateOnly(), utxo.WithConflicting(true))...)
	}

	shortfall := &utxo.SpendRestoreShortfallError{Err: errors.NewProcessingError("injected shortfall")}

	type expected struct {
		unmined, conflicting []*bt.Tx
		// fail, when set, is the transaction whose delete returns failWith.
		fail     *bt.Tx
		failWith error
		stored   []*bt.Tx
		gone     []*bt.Tx
		// parent, when set, is a deleted transaction that the kept one spends output 0 of.
		parent *bt.Tx
		// markNamesUnknown makes a mark call also name a transaction the store does not hold.
		markNamesUnknown bool
		// markErr, when set, is what a mark call returns.
		markErr error
	}

	// minedLoser is an old loser mined in a block that the rewind deletes.
	minedLoser := func(c *rewindChain) expected {
		winner := takeRootLongAgo(c)
		loser := spender(c.t, 2, outpoint{c.root, 0})
		_, id2 := c.block(c.block1, loser)

		// At lanes a block writes no block ID on its transactions.
		if c.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
			createLoser(c, loser)
		} else {
			createLoser(c, loser, c.minedIn(id2, 2))
		}

		return expected{conflicting: []*bt.Tx{loser}, stored: []*bt.Tx{loser, winner}}
	}

	cases := []struct {
		name  string
		setup func(c *rewindChain) expected
		// stops is true when the rewind must fail, with message in its error.
		stops   bool
		message string
		// kept, deleted (TxsDeleted) and purged (by phase 1) are checked for a run that completes.
		kept, deleted, purged int
		// firstRunOnly skips the reruns: at lanes the unmined mark does nothing, so a loser mined before
		// the switch loses its body to the pruner and the next rewind stops (a stated limit).
		firstRunOnly bool
	}{
		{name: "an old loser is kept", kept: 1, setup: func(c *rewindChain) expected {
			winner := takeRootLongAgo(c)
			loser := spender(c.t, 2, outpoint{c.root, 0})
			createLoser(c, loser)
			c.block(c.block1)

			return expected{conflicting: []*bt.Tx{loser}, stored: []*bt.Tx{loser, winner}}
		}},
		{name: "a loser whose child holds its output loses the child and is kept", kept: 1, deleted: 1, purged: 1, setup: func(c *rewindChain) expected {
			winner := takeRootLongAgo(c)
			loser := spender(c.t, 2, outpoint{c.root, 0})
			child := spender(c.t, 1, outpoint{loser, 0})
			c.create(loser, 2_000, utxo.WithCreateOnly())
			c.create(child, 2_000)

			_, _, err := c.utxoStore.SetConflicting(c.ctx, []chainhash.Hash{*loser.TxIDChainHash(), *child.TxIDChainHash()}, true)
			require.NoError(c.t, err)
			c.block(c.block1)

			return expected{conflicting: []*bt.Tx{loser, child}, stored: []*bt.Tx{loser, winner}, gone: []*bt.Tx{child}}
		}},
		{name: "a rewound transaction whose undo row expired", stops: true, setup: func(c *rewindChain) expected {
			mined := spender(c.t, 1, outpoint{c.root, 0})
			_, id2 := c.block(c.block1, mined)
			c.create(mined, 2, c.minedIn(id2, 2))
			c.expireSpends()

			return expected{stored: []*bt.Tx{mined}}
		}},
		{name: "a shortfall of an unmined transaction", stops: true, setup: func(c *rewindChain) expected {
			waiting := spender(c.t, 1, outpoint{c.root, 0})
			c.create(waiting, 2)
			c.block(c.block1)

			return expected{unmined: []*bt.Tx{waiting}, fail: waiting, failWith: shortfall, stored: []*bt.Tx{waiting}}
		}},
		{name: "another error of a loser", stops: true, setup: func(c *rewindChain) expected {
			loser := spender(c.t, 2, outpoint{c.root, 0})
			createLoser(c, loser)
			c.block(c.block1)

			return expected{conflicting: []*bt.Tx{loser}, fail: loser, failWith: errors.NewStorageError("injected"), stored: []*bt.Tx{loser}}
		}},
		{name: "a spender that a surviving block holds", stops: true, message: "in a block the rewind keeps", setup: func(c *rewindChain) expected {
			parent := spender(c.t, 2, outpoint{c.root, 0})
			child := spender(c.t, 1, outpoint{parent, 0})
			_, id2 := c.block(c.block1, parent)
			c.create(parent, 2, c.minedIn(id2, 2))
			c.create(child, 2, c.minedIn(c.id1, 1), utxo.WithLanePosition(lane.Pack(1, 1)))

			// At lanes block 1 holds child by its lane rows, not by child's block IDs.
			rows, err := lane.BuildMapRows(1, roaring64.BitmapOf(1))
			require.NoError(c.t, err)
			require.NoError(c.t, c.bc.InsertLaneMapRows(c.ctx, c.id1, rows))

			return expected{stored: []*bt.Tx{parent, child}}
		}},
		{name: "a loser reached from the transaction it spends", kept: 1, deleted: 1, purged: 1, setup: func(c *rewindChain) expected {
			winner := takeRootLongAgo(c)
			parent := spender(c.t, 2, outpoint{c.root, 1})
			loser := spender(c.t, 2, outpoint{parent, 0}, outpoint{c.root, 0})
			c.create(parent, 2_000)
			createLoser(c, loser)
			c.block(c.block1)

			return expected{unmined: []*bt.Tx{parent}, conflicting: []*bt.Tx{loser}, stored: []*bt.Tx{loser, winner}, gone: []*bt.Tx{parent}, parent: parent}
		}},
		{name: "a loser reached from a conflicting transaction it spends", kept: 1, deleted: 1, purged: 1, setup: func(c *rewindChain) expected {
			winner := takeRootLongAgo(c)
			parent := spender(c.t, 2, outpoint{c.root, 1})
			loser := spender(c.t, 2, outpoint{parent, 0}, outpoint{c.root, 0})
			createLoser(c, parent)
			createLoser(c, loser)
			c.block(c.block1)

			return expected{conflicting: []*bt.Tx{parent, loser}, stored: []*bt.Tx{loser, winner}, gone: []*bt.Tx{parent}, parent: parent}
		}},
		{name: "a loser kept in phase 1 whose parent is in a rewound block", kept: 1, deleted: 1, setup: func(c *rewindChain) expected {
			winner := takeRootLongAgo(c)
			parent := spender(c.t, 2, outpoint{c.root, 1})
			loser := spender(c.t, 2, outpoint{parent, 0}, outpoint{c.root, 0})
			_, id2 := c.block(c.block1, parent)
			c.create(parent, 2_000, c.minedIn(id2, 2))
			createLoser(c, loser)

			return expected{conflicting: []*bt.Tx{loser}, stored: []*bt.Tx{loser, winner}, gone: []*bt.Tx{parent}, parent: parent}
		}},
		{name: "a loser mined in a rewound block", kept: 1, setup: minedLoser},
		{name: "a loser mined in a rewound block, when the mark reports a missing transaction", kept: 1, setup: func(c *rewindChain) expected {
			want := minedLoser(c)
			want.markNamesUnknown = true

			return want
		}},
		{name: "a loser that names a rewound block's ID, at lanes from before the switch", kept: 1, firstRunOnly: true, setup: func(c *rewindChain) expected {
			if !c.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
				c.t.Skip("below lanes this is the row above")
			}

			winner := takeRootLongAgo(c)
			loser := spender(c.t, 2, outpoint{c.root, 0})
			_, id2 := c.block(c.block1, loser)
			createLoser(c, loser, c.minedIn(id2, 2))

			return expected{conflicting: []*bt.Tx{loser}, stored: []*bt.Tx{loser, winner}}
		}},
		{name: "a loser mined in a rewound block that cannot be marked", stops: true, message: "injected mark failure", setup: func(c *rewindChain) expected {
			winner := takeRootLongAgo(c)
			loser := spender(c.t, 2, outpoint{c.root, 0})
			_, id2 := c.block(c.block1, loser)
			createLoser(c, loser, c.minedIn(id2, 2))

			return expected{conflicting: []*bt.Tx{loser}, markErr: errors.NewStorageError("injected mark failure"), stored: []*bt.Tx{loser, winner}}
		}},
		{name: "a loser with a conflicting child, reached from the transaction it spends", kept: 1, deleted: 2, purged: 2, setup: func(c *rewindChain) expected {
			winner := takeRootLongAgo(c)
			parent := spender(c.t, 2, outpoint{c.root, 1})
			loser := spender(c.t, 2, outpoint{parent, 0}, outpoint{c.root, 0})
			child := spender(c.t, 1, outpoint{loser, 0})
			c.create(parent, 2_000)
			createLoser(c, loser)
			createLoser(c, child)
			c.block(c.block1)

			return expected{unmined: []*bt.Tx{parent}, conflicting: []*bt.Tx{loser}, stored: []*bt.Tx{loser, winner}, gone: []*bt.Tx{child, parent}, parent: parent}
		}},
		{name: "a shortfall of a spender that is not conflicting", stops: true, message: "injected shortfall", setup: func(c *rewindChain) expected {
			parent := spender(c.t, 2, outpoint{c.root, 0})
			child := spender(c.t, 1, outpoint{parent, 0})
			c.create(parent, 2)
			c.create(child, 2)
			c.block(c.block1)

			return expected{unmined: []*bt.Tx{parent}, fail: child, failWith: shortfall, stored: []*bt.Tx{parent, child}}
		}},
		{name: "another error of a conflicting spender", stops: true, message: "injected failure", setup: func(c *rewindChain) expected {
			parent := spender(c.t, 2, outpoint{c.root, 0})
			child := spender(c.t, 1, outpoint{parent, 0})
			c.create(parent, 2)
			createLoser(c, child)
			c.block(c.block1)

			return expected{unmined: []*bt.Tx{parent}, fail: child, failWith: errors.NewStorageError("injected failure"), stored: []*bt.Tx{parent, child}}
		}},
	}

	for _, backend := range rewindBackends {
		for _, tc := range cases {
			t.Run(backend.name+"/"+tc.name, func(t *testing.T) {
				c := newRewindChain(t, context.Background(), backend)

				if !backend.atomic {
					t.Skip("the store does not delete and restore in one transaction")
				}

				want := tc.setup(c)

				run := func() (*Stats, error) {
					offering := &offeringStore{Store: c.utxoStore, unmined: want.unmined, conflicting: want.conflicting, markNamesUnknown: want.markNamesUnknown, markErr: want.markErr}

					var store utxo.Store = offering

					if want.fail != nil {
						store = failDeleteOf(offering, want.fail, want.failWith)
					}

					return c.rewind(store)
				}

				stats, err := run()
				if tc.stops {
					require.ErrorContains(t, err, tc.message)
					require.Zero(t, stats.ConflictingKept)
					c.requireStored(want.stored...)

					return
				}

				require.NoError(t, err)
				require.Equal(t, tc.kept, stats.ConflictingKept)
				require.Equal(t, tc.deleted, stats.TxsDeleted)
				require.Equal(t, tc.purged, stats.UnminedPurged+stats.ConflictingPurged)

				// A rerun over the store's own iterators meets the kept transaction again, keeps it and completes.
				for range 2 {
					c.requireStored(want.stored...)
					c.requireGone(want.gone...)

					data, getErr := c.utxoStore.Get(c.ctx, want.stored[0].TxIDChainHash(), utxofields.Conflicting, utxofields.BlockIDs)
					require.NoError(t, getErr)
					require.True(t, data.Conflicting, "the kept transaction stays conflicting")
					require.Empty(t, data.BlockIDs, "the kept transaction must not name a deleted block")

					_, _, spendErr := c.utxoStore.SpendAndCreate(c.ctx, spender(t, 3, outpoint{c.root, 0}), 2_000)
					require.Error(t, spendErr, "the coin another transaction took must not be live")

					if tc.firstRunOnly {
						break
					}

					stats, err = c.rewind(c.utxoStore)
					require.NoError(t, err)
					require.Equal(t, tc.kept, stats.ConflictingKept)
					require.Zero(t, stats.TxsDeleted)

					// The next rewind still needs the body of what this one kept.
					c.pruneBodies()
				}

				// A deleted parent can be stored again, and its output spent.
				if want.parent != nil {
					c.create(want.parent, c.target+1)
					c.create(spender(t, 3, outpoint{want.parent, 0}), c.target+1)
				}
			})
		}
	}
}

// trimCallStore records each RemoveBlockIDs call, and fails the call numbered failOn (from 1).
type trimCallStore struct {
	utxo.Store
	calls  [][]utxo.BlockIDsRemoval
	failOn int
}

func (s *trimCallStore) RemoveBlockIDs(_ context.Context, removals []utxo.BlockIDsRemoval) error {
	s.calls = append(s.calls, slices.Clone(removals))
	if len(s.calls) == s.failOn {
		return errors.NewStorageError("injected trim failure")
	}

	return nil
}

// A block that shares thousands of transactions with a kept block must not reach the store as one
// batch, which Aerospike refuses past 5,000 keys a node; every trim is sent once, and a failed call stops the flush.
func TestFlushCollector_SplitsTheTrimsIntoBoundedCalls(t *testing.T) {
	trims := func() *removalCollector {
		c := newRemovalCollector()
		for i := range 2_001 {
			hash := chainhash.Hash{byte(i), byte(i >> 8)}
			c.blockIDTrims = append(c.blockIDTrims, utxo.BlockIDsRemoval{TxHash: &hash, BlockIDs: []uint32{1}})
		}

		return c
	}

	store := &trimCallStore{}
	e := &env{utxoStore: store, stats: &Stats{}}
	c := trims()
	want := slices.Clone(c.blockIDTrims)

	require.NoError(t, e.flushCollector(t.Context(), c))
	require.Len(t, store.calls, 3)

	var sent []utxo.BlockIDsRemoval
	for _, call := range store.calls {
		require.LessOrEqual(t, len(call), 1_000)
		sent = append(sent, call...)
	}

	require.Equal(t, want, sent, "every trim reaches the store once, in order")
	require.Equal(t, 2_001, e.stats.TxsBlockIDsTrimmed)
	require.Empty(t, c.blockIDTrims)

	failing := &trimCallStore{failOn: 2}
	e = &env{utxoStore: failing, stats: &Stats{}}

	require.ErrorContains(t, e.flushCollector(t.Context(), trims()), "injected trim failure")
	require.Len(t, failing.calls, 2, "no call follows a failed one")
	require.Equal(t, len(failing.calls[0]), e.stats.TxsBlockIDsTrimmed)
}
