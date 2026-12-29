package rewindblockchain

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	gosubtree "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxofields "github.com/bsv-blockchain/teranode/stores/utxo/fields"
	storelogger "github.com/bsv-blockchain/teranode/stores/utxo/logger"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/pruner"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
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

	// #1864: the reset line is keyed on utxoMarkerStale (above target OR
	// unparseable), not on a resolved hash, so an unparseable / above-the-tip
	// marker that resets with no hash is still shown at confirmation.
	t.Run("prints the reset line when the marker is stale", func(t *testing.T) {
		stalePf := &preflightResult{tip: 1749337, target: 1749330, utxoMarkerStale: true}

		var withFlag bytes.Buffer
		e := newEnv("y\n", &withFlag)
		e.opts.ResetUTXOPersister = true
		require.NoError(t, e.confirmPrompt(stalePf))
		require.Contains(t, withFlag.String(), "WILL BE RESET")

		var withoutFlag bytes.Buffer
		require.NoError(t, newEnv("y\n", &withoutFlag).confirmPrompt(stalePf))
		require.Contains(t, withoutFlag.String(), "left as-is")
	})

	t.Run("prints no marker line when the marker is not stale", func(t *testing.T) {
		var out bytes.Buffer
		require.NoError(t, newEnv("y\n", &out).confirmPrompt(pf))
		require.NotContains(t, out.String(), "utxo-persister marker",
			"a nil/at-or-below-target marker must not print a line")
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

	// resolveStores also opens the block store; keep it out of the package dir.
	blockURL, err := url.Parse("file://" + t.TempDir())
	require.NoError(t, err)
	tSettings.Block.BlockStore = blockURL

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

// writeLastProcessed stores the UTXO persister's marker the way the persister
// does (services/utxopersister/Server.go): nil key, LastProcessedFilename, no
// hash prefix.
func writeLastProcessed(t *testing.T, ctx context.Context, store blob.Store, height string) {
	t.Helper()
	require.NoError(t, store.Set(ctx, nil, fileformat.FileTypeDat, []byte(height),
		options.WithFilename(utxopersister.LastProcessedFilename), options.WithNoHashPrefix(),
		options.WithAllowOverwrite(true)))
}

func lastProcessedExists(t *testing.T, ctx context.Context, store blob.Store) bool {
	t.Helper()
	exists, err := store.Exists(ctx, nil, fileformat.FileTypeDat,
		options.WithFilename(utxopersister.LastProcessedFilename), options.WithNoHashPrefix())
	require.NoError(t, err)

	return exists
}

// #1353: Phase 3 must delete the marker where the persister wrote it. It used
// to address the subtree store as lastProcessed.dat.dat, so it never deleted
// anything and the persister resumed from the pre-rewind height.
func TestRewind_DeletesUTXOPersisterMarker(t *testing.T) {
	// The marker is only stale when it sits above the rewind target. A marker at
	// or below the target still matches the blocks the rewind kept and must
	// survive, or the persister rebuilds from genesis for no reason.
	cases := []struct {
		name        string
		markerValue string
		wantDeleted bool
	}{
		{"marker above target is deleted", "100", true},
		{"marker at target is kept", "4", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			bcStore, utxoStore, subtreeStore, tSettings := newTestStores(t, ctx)
			blockStore := memory.New()

			bits, err := model.NewNBitFromString("207fffff")
			require.NoError(t, err)

			blocks := buildLinearChain(t, ctx, bcStore, 4, bits, tSettings.ChainCfgParams.GenesisHash)
			require.NoError(t, bcStore.SetFSMState(ctx, "IDLE"))
			require.NoError(t, setBlockAssemblerState(ctx, bcStore, 4, blocks[3].Header))

			writeLastProcessed(t, ctx, blockStore, tc.markerValue)
			// A marker-shaped blob in the subtree store must be left alone.
			writeLastProcessed(t, ctx, subtreeStore, tc.markerValue)

			_, err = Rewind(ctx, logger(), tSettings, Options{
				TargetHeight: 4,
				AssumeYes:    true,
				// Opt in to the marker reset so the above-target case deletes;
				// at/below target the flag is inert (the marker is kept either way).
				ResetUTXOPersister: true,
				Stores: &Stores{
					Blockchain: bcStore,
					UTXO:       utxoStore,
					Subtree:    subtreeStore,
					Block:      blockStore,
				},
			})
			require.NoError(t, err)

			if tc.wantDeleted {
				require.False(t, lastProcessedExists(t, ctx, blockStore),
					"Phase 3 must delete a marker above the target from the block store")
			} else {
				require.True(t, lastProcessedExists(t, ctx, blockStore),
					"Phase 3 must keep a marker at/below the target")
			}
			require.True(t, lastProcessedExists(t, ctx, subtreeStore),
				"Phase 3 must not touch the subtree store for this marker")
		})
	}
}

// The production path: the store resolveStores opens must address the same file
// the node's persister wrote under the configured blockstore directory.
func TestResolveStores_BlockStoreDeletesTheMarkerThePersisterWrote(t *testing.T) {
	ctx := context.Background()
	tSettings, _ := newFileStoreSettings(t, "")
	blockDir := tSettings.Block.BlockStore.Path

	// Written through a store opened the way the daemon opens the block store
	// (daemon/daemon_stores.go GetBlockStore: default hashPrefix -2).
	nodeStore, err := blob.NewStore(logger(), tSettings.Block.BlockStore, options.WithHashPrefix(-2))
	require.NoError(t, err)
	writeLastProcessed(t, ctx, nodeStore, "123")

	markerPath := filepath.Join(blockDir, "lastProcessed.dat")
	require.FileExists(t, markerPath, "fixture: the persister's marker is <blockstore>/lastProcessed.dat")

	stores, _, err := resolveStores(ctx, logger(), tSettings, Options{})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, stores.Subtree.Close(ctx))
		require.NoError(t, stores.Block.Close(ctx))
	})

	// Marker 123 is above the target; with the opt-in flag it is deleted.
	e := &env{logger: logger(), blockStore: stores.Block, opts: Options{ResetUTXOPersister: true}}
	pf := &preflightResult{target: 4, utxoMarkerStale: true, utxoMarkerRaw: "123"}
	require.NoError(t, e.deleteUTXOPersisterLastProcessed(ctx, pf))
	require.NoFileExists(t, markerPath)

	// A second run finds nothing to delete and is still not an error.
	require.NoError(t, e.deleteUTXOPersisterLastProcessed(ctx, pf))
}

// #1864: Phase 3's stale-utxo-set cleanup must address the files where the
// persister wrote them — sharded under the daemon's block-store hashPrefix
// (-2). The tool used to open the block store with no prefix, so the Del
// resolved a flat path, silently missed the sharded files (file-backend Del
// returns nil on a miss), and leaked the multi-GB utxo-set.
func TestResolveStores_CleanupStaleUTXOSetDeletesTheShardedFiles(t *testing.T) {
	ctx := context.Background()
	tSettings, _ := newFileStoreSettings(t, "")

	utxoSetFiles := []fileformat.FileType{
		fileformat.FileTypeUtxoSet, fileformat.FileTypeUtxoSetHash, fileformat.FileTypeUtxoHeaders,
	}

	var markerHash chainhash.Hash
	markerHash[0], markerHash[31] = 0xab, 0xcd

	// Written through a store opened the daemon's way (hashPrefix -2): the stale
	// marker (above target) and the utxo-set trio for the old marker block.
	nodeStore, err := blob.NewStore(logger(), tSettings.Block.BlockStore, options.WithHashPrefix(-2))
	require.NoError(t, err)
	writeLastProcessed(t, ctx, nodeStore, "123")
	for _, ft := range utxoSetFiles {
		require.NoError(t, nodeStore.Set(ctx, markerHash[:], ft, []byte("payload")))
		exists, err := nodeStore.Exists(ctx, markerHash[:], ft)
		require.NoError(t, err)
		require.True(t, exists, "fixture: %s is written at the sharded path", ft)
	}
	require.NoError(t, nodeStore.Close(ctx))

	stores, _, err := resolveStores(ctx, logger(), tSettings, Options{})
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, stores.Subtree.Close(ctx))
		require.NoError(t, stores.Block.Close(ctx))
	})

	e := &env{logger: logger(), blockStore: stores.Block, opts: Options{ResetUTXOPersister: true}}
	pf := &preflightResult{target: 4, utxoMarkerStale: true, utxoMarkerRaw: "123", utxoMarkerHash: &markerHash}
	require.NoError(t, e.deleteUTXOPersisterLastProcessed(ctx, pf))

	// Check with an independent store at the known-correct -2 prefix: if the tool
	// had opened the block store flat, its Del would miss and these would survive.
	check, err := blob.NewStore(logger(), tSettings.Block.BlockStore, options.WithHashPrefix(-2))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, check.Close(ctx)) })
	for _, ft := range utxoSetFiles {
		exists, err := check.Exists(ctx, markerHash[:], ft)
		require.NoError(t, err)
		require.False(t, exists, "#1864: Phase 3 must delete the stale %s at the sharded path, not miss it on a flat one", ft)
	}
}

// #1864: the old marker block's hash is resolved through the main chain
// (GetBlockHeadersByHeight), not from deleteList — which spans all branches and
// could return a fork block at the same height. An unparseable marker is stale
// too (it blocks the persister's next start) but resolves no hash.
func TestReportUTXOPersisterPlan_ResolvesMainChainHashAndStaleFlag(t *testing.T) {
	ctx := context.Background()
	bcStore, _, _, tSettings := newTestStores(t, ctx)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)
	blocks := buildLinearChain(t, ctx, bcStore, 10, bits, tSettings.ChainCfgParams.GenesisHash)

	blockStore := memory.New()
	e := &env{logger: logger(), blockchainStore: bcStore, blockStore: blockStore}

	t.Run("above target resolves the main-chain hash and is stale", func(t *testing.T) {
		writeLastProcessed(t, ctx, blockStore, "7")
		stale, hash, raw, err := e.reportUTXOPersisterPlan(ctx, 4)
		require.NoError(t, err)
		require.True(t, stale)
		require.Equal(t, "7", raw, "Phase 3 checks the marker still holds this value")
		require.NotNil(t, hash)
		require.Equal(t, blocks[6].Hash().String(), hash.String(),
			"marker height 7 must resolve to the height-7 block on the main chain")
	})

	t.Run("unparseable marker is stale with no hash", func(t *testing.T) {
		writeLastProcessed(t, ctx, blockStore, "banana")
		stale, hash, raw, err := e.reportUTXOPersisterPlan(ctx, 4)
		require.NoError(t, err)
		require.True(t, stale)
		require.Equal(t, "banana", raw)
		require.Nil(t, hash)
	})

	t.Run("marker at or below target is not stale", func(t *testing.T) {
		writeLastProcessed(t, ctx, blockStore, "3")
		stale, hash, raw, err := e.reportUTXOPersisterPlan(ctx, 4)
		require.NoError(t, err)
		require.False(t, stale)
		require.Empty(t, raw)
		require.Nil(t, hash)
	})
}

// getFailsStore is a block store whose Get fails with something other than
// not-found, as a permission or I/O error would.
type getFailsStore struct{ blob.Store }

func (getFailsStore) Get(context.Context, []byte, fileformat.FileType, ...options.FileOption) ([]byte, error) {
	return nil, errors.NewStorageError("input/output error")
}

// With --reset-utxo-persister the operator asked for the marker to be reset, so a
// marker that cannot be read (no block store, or a read failure that is not
// "not found") fails preflight before any destructive phase. Without the flag the
// marker is best-effort and the plan just reports "nothing to reset".
func TestReportUTXOPersisterPlan_ResetFlagRefusesAnUnreadableMarker(t *testing.T) {
	ctx := context.Background()
	reset := Options{ResetUTXOPersister: true}

	t.Run("no block store, flag set, is an error", func(t *testing.T) {
		e := &env{logger: logger(), opts: reset}
		_, _, _, err := e.reportUTXOPersisterPlan(ctx, 4)
		require.Error(t, err)
		require.Contains(t, err.Error(), "--reset-utxo-persister")
	})

	t.Run("read failure, flag set, is an error", func(t *testing.T) {
		e := &env{logger: logger(), blockStore: getFailsStore{memory.New()}, opts: reset}
		_, _, _, err := e.reportUTXOPersisterPlan(ctx, 4)
		require.Error(t, err)
		require.Contains(t, err.Error(), "input/output error")
	})

	t.Run("no block store, no flag, is best-effort", func(t *testing.T) {
		e := &env{logger: logger()}
		stale, hash, raw, err := e.reportUTXOPersisterPlan(ctx, 4)
		require.NoError(t, err)
		require.False(t, stale)
		require.Nil(t, hash)
		require.Empty(t, raw)
	})

	t.Run("read failure, no flag, is best-effort", func(t *testing.T) {
		e := &env{logger: logger(), blockStore: getFailsStore{memory.New()}}
		stale, _, _, err := e.reportUTXOPersisterPlan(ctx, 4)
		require.NoError(t, err)
		require.False(t, stale)
	})

	t.Run("a missing marker with the flag set is not an error", func(t *testing.T) {
		e := &env{logger: logger(), blockStore: memory.New(), opts: reset}
		stale, _, _, err := e.reportUTXOPersisterPlan(ctx, 4)
		require.NoError(t, err)
		require.False(t, stale)
	})
}

// Opening the block store is best-effort: without it the rewind still runs and
// only the marker delete is skipped.
func TestResolveStores_UnopenableBlockStoreIsNotFatal(t *testing.T) {
	ctx := context.Background()
	tSettings, _ := newFileStoreSettings(t, "")
	tSettings.Block.BlockStore = nil

	stores, _, err := resolveStores(ctx, logger(), tSettings, Options{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stores.Subtree.Close(ctx)) })
	require.Nil(t, stores.Block)

	e := &env{logger: logger(), blockStore: stores.Block}
	require.NoError(t, e.deleteUTXOPersisterLastProcessed(ctx, &preflightResult{target: 4}))
}

// The log is what the operator relies on, and Del succeeds for a missing file
// on every backend, so "deleted" must only be reported when a marker existed.
func TestDeleteUTXOPersisterLastProcessed_LogsWhatHappened(t *testing.T) {
	ctx := context.Background()
	blockStore := memory.New()

	// Nothing there: Del succeeds for a missing file on every backend, so
	// "deleted" must not be reported, and nothing is logged at Warn.
	log := &capturingLogger{}
	e := &env{logger: log, blockStore: blockStore}
	require.NoError(t, e.deleteUTXOPersisterLastProcessed(ctx, &preflightResult{target: 4}))
	require.NotContains(t, log.warnText(), "deleted the utxo-persister lastProcessed marker",
		"nothing was there, so nothing may be reported as deleted")
	require.Empty(t, log.warnText())

	// Marker at/below the target is kept, quietly, at Info.
	writeLastProcessed(t, ctx, blockStore, "4")
	log = &capturingLogger{}
	e = &env{logger: log, blockStore: blockStore}
	require.NoError(t, e.deleteUTXOPersisterLastProcessed(ctx, &preflightResult{target: 4}))
	require.True(t, lastProcessedExists(t, ctx, blockStore), "a marker at/below the target is kept")
	require.Contains(t, log.infoText(), "leaving it untouched")
	require.Empty(t, log.warnText())

	// Marker above the target, WITHOUT --reset-utxo-persister: left in place and
	// the operator is warned to re-run with the flag (deleting by default would
	// stall a seeded node, which the tool cannot rule out).
	writeLastProcessed(t, ctx, blockStore, "7")
	log = &capturingLogger{}
	e = &env{logger: log, blockStore: blockStore}
	require.NoError(t, e.deleteUTXOPersisterLastProcessed(ctx, &preflightResult{target: 4, utxoMarkerStale: true, utxoMarkerRaw: "7"}))
	require.True(t, lastProcessedExists(t, ctx, blockStore), "default: a marker above target is left until --reset-utxo-persister")
	require.Contains(t, log.warnText(), "--reset-utxo-persister")
	// The marker recovers by itself when the same blocks come back, so the
	// warning must not tell the operator it will stall.
	require.Contains(t, log.warnText(), "recovers by itself")
	require.NotContains(t, log.warnText(), "will stall on a marker above the rewound chain")
	require.NotContains(t, log.infoText(), "deleted the utxo-persister lastProcessed marker")

	// Marker above the target WITH --reset-utxo-persister: deleted, reported at
	// Info (a routine rewind outcome, not a Warn that trips alerting), and the
	// operator is told it means a rebuild from genesis.
	log = &capturingLogger{}
	e = &env{logger: log, blockStore: blockStore, opts: Options{ResetUTXOPersister: true}}
	require.NoError(t, e.deleteUTXOPersisterLastProcessed(ctx, &preflightResult{target: 4, utxoMarkerStale: true, utxoMarkerRaw: "7"}))
	require.False(t, lastProcessedExists(t, ctx, blockStore))
	require.Contains(t, log.infoText(), "deleted the utxo-persister lastProcessed marker")
	require.Contains(t, log.infoText(), "genesis")
}

// #1864: Phase 3 acts on what preflight reported and the operator confirmed, not
// on a fresh read of its own. A transient read failure in preflight reports
// "nothing to reset" (and the prompt shows no reset line); Phase 3 must not then
// find the marker above target and delete it, forcing a genesis rebuild nobody
// confirmed.
func TestDeleteUTXOPersisterLastProcessed_ActsOnPreflightResult(t *testing.T) {
	ctx := context.Background()
	reset := Options{ResetUTXOPersister: true}

	t.Run("preflight saw no stale marker: a marker above target is left alone", func(t *testing.T) {
		blockStore := memory.New()
		writeLastProcessed(t, ctx, blockStore, "7")
		log := &capturingLogger{}
		e := &env{logger: log, blockStore: blockStore, opts: reset}

		require.NoError(t, e.deleteUTXOPersisterLastProcessed(ctx, &preflightResult{target: 4}))

		require.True(t, lastProcessedExists(t, ctx, blockStore), "an unconfirmed marker must not be deleted")
		require.Contains(t, log.infoText(), "preflight found no stale")
		require.NotContains(t, log.infoText(), "deleted the utxo-persister lastProcessed marker")
	})

	t.Run("marker changed after the confirmation: not deleted", func(t *testing.T) {
		blockStore := memory.New()
		writeLastProcessed(t, ctx, blockStore, "9")
		log := &capturingLogger{}
		e := &env{logger: log, blockStore: blockStore, opts: reset}

		require.NoError(t, e.deleteUTXOPersisterLastProcessed(ctx, &preflightResult{target: 4, utxoMarkerStale: true, utxoMarkerRaw: "7"}))

		require.True(t, lastProcessedExists(t, ctx, blockStore))
		require.Contains(t, log.warnText(), "changed after preflight")
		require.NotContains(t, log.infoText(), "deleted the utxo-persister lastProcessed marker")
	})

	t.Run("marker gone after the confirmation: nothing to do", func(t *testing.T) {
		blockStore := memory.New()
		log := &capturingLogger{}
		e := &env{logger: log, blockStore: blockStore, opts: reset}

		require.NoError(t, e.deleteUTXOPersisterLastProcessed(ctx, &preflightResult{target: 4, utxoMarkerStale: true, utxoMarkerRaw: "7"}))

		require.Contains(t, log.infoText(), "is gone")
		require.Empty(t, log.warnText())
	})

	t.Run("marker still as confirmed: deleted", func(t *testing.T) {
		blockStore := memory.New()
		writeLastProcessed(t, ctx, blockStore, "7")
		e := &env{logger: &capturingLogger{}, blockStore: blockStore, opts: reset}

		require.NoError(t, e.deleteUTXOPersisterLastProcessed(ctx, &preflightResult{target: 4, utxoMarkerStale: true, utxoMarkerRaw: "7"}))

		require.False(t, lastProcessedExists(t, ctx, blockStore))
	})
}

// #1864: the file store's Del returns nil for a missing file, so the tool used
// to log "deleted stale utxo-set" when nothing was on disk (wrong hash, set
// already gone, prefix mismatch). A miss is now logged as a miss.
func TestCleanupStaleUTXOSet_ReportsAMissAsAMiss(t *testing.T) {
	ctx := context.Background()
	var hash chainhash.Hash
	hash[0], hash[31] = 0x11, 0x22

	t.Run("nothing on disk", func(t *testing.T) {
		log := &capturingLogger{}
		e := &env{logger: log, blockStore: memory.New()}

		e.cleanupStaleUTXOSet(ctx, &hash)

		require.NotContains(t, log.infoText(), "deleted stale")
		require.Contains(t, log.infoText(), "nothing to delete")
	})

	t.Run("files present are deleted and reported", func(t *testing.T) {
		store := memory.New()
		for _, ft := range []fileformat.FileType{fileformat.FileTypeUtxoSet, fileformat.FileTypeUtxoSetHash, fileformat.FileTypeUtxoHeaders} {
			require.NoError(t, store.Set(ctx, hash[:], ft, []byte("payload")))
		}
		log := &capturingLogger{}
		e := &env{logger: log, blockStore: store}

		e.cleanupStaleUTXOSet(ctx, &hash)

		require.Equal(t, 3, strings.Count(log.infoText(), "deleted stale"))
		require.NotContains(t, log.infoText(), "nothing to delete")
		for _, ft := range []fileformat.FileType{fileformat.FileTypeUtxoSet, fileformat.FileTypeUtxoSetHash, fileformat.FileTypeUtxoHeaders} {
			exists, err := store.Exists(ctx, hash[:], ft)
			require.NoError(t, err)
			require.False(t, exists)
		}
	})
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

	_, err = e.deleteTxWithParents(ctx, tx.TxIDChainHash(), pf, newRemovalCollector())
	require.ErrorIs(t, err, errors.ErrProcessing)

	_, err = utxoStore.Get(ctx, tx.TxIDChainHash())
	require.NoError(t, err, "the record must not be deleted")
}

// Deleting a transaction must free every parent output it spent, even when one parent is already gone,
// and must clear its parents' conflicting-children entries before the record goes, so a stop between
// the two leaves no parent naming a deleted child.
func TestDeleteTxWithParents_ClearsEveryParentBeforeTheDelete(t *testing.T) {
	for _, tc := range []struct {
		name          string
		conflicting   bool
		parentTwoGone bool
		removeFails   bool
		hashMismatch  bool
	}{
		{name: "one parent already gone", parentTwoGone: true},
		{name: "conflicting, collector never flushed", conflicting: true},
		{name: "conflicting, the removal fails", conflicting: true, removeFails: true},
		{name: "a parent's UTXO hash does not match", hashMismatch: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			_, utxoStore, _, tSettings := newTestStores(t, ctx)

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
			e := &env{logger: logger(), settings: tSettings, utxoStore: recorder, stats: &Stats{}}
			pf := &preflightResult{deleteByID: map[uint32]struct{}{7: {}}}

			acted, err := e.deleteTxWithParents(ctx, child.TxIDChainHash(), pf, newRemovalCollector())

			if tc.hashMismatch {
				require.ErrorIs(t, err, errors.ErrUtxoHashMismatch)
				require.Empty(t, recorder.calls, "a hash mismatch must stop the delete")

				_, err = utxoStore.Get(ctx, child.TxIDChainHash())
				require.NoError(t, err, "the child stays for an operator to look at")

				return
			}

			if tc.removeFails {
				require.ErrorIs(t, err, errors.ErrStorageError)
				require.Equal(t, []string{"RemoveFromConflictingChildren"}, recorder.calls, "a failed removal must stop the delete")

				_, err = utxoStore.Get(ctx, child.TxIDChainHash())
				require.NoError(t, err, "the child stays for a re-run")

				return
			}

			require.NoError(t, err)
			require.True(t, acted)

			_, err = utxoStore.Get(ctx, child.TxIDChainHash())
			require.ErrorIs(t, err, errors.ErrTxNotFound, "the child must be deleted")

			if tc.parentTwoGone {
				utxoHash, hashErr := util.UTXOHashFromInput(child.Inputs[0])
				require.NoError(t, hashErr)

				res, spendErr := utxoStore.GetSpend(ctx, &utxo.Spend{TxID: parents[0].TxIDChainHash(), Vout: 0, UTXOHash: utxoHash})
				require.NoError(t, spendErr)
				require.Equal(t, int(utxo.Status_OK), res.Status, "the surviving parent's output must be free")
			}

			if tc.conflicting {
				require.Equal(t, []string{"RemoveFromConflictingChildren", "Delete"}, recorder.calls, "the parents' entries must go before the record, with no flush")
				require.Equal(t, 2, e.stats.ParentConflictsCleaned)
			} else {
				require.Equal(t, []string{"Delete"}, recorder.calls)
			}
		})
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

func (c *callOrder) RemoveFromConflictingChildren(ctx context.Context, removals []utxo.ConflictingChildRemoval) error {
	c.calls = append(c.calls, "RemoveFromConflictingChildren")

	if c.removeErr != nil {
		return c.removeErr
	}

	return c.Store.RemoveFromConflictingChildren(ctx, removals)
}
