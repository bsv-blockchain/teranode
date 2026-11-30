package blockvalidation

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// staleHealWorld is a chain of three blocks over setMinedFixture's block at height 1. Block "stale"
// at height 2 and block "window" at height 3 are on the best chain, so with a tip of 3 and an
// unmined retention of 1 the cutoff is 2 and only the first one's records are old enough.
type staleHealWorld struct {
	f *setMinedFixture

	// stale is the block at height 2 and staleSubtree its only subtree.
	stale        *model.Block
	staleID      uint32
	staleSubtree *subtreepkg.Subtree
	staleBytes   []byte

	// window is the block at height 3, inside the retention window.
	window *model.Block

	// fork is a sibling of stale at height 2, not on the best chain.
	fork *model.Block

	txs map[string]*bt.Tx
}

func healTx(seed int, tag string) *bt.Tx {
	parent := chainhash.HashH([]byte(fmt.Sprintf("%s-%d", tag, seed)))

	tx := bt.NewTx()
	if err := tx.From(parent.String(), 0, "76a914000000000000000000000000000000000000000088ac", 1000); err != nil {
		panic(err)
	}

	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x51})

	if err := tx.AddOpReturnOutput([]byte(tag)); err != nil {
		panic(err)
	}

	return tx
}

// addHealBlock stores a child of parent whose single subtree holds txs, writes the subtree file,
// and returns the block with the subtree.
func addHealBlock(t *testing.T, f *setMinedFixture, parent *chainhash.Hash, height uint32, tag string, txs []*bt.Tx, minedSet bool) (*model.Block, *subtreepkg.Subtree) {
	t.Helper()

	ctx := context.Background()

	leaves := 2
	for leaves < len(txs)+1 {
		leaves *= 2
	}

	subtree, err := subtreepkg.NewTreeByLeafCount(leaves)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	for _, tx := range txs {
		require.NoError(t, subtree.AddNode(*tx.TxIDChainHash(), uint64(tx.Size()), 0)) //nolint:gosec
	}

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, f.subtreeStore.Set(ctx, subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	scriptSig := append(util.EncodeCoinbaseHeightPush(height), tag...)

	coinbaseTx := bt.NewTx()
	require.NoError(t, coinbaseTx.From("0000000000000000000000000000000000000000000000000000000000000000", 0xffffffff, "", 0))
	coinbaseTx.Inputs[0].UnlockingScript = bscript.NewFromBytes(scriptSig)
	require.NoError(t, coinbaseTx.AddOpReturnOutput([]byte(tag)))

	replicated := subtree.Duplicate()
	replicated.ReplaceRootNode(coinbaseTx.TxIDChainHash(), 0, uint64(coinbaseTx.Size())) //nolint:gosec

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	hdr := &model.BlockHeader{
		Version:        4,
		HashPrevBlock:  parent,
		HashMerkleRoot: replicated.RootHash(),
		Timestamp:      uint32(time.Now().Unix()) + height, //nolint:gosec
		Bits:           *nBits,
	}

	for ok, _, _ := hdr.HasMetTargetDifficulty(); !ok; ok, _, _ = hdr.HasMetTargetDifficulty() {
		hdr.Nonce++
	}

	block, err := model.NewBlock(hdr, coinbaseTx, []*chainhash.Hash{subtree.RootHash()},
		uint64(subtree.Length()), uint64(coinbaseTx.Size()), height, 0) //nolint:gosec
	require.NoError(t, err)

	require.NoError(t, f.blockchainClient.AddBlock(ctx, block, "test"))
	require.NoError(t, f.blockchainClient.SetBlockSubtreesSet(ctx, block.Hash()))

	if minedSet {
		require.NoError(t, f.blockchainClient.SetBlockMinedSet(ctx, block.Hash(), 0))
	}

	return block, subtree
}

// newStaleHealWorld seeds the damaged state: the records of the transactions of "stale" have no
// block id and UnminedSince 2, as a late write after the pruner leaves them.
func newStaleHealWorld(t *testing.T, staleMinedSet bool) *staleHealWorld {
	t.Helper()

	ctx := context.Background()

	f := newSetMinedFixture(t, 0, 0)
	f.bv.settings.UtxoStore.UnminedTxRetention = 1
	// A coinbase maturity of 0 leaves the retention as the cutoff depth, so height 2 is old enough.
	f.bv.settings.ChainCfgParams.CoinbaseMaturity = 0

	w := &staleHealWorld{f: f, txs: map[string]*bt.Tx{}}

	for i, name := range []string{"stale", "withBlockID", "conflicting", "coinbase"} {
		w.txs[name] = healTx(i, name)
	}

	// The conflicting record needs a parent record to be marked against.
	parent := bt.NewTx()
	require.NoError(t, parent.From(chainhash.HashH([]byte("parent")).String(), 0, "76a914000000000000000000000000000000000000000088ac", 1000))
	parent.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x51})
	require.NoError(t, parent.AddP2PKHOutputFromScript(bscript.NewFromBytes([]byte{0x76, 0xa9, 0x14, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x88, 0xac}), 900))
	_, err := f.utxoStore.Create(ctx, parent, 1, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 0, BlockHeight: 1}))
	require.NoError(t, err)

	conflicting := bt.NewTx()
	require.NoError(t, conflicting.From(parent.TxID(), 0, parent.Outputs[0].LockingScript.String(), 900))
	conflicting.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x51})
	require.NoError(t, conflicting.AddOpReturnOutput([]byte("conflicting")))
	w.txs["conflicting"] = conflicting

	w.txs["notInBlock"] = healTx(10, "notInBlock")
	w.txs["inWindowBlock"] = healTx(11, "inWindowBlock")
	w.txs["live"] = healTx(12, "live")
	w.txs["inFork"] = healTx(13, "inFork")
	w.txs["stampedElsewhere"] = healTx(14, "stampedElsewhere")

	inStale := []*bt.Tx{w.txs["stale"], w.txs["withBlockID"], w.txs["conflicting"], w.txs["coinbase"], w.txs["stampedElsewhere"]}

	w.stale, w.staleSubtree = addHealBlock(t, f, f.block.Hash(), 2, "/stale", inStale, staleMinedSet)
	w.window, _ = addHealBlock(t, f, w.stale.Hash(), 3, "/window", []*bt.Tx{w.txs["inWindowBlock"]}, true)
	w.fork, _ = addHealBlock(t, f, f.block.Hash(), 2, "/fork", []*bt.Tx{w.txs["inFork"]}, true)

	w.staleBytes, err = f.subtreeStore.Get(ctx, w.staleSubtree.RootHash()[:], fileformat.FileTypeSubtree)
	require.NoError(t, err)

	_, staleMeta, err := f.blockchainClient.GetBlockHeader(ctx, w.stale.Hash())
	require.NoError(t, err)

	w.staleID = staleMeta.ID

	create := func(name string, height uint32, opts ...utxostore.CreateOption) {
		_, createErr := f.utxoStore.Create(ctx, w.txs[name], height, opts...)
		require.NoError(t, createErr, name)
	}

	create("stale", 2)
	create("withBlockID", 2)
	create("conflicting", 2)
	create("coinbase", 2, utxostore.WithSetCoinbase(true))
	create("notInBlock", 2)
	create("inWindowBlock", 3)
	create("inFork", 2)
	create("stampedElsewhere", 1)
	create("live", 4)

	_, _, err = f.utxoStore.SetConflicting(ctx, []chainhash.Hash{*w.txs["conflicting"].TxIDChainHash()}, true)
	require.NoError(t, err)

	// A record that carries the block's id and is still stamped unmined: the block was mined on a
	// side chain first.
	_, err = f.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{w.txs["withBlockID"].TxIDChainHash()},
		utxostore.MinedBlockInfo{BlockID: w.staleID, BlockHeight: 2, SubtreeIdx: 0, OnLongestChain: false})
	require.NoError(t, err)

	return w
}

func (w *staleHealWorld) present(t *testing.T, name string) bool {
	t.Helper()

	_, err := w.f.utxoStore.Get(context.Background(), w.txs[name].TxIDChainHash(), fields.UnminedSince)
	if err == nil {
		return true
	}

	require.ErrorIs(t, err, errors.ErrTxNotFound, name)

	return false
}

// blockAssemblyExpecting returns a block assembly mock that must be told to remove exactly names.
func (w *staleHealWorld) blockAssemblyExpecting(t *testing.T, names ...string) *blockassembly.Mock {
	t.Helper()

	mockBlockAssembly := blockassembly.NewMock()

	for _, name := range names {
		mockBlockAssembly.On("RemoveTx", mock.Anything, w.txs[name].TxIDChainHash()).Return(nil).Once()
	}

	t.Cleanup(func() { mockBlockAssembly.AssertExpectations(t) })

	return mockBlockAssembly
}

// healSubtreeOf returns a subtree that lists tx, and its serialisation.
func healSubtreeOf(t *testing.T, tx *bt.Tx) (*subtreepkg.Subtree, []byte) {
	t.Helper()

	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	require.NoError(t, subtree.AddNode(*tx.TxIDChainHash(), uint64(tx.Size()), 0)) //nolint:gosec

	serialized, err := subtree.Serialize()
	require.NoError(t, err)

	return subtree, serialized
}

// subtreeServingRecovery is a subtreeRecovery that serves the subtrees it holds into the store and
// counts the fetches it is asked for.
type subtreeServingRecovery struct {
	store blob.Store
	serve map[chainhash.Hash][]byte
	calls int

	// storeNothing reports every fetch done and writes nothing.
	storeNothing bool
}

func (r *subtreeServingRecovery) fetchSubtree(ctx context.Context, _ *model.Block, subtreeHash *chainhash.Hash) error {
	r.calls++

	if r.storeNothing {
		return nil
	}

	body, ok := r.serve[*subtreeHash]
	if !ok {
		return errors.NewExternalError("none of 0 peers served subtree %s", subtreeHash.String())
	}

	return r.store.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck, body)
}

func (r *subtreeServingRecovery) fetchSubtreeData(context.Context, *model.Block, *chainhash.Hash, *subtreepkg.Subtree) error {
	return nil
}

// staleHealBestChainLookup answers GetBlockByHeight for one height with a block that is not on the
// best chain, as the blockchain store's response cache can after a reorganisation.
type staleHealBestChainLookup struct {
	blockchain.ClientI

	height uint32
	block  *model.Block
}

func (c *staleHealBestChainLookup) GetBlockByHeight(ctx context.Context, height uint32) (*model.Block, error) {
	if height == c.height {
		return c.block, nil
	}

	return c.ClientI.GetBlockByHeight(ctx, height)
}

// blockIDBlankingStore lists old unmined records the way Aerospike's pruner iterator does: with no
// block ids, and without the filters on conflicting and coinbase records. extra are listed as well.
type blockIDBlankingStore struct {
	utxostore.Store

	extra []listedRecord
}

// listedRecord is a record the wrapper lists whatever the store holds, with the UnminedSince it is
// listed at.
type listedRecord struct {
	hash  chainhash.Hash
	since int
	// skip lists the record with Skip set, and noNode lists it with no node.
	skip   bool
	noNode bool
}

func (s *blockIDBlankingStore) GetPrunableUnminedTxIterator(cutoff uint32) (utxostore.UnminedTxIterator, error) {
	inner, err := s.Store.GetPrunableUnminedTxIterator(cutoff)
	if err != nil {
		return nil, err
	}

	return &blockIDBlankingIterator{UnminedTxIterator: inner, store: s}, nil
}

// Get returns only the fields asked for, as Aerospike does, so a read that leaves out a field the
// heal decides on sees its zero value.
func (s *blockIDBlankingStore) Get(ctx context.Context, hash *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	data, err := s.Store.Get(ctx, hash, f...)
	if err != nil || data == nil {
		return data, err
	}

	if !slices.Contains(f, fields.Conflicting) {
		data.Conflicting = false
	}

	if !slices.Contains(f, fields.IsCoinbase) {
		data.IsCoinbase = false
	}

	if !slices.Contains(f, fields.BlockIDs) {
		data.BlockIDs = nil
	}

	return data, nil
}

// staleHealErroringChain returns the real answer of the call named failAt together with an error.
type staleHealErroringChain struct {
	blockchain.ClientI

	failAt string
}

func (c *staleHealErroringChain) GetBlockByHeight(ctx context.Context, height uint32) (*model.Block, error) {
	block, err := c.ClientI.GetBlockByHeight(ctx, height)
	if c.failAt == "GetBlockByHeight" {
		return block, errors.NewServiceError("down")
	}

	return block, err
}

func (c *staleHealErroringChain) GetBlockHeader(ctx context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	header, headerMeta, err := c.ClientI.GetBlockHeader(ctx, hash)
	if c.failAt == "GetBlockHeader" {
		return header, headerMeta, errors.NewServiceError("down")
	}

	return header, headerMeta, err
}

func (c *staleHealErroringChain) CheckBlockIsInCurrentChain(ctx context.Context, blockIDs []uint32) (bool, error) {
	onChain, err := c.ClientI.CheckBlockIsInCurrentChain(ctx, blockIDs)
	if c.failAt == "CheckBlockIsInCurrentChain" {
		return onChain, errors.NewServiceError("down")
	}

	return onChain, err
}

type blockIDBlankingIterator struct {
	utxostore.UnminedTxIterator

	store *blockIDBlankingStore
	done  bool
}

func (it *blockIDBlankingIterator) Next(ctx context.Context) ([]*utxostore.UnminedTransaction, error) {
	batch, err := it.UnminedTxIterator.Next(ctx)
	if err != nil {
		return nil, err
	}

	for _, tx := range batch {
		tx.BlockIDs = nil
	}

	if len(batch) == 0 && !it.done {
		it.done = true

		for i := range it.store.extra {
			listed := &utxostore.UnminedTransaction{
				Node:         &subtreepkg.Node{Hash: it.store.extra[i].hash},
				UnminedSince: it.store.extra[i].since,
				Skip:         it.store.extra[i].skip,
			}

			if it.store.extra[i].noNode {
				listed.Node = nil
			}

			batch = append(batch, listed)
		}
	}

	return batch, nil
}

func TestHealStaleUnminedRecords(t *testing.T) {
	tests := []struct {
		name string
		// staleNotMinedSet leaves the stale block's mined_set false.
		staleNotMinedSet bool
		// dropLocalSubtree deletes the stale block's subtree file, as the pruner does.
		dropLocalSubtree bool
		// servePeer makes the fake recovery hold the subtree.
		servePeer bool
		// corruptLocalSubtree replaces the local subtree file with another subtree's bytes, one that
		// lists a transaction the block does not hold.
		corruptLocalSubtree bool
		// forgeHeaderAs stores, under this file type, another subtree's node list behind the stale
		// subtree's own header root, so only hashing the nodes tells it from the real file.
		forgeHeaderAs fileformat.FileType
		// forkLookup makes the height 2 lookup return the fork block, not on the best chain.
		forkLookup bool
		// listLikeAerospike lists records with no block ids and with the conflicting and coinbase
		// records and a live record among them.
		listLikeAerospike bool
		// onlyBlockIDCandidate leaves the stale block's height with one old record, the one that
		// carries the block's id.
		onlyBlockIDCandidate bool
		// coinbaseMaturity sets the chain's coinbase maturity, which the cutoff depth must pass.
		coinbaseMaturity uint16
		// chainErrAt makes that blockchain client call return its answer together with an error.
		chainErrAt string
		// peerStoresNothing makes the fake recovery report a fetch done without writing the file.
		peerStoresNothing bool
		retention         uint32
		wantHealed        []string
		wantFetches       int
		// wantCandidates, when set, is the number of records listed as candidates.
		wantCandidates     int
		wantSubtreesNoFile int
	}{
		{
			name:        "the subtree is local",
			retention:   1,
			wantHealed:  []string{"stale"},
			wantFetches: 0,
		},
		{
			name:             "the subtree is missing locally and a peer serves it",
			dropLocalSubtree: true,
			servePeer:        true,
			retention:        1,
			wantHealed:       []string{"stale"},
			wantFetches:      1,
		},
		{
			name:               "the subtree is missing locally and no peer serves it",
			dropLocalSubtree:   true,
			retention:          1,
			wantFetches:        1,
			wantSubtreesNoFile: 1,
		},
		{
			name:               "a peer that reports the subtree served but stored no file",
			dropLocalSubtree:   true,
			peerStoresNothing:  true,
			retention:          1,
			wantFetches:        1,
			wantSubtreesNoFile: 1,
		},
		{
			name:                 "a height whose only old record carries the block id fetches nothing",
			dropLocalSubtree:     true,
			onlyBlockIDCandidate: true,
			retention:            1,
		},
		{
			name:                "a local subtree file that does not hash to its key",
			corruptLocalSubtree: true,
			retention:           1,
		},
		{
			name:          "a local subtree file whose header root is its key over another node list",
			forgeHeaderAs: fileformat.FileTypeSubtree,
			retention:     1,
		},
		{
			name:          "a forged file to check beside a good subtree file uses the good one",
			forgeHeaderAs: fileformat.FileTypeSubtreeToCheck,
			retention:     1,
			wantHealed:    []string{"stale"},
		},
		{
			name:             "the block is not marked mined",
			staleNotMinedSet: true,
			retention:        1,
		},
		{
			name:       "the block at that height is not on the best chain",
			forkLookup: true,
			retention:  1,
		},
		{
			name:              "an iterator that shows no block ids, conflicting records, coinbases and a live record",
			listLikeAerospike: true,
			retention:         1,
			wantHealed:        []string{"stale"},
			// The store lists stale, withBlockID, notInBlock, inFork and stampedElsewhere, the wrapper adds
			// four more; its skipped, node-less, height 0 and above-cutoff listings are not candidates.
			wantCandidates: 9,
		},
		{
			name:       "the block lookup by height fails",
			chainErrAt: "GetBlockByHeight",
			retention:  1,
		},
		{
			name:       "the block header read fails",
			chainErrAt: "GetBlockHeader",
			retention:  1,
		},
		{
			name:       "the best-chain check fails",
			chainErrAt: "CheckBlockIsInCurrentChain",
			retention:  1,
		},
		{
			name:             "a retention below coinbase maturity keeps the depth past the deepest accepted fork",
			coinbaseMaturity: 1,
			retention:        1,
		},
		{
			name:      "the tip is within the retention",
			retention: 4,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			w := newStaleHealWorld(t, !tt.staleNotMinedSet)
			bv := w.f.bv
			bv.settings.UtxoStore.UnminedTxRetention = tt.retention
			bv.settings.ChainCfgParams.CoinbaseMaturity = tt.coinbaseMaturity

			recovery := &subtreeServingRecovery{store: w.f.subtreeStore, serve: map[chainhash.Hash][]byte{}, storeNothing: tt.peerStoresNothing}
			bv.subtreeRecovery = recovery

			if tt.dropLocalSubtree {
				require.NoError(t, w.f.subtreeStore.Del(ctx, w.staleSubtree.RootHash()[:], fileformat.FileTypeSubtree))
			}

			if tt.corruptLocalSubtree {
				other, otherBytes := healSubtreeOf(t, w.txs["notInBlock"])
				require.NotEqual(t, other.RootHash(), w.staleSubtree.RootHash())
				require.NoError(t, w.f.subtreeStore.Set(ctx, w.staleSubtree.RootHash()[:], fileformat.FileTypeSubtree, otherBytes, options.WithAllowOverwrite(true)))
			}

			if tt.forgeHeaderAs != fileformat.FileTypeUnknown {
				_, otherBytes := healSubtreeOf(t, w.txs["notInBlock"])
				forged := append([]byte{}, otherBytes...)
				copy(forged[:chainhash.HashSize], w.staleSubtree.RootHash()[:])
				require.NoError(t, w.f.subtreeStore.Set(ctx, w.staleSubtree.RootHash()[:], tt.forgeHeaderAs, forged, options.WithAllowOverwrite(true)))
			}

			removedByTest := map[string]bool{}

			if tt.onlyBlockIDCandidate {
				for _, name := range []string{"stale", "coinbase", "notInBlock", "inFork"} {
					require.NoError(t, w.f.utxoStore.DeleteComplete(ctx, w.txs[name].TxIDChainHash()))

					removedByTest[name] = true
				}
			}

			if tt.servePeer {
				recovery.serve[*w.staleSubtree.RootHash()] = w.staleBytes
			}

			if tt.chainErrAt != "" {
				bv.blockchainClient = &staleHealErroringChain{ClientI: bv.blockchainClient, failAt: tt.chainErrAt}
			}

			if tt.forkLookup {
				bv.blockchainClient = &staleHealBestChainLookup{ClientI: bv.blockchainClient, height: 2, block: w.fork}
			}

			if tt.listLikeAerospike {
				// The records the store changed after it listed them: one now stamped at another height, one
				// stamped above the cutoff and listed anyway.
				bv.utxoStore = &blockIDBlankingStore{
					Store: bv.utxoStore,
					extra: []listedRecord{
						{hash: *w.txs["conflicting"].TxIDChainHash(), since: 2},
						{hash: *w.txs["coinbase"].TxIDChainHash(), since: 2},
						{hash: *w.txs["live"].TxIDChainHash(), since: 2},
						{hash: *w.txs["stampedElsewhere"].TxIDChainHash(), since: 2},
						{hash: *w.txs["inWindowBlock"].TxIDChainHash(), since: 3},
						{hash: *w.txs["stale"].TxIDChainHash(), since: 0},
						{hash: *w.txs["stale"].TxIDChainHash(), since: 2, skip: true},
						{hash: *w.txs["stale"].TxIDChainHash(), since: 2, noNode: true},
					},
				}
			}

			bv.blockAssemblyClient = w.blockAssemblyExpecting(t, tt.wantHealed...)

			report, err := bv.healStaleUnminedRecords(ctx)
			require.NoError(t, err)

			for name := range w.txs {
				healed := false

				for _, want := range tt.wantHealed {
					healed = healed || want == name
				}

				require.Equal(t, !healed && !removedByTest[name], w.present(t, name), "record of %s", name)
			}

			require.Equal(t, tt.wantFetches, recovery.calls)
			require.Equal(t, len(tt.wantHealed), report.healed)
			require.Equal(t, tt.wantSubtreesNoFile, report.subtreesNoFile)
			// Each candidate is counted once, as healed, not proven, kept or failed.
			require.Equal(t, report.candidates, report.healed+report.notProven+report.kept+report.failed)

			if tt.wantCandidates > 0 {
				require.Equal(t, tt.wantCandidates, report.candidates)
			}

			// The tip is 3: the cutoff is the tip less the retention or one past coinbase maturity, whichever
			// is larger, and none when that covers it.
			wantCutoff := uint32(0)

			switch {
			case tt.retention == 1 && tt.coinbaseMaturity == 1:
				wantCutoff = 1
			case tt.retention == 1:
				wantCutoff = 2
			}

			require.Equal(t, wantCutoff, report.cutoff)
		})
	}
}

func TestHealStaleUnminedRecords_Failures(t *testing.T) {
	tests := []struct {
		name        string
		store       func(utxostore.Store) utxostore.Store
		removeTxErr error
		// recordTimeout shortens the deadline of one record's read, delete and read-back.
		recordTimeout time.Duration
		wantFailed    int
		wantHealed    int
		// wantRemoveFailed counts deleted records whose RemoveTx returned an error, so the transaction
		// may still be in block assembly.
		wantRemoveFailed int
		wantRemovals     []string
	}{
		{
			name: "the delete fails",
			store: func(s utxostore.Store) utxostore.Store {
				return &failingStore{Store: s, deleteErr: errors.NewStorageError("down")}
			},
			wantFailed: 1,
		},
		{
			name: "the record cannot be read before the delete",
			store: func(s utxostore.Store) utxostore.Store {
				return &failingStore{Store: s, getErr: errors.NewStorageError("down")}
			},
			wantFailed: 1,
		},
		{
			name: "a delete that removes the record but reports an error is counted as failed and still taken out of block assembly",
			store: func(s utxostore.Store) utxostore.Store {
				return &failingStore{Store: s, deleteErr: errors.NewStorageError("down"), deleteBeforeErr: true}
			},
			wantFailed:   1,
			wantRemovals: []string{"stale"},
		},
		{
			name: "a delete whose read-back fails is healed and taken out of block assembly",
			store: func(s utxostore.Store) utxostore.Store {
				return &failingStore{Store: s, readBackErr: errors.NewStorageError("down")}
			},
			wantHealed:   1,
			wantRemovals: []string{"stale"},
		},
		{
			name: "a record gone before the delete is neither healed nor failed",
			store: func(s utxostore.Store) utxostore.Store {
				return &failingStore{Store: s, getErr: errors.NewTxNotFoundError("gone")}
			},
		},
		{
			name:          "a record whose read-back outlasts its deadline is still taken out of block assembly",
			store:         func(s utxostore.Store) utxostore.Store { return &failingStore{Store: s, readBackWaits: true} },
			recordTimeout: 10 * time.Millisecond,
			wantHealed:    1,
			wantRemovals:  []string{"stale"},
		},
		{
			name:          "a delete that waits past its deadline is counted as failed",
			store:         func(s utxostore.Store) utxostore.Store { return &failingStore{Store: s, deleteWaits: true} },
			recordTimeout: 10 * time.Millisecond,
			wantFailed:    1,
		},
		{
			name:       "a delete that leaves the record is not counted and block assembly keeps the transaction",
			store:      func(s utxostore.Store) utxostore.Store { return &failingStore{Store: s, deleteLeavesRecord: true} },
			wantFailed: 1,
		},
		{
			name:             "block assembly fails to remove the transaction",
			store:            func(s utxostore.Store) utxostore.Store { return s },
			removeTxErr:      errors.NewServiceError("down"),
			wantHealed:       1,
			wantRemoveFailed: 1,
			wantRemovals:     []string{"stale"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			w := newStaleHealWorld(t, true)
			bv := w.f.bv
			bv.utxoStore = tt.store(bv.utxoStore)

			if tt.recordTimeout > 0 {
				saved := staleHealRecordTimeout
				staleHealRecordTimeout = tt.recordTimeout

				t.Cleanup(func() { staleHealRecordTimeout = saved })
			}

			mockBlockAssembly := blockassembly.NewMock()
			for _, name := range tt.wantRemovals {
				// Block assembly is told under a live context, even once the record's deadline has passed.
				liveCtx := mock.MatchedBy(func(ctx context.Context) bool { return ctx.Err() == nil })
				mockBlockAssembly.On("RemoveTx", liveCtx, w.txs[name].TxIDChainHash()).Return(tt.removeTxErr).Once()
			}

			t.Cleanup(func() { mockBlockAssembly.AssertExpectations(t) })

			bv.blockAssemblyClient = mockBlockAssembly

			report, err := bv.healStaleUnminedRecords(ctx)
			require.NoError(t, err)
			require.Equal(t, tt.wantFailed, report.failed)
			require.Equal(t, tt.wantHealed, report.healed)
			require.Equal(t, tt.wantRemoveFailed, report.removeFailed)
		})
	}
}

// failingStore fails the delete, or every read that names the fields the heal reads, or lies about the delete.
type failingStore struct {
	utxostore.Store

	deleteErr error
	getErr    error

	// deleteLeavesRecord makes DeleteComplete report success and delete nothing.
	deleteLeavesRecord bool

	// deleteWaits makes DeleteComplete wait for its context to end, as on a held row lock.
	deleteWaits bool

	// deleteBeforeErr makes DeleteComplete delete the record before it returns deleteErr.
	deleteBeforeErr bool

	// readBackErr fails the read-back after the delete, the read that names one field.
	readBackErr error

	// readBackWaits makes the read-back answer only once its context has ended.
	readBackWaits bool
}

func (s *failingStore) DeleteComplete(ctx context.Context, hash *chainhash.Hash) error {
	if s.deleteErr != nil {
		if s.deleteBeforeErr {
			_ = s.Store.DeleteComplete(ctx, hash)
		}

		return s.deleteErr
	}

	if s.deleteLeavesRecord {
		return nil
	}

	if s.deleteWaits {
		<-ctx.Done()

		return ctx.Err()
	}

	if s.readBackWaits {
		return s.Store.DeleteComplete(context.WithoutCancel(ctx), hash)
	}

	return s.Store.DeleteComplete(ctx, hash)
}

func (s *failingStore) Get(ctx context.Context, hash *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	if s.getErr != nil && len(f) > 1 {
		return nil, s.getErr
	}

	if s.readBackErr != nil && len(f) == 1 {
		return nil, s.readBackErr
	}

	if s.readBackWaits {
		// Only the read-back sees the record's deadline, so a short one cannot fail the reads before it.
		if len(f) == 1 {
			<-ctx.Done()
		}

		return s.Store.Get(context.WithoutCancel(ctx), hash, f...)
	}

	return s.Store.Get(ctx, hash, f...)
}

// TestStaleUnminedHeal_FetchWaitsForCatchup pins that the start-up pass fetches nothing, and that the
// fetch part runs once, when catch-up first has a peer, whichever comes first.
func TestStaleUnminedHeal_FetchWaitsForCatchup(t *testing.T) {
	tests := []struct {
		name         string
		peerFirst    bool
		triggers     int
		dropSubtree  bool
		wantFetches  int
		wantHealed   bool
		wantFinished bool
	}{
		{name: "a peer after the local pass", triggers: 1, dropSubtree: true, wantFetches: 1, wantHealed: true, wantFinished: true},
		{name: "a peer before the local pass", peerFirst: true, triggers: 1, dropSubtree: true, wantFetches: 1, wantHealed: true, wantFinished: true},
		{name: "a second peer starts nothing more", triggers: 3, dropSubtree: true, wantFetches: 1, wantHealed: true, wantFinished: true},
		{name: "no peer, no fetch", dropSubtree: true},
		{name: "nothing pending, nothing starts", triggers: 1, wantHealed: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			w := newStaleHealWorld(t, true)
			bv := w.f.bv

			recovery := &subtreeServingRecovery{store: w.f.subtreeStore, serve: map[chainhash.Hash][]byte{*w.staleSubtree.RootHash(): w.staleBytes}}
			bv.subtreeRecovery = recovery

			if tt.dropSubtree {
				require.NoError(t, w.f.subtreeStore.Del(ctx, w.staleSubtree.RootHash()[:], fileformat.FileTypeSubtree))
			}

			if tt.wantHealed {
				bv.blockAssemblyClient = w.blockAssemblyExpecting(t, "stale")
			} else {
				bv.blockAssemblyClient = w.blockAssemblyExpecting(t)
			}

			if tt.peerFirst {
				bv.triggerPendingStaleHeal()
			}

			bv.runStaleUnminedHeal(ctx)

			if !tt.peerFirst {
				require.Zero(t, recovery.calls, "the start-up pass fetches nothing")
			}

			if !tt.peerFirst {
				for i := 0; i < tt.triggers; i++ {
					bv.triggerPendingStaleHeal()
				}
			}

			bv.staleHeal.mu.Lock()
			started := bv.staleHeal.started
			bv.staleHeal.mu.Unlock()

			require.Equal(t, tt.wantFinished, started, "the fetch part starts only with pending work and a peer")

			if tt.wantFinished {
				waitStaleHealDone(t, bv)
			} else if bv.staleHeal.done != nil {
				select {
				case <-bv.staleHeal.done:
					t.Fatal("the fetch part ran")
				default:
				}
			}

			require.Equal(t, tt.wantFetches, recovery.calls)
			require.Equal(t, !tt.wantHealed, w.present(t, "stale"))
		})
	}
}

// TestCatchup_StartsThePendingStaleHeal pins that a catch-up run is the trigger.
func TestCatchup_StartsThePendingStaleHeal(t *testing.T) {
	ctx := context.Background()
	w := newStaleHealWorld(t, true)
	bv := w.f.bv

	require.NoError(t, w.f.subtreeStore.Del(ctx, w.staleSubtree.RootHash()[:], fileformat.FileTypeSubtree))

	bv.subtreeRecovery = &subtreeServingRecovery{store: w.f.subtreeStore, serve: map[chainhash.Hash][]byte{*w.staleSubtree.RootHash(): w.staleBytes}}
	bv.blockAssemblyClient = w.blockAssemblyExpecting(t, "stale")
	bv.runStaleUnminedHeal(ctx)
	require.True(t, w.present(t, "stale"), "waits for a peer")

	server, mockBlockchain, mockUTXO, cleanup := setupTestCatchupServerWithConfig(t, nil)
	defer cleanup()

	server.blockValidation = bv

	mockUTXO.On("GetBlockHeight").Return(uint32(1000)).Maybe()
	mockBlockchain.On("GetBestBlockHeader", mock.Anything).Return(w.stale.Header, &model.BlockHeaderMeta{Height: 2}, nil).Maybe()
	mockBlockchain.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).Return([]*chainhash.Hash{w.stale.Hash()}, nil).Maybe()

	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	_ = server.catchup(cancelled, w.window, "", "http://test-peer")

	waitStaleHealDone(t, bv)
	require.False(t, w.present(t, "stale"))
}

// TestServerInit_StartsTheStaleHealInTheBackground pins that Init starts the heal and does not wait
// for it: the heal is held at its first chain read until Init has returned.
func TestServerInit_StartsTheStaleHealInTheBackground(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	w := newStaleHealWorld(t, true)
	gate := &staleHealGatedChain{ClientI: w.f.bv.blockchainClient, entered: make(chan struct{}), release: make(chan struct{})}
	w.f.bv.blockchainClient = gate
	w.f.bv.blockAssemblyClient = w.blockAssemblyExpecting(t, "stale")

	server, _, _ := newProcessBlockFoundHarness(ctx, t)
	server.blockValidation = w.f.bv

	initDone := make(chan error, 1)
	go func() { initDone <- server.Init(ctx) }()

	select {
	case err := <-initDone:
		require.NoError(t, err)
	case <-time.After(30 * time.Second):
		close(gate.release)
		t.Fatal("Init waited for the heal")
	}

	select {
	case <-gate.entered:
	case <-time.After(30 * time.Second):
		t.Fatal("Init did not start the heal")
	}

	close(gate.release)

	require.Eventually(t, func() bool {
		w.f.bv.staleHeal.mu.Lock()
		defer w.f.bv.staleHeal.mu.Unlock()

		return w.f.bv.staleHeal.localDone
	}, 30*time.Second, 10*time.Millisecond)
	require.False(t, w.present(t, "stale"))
}

// staleHealGatedChain holds GetBestHeightAndTime, the heal's first chain read, until release is closed.
type staleHealGatedChain struct {
	blockchain.ClientI

	entered chan struct{}
	release chan struct{}
	once    sync.Once
}

func (c *staleHealGatedChain) GetBestHeightAndTime(ctx context.Context) (uint32, uint32, error) {
	c.once.Do(func() { close(c.entered) })
	<-c.release

	return c.ClientI.GetBestHeightAndTime(ctx)
}

func TestRunStaleUnminedHeal_NeverPanicsOutOfTheNode(t *testing.T) {
	w := newStaleHealWorld(t, true)
	// A blockchain client that has no expectation set panics on the first call.
	w.f.bv.blockchainClient = &blockchain.Mock{}

	require.NotPanics(t, func() { w.f.bv.runStaleUnminedHeal(context.Background()) })
}

func TestHealStaleUnminedRecords_WithoutStores(t *testing.T) {
	report, err := (&BlockValidation{}).healStaleUnminedRecords(context.Background())
	require.NoError(t, err)
	require.Zero(t, report.candidates)
}

// BenchmarkStaleUnminedCandidates measures listing the old unmined records on a store that holds a
// thousand live ones, with no stale record and with a thousand.
func BenchmarkStaleUnminedCandidates(b *testing.B) {
	for _, stale := range []int{0, 1000} {
		b.Run(fmt.Sprintf("stale=%d", stale), func(b *testing.B) {
			ctx := context.Background()
			f := newSetMinedFixture(b, 0, 0)

			for i := 0; i < 1000; i++ {
				_, err := f.utxoStore.Create(ctx, healTx(i, "live"), 100)
				require.NoError(b, err)
			}

			for i := 0; i < stale; i++ {
				_, err := f.utxoStore.Create(ctx, healTx(i, "stale"), 2)
				require.NoError(b, err)
			}

			b.ReportAllocs()
			b.ResetTimer()

			for i := 0; i < b.N; i++ {
				var report staleHealReport

				byHeight, err := f.bv.collectStaleUnminedCandidates(ctx, 50, &report)
				if err != nil {
					b.Fatal(err)
				}

				if report.candidates != stale || len(byHeight[2]) != stale {
					b.Fatalf("listed %d candidates, want %d", report.candidates, stale)
				}
			}
		})
	}
}

// waitStaleHealDone waits for the fetch part to end, so a hang fails by name instead of at the package timeout.
func waitStaleHealDone(t *testing.T, bv *BlockValidation) {
	t.Helper()

	select {
	case <-bv.staleHeal.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the stale heal's fetch part did not end within 10s")
	}
}
