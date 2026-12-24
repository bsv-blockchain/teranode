package subtreeprocessor

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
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
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blob_memory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	utxoaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	testAerospike "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

func spendingTx(t *testing.T, parent *bt.Tx, vout uint32, satoshis uint64) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	require.NoError(t, tx.From(parent.TxIDChainHash().String(), vout, parent.Outputs[vout].LockingScript.String(), parent.Outputs[vout].Satoshis))
	require.NoError(t, tx.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", satoshis))
	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{})

	return tx
}

// createCoinbaseChain stores the block's coinbase and a chain of two txs on it: first spends the
// coinbase, second spends first.
func createCoinbaseChain(t *testing.T, ctx context.Context, stp *SubtreeProcessor, block *model.Block) (first, second *bt.Tx) {
	t.Helper()

	require.NoError(t, stp.processCoinbaseUtxos(ctx, block))

	spendHeight := block.Height + uint32(stp.settings.ChainCfgParams.CoinbaseMaturity) //nolint:gosec // small chain constant

	first = spendingTx(t, block.CoinbaseTx, 0, block.CoinbaseTx.Outputs[0].Satoshis/2)
	_, _, err := stp.utxoStore.SpendAndCreate(ctx, first, spendHeight)
	require.NoError(t, err)

	second = spendingTx(t, first, 0, first.Outputs[0].Satoshis/2)
	_, _, err = stp.utxoStore.SpendAndCreate(ctx, second, spendHeight)
	require.NoError(t, err)

	return first, second
}

func requireRecreatedChain(t *testing.T, ctx context.Context, stp *SubtreeProcessor, first, second *bt.Tx) {
	t.Helper()

	for _, tx := range []*bt.Tx{first, second} {
		_, err := stp.utxoStore.Get(ctx, tx.TxIDChainHash(), fields.Tx)
		require.NoError(t, err, "tx %s must exist again after the block is moved forward", tx.TxIDChainHash())
	}

	spent, err := stp.utxoStore.GetSpend(ctx, spendOf(t, second))
	require.NoError(t, err)
	require.NotNil(t, spent.SpendingData, "the first tx's output is spent by the second again")
	require.Equal(t, second.TxIDChainHash().String(), spent.SpendingData.TxID.String())
}

func spendOf(t *testing.T, spender *bt.Tx) *utxostore.Spend {
	t.Helper()

	utxoHash, err := util.UTXOHashFromInput(spender.Inputs[0])
	require.NoError(t, err)

	return &utxostore.Spend{TxID: spender.Inputs[0].PreviousTxIDChainHash(), Vout: spender.Inputs[0].PreviousTxOutIndex, UTXOHash: utxoHash}
}

// A block that holds subtrees from another node is applied through the foreign-block path of
// moveForwardBlock. Moving it forward again after a move back must recreate the chain of txs that
// spent its coinbase, in parent-before-child order.
func TestMoveForwardBlockRecreatesDeletedChainForABlockWithForeignSubtrees(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	require.NotEmpty(t, block.Subtrees, "precondition: the block has subtrees, so the empty-block branch is not used")

	first, second := createCoinbaseChain(t, ctx, stp, block)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	for _, tx := range []*bt.Tx{first, second, block.CoinbaseTx} {
		_, err := stp.utxoStore.Get(ctx, tx.TxIDChainHash())
		require.ErrorIs(t, err, errors.ErrTxNotFound, "precondition: the move back deleted %s", tx.TxIDChainHash())
	}

	_, _, err := stp.moveForwardBlock(ctx, block, true, map[chainhash.Hash]struct{}{}, false, true)
	require.NoError(t, err)

	_, err = stp.utxoStore.Get(ctx, block.CoinbaseTx.TxIDChainHash())
	require.NoError(t, err, "the coinbase is recreated by the move forward")

	requireRecreatedChain(t, ctx, stp, first, second)
}

// The own-block path of moveForwardBlock applies a block whose subtrees block assembly built itself.
func TestMoveForwardBlockRecreatesDeletedChainForAnOwnBlock(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)

	for i := 0; i < 40; i++ {
		n := subtreepkg.Node{Hash: chainhash.HashH([]byte{byte(i), 9}), Fee: 1, SizeInBytes: 100}
		require.NoError(t, stp.AddDirectly(&n, &subtreepkg.TxInpoints{}, true))
	}

	require.NotEmpty(t, stp.chainedSubtrees, "precondition: at least one chained subtree")

	block.Subtrees = []*chainhash.Hash{stp.chainedSubtrees[0].RootHash()}

	first, second := createCoinbaseChain(t, ctx, stp, block)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	_, _, err := stp.moveForwardBlock(ctx, block, true, map[chainhash.Hash]struct{}{}, false, true)
	require.NoError(t, err)

	requireRecreatedChain(t, ctx, stp, first, second)
}

// A saved tx whose input another tx now spends cannot be recreated, and neither can the saved txs
// that spend it. Every retry would fail the same way, so the move forward must carry on without them.
func TestMoveForwardBlockSkipsASavedTxWhoseInputIsNowSpent(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, second := createCoinbaseChain(t, ctx, stp, block)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	rival := spendingTx(t, block.CoinbaseTx, 0, first.Outputs[0].Satoshis-1)
	require.NoError(t, stp.processCoinbaseUtxos(ctx, block))

	spendHeight := block.Height + uint32(stp.settings.ChainCfgParams.CoinbaseMaturity) //nolint:gosec // small chain constant
	_, _, err := stp.utxoStore.SpendAndCreate(ctx, rival, spendHeight)
	require.NoError(t, err, "a rival already spends the coinbase output the saved tx needs")

	_, _, err = stp.moveForwardBlock(ctx, block, true, map[chainhash.Hash]struct{}{}, false, true)
	require.NoError(t, err, "a saved tx that can never be recreated must not block the move forward")

	for _, tx := range []*bt.Tx{first, second} {
		_, getErr := stp.utxoStore.Get(ctx, tx.TxIDChainHash())
		require.ErrorIs(t, getErr, errors.ErrTxNotFound, "tx %s is skipped", tx.TxIDChainHash())
	}

	_, err = stp.utxoStore.Get(ctx, rival.TxIDChainHash())
	require.NoError(t, err, "the rival stays")

	spent, err := stp.utxoStore.GetSpend(ctx, spendOf(t, rival))
	require.NoError(t, err)
	require.NotNil(t, spent.SpendingData)
	require.Equal(t, rival.TxIDChainHash().String(), spent.SpendingData.TxID.String(), "the rival still owns the coinbase output")

	_, err = stp.subtreeStore.Get(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.ErrorIs(t, err, errors.ErrNotFound, "a retry would get the same result, so the saved file is deleted")
}

// Any failure other than a spent input still fails the move forward.
func TestMoveForwardBlockFailsWhenTheSavedFileIsUnreadable(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	createCoinbaseChain(t, ctx, stp, block)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))
	require.NoError(t, stp.subtreeStore.Set(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs, []byte{0, 9, 9}, options.WithAllowOverwrite(true)))

	_, _, err := stp.moveForwardBlock(ctx, block, true, map[chainhash.Hash]struct{}{}, false, true)
	require.Error(t, err, "saved txs that cannot be read must not be passed over")
}

func TestParentsFirstOrdersAChainWhateverTheInputOrder(t *testing.T) {
	root := bt.NewTx()
	require.NoError(t, root.From("1111111111111111111111111111111111111111111111111111111111111111", 0, "51", 10000))
	require.NoError(t, root.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 9000))

	a := spendingTx(t, root, 0, 8000)
	b := spendingTx(t, a, 0, 7000)
	c := spendingTx(t, b, 0, 6000)

	got := parentsFirst([]*reorgDeletedTx{{tx: c}, {tx: a}, {tx: b}})

	require.Equal(t, []string{a.TxIDChainHash().String(), b.TxIDChainHash().String(), c.TxIDChainHash().String()},
		[]string{got[0].tx.TxIDChainHash().String(), got[1].tx.TxIDChainHash().String(), got[2].tx.TxIDChainHash().String()})
}

// A reset that moves a block back and then forward again, whether through the per-block loop or
// the checkpoint-trusted fast-forward branch, must recreate the txs it deleted with the block's
// coinbase.
func TestResetRecreatesChainDeletedWhenTheSameBlockIsMovedBackAndForward(t *testing.T) {
	t.Parallel()

	for _, fastForward := range []bool{false, true} {
		t.Run(fmt.Sprintf("fastForward=%v", fastForward), func(t *testing.T) {
			ctx := context.Background()
			stp, _ := newProgressTestProcessor(t, resetBlockchainMock())

			block := &model.Block{
				Height:     1,
				CoinbaseTx: coinbaseTx,
				Subtrees:   []*chainhash.Hash{},
				Header:     childHeader(prevBlockHeader, 401),
			}

			first, second := createCoinbaseChain(t, ctx, stp, block)

			stp.InitCurrentBlockHeader(block.Header)

			response := stp.Reset(block.Header, []*model.Block{block}, []*model.Block{block}, fastForward, func() error { return nil })
			require.NoError(t, response.Err)

			requireRecreatedChain(t, ctx, stp, first, second)
		})
	}
}

// A reset that moves a block back and forward again must not fail for a saved tx that another tx
// now conflicts with.
func TestResetSkipsASavedTxWhoseInputIsNowSpent(t *testing.T) {
	t.Parallel()

	for _, fastForward := range []bool{false, true} {
		t.Run(fmt.Sprintf("fastForward=%v", fastForward), func(t *testing.T) {
			ctx := context.Background()
			stp, _ := newProgressTestProcessor(t, resetBlockchainMock())

			block := &model.Block{
				Height:     1,
				CoinbaseTx: coinbaseTx,
				Subtrees:   []*chainhash.Hash{},
				Header:     childHeader(prevBlockHeader, 402),
			}

			first, _ := createCoinbaseChain(t, ctx, stp, block)

			require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))
			require.NoError(t, stp.processCoinbaseUtxos(ctx, block))

			rival := spendingTx(t, block.CoinbaseTx, 0, first.Outputs[0].Satoshis-1)
			_, _, err := stp.utxoStore.SpendAndCreate(ctx, rival, block.Height+uint32(stp.settings.ChainCfgParams.CoinbaseMaturity)) //nolint:gosec // small chain constant
			require.NoError(t, err, "a rival already spends the coinbase output the saved tx needs")

			stp.InitCurrentBlockHeader(block.Header)

			response := stp.Reset(block.Header, nil, []*model.Block{block}, fastForward, func() error { return nil })
			require.NoError(t, response.Err)

			_, err = stp.utxoStore.Get(ctx, first.TxIDChainHash())
			require.ErrorIs(t, err, errors.ErrTxNotFound, "the saved tx is skipped")
		})
	}
}

// A reset that cannot read the saved txs must fail rather than report success with records missing.
func TestResetFailsWhenTheSavedFileIsUnreadable(t *testing.T) {
	t.Parallel()

	for _, fastForward := range []bool{false, true} {
		t.Run(fmt.Sprintf("fastForward=%v", fastForward), func(t *testing.T) {
			ctx := context.Background()
			stp, _ := newProgressTestProcessor(t, resetBlockchainMock())

			block := &model.Block{
				Height:     1,
				CoinbaseTx: coinbaseTx,
				Subtrees:   []*chainhash.Hash{},
				Header:     childHeader(prevBlockHeader, 403),
			}
			blockHash := block.Header.Hash()

			createCoinbaseChain(t, ctx, stp, block)

			require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))
			require.NoError(t, stp.subtreeStore.Set(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs, []byte{0, 9, 9}, options.WithAllowOverwrite(true)))
			require.NoError(t, stp.processCoinbaseUtxos(ctx, block))

			stp.InitCurrentBlockHeader(block.Header)

			response := stp.Reset(block.Header, nil, []*model.Block{block}, fastForward, func() error { return nil })
			require.Error(t, response.Err)
		})
	}
}

func TestReorgDeletedTxsWithoutASubtreeStore(t *testing.T) {
	ctx := context.Background()
	f := newCoinbaseChildFixture(t, func(s blob.Store) blob.Store { return s })
	f.stp.subtreeStore = nil

	_, restoreErr := f.stp.restoreReorgDeletedTxs(ctx, f.block)
	require.NoError(t, restoreErr, "nothing could have been saved, so there is nothing to restore")

	require.Error(t, f.stp.removeCoinbaseUtxos(ctx, f.block), "children must not be deleted when there is nowhere to save them")

	_, err := f.utxoStore.Get(ctx, f.child.TxIDChainHash())
	require.NoError(t, err, "the child must survive")
}

func TestReorgDeletedTxsEncodingRoundTripsMinedState(t *testing.T) {
	root := bt.NewTx()
	require.NoError(t, root.From("1111111111111111111111111111111111111111111111111111111111111111", 0, "51", 10000))
	require.NoError(t, root.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 9000))

	mined := spendingTx(t, root, 0, 8000)
	unminedTx := spendingTx(t, mined, 0, 7000)
	neverMined := spendingTx(t, unminedTx, 0, 6000)

	entries := []*reorgDeletedTx{
		{tx: mined, lanePosition: lane.Pack(3, 77), mined: []utxostore.MinedBlockInfo{{BlockID: 7, BlockHeight: 101, SubtreeIdx: 2, OnLongestChain: true}, {BlockID: 9, BlockHeight: 103, SubtreeIdx: 0, OnLongestChain: true}}},
		{tx: unminedTx, unmined: true, lanePosition: lane.CoinbasePosition(4), mined: []utxostore.MinedBlockInfo{{BlockID: 8, BlockHeight: 102, SubtreeIdx: 1}}},
		{tx: neverMined, unmined: true},
	}

	// An entry with no position is written as before positions were saved, so a file from then reads
	// back the same.
	require.Equal(t, []byte{reorgDeletedUnmined, 0, 0, 0, 0}, encodeReorgDeletedTxs(entries[2:])[:5])

	got, err := decodeReorgDeletedTxs(encodeReorgDeletedTxs(entries))
	require.NoError(t, err)
	require.Len(t, got, len(entries))

	for i := range entries {
		require.Equal(t, entries[i].tx.TxIDChainHash().String(), got[i].tx.TxIDChainHash().String())
		require.Equal(t, entries[i].unmined, got[i].unmined)
		require.Equal(t, entries[i].lanePosition, got[i].lanePosition)

		if len(entries[i].mined) == 0 {
			require.Empty(t, got[i].mined)
		} else {
			require.Equal(t, entries[i].mined, got[i].mined)
		}
	}
}

func TestDecodeReorgDeletedTxsRejectsTruncatedData(t *testing.T) {
	_, err := decodeReorgDeletedTxs([]byte{0, 1, 0, 0, 0})
	require.Error(t, err, "an entry that claims a block info the data does not hold is truncated")

	_, err = decodeReorgDeletedTxs([]byte{0, 1})
	require.Error(t, err, "a header cut short is truncated")

	_, err = decodeReorgDeletedTxs([]byte{reorgDeletedHasPosition, 0, 0, 0, 0, 1, 2, 3})
	require.Error(t, err, "an entry that claims a lane position the data does not hold is truncated")
}

// A tx that was mined when it was deleted must come back with its block IDs and without unmined_since,
// or block assembly would take it for an unmined tx and mine it again.
func TestRestoreReorgDeletedTxsGivesBackTheMinedState(t *testing.T) {
	t.Parallel()

	for _, offChain := range []bool{false, true} {
		t.Run(fmt.Sprintf("offLongestChain=%v", offChain), func(t *testing.T) {
			ctx := context.Background()
			stp, block := newMoveForwardCommitBoundaryProcessor(t)

			require.NoError(t, stp.processCoinbaseUtxos(ctx, block))

			spendHeight := block.Height + uint32(stp.settings.ChainCfgParams.CoinbaseMaturity) //nolint:gosec // small chain constant
			child := spendingTx(t, block.CoinbaseTx, 0, block.CoinbaseTx.Outputs[0].Satoshis/2)

			_, _, err := stp.utxoStore.SpendAndCreate(ctx, child, spendHeight, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 41, BlockHeight: 1234, SubtreeIdx: 3, OnLongestChain: true}))
			require.NoError(t, err)

			if offChain {
				require.NoError(t, stp.utxoStore.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*child.TxIDChainHash()}, false))
			}

			before, err := stp.utxoStore.Get(ctx, child.TxIDChainHash(), fields.UnminedSince, fields.BlockIDs)
			require.NoError(t, err)
			require.Equal(t, []uint32{41}, before.BlockIDs)
			require.Equal(t, offChain, before.UnminedSince != 0, "precondition: the tx has the chain state under test")

			stp.blockchainClient.(*blockchain.Mock).On("CheckBlockIsInCurrentChain", mock.Anything, mock.Anything).Return(!offChain, nil)

			require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))
			require.NoError(t, stp.processCoinbaseUtxos(ctx, block))
			_, restoreErr := stp.restoreReorgDeletedTxs(ctx, block)
			require.NoError(t, restoreErr)

			after, err := stp.utxoStore.Get(ctx, child.TxIDChainHash(), fields.UnminedSince, fields.BlockIDs, fields.BlockHeights, fields.SubtreeIdxs)
			require.NoError(t, err)
			require.Equal(t, []uint32{41}, after.BlockIDs, "the block IDs must come back")
			require.Equal(t, []uint32{1234}, after.BlockHeights)
			require.Equal(t, []int{3}, after.SubtreeIdxs)
			require.Equal(t, offChain, after.UnminedSince != 0, "the tx must be unmined only if it was unmined when deleted")
		})
	}
}

// A tx that spends outputs descended from the coinbases of two different blocks is deleted with the
// block moved back first, so it is saved in that block's file. Moving the blocks forward in order
// must recreate both parents before it.
func TestMoveForwardBlocksRecreateATxThatSpendsDescendantsOfTwoCoinbases(t *testing.T) {
	ctx := context.Background()
	stp, earlier := newMoveForwardCommitBoundaryProcessor(t)

	later := &model.Block{
		Height:     earlier.Height + 1,
		CoinbaseTx: coinbaseTx2,
		Subtrees:   []*chainhash.Hash{},
		Header:     childHeader(earlier.Header, 777),
	}

	require.NoError(t, stp.processCoinbaseUtxos(ctx, earlier))
	require.NoError(t, stp.processCoinbaseUtxos(ctx, later))

	spendHeight := later.Height + uint32(stp.settings.ChainCfgParams.CoinbaseMaturity) //nolint:gosec // small chain constant

	parentOfEarlier := spendingTx(t, earlier.CoinbaseTx, 0, earlier.CoinbaseTx.Outputs[0].Satoshis/2)
	_, _, err := stp.utxoStore.SpendAndCreate(ctx, parentOfEarlier, spendHeight)
	require.NoError(t, err)

	parentOfLater := spendingTx(t, later.CoinbaseTx, 0, later.CoinbaseTx.Outputs[0].Satoshis/2)
	_, _, err = stp.utxoStore.SpendAndCreate(ctx, parentOfLater, spendHeight)
	require.NoError(t, err)

	both := bt.NewTx()
	require.NoError(t, both.From(parentOfEarlier.TxIDChainHash().String(), 0, parentOfEarlier.Outputs[0].LockingScript.String(), parentOfEarlier.Outputs[0].Satoshis))
	require.NoError(t, both.From(parentOfLater.TxIDChainHash().String(), 0, parentOfLater.Outputs[0].LockingScript.String(), parentOfLater.Outputs[0].Satoshis))
	require.NoError(t, both.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", parentOfEarlier.Outputs[0].Satoshis))

	for _, in := range both.Inputs {
		in.UnlockingScript = bscript.NewFromBytes([]byte{})
	}

	_, _, err = stp.utxoStore.SpendAndCreate(ctx, both, spendHeight)
	require.NoError(t, err)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, later))
	require.NoError(t, stp.removeCoinbaseUtxos(ctx, earlier))

	for name, tx := range map[string]*bt.Tx{"parentOfEarlier": parentOfEarlier, "parentOfLater": parentOfLater, "both": both} {
		_, getErr := stp.utxoStore.Get(ctx, tx.TxIDChainHash())
		require.ErrorIs(t, getErr, errors.ErrTxNotFound, "precondition: %s %s was deleted", name, tx.TxIDChainHash())
	}

	for _, block := range []*model.Block{earlier, later} {
		_, _, err = stp.moveForwardBlock(ctx, block, true, map[chainhash.Hash]struct{}{}, false, true)
		require.NoError(t, err)

		// reorgBlocks advances the current header after each block; an empty block does not do it itself
		stp.currentBlockHeader.Store(block.Header)
	}

	for _, tx := range []*bt.Tx{parentOfEarlier, parentOfLater, both} {
		_, getErr := stp.utxoStore.Get(ctx, tx.TxIDChainHash(), fields.Tx)
		require.NoError(t, getErr, "tx %s must exist again", tx.TxIDChainHash())
	}

	for _, in := range both.Inputs {
		utxoHash, hashErr := util.UTXOHashFromInput(in)
		require.NoError(t, hashErr)

		spent, spendErr := stp.utxoStore.GetSpend(ctx, &utxostore.Spend{TxID: in.PreviousTxIDChainHash(), Vout: in.PreviousTxOutIndex, UTXOHash: utxoHash})
		require.NoError(t, spendErr)
		require.NotNil(t, spent.SpendingData)
		require.Equal(t, both.TxIDChainHash().String(), spent.SpendingData.TxID.String())
	}
}

func TestMoveForwardBlockDeletesTheSavedFileAfterARestore(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, second := createCoinbaseChain(t, ctx, stp, block)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	_, err := stp.subtreeStore.Get(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.NoError(t, err, "precondition: the move back saved the txs")

	_, _, err = stp.moveForwardBlock(ctx, block, true, map[chainhash.Hash]struct{}{}, false, true)
	require.NoError(t, err)

	requireRecreatedChain(t, ctx, stp, first, second)

	_, err = stp.subtreeStore.Get(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.ErrorIs(t, err, errors.ErrNotFound, "a restored block must not leave its saved file behind")
}

// A tx restored once and then changed in the store must be saved with its current state the next
// time the block is moved back, not with the state of the earlier save.
func TestKeepReorgDeletedTxsSavesTheCurrentStateOfARestoredTx(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, second := createCoinbaseChain(t, ctx, stp, block)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))
	require.NoError(t, stp.processCoinbaseUtxos(ctx, block))
	_, restoreErr := stp.restoreReorgDeletedTxs(ctx, block)
	require.NoError(t, restoreErr)

	requireRecreatedChain(t, ctx, stp, first, second)

	_, err := stp.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{first.TxIDChainHash()}, utxostore.MinedBlockInfo{BlockID: 42, BlockHeight: 1234, SubtreeIdx: 0, OnLongestChain: true})
	require.NoError(t, err)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	saved, err := stp.readReorgDeletedTxs(ctx, blockHash)
	require.NoError(t, err)

	var entry *reorgDeletedTx

	for _, e := range saved {
		if e.tx.TxIDChainHash().IsEqual(first.TxIDChainHash()) {
			entry = e
		}
	}

	require.NotNil(t, entry, "the first tx is saved again")
	require.Len(t, entry.mined, 1)
	require.Equal(t, uint32(42), entry.mined[0].BlockID)
	require.False(t, entry.unmined)
}

// A saved tx that is absent from the store keeps its saved entry when the move back is retried.
func TestKeepReorgDeletedTxsKeepsTheSavedEntryOfATxNoLongerInTheStore(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, second := createCoinbaseChain(t, ctx, stp, block)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	hashes := []chainhash.Hash{*first.TxIDChainHash(), *second.TxIDChainHash()}
	_, err := stp.keepReorgDeletedTxs(ctx, block, hashes)
	require.NoError(t, err)

	saved, err := stp.readReorgDeletedTxs(ctx, blockHash)
	require.NoError(t, err)
	require.Len(t, saved, 2, "the saved entries of txs absent from the store survive a retry")
}

// A saved tx whose parent was skipped when an earlier block was restored has a missing input. It is
// skipped like a spent input, or every later restore of its block would fail the same way.
func TestRestoreReorgDeletedTxsSkipsASavedTxWhoseParentIsMissing(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)

	first, second := createCoinbaseChain(t, ctx, stp, block)

	block2 := &model.Block{
		Height:     block.Height,
		CoinbaseTx: block.CoinbaseTx,
		Subtrees:   []*chainhash.Hash{},
		Header:     childHeader(block.Header, 901),
	}
	block2Hash := block2.Header.Hash()
	require.NotEqual(t, block.Header.Hash().String(), block2Hash.String())

	extended := func(tx *bt.Tx) *bt.Tx {
		meta, err := stp.utxoStore.Get(ctx, tx.TxIDChainHash(), fields.Tx)
		require.NoError(t, err)
		require.NoError(t, stp.utxoStore.PreviousOutputsDecorate(ctx, meta.Tx))

		return meta.Tx
	}

	file := encodeReorgDeletedTxs([]*reorgDeletedTx{{tx: extended(second), unmined: true}})
	require.NoError(t, stp.subtreeStore.Set(ctx, block2Hash[:], fileformat.FileTypeReorgDeletedTxs, file))

	require.NoError(t, utxostore.DeleteWithParents(ctx, stp.utxoStore, second.TxIDChainHash()))
	require.NoError(t, utxostore.DeleteWithParents(ctx, stp.utxoStore, first.TxIDChainHash()))

	_, restoreErr := stp.restoreReorgDeletedTxs(ctx, block2)
	require.NoError(t, restoreErr, "a saved tx whose parent is gone must be skipped, not fail the restore")

	_, err := stp.utxoStore.Get(ctx, second.TxIDChainHash())
	require.ErrorIs(t, err, errors.ErrTxNotFound, "the tx is skipped")

	_, err = stp.subtreeStore.Get(ctx, block2Hash[:], fileformat.FileTypeReorgDeletedTxs)
	require.ErrorIs(t, err, errors.ErrNotFound, "a retry would get the same result, so the saved file is deleted")
}

// The chain state of a restored tx comes from the chain as it is now, not from the state the tx had
// when it was deleted: a block that has left the chain no longer mines the tx.
func TestRestoreReorgDeletedTxsRecalculatesTheChainState(t *testing.T) {
	t.Parallel()

	for _, blockOnChain := range []bool{false, true} {
		t.Run(fmt.Sprintf("blockOnChain=%v", blockOnChain), func(t *testing.T) {
			ctx := context.Background()
			stp, block := newMoveForwardCommitBoundaryProcessor(t)

			first, _ := createCoinbaseChain(t, ctx, stp, block)

			_, err := stp.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{first.TxIDChainHash()}, utxostore.MinedBlockInfo{BlockID: 42, BlockHeight: 1234, SubtreeIdx: 0, OnLongestChain: true})
			require.NoError(t, err)

			before, err := stp.utxoStore.Get(ctx, first.TxIDChainHash(), fields.UnminedSince)
			require.NoError(t, err)
			require.Zero(t, before.UnminedSince, "precondition: the tx was saved as mined on the longest chain")

			require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

			stp.blockchainClient.(*blockchain.Mock).On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{42}).Return(blockOnChain, nil)

			require.NoError(t, stp.processCoinbaseUtxos(ctx, block))
			_, restoreErr := stp.restoreReorgDeletedTxs(ctx, block)
			require.NoError(t, restoreErr)

			after, err := stp.utxoStore.Get(ctx, first.TxIDChainHash(), fields.UnminedSince, fields.BlockIDs)
			require.NoError(t, err)
			require.Equal(t, []uint32{42}, after.BlockIDs, "the block ID stays")

			if blockOnChain {
				require.Zero(t, after.UnminedSince, "a tx in a block on the chain is on the longest chain")
			} else {
				require.NotZero(t, after.UnminedSince, "a tx in a block off the chain must be offered to block assembly again")
			}
		})
	}
}

// removeCoinbaseUtxos locks the coinbase and its descendants. When the txs cannot be saved it stops
// before it deletes anything, so it must not leave them locked.
func TestRemoveCoinbaseUtxosUnlocksTheTxsWhenTheSaveFails(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, second := createCoinbaseChain(t, ctx, stp, block)

	require.NoError(t, stp.subtreeStore.Set(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs, []byte{0, 9, 9}, options.WithAllowOverwrite(true)))

	require.Error(t, stp.removeCoinbaseUtxos(ctx, block), "the saved file is unreadable, so the save fails")

	requireStoredUnlocked(t, ctx, stp.utxoStore, map[string]*bt.Tx{"coinbase": block.CoinbaseTx, "first": first, "second": second})
}

func requireStoredUnlocked(t *testing.T, ctx context.Context, store utxostore.Store, txs map[string]*bt.Tx) {
	t.Helper()

	for name, tx := range txs {
		txMeta, err := store.Get(ctx, tx.TxIDChainHash(), fields.Locked)
		require.NoError(t, err, "%s was not deleted", name)
		require.False(t, txMeta.Locked, "%s must not stay locked", name)
	}
}

func requireStoredLocked(t *testing.T, ctx context.Context, store utxostore.Store, txs map[string]*bt.Tx) {
	t.Helper()

	for name, tx := range txs {
		txMeta, err := store.Get(ctx, tx.TxIDChainHash(), fields.Locked)
		require.NoError(t, err, "%s is not stored", name)
		require.True(t, txMeta.Locked, "%s must stay locked", name)
	}
}

type deleteFailsOnce struct {
	utxostore.Store
	target chainhash.Hash
	err    error // nil injects a storage error
	onFail func()
	failed bool
}

func (s *deleteFailsOnce) Unwrap() utxostore.Store { return s.Store }

func (s *deleteFailsOnce) fail(hash chainhash.Hash) error {
	if !s.failed && hash == s.target {
		s.failed = true

		if s.onFail != nil {
			s.onFail()
		}

		if s.err != nil {
			return s.err
		}

		return errors.NewStorageError("injected")
	}

	return nil
}

func (s *deleteFailsOnce) Delete(ctx context.Context, hash *chainhash.Hash) error {
	if err := s.fail(*hash); err != nil {
		return err
	}

	return s.Store.Delete(ctx, hash)
}

// atomicDeleteFailsOnce is deleteFailsOnce over a store that deletes and restores in one call.
type atomicDeleteFailsOnce struct{ *deleteFailsOnce }

func (s atomicDeleteFailsOnce) DeleteWithParentRefs(ctx context.Context, hash *chainhash.Hash, spends []*utxostore.Spend, removals []utxostore.ConflictingChildRemoval) error {
	if err := s.fail(*hash); err != nil {
		return err
	}

	deleter, ok := utxostore.As[utxostore.ParentRefsDeleter](s.Store)
	if !ok {
		return errors.NewProcessingError("store cannot delete with parent refs")
	}

	return deleter.DeleteWithParentRefs(ctx, hash, spends, removals)
}

// failDeleteOnce fails the first delete of target, after calling onFail when it is not nil.
func failDeleteOnce(store utxostore.Store, target *bt.Tx, failWith error, onFail func()) utxostore.Store {
	faults := &deleteFailsOnce{Store: store, target: *target.TxIDChainHash(), err: failWith, onFail: onFail}
	if _, ok := utxostore.As[utxostore.ParentRefsDeleter](store); ok {
		return atomicDeleteFailsOnce{faults}
	}

	return faults
}

// deleteOrder records the order transactions are deleted in, and how many of them went through
// DeleteWithParentRefs.
type deleteOrder struct {
	utxostore.Store
	deleted []chainhash.Hash
	atomic  int
}

func (s *deleteOrder) Unwrap() utxostore.Store { return s.Store }

func (s *deleteOrder) Delete(ctx context.Context, hash *chainhash.Hash) error {
	s.deleted = append(s.deleted, *hash)

	return s.Store.Delete(ctx, hash)
}

// atomicDeleteOrder is deleteOrder over a store that deletes and restores in one call.
type atomicDeleteOrder struct{ *deleteOrder }

func (s atomicDeleteOrder) DeleteWithParentRefs(ctx context.Context, hash *chainhash.Hash, spends []*utxostore.Spend, removals []utxostore.ConflictingChildRemoval) error {
	s.deleted = append(s.deleted, *hash)
	s.atomic++

	deleter, ok := utxostore.As[utxostore.ParentRefsDeleter](s.Store)
	if !ok {
		return errors.NewProcessingError("store cannot delete with parent refs")
	}

	return deleter.DeleteWithParentRefs(ctx, hash, spends, removals)
}

// moveBackStore builds a processor over one kind of store, for a block with an ID.
type moveBackStore struct {
	name string
	open func(t *testing.T) (*SubtreeProcessor, *model.Block)
}

// moveBackStores are SQLite and utxoset, the latter at off and at lanes.
func moveBackStores(t *testing.T) []moveBackStore {
	t.Helper()

	kinds := make(map[string]reorgLaneStore)
	for _, store := range reorgLaneStores(t) {
		kinds[store.name] = store
	}

	processor := func(kind string, mode settings.LaneMigration) func(t *testing.T) (*SubtreeProcessor, *model.Block) {
		return func(t *testing.T) (*SubtreeProcessor, *model.Block) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.LaneMigration = mode
			store := kinds[kind].open(t, tSettings)

			if mode.StopsMinedWrites() {
				taker, ok := utxostore.As[utxostore.LanePositionTaker](store)
				require.True(t, ok)
				taker.SetLanePositionSource(&countingLaneSource{})
			}

			stp, block := newMoveForwardCommitBoundaryProcessor(t, commitBoundaryStore{settings: tSettings, store: store})
			block.ID = 42

			return stp, block
		}
	}

	return []moveBackStore{
		{name: "sqlite", open: processor("sqlite", settings.LaneMigrationOff)},
		{name: "utxoset", open: processor("utxoset", settings.LaneMigrationOff)},
		{name: "utxoset at lanes", open: processor("utxoset", settings.LaneMigrationLanes)},
	}
}

// The saved file lists parents first, since a move forward recreates from it, and the move back
// deletes children first, since a delete removes the record of what spent the deleted outputs.
func TestRemoveCoinbaseUtxosDeletesChildrenBeforeParents(t *testing.T) {
	cases := []struct {
		name  string
		build func(t *testing.T, ctx context.Context, stp *SubtreeProcessor, block *model.Block) []*bt.Tx
	}{
		{name: "chain", build: func(t *testing.T, ctx context.Context, stp *SubtreeProcessor, block *model.Block) []*bt.Tx {
			first, second := createCoinbaseChain(t, ctx, stp, block)

			return []*bt.Tx{first, second}
		}},
		{name: "diamond", build: func(t *testing.T, ctx context.Context, stp *SubtreeProcessor, block *model.Block) []*bt.Tx {
			require.NoError(t, stp.processCoinbaseUtxos(ctx, block))

			spendHeight := block.Height + uint32(stp.settings.ChainCfgParams.CoinbaseMaturity) //nolint:gosec // small chain constant

			top := spendingTx(t, block.CoinbaseTx, 0, block.CoinbaseTx.Outputs[0].Satoshis/4)
			require.NoError(t, top.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", block.CoinbaseTx.Outputs[0].Satoshis/4))

			left := spendingTx(t, top, 0, top.Outputs[0].Satoshis/2)
			right := spendingTx(t, top, 1, top.Outputs[1].Satoshis/2)
			bottom := spendingTx(t, left, 0, left.Outputs[0].Satoshis/2)
			require.NoError(t, bottom.From(right.TxIDChainHash().String(), 0, right.Outputs[0].LockingScript.String(), right.Outputs[0].Satoshis))
			bottom.Inputs[1].UnlockingScript = bscript.NewFromBytes([]byte{})

			txs := []*bt.Tx{top, left, right, bottom}
			for _, tx := range txs {
				_, _, err := stp.utxoStore.SpendAndCreate(ctx, tx, spendHeight)
				require.NoError(t, err)
			}

			return txs
		}},
	}

	for _, store := range moveBackStores(t) {
		for _, c := range cases {
			t.Run(store.name+"/"+c.name, func(t *testing.T) {
				ctx := context.Background()
				stp, block := store.open(t)
				txs := c.build(t, ctx, stp, block)

				recorder := &deleteOrder{Store: stp.utxoStore}
				stp.utxoStore = recorder
				_, atomic := utxostore.As[utxostore.ParentRefsDeleter](recorder.Store)

				if atomic {
					stp.utxoStore = atomicDeleteOrder{recorder}
				}

				require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

				wantAtomic := 0
				if atomic {
					wantAtomic = len(txs)
				}

				require.Equal(t, wantAtomic, recorder.atomic, "each descendant goes through the store's one call")

				saved, err := stp.readReorgDeletedTxs(ctx, block.Header.Hash())
				require.NoError(t, err)

				filed := make(map[chainhash.Hash]int, len(saved))
				for i, entry := range saved {
					filed[*entry.tx.TxIDChainHash()] = i
				}

				deleted := make(map[chainhash.Hash]int, len(recorder.deleted))
				for i, hash := range recorder.deleted {
					deleted[hash] = i
				}

				require.Len(t, filed, len(txs))
				require.Len(t, deleted, len(txs)+1, "the coinbase and each of its descendants are deleted")

				for _, tx := range txs {
					for _, input := range tx.Inputs {
						parent := *input.PreviousTxIDChainHash()
						require.Less(t, deleted[*tx.TxIDChainHash()], deleted[parent], "a child is deleted before its parent")

						if at, ok := filed[parent]; ok {
							require.Less(t, at, filed[*tx.TxIDChainHash()], "the file lists a parent before its child")
						}
					}
				}
			})
		}
	}
}

// A move back reaches a saved transaction whose undo row has expired only from its saved file. Its
// delete cannot give its parent's coin back, so it must stop with the transaction still stored.
func TestRemoveCoinbaseUtxosKeepsATxWhoseSpendCannotBeRestored(t *testing.T) {
	for _, store := range moveBackStores(t) {
		t.Run(store.name, func(t *testing.T) {
			ctx := context.Background()
			stp, block := store.open(t)

			expirer, ok := utxostore.As[*utxoset.Store](stp.utxoStore)
			if !ok {
				t.Skip("the store keeps no undo rows")
			}

			first, second := createCoinbaseChain(t, ctx, stp, block)

			realStore := stp.utxoStore
			stp.utxoStore = failDeleteOnce(realStore, second, nil, nil)

			require.ErrorContains(t, stp.removeCoinbaseUtxos(ctx, block), "injected", "the first attempt saves the file and deletes nothing")

			stp.utxoStore = realStore

			// Lanes stops the mined write, so the two are mined as before the store moved to lanes.
			mode := stp.settings.UtxoStore.LaneMigration
			if mode.StopsMinedWrites() {
				stp.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			}

			// the height createCoinbaseChain spends at, long before the height the store is moved to
			spendHeight := block.Height + uint32(stp.settings.ChainCfgParams.CoinbaseMaturity) //nolint:gosec // small chain constant

			_, err := stp.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{first.TxIDChainHash(), second.TxIDChainHash()},
				utxostore.MinedBlockInfo{BlockID: 43, BlockHeight: spendHeight, OnLongestChain: true})
			require.NoError(t, err)

			stp.settings.UtxoStore.LaneMigration = mode

			require.NoError(t, expirer.SetBlockHeight(spendHeight+2_000))
			dropped, err := expirer.DropSpendJournalPartitionsBelow(ctx, spendHeight+1_000)
			require.NoError(t, err)
			require.Positive(t, dropped)

			for range 2 {
				// the walk no longer finds the two, so their locks can belong to another writer
				require.NoError(t, stp.utxoStore.SetLocked(ctx, []chainhash.Hash{*first.TxIDChainHash(), *second.TxIDChainHash()}, true))

				err = stp.removeCoinbaseUtxos(ctx, block)
				require.ErrorIs(t, err, errors.ErrProcessing)
				require.ErrorContains(t, err, "beyond journal retention", "the delete is what refused")
				require.NotErrorIs(t, err, errors.ErrTxNotFound)

				for name, tx := range map[string]*bt.Tx{"first": first, "second": second} {
					_, getErr := stp.utxoStore.Get(ctx, tx.TxIDChainHash(), fields.Tx)
					require.NoError(t, getErr, "%s must stay stored", name)
				}

				requireStoredUnlocked(t, ctx, stp.utxoStore, map[string]*bt.Tx{"coinbase": block.CoinbaseTx})
				requireStoredLocked(t, ctx, stp.utxoStore, map[string]*bt.Tx{"first": first, "second": second})
			}
		})
	}
}

// inputsNotRecorded answers Get for one tx without its inputs, as the aerospike store does for a record
// trimmed or stored without its body below the checkpoint.
type inputsNotRecorded struct {
	utxostore.Store
	target chainhash.Hash
}

func (s *inputsNotRecorded) Get(ctx context.Context, hash *chainhash.Hash, getFields ...fields.FieldName) (*meta.Data, error) {
	data, err := s.Store.Get(ctx, hash, getFields...)
	if err == nil && data != nil && data.Tx != nil && *hash == s.target {
		stripped := data.Tx.Clone()
		stripped.Inputs = nil
		data.Tx = stripped
	}

	return data, err
}

// A tx whose inputs are not recorded cannot be saved with the previous outputs it spends, so moving
// its block back fails before anything is deleted.
func TestRemoveCoinbaseUtxosRefusesATxWithoutRecordedInputs(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)

	first, second := createCoinbaseChain(t, ctx, stp, block)

	stp.utxoStore = &inputsNotRecorded{Store: stp.utxoStore, target: *second.TxIDChainHash()}

	require.ErrorIs(t, stp.removeCoinbaseUtxos(ctx, block), errors.ErrProcessing)

	for name, tx := range map[string]*bt.Tx{"coinbase": block.CoinbaseTx, "first": first, "second": second} {
		_, err := stp.utxoStore.Get(ctx, tx.TxIDChainHash())
		require.NoError(t, err, "%s must not be deleted", name)
	}
}

// A move back stopped by a failed delete must complete on retry: on SQLite the walk no longer finds the
// tx, so the retry deletes what the saved file lists. A refused spend restore must also leave what is
// left unlocked. The child is deleted before its parent fails.
func TestRemoveCoinbaseUtxosRetryDeletesATxWhoseParentRefsWereCleared(t *testing.T) {
	cases := []struct {
		name      string
		failWith  error
		shortfall bool
		recreate  bool // the child is stored again, locked, between its delete and the failure
		failChild bool // the child's delete fails, before its parent's is tried
	}{
		{name: "storage error"},
		{name: "spend restore shortfall", failWith: &utxostore.SpendRestoreShortfallError{Err: errors.NewProcessingError("injected shortfall")}, shortfall: true},
		{name: "spend restore shortfall after the child is stored again", failWith: &utxostore.SpendRestoreShortfallError{Err: errors.NewProcessingError("injected shortfall")}, shortfall: true, recreate: true},
		{name: "spend restore shortfall of the child", failWith: &utxostore.SpendRestoreShortfallError{Err: errors.NewProcessingError("injected shortfall")}, shortfall: true, failChild: true},
	}

	for _, store := range moveBackStores(t) {
		for _, c := range cases {
			t.Run(store.name+"/"+c.name, func(t *testing.T) {
				ctx := context.Background()
				stp, block := store.open(t)

				// only a store that deletes in one call returns a shortfall
				if _, atomic := utxostore.As[utxostore.ParentRefsDeleter](stp.utxoStore); c.shortfall && !atomic {
					t.Skip("the store never returns a spend restore shortfall")
				}

				first, second := createCoinbaseChain(t, ctx, stp, block)

				target := first
				if c.failChild {
					target = second
				}

				realStore := stp.utxoStore
				stp.utxoStore = failDeleteOnce(realStore, target, c.failWith, func() {
					if c.failChild {
						return
					}

					_, err := realStore.Get(ctx, second.TxIDChainHash())
					require.ErrorIs(t, err, errors.ErrTxNotFound, "the child was deleted before its parent failed")

					if c.recreate {
						// as block validation stores a tx it hands to block assembly
						_, _, err = realStore.SpendAndCreate(ctx, second, block.Height+uint32(stp.settings.ChainCfgParams.CoinbaseMaturity), //nolint:gosec // small chain constant
							utxostore.WithIgnoreLocked(true), utxostore.WithLocked(true))
						require.NoError(t, err)
						requireStoredLocked(t, ctx, realStore, map[string]*bt.Tx{"second": second})
					}
				})

				require.ErrorContains(t, stp.removeCoinbaseUtxos(ctx, block), "injected", "the first attempt fails on a delete")

				if c.recreate {
					// clearing the new lock would let a tx spend it before its validation commits
					requireStoredLocked(t, ctx, stp.utxoStore, map[string]*bt.Tx{"second": second})
				}

				if c.failChild {
					requireStoredUnlocked(t, ctx, stp.utxoStore, map[string]*bt.Tx{"second": second})
				}

				if c.shortfall {
					requireStoredUnlocked(t, ctx, stp.utxoStore, map[string]*bt.Tx{"coinbase": block.CoinbaseTx, "first": first})
				} else {
					// another error can leave a tx with its parents already cleared
					requireStoredLocked(t, ctx, stp.utxoStore, map[string]*bt.Tx{"first": first})
				}

				require.NoError(t, stp.removeCoinbaseUtxos(ctx, block), "the retry must complete")

				for name, tx := range map[string]*bt.Tx{"first": first, "second": second, "coinbase": block.CoinbaseTx} {
					_, err := stp.utxoStore.Get(ctx, tx.TxIDChainHash())
					require.ErrorIs(t, err, errors.ErrTxNotFound, "%s must be deleted by the retry", name)
				}
			})
		}
	}
}

// A retry that finds an old saved file and a tx still in the store saves the live state of the tx,
// not the state in the old file.
func TestKeepReorgDeletedTxsPrefersTheLiveStateOverAnOldSavedFile(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, second := createCoinbaseChain(t, ctx, stp, block)

	_, err := stp.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{first.TxIDChainHash()}, utxostore.MinedBlockInfo{BlockID: 42, BlockHeight: 1234, SubtreeIdx: 0, OnLongestChain: true})
	require.NoError(t, err)

	extended := func(tx *bt.Tx) *bt.Tx {
		txMeta, getErr := stp.utxoStore.Get(ctx, tx.TxIDChainHash(), fields.Tx)
		require.NoError(t, getErr)
		require.NoError(t, stp.utxoStore.PreviousOutputsDecorate(ctx, txMeta.Tx))

		return txMeta.Tx
	}

	stale := encodeReorgDeletedTxs([]*reorgDeletedTx{
		{tx: extended(first), mined: []utxostore.MinedBlockInfo{{BlockID: 7, BlockHeight: 99, SubtreeIdx: 1, OnLongestChain: true}}},
		{tx: extended(second), unmined: true},
	})
	require.NoError(t, stp.subtreeStore.Set(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs, stale, options.WithAllowOverwrite(true)))

	_, err = stp.keepReorgDeletedTxs(ctx, block, []chainhash.Hash{*first.TxIDChainHash(), *second.TxIDChainHash()})
	require.NoError(t, err)

	saved, err := stp.readReorgDeletedTxs(ctx, blockHash)
	require.NoError(t, err)
	require.Len(t, saved, 2)

	for _, entry := range saved {
		if entry.tx.TxIDChainHash().IsEqual(first.TxIDChainHash()) {
			require.Len(t, entry.mined, 1)
			require.Equal(t, uint32(42), entry.mined[0].BlockID, "the live state wins over the old file")
			require.Equal(t, uint32(1234), entry.mined[0].BlockHeight)
		}
	}
}

func addToAssembly(t *testing.T, stp *SubtreeProcessor, tx *bt.Tx) {
	t.Helper()

	inpoints, err := subtreepkg.NewTxInpointsFromTx(tx)
	require.NoError(t, err)

	node := &subtreepkg.Node{Hash: *tx.TxIDChainHash(), Fee: tx.TotalInputSatoshis() - tx.TotalOutputSatoshis(), SizeInBytes: uint64(tx.Size())} //nolint:gosec // size is non-negative
	require.NoError(t, stp.AddDirectly(node, &inpoints, true))
}

// A restored tx that is not on the longest chain is in the store again, and block assembly must hold
// it again too: removeCoinbaseUtxos took it out of the assembly and left its hash in the remove map.
func TestMoveForwardBlockPutsARestoredUnminedTxBackInBlockAssembly(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)

	first, _ := createCoinbaseChain(t, ctx, stp, block)
	addToAssembly(t, stp, first)

	require.True(t, stp.currentTxMap.Exists(*first.TxIDChainHash()), "precondition: the tx is in block assembly")

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	require.False(t, stp.currentTxMap.Exists(*first.TxIDChainHash()), "precondition: the move back took the tx out of block assembly")
	require.True(t, stp.removeMap.Exists(*first.TxIDChainHash()), "precondition: the move back marked the tx for removal")

	_, _, err := stp.moveForwardBlock(ctx, block, true, map[chainhash.Hash]struct{}{}, false, true)
	require.NoError(t, err)

	_, err = stp.utxoStore.Get(ctx, first.TxIDChainHash(), fields.Tx)
	require.NoError(t, err, "the tx is recreated")

	require.True(t, stp.currentTxMap.Exists(*first.TxIDChainHash()), "the recreated tx is back in block assembly")
	require.False(t, stp.removeMap.Exists(*first.TxIDChainHash()), "the tx is no longer marked for removal")
}

// A reset reloads the unmined txs from the store after it applies the blocks, so a restored tx must not
// also be added to block assembly by the apply itself.
func TestApplyCoinbaseUtxosWithoutRequeueLeavesRestoredTxsOutOfBlockAssembly(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)

	first, _ := createCoinbaseChain(t, ctx, stp, block)
	addToAssembly(t, stp, first)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	require.NoError(t, stp.applyCoinbaseUtxos(ctx, block, false, true))

	_, err := stp.utxoStore.Get(ctx, first.TxIDChainHash(), fields.Tx)
	require.NoError(t, err, "the tx is recreated")

	require.False(t, stp.currentTxMap.Exists(*first.TxIDChainHash()), "the reset reloads it from the store, so the apply must not add it")
}

type delFailsOnceBlobStore struct {
	blob.Store
	failed bool
}

func (s *delFailsOnceBlobStore) Del(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) error {
	if !s.failed && fileType == fileformat.FileTypeReorgDeletedTxs {
		s.failed = true

		return errors.NewStorageError("injected")
	}

	return s.Store.Del(ctx, key, fileType, opts...)
}

// When the saved file cannot be deleted after the txs were recreated, the retry finds every tx
// already in the store. It must still hand the off-chain txs back to block assembly.
func TestApplyCoinbaseUtxosRetryRequeuesATxRecreatedByAFailedAttempt(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, _ := createCoinbaseChain(t, ctx, stp, block)
	addToAssembly(t, stp, first)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	require.False(t, stp.currentTxMap.Exists(*first.TxIDChainHash()), "precondition: the move back took the tx out of block assembly")
	require.True(t, stp.removeMap.Exists(*first.TxIDChainHash()), "precondition: the move back marked the tx for removal")

	realStore := stp.subtreeStore
	stp.subtreeStore = &delFailsOnceBlobStore{Store: realStore}

	require.Error(t, stp.applyCoinbaseUtxos(ctx, block, true, true), "the first attempt fails on the delete of the saved file")

	_, err := stp.utxoStore.Get(ctx, first.TxIDChainHash(), fields.Tx)
	require.NoError(t, err, "precondition: the first attempt recreated the tx")

	stp.subtreeStore = realStore

	require.NoError(t, stp.applyCoinbaseUtxos(ctx, block, true, true), "the retry must complete")

	require.True(t, stp.currentTxMap.Exists(*first.TxIDChainHash()), "the retry puts the tx back in block assembly")
	require.False(t, stp.removeMap.Exists(*first.TxIDChainHash()), "the tx is no longer marked for removal")

	exists, err := stp.subtreeStore.Exists(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.NoError(t, err)
	require.False(t, exists, "the saved file is deleted by the retry")
}

func containsTx(txs []*bt.Tx, want *bt.Tx) bool {
	for _, tx := range txs {
		if tx.TxIDChainHash().IsEqual(want.TxIDChainHash()) {
			return true
		}
	}

	return false
}

func recreateWithFailedSavedFileDelete(t *testing.T, ctx context.Context, stp *SubtreeProcessor, block *model.Block, first *bt.Tx, oldBlockID uint32) {
	t.Helper()

	_, err := stp.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{first.TxIDChainHash()}, utxostore.MinedBlockInfo{BlockID: oldBlockID, BlockHeight: 1234, SubtreeIdx: 0, OnLongestChain: true})
	require.NoError(t, err)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))
	require.NoError(t, stp.processCoinbaseUtxos(ctx, block))

	chainMock := stp.blockchainClient.(*blockchain.Mock)
	chainMock.On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{oldBlockID}).Return(false, nil)

	realStore := stp.subtreeStore
	stp.subtreeStore = &delFailsOnceBlobStore{Store: realStore}

	_, restoreErr := stp.restoreReorgDeletedTxs(ctx, block)
	require.Error(t, restoreErr, "the first attempt fails on the delete of the saved file")

	stp.subtreeStore = realStore

	_, err = stp.utxoStore.Get(ctx, first.TxIDChainHash(), fields.Tx)
	require.NoError(t, err, "precondition: the first attempt recreated the tx")
}

// A retry after the saved file could not be deleted finds the tx in the store. Block validation may
// have mined it in a current-chain block since, so the live record decides, not the saved block IDs.
func TestRestoreReorgDeletedTxsLeavesAnExistingTxMinedOnTheCurrentChainAlone(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, _ := createCoinbaseChain(t, ctx, stp, block)

	recreateWithFailedSavedFileDelete(t, ctx, stp, block, first, 42)

	_, err := stp.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{first.TxIDChainHash()}, utxostore.MinedBlockInfo{BlockID: 99, BlockHeight: 1300, SubtreeIdx: 0, OnLongestChain: true})
	require.NoError(t, err)

	live, err := stp.utxoStore.Get(ctx, first.TxIDChainHash(), fields.BlockIDs, fields.UnminedSince)
	require.NoError(t, err)
	require.Contains(t, live.BlockIDs, uint32(99), "precondition: the live record is mined in block 99")

	stp.blockchainClient.(*blockchain.Mock).On("CheckBlockIsInCurrentChain", mock.Anything, live.BlockIDs).Return(true, nil)

	unminedBefore := live.UnminedSince

	unmined, err := stp.restoreReorgDeletedTxs(ctx, block)
	require.NoError(t, err)
	require.False(t, containsTx(unmined, first), "a tx mined on the current chain is not put back in block assembly")

	after, err := stp.utxoStore.Get(ctx, first.TxIDChainHash(), fields.BlockIDs, fields.UnminedSince)
	require.NoError(t, err)
	require.Equal(t, live.BlockIDs, after.BlockIDs)
	require.Equal(t, unminedBefore, after.UnminedSince, "the retry must not change the chain state of the live record")

	exists, err := stp.subtreeStore.Exists(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.NoError(t, err)
	require.False(t, exists, "the saved file is deleted by the retry")
}

func TestRestoreReorgDeletedTxsRequeuesAnExistingTxWhoseLiveBlocksLeftTheChain(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, _ := createCoinbaseChain(t, ctx, stp, block)

	recreateWithFailedSavedFileDelete(t, ctx, stp, block, first, 42)

	live, err := stp.utxoStore.Get(ctx, first.TxIDChainHash(), fields.BlockIDs, fields.UnminedSince)
	require.NoError(t, err)
	require.NotZero(t, live.UnminedSince, "precondition: the live record already carries the unmined marker")

	unmined, err := stp.restoreReorgDeletedTxs(ctx, block)
	require.NoError(t, err)
	require.True(t, containsTx(unmined, first), "a tx whose blocks left the chain goes back in block assembly")

	after, err := stp.utxoStore.Get(ctx, first.TxIDChainHash(), fields.BlockIDs, fields.UnminedSince)
	require.NoError(t, err)
	require.Equal(t, live.BlockIDs, after.BlockIDs)
	require.Equal(t, live.UnminedSince, after.UnminedSince, "the retry must not change the chain state of the live record")

	exists, err := stp.subtreeStore.Exists(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.NoError(t, err)
	require.False(t, exists, "the saved file is deleted by the retry")
}

func clearUnminedMarker(t *testing.T, ctx context.Context, stp *SubtreeProcessor, tx *bt.Tx) {
	t.Helper()

	require.NoError(t, stp.utxoStore.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*tx.TxIDChainHash()}, true))

	live, err := stp.utxoStore.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.UnminedSince)
	require.NoError(t, err)
	require.Zero(t, live.UnminedSince, "precondition: the record looks mined")
	require.NotEmpty(t, live.BlockIDs, "precondition: the record carries block IDs")
}

// An earlier attempt creates the tx with block IDs and fails before it marks the tx as not on the
// longest chain. The retry finds a record that looks mined and must repair it before the saved file
// is deleted, whether or not the caller requeues.
func TestRestoreReorgDeletedTxsRepairsAnExistingTxLeftMinedByAFailedAttempt(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, _ := createCoinbaseChain(t, ctx, stp, block)

	recreateWithFailedSavedFileDelete(t, ctx, stp, block, first, 42)
	clearUnminedMarker(t, ctx, stp, first)

	unmined, err := stp.restoreReorgDeletedTxs(ctx, block)
	require.NoError(t, err)
	require.True(t, containsTx(unmined, first), "the repaired tx goes back in block assembly")

	after, err := stp.utxoStore.Get(ctx, first.TxIDChainHash(), fields.BlockIDs, fields.UnminedSince)
	require.NoError(t, err)
	require.NotZero(t, after.UnminedSince, "the retry marks the tx as not on the longest chain")
	require.Equal(t, []uint32{42}, after.BlockIDs)

	exists, err := stp.subtreeStore.Exists(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.NoError(t, err)
	require.False(t, exists, "the saved file is deleted by the retry")
}

func answerChainChecksByBlockID(stp *SubtreeProcessor, currentChainBlockID uint32) {
	chainMock := stp.blockchainClient.(*blockchain.Mock)
	chainMock.ExpectedCalls = nil

	chainMock.On("CheckBlockIsInCurrentChain", mock.Anything, mock.MatchedBy(func(blockIDs []uint32) bool {
		for _, id := range blockIDs {
			if id == currentChainBlockID {
				return true
			}
		}

		return false
	})).Return(true, nil)
	chainMock.On("CheckBlockIsInCurrentChain", mock.Anything, mock.Anything).Return(false, nil)
}

func mineOnCurrentChainBeforeTheMark(t *testing.T, ctx context.Context, store utxostore.Store, tx *bt.Tx, blockID uint32) func(onLongestChain bool) {
	t.Helper()

	return func(onLongestChain bool) {
		if onLongestChain {
			return
		}

		_, err := store.SetMinedMulti(ctx, []*chainhash.Hash{tx.TxIDChainHash()}, utxostore.MinedBlockInfo{BlockID: blockID, BlockHeight: 1300, SubtreeIdx: 0, OnLongestChain: true})
		require.NoError(t, err)
	}
}

// Block validation mines the tx on the current chain after the first read and before the mark. The
// store holds block 42 at the first read and blocks 42 and 99 at the re-read. The blockchain client
// answers by block ID, so only a second check that uses the re-read block IDs sees block 99 and marks
// the tx back on the longest chain.
func TestRestoreReorgDeletedTxsKeepsAnExistingTxMinedBetweenTheReadAndTheMark(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, _ := createCoinbaseChain(t, ctx, stp, block)

	recreateWithFailedSavedFileDelete(t, ctx, stp, block, first, 42)
	clearUnminedMarker(t, ctx, stp, first)

	answerChainChecksByBlockID(stp, 99)

	realStore := stp.utxoStore
	stp.utxoStore = &faultyUtxoStore{Store: realStore, beforeMark: mineOnCurrentChainBeforeTheMark(t, ctx, realStore, first, 99)}

	unmined, err := stp.restoreReorgDeletedTxs(ctx, block)
	require.NoError(t, err)
	require.False(t, containsTx(unmined, first), "a tx mined on the current chain is not put back in block assembly")

	after, err := realStore.Get(ctx, first.TxIDChainHash(), fields.BlockIDs, fields.UnminedSince)
	require.NoError(t, err)
	require.Contains(t, after.BlockIDs, uint32(99), "precondition: the tx was mined in block 99 between the read and the mark")
	require.Zero(t, after.UnminedSince, "the tx is marked back on the longest chain")

	exists, err := stp.subtreeStore.Exists(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.NoError(t, err)
	require.False(t, exists, "the saved file is deleted by the retry")
}

// An attempt marks the tx as not on the longest chain, finds it mined on the current chain, and fails
// on the re-read, so the marker stays on a tx that is mined on the current chain. The saved file must
// stay, and the next attempt must clear the marker before it deletes the file.
func TestRestoreReorgDeletedTxsClearsAMarkerLeftByAnInterruptedRepair(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, _ := createCoinbaseChain(t, ctx, stp, block)

	recreateWithFailedSavedFileDelete(t, ctx, stp, block, first, 42)
	clearUnminedMarker(t, ctx, stp, first)

	answerChainChecksByBlockID(stp, 99)

	realStore := stp.utxoStore
	stp.utxoStore = &faultyUtxoStore{
		Store:      realStore,
		beforeMark: mineOnCurrentChainBeforeTheMark(t, ctx, realStore, first, 99),
		getErr: func(call int) error {
			if call == 2 {
				return errors.NewStorageError("injected")
			}

			return nil
		},
	}

	_, err := stp.restoreReorgDeletedTxs(ctx, block)
	require.Error(t, err, "the first attempt fails on the re-read")

	exists, err := stp.subtreeStore.Exists(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.NoError(t, err)
	require.True(t, exists, "a failed restore keeps the saved file")

	interrupted, err := realStore.Get(ctx, first.TxIDChainHash(), fields.BlockIDs, fields.UnminedSince)
	require.NoError(t, err)
	require.Contains(t, interrupted.BlockIDs, uint32(99), "precondition: the live record is mined on the current chain")
	require.NotZero(t, interrupted.UnminedSince, "precondition: the interrupted repair left the marker")

	stp.utxoStore = realStore

	unmined, err := stp.restoreReorgDeletedTxs(ctx, block)
	require.NoError(t, err)
	require.False(t, containsTx(unmined, first), "a tx mined on the current chain is not put back in block assembly")

	after, err := realStore.Get(ctx, first.TxIDChainHash(), fields.BlockIDs, fields.UnminedSince)
	require.NoError(t, err)
	require.Zero(t, after.UnminedSince, "the retry clears the marker")

	exists, err = stp.subtreeStore.Exists(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.NoError(t, err)
	require.False(t, exists, "the saved file is deleted only once the status is right")
}

type faultyUtxoStore struct {
	utxostore.Store
	getErr     func(call int) error
	markErr    func(onLongestChain bool) error
	beforeMark func(onLongestChain bool)
	gets       int
}

func (s *faultyUtxoStore) Get(ctx context.Context, hash *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	s.gets++

	if s.getErr != nil {
		if err := s.getErr(s.gets); err != nil {
			return nil, err
		}
	}

	return s.Store.Get(ctx, hash, f...)
}

func (s *faultyUtxoStore) MarkTransactionsOnLongestChain(ctx context.Context, hashes []chainhash.Hash, onLongestChain bool) error {
	if s.beforeMark != nil {
		s.beforeMark(onLongestChain)
	}

	if s.markErr != nil {
		if err := s.markErr(onLongestChain); err != nil {
			return err
		}
	}

	return s.Store.MarkTransactionsOnLongestChain(ctx, hashes, onLongestChain)
}

type chainAnswer struct {
	onChain bool
	err     error
}

func answerChainChecks(stp *SubtreeProcessor, blockIDs []uint32, answers ...chainAnswer) {
	chainMock := stp.blockchainClient.(*blockchain.Mock)
	chainMock.ExpectedCalls = nil

	for _, a := range answers {
		chainMock.On("CheckBlockIsInCurrentChain", mock.Anything, blockIDs).Return(a.onChain, a.err).Once()
	}
}

func TestRestoreReorgDeletedTxsFailsWhenTheRepairOfAnExistingTxFails(t *testing.T) {
	t.Parallel()

	injected := errors.NewStorageError("injected")

	tests := []struct {
		name        string
		answers     []chainAnswer
		getErr      func(call int) error
		markErr     func(onLongestChain bool) error
		skipped     bool
		wantErr     bool
		wantMessage string
	}{
		{
			name:        "the first read fails",
			answers:     []chainAnswer{{}},
			getErr:      func(call int) error { return injected },
			wantErr:     true,
			wantMessage: "error reading the existing record",
		},
		{
			name:    "the record is gone when it is read",
			answers: []chainAnswer{{}},
			getErr:  func(call int) error { return errors.NewTxNotFoundError("gone") },
			skipped: true,
		},
		{
			name:        "the first chain check fails",
			answers:     []chainAnswer{{}, {err: injected}},
			wantErr:     true,
			wantMessage: "error reading the existing record",
		},
		{
			name:        "the mark fails",
			answers:     []chainAnswer{{}, {}},
			markErr:     func(onLongestChain bool) error { return injected },
			wantErr:     true,
			wantMessage: "error marking tx",
		},
		{
			name:    "the re-read fails",
			answers: []chainAnswer{{}, {}},
			getErr: func(call int) error {
				if call == 2 {
					return injected
				}

				return nil
			},
			wantErr:     true,
			wantMessage: "error reading the existing record",
		},
		{
			name:        "the second chain check fails",
			answers:     []chainAnswer{{}, {}, {err: injected}},
			wantErr:     true,
			wantMessage: "error reading the existing record",
		},
		{
			name:    "the mark back on the longest chain fails",
			answers: []chainAnswer{{}, {}, {onChain: true}},
			markErr: func(onLongestChain bool) error {
				if onLongestChain {
					return injected
				}

				return nil
			},
			wantErr:     true,
			wantMessage: "error marking tx",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			stp, block := newMoveForwardCommitBoundaryProcessor(t)
			blockHash := block.Header.Hash()

			first, _ := createCoinbaseChain(t, ctx, stp, block)

			recreateWithFailedSavedFileDelete(t, ctx, stp, block, first, 42)
			clearUnminedMarker(t, ctx, stp, first)

			answerChainChecks(stp, []uint32{42}, tc.answers...)

			stp.utxoStore = &faultyUtxoStore{Store: stp.utxoStore, getErr: tc.getErr, markErr: tc.markErr}

			unmined, err := stp.restoreReorgDeletedTxs(ctx, block)

			exists, existsErr := stp.subtreeStore.Exists(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
			require.NoError(t, existsErr)

			if tc.wantErr {
				require.Error(t, err)
				require.Contains(t, err.Error(), tc.wantMessage)
				require.True(t, exists, "a failed restore keeps the saved file for the next retry")

				return
			}

			require.NoError(t, err)
			require.False(t, containsTx(unmined, first))
			require.True(t, tc.skipped)
			require.False(t, exists, "a skipped tx does not keep the saved file")
		})
	}
}

func prepareFreshRestoreOfAMinedTx(t *testing.T, ctx context.Context, stp *SubtreeProcessor, block *model.Block, first *bt.Tx) {
	t.Helper()

	_, err := stp.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{first.TxIDChainHash()}, utxostore.MinedBlockInfo{BlockID: 42, BlockHeight: 1234, SubtreeIdx: 0, OnLongestChain: true})
	require.NoError(t, err)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))
	require.NoError(t, stp.processCoinbaseUtxos(ctx, block))
}

func TestRestoreReorgDeletedTxsFailsWhenTheChainCheckOfASavedTxFails(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, _ := createCoinbaseChain(t, ctx, stp, block)

	prepareFreshRestoreOfAMinedTx(t, ctx, stp, block, first)
	answerChainChecks(stp, []uint32{42}, chainAnswer{err: errors.NewStorageError("injected")})

	_, err := stp.restoreReorgDeletedTxs(ctx, block)
	require.Error(t, err)
	require.Contains(t, err.Error(), "error checking whether the blocks of tx")

	exists, err := stp.subtreeStore.Exists(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.NoError(t, err)
	require.True(t, exists, "a failed restore keeps the saved file for the next retry")
}

func TestRestoreReorgDeletedTxsFailsWhenTheBatchedMarkFails(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	first, _ := createCoinbaseChain(t, ctx, stp, block)

	prepareFreshRestoreOfAMinedTx(t, ctx, stp, block, first)
	answerChainChecks(stp, []uint32{42}, chainAnswer{})

	stp.utxoStore = &faultyUtxoStore{Store: stp.utxoStore, markErr: func(bool) error { return errors.NewStorageError("injected") }}

	_, err := stp.restoreReorgDeletedTxs(ctx, block)
	require.Error(t, err)
	require.Contains(t, err.Error(), "error marking 1 recreated txs")

	exists, err := stp.subtreeStore.Exists(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.NoError(t, err)
	require.True(t, exists, "a failed restore keeps the saved file for the next retry")
}

type setLockedHonoursCtx struct {
	utxostore.Store
}

type cancelOnGetBlobStore struct {
	blob.Store
	cancel context.CancelFunc
}

func (s *cancelOnGetBlobStore) Get(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) ([]byte, error) {
	if fileType == fileformat.FileTypeReorgDeletedTxs {
		s.cancel()

		return nil, errors.NewStorageError("injected", ctx.Err())
	}

	return s.Store.Get(ctx, key, fileType, opts...)
}

func (s *setLockedHonoursCtx) SetLocked(ctx context.Context, hashes []chainhash.Hash, locked bool) error {
	if err := ctx.Err(); err != nil && !locked {
		return errors.NewStorageError("injected", err)
	}

	return s.Store.SetLocked(ctx, hashes, locked)
}

// The unlock after a failed save must still run when the reorg context is cancelled by then.
func TestRemoveCoinbaseUtxosUnlocksTheTxsWhenTheSaveFailsOnACancelledContext(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)

	first, second := createCoinbaseChain(t, ctx, stp, block)

	realStore := stp.utxoStore
	stp.utxoStore = &setLockedHonoursCtx{Store: realStore}

	cancelled, cancel := context.WithCancel(ctx)
	defer cancel()

	stp.subtreeStore = &cancelOnGetBlobStore{Store: stp.subtreeStore, cancel: cancel}

	require.Error(t, stp.removeCoinbaseUtxos(cancelled, block), "the save fails")
	require.Error(t, cancelled.Err(), "precondition: the reorg context was cancelled while the txs were saved")

	requireStoredUnlocked(t, ctx, realStore, map[string]*bt.Tx{"coinbase": block.CoinbaseTx, "first": first, "second": second})
}

type setLockedFailsOnUnlock struct {
	utxostore.Store
}

func (s *setLockedFailsOnUnlock) SetLocked(ctx context.Context, hashes []chainhash.Hash, locked bool) error {
	if !locked {
		return errors.NewStorageError("injected")
	}

	return s.Store.SetLocked(ctx, hashes, locked)
}

func TestRemoveCoinbaseUtxosReturnsTheSaveErrorWhenTheUnlockAlsoFails(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	blockHash := block.Header.Hash()

	createCoinbaseChain(t, ctx, stp, block)

	require.NoError(t, stp.subtreeStore.Set(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs, []byte{0, 9, 9}, options.WithAllowOverwrite(true)))

	stp.utxoStore = &setLockedFailsOnUnlock{Store: stp.utxoStore}

	err := stp.removeCoinbaseUtxos(ctx, block)
	require.Error(t, err)
	require.Contains(t, err.Error(), "error saving child spends")
}

func TestRemoveCoinbaseUtxosFailsWhenTheCoinbaseCannotBeDeleted(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)

	first, second := createCoinbaseChain(t, ctx, stp, block)

	realStore := stp.utxoStore
	stp.utxoStore = &deleteFailsOnce{Store: realStore, target: *block.CoinbaseTx.TxIDChainHash()}

	err := stp.removeCoinbaseUtxos(ctx, block)
	require.Error(t, err)
	require.Contains(t, err.Error(), "error deleting utxos for tx")

	for _, tx := range []*bt.Tx{first, second} {
		_, getErr := realStore.Get(ctx, tx.TxIDChainHash(), fields.Tx)
		require.ErrorIs(t, getErr, errors.ErrTxNotFound, "the children were deleted before the coinbase failed")
	}
}

// errorCapturingLogger records the error-level lines. The processors in these tests use a logger that
// fails the test on an error line, which is what a move-back that skips a tx is meant to write.
type errorCapturingLogger struct {
	ulogger.TestLogger
	mu     sync.Mutex
	errors []string
}

func (l *errorCapturingLogger) Errorf(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.errors = append(l.errors, fmt.Sprintf(format, args...))
}

func (l *errorCapturingLogger) errorLines() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]string(nil), l.errors...)
}

func containsAll(line string, parts ...string) bool {
	for _, part := range parts {
		if !strings.Contains(line, part) {
			return false
		}
	}

	return true
}

// A parent's spending data can name a child whose record is gone. The move back must skip that child
// and still save and delete every descendant the walk reaches through a record that exists, not report
// success and leave the coinbase and its other descendants in the store. A descendant reachable only
// through the missing child is not reached in the store, so its record stays. Block assembly can still
// hold the missing child and its descendants, so the move back takes them all out of the subtrees and
// marks them for removal, and leaves an unrelated tx in place.
func TestRemoveCoinbaseUtxosSkipsADescendantWhoseRecordIsGone(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	logger := &errorCapturingLogger{}
	stp.logger = logger

	require.NoError(t, stp.processCoinbaseUtxos(ctx, block))

	spendHeight := block.Height + uint32(stp.settings.ChainCfgParams.CoinbaseMaturity) //nolint:gosec // small chain constant

	// first spends the coinbase and has two outputs: gone spends the first, kept spends the second
	first := bt.NewTx()
	require.NoError(t, first.From(block.CoinbaseTx.TxIDChainHash().String(), 0, block.CoinbaseTx.Outputs[0].LockingScript.String(), block.CoinbaseTx.Outputs[0].Satoshis))
	require.NoError(t, first.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", block.CoinbaseTx.Outputs[0].Satoshis/4))
	require.NoError(t, first.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", block.CoinbaseTx.Outputs[0].Satoshis/4))
	first.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{})

	_, _, err := stp.utxoStore.SpendAndCreate(ctx, first, spendHeight)
	require.NoError(t, err)

	gone := spendingTx(t, first, 0, first.Outputs[0].Satoshis/2)
	_, _, err = stp.utxoStore.SpendAndCreate(ctx, gone, spendHeight)
	require.NoError(t, err)

	kept := spendingTx(t, first, 1, first.Outputs[1].Satoshis/2)
	_, _, err = stp.utxoStore.SpendAndCreate(ctx, kept, spendHeight)
	require.NoError(t, err)

	// only spends gone and has no other parent, grand spends only: neither is reachable in the store
	// once the record of gone is removed
	only := spendingTx(t, gone, 0, gone.Outputs[0].Satoshis/2)
	_, _, err = stp.utxoStore.SpendAndCreate(ctx, only, spendHeight)
	require.NoError(t, err)

	grand := spendingTx(t, only, 0, only.Outputs[0].Satoshis/2)
	_, _, err = stp.utxoStore.SpendAndCreate(ctx, grand, spendHeight)
	require.NoError(t, err)

	// unrelated spends a tx outside the coinbase's descendants, so the move back must leave it
	unrelatedParent := bt.NewTx()
	require.NoError(t, unrelatedParent.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000))
	unrelated := spendingTx(t, unrelatedParent, 0, 500)

	// lateSpender spends kept but no spend of it reached the store, so the walk cannot name it: only the
	// assembly's parent links show that the move back deletes its parent
	lateSpender := spendingTx(t, kept, 0, kept.Outputs[0].Satoshis/2)

	for _, tx := range []*bt.Tx{gone, only, grand, lateSpender, unrelated} {
		addToAssembly(t, stp, tx)
		require.True(t, stp.currentTxMap.Exists(*tx.TxIDChainHash()), "precondition: block assembly holds %s", tx.TxIDChainHash())
	}

	// the record of gone is removed, and the output of first that gone spent still names it
	require.NoError(t, stp.utxoStore.Delete(ctx, gone.TxIDChainHash()))

	firstMeta, err := stp.utxoStore.Get(ctx, first.TxIDChainHash(), fields.Utxos)
	require.NoError(t, err)

	stale := false

	for _, spendingData := range firstMeta.SpendingDatas {
		if spendingData != nil && spendingData.TxID.IsEqual(gone.TxIDChainHash()) {
			stale = true
		}
	}

	require.True(t, stale, "precondition: the first tx still names the missing tx as the spender of its output")

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	for name, tx := range map[string]*bt.Tx{"coinbase": block.CoinbaseTx, "first": first, "kept": kept} {
		_, getErr := stp.utxoStore.Get(ctx, tx.TxIDChainHash())
		require.ErrorIs(t, getErr, errors.ErrTxNotFound, "%s must be deleted by the move back", name)

		require.True(t, stp.removeMap.Exists(*tx.TxIDChainHash()) || tx == block.CoinbaseTx, "%s must be in the remove map", name)
	}

	require.False(t, stp.currentTxMap.Exists(*gone.TxIDChainHash()), "the missing tx must be taken out of block assembly")
	require.True(t, stp.removeMap.Exists(*gone.TxIDChainHash()), "the missing tx must be in the remove map")

	foundIndex, _, _ := stp.locateTxInSubtrees(*gone.TxIDChainHash())
	require.Equal(t, -1, foundIndex, "the missing tx must not be in any subtree")

	for name, tx := range map[string]*bt.Tx{"only": only, "grand": grand} {
		require.False(t, stp.currentTxMap.Exists(*tx.TxIDChainHash()), "%s descends from the missing tx and must be taken out of block assembly", name)
		require.True(t, stp.removeMap.Exists(*tx.TxIDChainHash()), "%s must be in the remove map", name)

		foundIndex, _, _ = stp.locateTxInSubtrees(*tx.TxIDChainHash())
		require.Equal(t, -1, foundIndex, "%s must not be in any subtree", name)

		// the walk cannot reach it in the store, so its record stays
		_, getErr := stp.utxoStore.Get(ctx, tx.TxIDChainHash())
		require.NoError(t, getErr, "the record of %s is not reached by the walk", name)
	}

	require.False(t, stp.currentTxMap.Exists(*lateSpender.TxIDChainHash()), "a spender of a saved tx must not stay in block assembly with its parent deleted")
	require.True(t, stp.removeMap.Exists(*lateSpender.TxIDChainHash()), "the spender of a saved tx must be in the remove map")

	foundIndex, _, _ = stp.locateTxInSubtrees(*lateSpender.TxIDChainHash())
	require.Equal(t, -1, foundIndex, "the spender of a saved tx must not be in any subtree")

	require.True(t, stp.currentTxMap.Exists(*unrelated.TxIDChainHash()), "an unrelated tx stays in block assembly")
	require.False(t, stp.removeMap.Exists(*unrelated.TxIDChainHash()), "an unrelated tx is not marked for removal")

	foundIndex, _, _ = stp.locateTxInSubtrees(*unrelated.TxIDChainHash())
	require.GreaterOrEqual(t, foundIndex, 0, "an unrelated tx stays in the subtrees")

	saved, err := stp.readReorgDeletedTxs(ctx, block.Header.Hash())
	require.NoError(t, err)

	savedHashes := make(map[chainhash.Hash]struct{}, len(saved))
	for _, entry := range saved {
		savedHashes[*entry.tx.TxIDChainHash()] = struct{}{}
	}

	require.Len(t, savedHashes, 2, "the surviving descendants are saved, the missing one is not")
	require.Contains(t, savedHashes, *first.TxIDChainHash())
	require.Contains(t, savedHashes, *kept.TxIDChainHash())

	skipLines := 0

	for _, line := range logger.errorLines() {
		if containsAll(line, "skipping tx", gone.TxIDChainHash().String(), block.CoinbaseTx.TxIDChainHash().String()) {
			skipLines++
		}
	}

	require.Equal(t, 1, skipLines, "the missing descendant is named once in an error line: %v", logger.errorLines())
}

// When the coinbase itself is not in the store there is nothing to walk from, so the move back has
// nothing to do and is not an error.
func TestRemoveCoinbaseUtxosWithAnAbsentCoinbaseDoesNothing(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	logger := &errorCapturingLogger{}
	stp.logger = logger

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))
	require.Empty(t, logger.errorLines())

	blockHash := block.Header.Hash()
	_, err := stp.subtreeStore.Get(ctx, blockHash[:], fileformat.FileTypeReorgDeletedTxs)
	require.ErrorIs(t, err, errors.ErrNotFound, "nothing is saved")
}

// A tx the walk locked can vanish before it is read back for the save. It cannot be saved, and failing
// would gain nothing: a retry would skip the record as missing, so the tx would still be absent from the
// file. The save goes on without it, and says so.
func TestKeepReorgDeletedTxsCountsATxThatVanishedAfterItWasLocked(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)
	logger := &errorCapturingLogger{}
	stp.logger = logger

	first, second := createCoinbaseChain(t, ctx, stp, block)
	blockHash := block.Header.Hash()

	before := testutil.ToFloat64(prometheusReorgDeletedTxsVanished)

	// second vanishes between the lock and the read, first is still there
	require.NoError(t, stp.utxoStore.Delete(ctx, second.TxIDChainHash()))

	kept, err := stp.keepReorgDeletedTxs(ctx, block, []chainhash.Hash{*first.TxIDChainHash(), *second.TxIDChainHash()})
	require.NoError(t, err, "a vanished tx must not fail the save")
	require.Equal(t, []chainhash.Hash{*first.TxIDChainHash()}, kept)

	require.Equal(t, before+1, testutil.ToFloat64(prometheusReorgDeletedTxsVanished))

	vanishedLines := 0

	for _, line := range logger.errorLines() {
		if containsAll(line, "vanished", second.TxIDChainHash().String(), block.String()) {
			vanishedLines++
		}
	}

	require.Equal(t, 1, vanishedLines, "the vanished tx is named once in an error line: %v", logger.errorLines())

	saved, err := stp.readReorgDeletedTxs(ctx, blockHash)
	require.NoError(t, err)
	require.Len(t, saved, 1)

	// a tx with a copy in the saved file is not vanished: the copy is kept, and nothing is counted
	_, err = stp.keepReorgDeletedTxs(ctx, block, []chainhash.Hash{*first.TxIDChainHash()})
	require.NoError(t, err)
	require.NoError(t, stp.utxoStore.Delete(ctx, first.TxIDChainHash()))

	kept, err = stp.keepReorgDeletedTxs(ctx, block, []chainhash.Hash{*first.TxIDChainHash()})
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{*first.TxIDChainHash()}, kept)
	require.Equal(t, before+1, testutil.ToFloat64(prometheusReorgDeletedTxsVanished), "a tx with a saved copy is not counted")
}

// vanishOnSaveRead deletes the target record just before the move back reads it back for the save,
// so it is gone after the walk locked it and before keepReorgDeletedTxs reads its tx.
type vanishOnSaveRead struct {
	utxostore.Store
	target chainhash.Hash
}

func (s *vanishOnSaveRead) Get(ctx context.Context, hash *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	if hash.Equal(s.target) && slices.Contains(f, fields.Tx) {
		if err := s.Store.Delete(ctx, hash); err != nil && !errors.Is(err, errors.ErrTxNotFound) {
			return nil, err
		}
	}

	return s.Store.Get(ctx, hash, f...)
}

// A vanished direct child of the coinbase has no saved ancestor, so only the vanished arm of the move
// back can take it out of block assembly: the cascade from the saved txs never reaches it.
func TestRemoveCoinbaseUtxosTakesAVanishedChildOfTheCoinbaseOutOfBlockAssembly(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)

	first, second := createCoinbaseChain(t, ctx, stp, block)

	for _, tx := range []*bt.Tx{first, second} {
		addToAssembly(t, stp, tx)
		require.True(t, stp.currentTxMap.Exists(*tx.TxIDChainHash()), "precondition: block assembly holds %s", tx.TxIDChainHash())
	}

	before := testutil.ToFloat64(prometheusReorgDeletedTxsVanished)

	stp.utxoStore = &vanishOnSaveRead{Store: stp.utxoStore, target: *first.TxIDChainHash()}

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	require.Equal(t, before+1, testutil.ToFloat64(prometheusReorgDeletedTxsVanished), "precondition: first vanished after the lock")

	saved, err := stp.readReorgDeletedTxs(ctx, block.Header.Hash())
	require.NoError(t, err)
	require.Len(t, saved, 1, "precondition: only second is saved")
	require.True(t, saved[0].tx.TxIDChainHash().IsEqual(second.TxIDChainHash()), "precondition: only second is saved")

	for name, tx := range map[string]*bt.Tx{"first": first, "second": second} {
		require.False(t, stp.currentTxMap.Exists(*tx.TxIDChainHash()), "%s must be taken out of block assembly", name)
		require.True(t, stp.removeMap.Exists(*tx.TxIDChainHash()), "%s must be in the remove map", name)

		foundIndex, _, _ := stp.locateTxInSubtrees(*tx.TxIDChainHash())
		require.Equal(t, -1, foundIndex, "%s must not be in any subtree", name)
	}
}

// A tx the walk locked that vanishes before the save is not in the saved file and has no record to
// delete, but block assembly can still hold it and its descendants. The move back takes them out of
// the subtrees and marks them for removal, as it does for a missing tx.
func TestRemoveCoinbaseUtxosTakesAVanishedTxOutOfBlockAssembly(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)

	first, second := createCoinbaseChain(t, ctx, stp, block)

	// third spends second and is only in block assembly, so the walk never reaches it
	third := spendingTx(t, second, 0, second.Outputs[0].Satoshis/2)

	for _, tx := range []*bt.Tx{first, second, third} {
		addToAssembly(t, stp, tx)
		require.True(t, stp.currentTxMap.Exists(*tx.TxIDChainHash()), "precondition: block assembly holds %s", tx.TxIDChainHash())
	}

	before := testutil.ToFloat64(prometheusReorgDeletedTxsVanished)

	stp.utxoStore = &vanishOnSaveRead{Store: stp.utxoStore, target: *second.TxIDChainHash()}

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	require.Equal(t, before+1, testutil.ToFloat64(prometheusReorgDeletedTxsVanished), "precondition: second vanished after the lock")

	for name, tx := range map[string]*bt.Tx{"first": first, "second": second, "third": third} {
		require.False(t, stp.currentTxMap.Exists(*tx.TxIDChainHash()), "%s must be taken out of block assembly", name)
		require.True(t, stp.removeMap.Exists(*tx.TxIDChainHash()), "%s must be in the remove map", name)

		foundIndex, _, _ := stp.locateTxInSubtrees(*tx.TxIDChainHash())
		require.Equal(t, -1, foundIndex, "%s must not be in any subtree", name)
	}
}

// callerRecorder remembers the caller each SpendAndCreate names, by transaction, then forwards it.
type callerRecorder struct {
	utxostore.Store

	mu      sync.Mutex
	callers map[chainhash.Hash][]utxostore.Caller
}

func (r *callerRecorder) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32,
	opts ...utxostore.CreateOption) (*meta.Data, []*utxostore.Spend, error) {
	options := &utxostore.CreateOptions{}
	for _, opt := range opts {
		opt(options)
	}

	r.mu.Lock()
	r.callers[*tx.TxIDChainHash()] = append(r.callers[*tx.TxIDChainHash()], options.Caller)
	r.mu.Unlock()

	return r.Store.SpendAndCreate(ctx, tx, blockHeight, opts...)
}

// Block assembly names itself on the creates it makes, the coinbase and the transactions a reorg
// re-creates, so a lane position either of them burns is counted under block_assembly.
func TestBlockAssemblyCreatesNameBlockAssembly(t *testing.T) {
	ctx := context.Background()
	stp, block := newMoveForwardCommitBoundaryProcessor(t)

	first, second := createCoinbaseChain(t, ctx, stp, block)

	require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

	recorder := &callerRecorder{Store: stp.utxoStore, callers: map[chainhash.Hash][]utxostore.Caller{}}
	stp.utxoStore = recorder

	_, _, err := stp.moveForwardBlock(ctx, block, true, map[chainhash.Hash]struct{}{}, false, true)
	require.NoError(t, err)

	for name, tx := range map[string]*bt.Tx{"coinbase": block.CoinbaseTx, "first": first, "second": second} {
		callers := recorder.callers[*tx.TxIDChainHash()]
		require.NotEmpty(t, callers, "%s was created by the move forward", name)

		for _, c := range callers {
			require.Equal(t, utxostore.CallerBlockAssembly, c, name)
		}
	}
}

// lanePositionAnsweringStore answers a read of fields.LanePosition with the position it is given
// for a tx, as utxoset and Aerospike do for a record created at utxostore_laneMigration shadow.
type lanePositionAnsweringStore struct {
	utxostore.Store
	positions map[chainhash.Hash]uint64
}

func (s *lanePositionAnsweringStore) BatchDecorate(ctx context.Context, items []*utxostore.UnresolvedMetaData, fieldNames ...fields.FieldName) error {
	if err := s.Store.BatchDecorate(ctx, items, fieldNames...); err != nil {
		return err
	}

	for _, f := range fieldNames {
		if f != fields.LanePosition {
			continue
		}

		for _, item := range items {
			if item.Data != nil {
				item.Data.LanePosition = s.positions[item.Hash]
			}
		}
	}

	return nil
}

// At shadow, a restored tx that goes back into block assembly takes the lane position its
// recreated record holds with it. Under strict lane input a record without one fails the requeue
// and asks for a reset.
func TestApplyCoinbaseUtxosRequeuesARestoredTxWithItsLanePosition(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		strict   bool
		position uint64
		wantErr  bool
	}{
		{name: "shadow", position: lane.Pack(13, 900)},
		{name: "shadow, record without a position", position: lane.None},
		{name: "strict", strict: true, position: lane.Pack(13, 900)},
		{name: "strict, record without a position", strict: true, position: lane.None, wantErr: true},
		{name: "strict, record with the checkpoint marker", strict: true, position: lane.CheckpointSpender, wantErr: true},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			stp, block := newMoveForwardCommitBoundaryProcessor(t)
			stp.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			stp.settings.UtxoStore.SetLaneConversionFinished(c.strict)

			first, second := createCoinbaseChain(t, ctx, stp, block)
			addToAssembly(t, stp, first)

			require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

			stp.utxoStore = &lanePositionAnsweringStore{Store: stp.utxoStore, positions: map[chainhash.Hash]uint64{
				*first.TxIDChainHash():  c.position,
				*second.TxIDChainHash(): lane.Pack(13, 901),
			}}

			err := stp.applyCoinbaseUtxos(ctx, block, true, true)

			// a failed requeue asks for the reset whose reload puts the restored txs back
			require.Equal(t, c.wantErr, stp.TakeDrainResetRequested(), "reset requested")
			require.False(t, stp.TakeResetRequested(), "not a storage-triggered reset")

			if c.wantErr {
				require.ErrorContains(t, err, first.TxIDChainHash().String())
				require.False(t, stp.currentTxMap.Exists(*first.TxIDChainHash()), "not requeued without its position")

				return
			}

			require.NoError(t, err)
			require.True(t, stp.currentTxMap.Exists(*first.TxIDChainHash()))
			require.Equal(t, c.position, stp.currentTxMap.Position(*first.TxIDChainHash()))
		})
	}
}

// countingLaneSource hands out positions 1, 2, 3 and so on in lane 3, as a validator's lease would.
type countingLaneSource struct{ taken uint64 }

func (s *countingLaneSource) Next(context.Context) (uint64, error) {
	s.taken++

	return lane.Pack(3, s.taken), nil
}

// A reorg's move back and forward gives a coinbase and its children back the positions their rows
// list, taking none from the lease; at off, or for block ID 0's coinbase, nothing changes from
// before the coinbase lane.
func TestReorgGivesBackTheLanePositionsTheRowsList(t *testing.T) {
	shadow, off, lanes := settings.LaneMigrationShadow, settings.LaneMigrationOff, settings.LaneMigrationLanes
	cb, none := lane.CoinbasePosition(42), lane.None

	cases := []struct {
		name string
		// create, back and forward are the lane setting when the chain is created, moved back and
		// moved forward again.
		create, back, forward settings.LaneMigration
		blockID               uint32
		apply                 bool
		// oldCoinbase, when set, is the position of a coinbase record stored before the coinbase lane.
		oldCoinbase   uint64
		before, after []uint64
		// only, when set, is the one store the case runs on.
		only string
	}{
		{name: "lanes", create: lanes, back: lanes, forward: lanes, blockID: 42, only: "utxoset",
			before: []uint64{cb, lane.Pack(3, 1), lane.Pack(3, 2)}, after: []uint64{cb, lane.Pack(3, 1), lane.Pack(3, 2)}},
		{name: "shadow", create: shadow, back: shadow, forward: shadow, blockID: 42,
			before: []uint64{cb, lane.Pack(3, 1), lane.Pack(3, 2)}, after: []uint64{cb, lane.Pack(3, 1), lane.Pack(3, 2)}},
		{name: "shadow, reorg apply", create: shadow, back: shadow, forward: shadow, blockID: 42, apply: true,
			before: []uint64{cb, lane.Pack(3, 1), lane.Pack(3, 2)}, after: []uint64{cb, lane.Pack(3, 1), lane.Pack(3, 2)}},
		{name: "shadow, block ID 0", create: shadow, back: shadow, forward: shadow,
			before: []uint64{lane.Pack(3, 1), lane.Pack(3, 2), lane.Pack(3, 3)}, after: []uint64{lane.Pack(3, 4), lane.Pack(3, 2), lane.Pack(3, 3)}},
		{name: "off", create: off, back: off, forward: off, blockID: 42,
			before: []uint64{none, none, none}, after: []uint64{none, none, none}},
		{name: "created at off, reorged at shadow", create: off, back: shadow, forward: shadow, blockID: 42,
			before: []uint64{none, none, none}, after: []uint64{cb, lane.Pack(3, 1), lane.Pack(3, 2)}},
		{name: "saved at shadow, moved forward at off", create: shadow, back: shadow, forward: off, blockID: 42,
			before: []uint64{cb, lane.Pack(3, 1), lane.Pack(3, 2)}, after: []uint64{none, none, none}},
		{name: "a coinbase stored before the coinbase lane keeps its position until a reorg recreates it", create: shadow, back: shadow, forward: shadow, blockID: 42,
			oldCoinbase: lane.Pack(3, 900),
			before:      []uint64{lane.Pack(3, 900), lane.Pack(3, 1), lane.Pack(3, 2)}, after: []uint64{cb, lane.Pack(3, 1), lane.Pack(3, 2)}},
	}

	for _, store := range reorgLaneStores(t) {
		for _, c := range cases {
			if c.only != "" && c.only != store.name {
				continue
			}

			t.Run(store.name+"/"+c.name, func(t *testing.T) {
				ctx := context.Background()

				tSettings := test.CreateBaseTestSettings(t)
				if store.name == "utxoset" {
					// The store reads the setting once, when it opens, to turn lane positions on.
					tSettings.UtxoStore.LaneMigration = c.create
				}

				stp, block := newMoveForwardCommitBoundaryProcessor(t, commitBoundaryStore{settings: tSettings, store: store.open(t, tSettings)})
				block.ID = c.blockID

				taker, ok := utxostore.As[utxostore.LanePositionTaker](stp.utxoStore)
				require.True(t, ok)

				source := &countingLaneSource{}

				// A store at shadow takes positions from its lease; one at off has no source.
				setMode := func(mode settings.LaneMigration) {
					stp.settings.UtxoStore.LaneMigration = mode

					if mode.Stamps() {
						taker.SetLanePositionSource(source)
					} else {
						taker.SetLanePositionSource(nil)
					}
				}

				txs := make([]*bt.Tx, 0, 3)
				txs = append(txs, block.CoinbaseTx)
				positions := func() []uint64 {
					out := make([]uint64, len(txs))

					for i, tx := range txs {
						md, err := stp.utxoStore.Get(ctx, tx.TxIDChainHash(), fields.LanePosition)
						require.NoError(t, err)

						out[i] = md.LanePosition
					}

					return out
				}

				setMode(c.create)

				if c.oldCoinbase != lane.None {
					_, _, err := stp.utxoStore.SpendAndCreate(ctx, block.CoinbaseTx, block.Height, utxostore.WithCreateOnly(),
						utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: block.ID, BlockHeight: block.Height}),
						utxostore.WithCaller(utxostore.CallerBlockAssembly), utxostore.WithLanePosition(c.oldCoinbase))
					require.NoError(t, err)
				}

				first, second := createCoinbaseChain(t, ctx, stp, block)
				txs = append(txs, first, second)

				require.Equal(t, c.before, positions())

				setMode(c.back)

				noID := coinbasesWithoutBlockID(t)

				require.NoError(t, stp.removeCoinbaseUtxos(ctx, block))

				setMode(c.forward)

				if c.apply {
					require.NoError(t, stp.applyCoinbaseUtxos(ctx, block, false, true))
				} else {
					_, _, err := stp.moveForwardBlock(ctx, block, true, map[chainhash.Hash]struct{}{}, false, true)
					require.NoError(t, err)
				}

				requireRecreatedChain(t, ctx, stp, first, second)
				require.Equal(t, c.after, positions())

				wantNoID := noID
				if c.blockID == 0 && c.forward.Stamps() {
					wantNoID++
				}

				require.Equal(t, wantNoID, coinbasesWithoutBlockID(t), "a coinbase recreated with block ID 0 is counted")
			})
		}
	}
}

// reorgLaneStore opens a fresh UTXO store of one kind, with the given settings.
type reorgLaneStore struct {
	name string
	open func(t *testing.T, tSettings *settings.Settings) utxostore.Store
}

// reorgLaneStores are SQLite, Aerospike, each Aerospike case on its own set of one container, and
// utxoset, each case on its own database with the lane columns installed.
func reorgLaneStores(t *testing.T) []reorgLaneStore {
	t.Helper()

	var (
		aerospikeOnce sync.Once
		aerospikeURL  *url.URL
		aerospikeErr  error
		aerospikeSets int
		stopAerospike func() error
	)

	t.Cleanup(func() {
		if stopAerospike != nil {
			_ = stopAerospike()
		}
	})

	return []reorgLaneStore{
		{name: "sqlite", open: func(t *testing.T, tSettings *settings.Settings) utxostore.Store {
			u, err := url.Parse("sqlitememory:///test")
			require.NoError(t, err)

			s, err := sql.New(context.Background(), ulogger.TestLogger{}, tSettings, u)
			require.NoError(t, err)

			return s
		}},
		{name: "aerospike", open: func(t *testing.T, tSettings *settings.Settings) utxostore.Store {
			aerospikeOnce.Do(func() {
				var raw string

				raw, stopAerospike, aerospikeErr = testAerospike.InitAerospikeContainer()
				if aerospikeErr == nil {
					aerospikeURL, aerospikeErr = url.Parse(raw)
				}
			})

			test.SkipIfContainerUnavailable(t, aerospikeErr)
			require.NoError(t, aerospikeErr)

			aerospikeSets++

			u := *aerospikeURL
			q := u.Query()
			q.Set("set", fmt.Sprintf("reorglane%d", aerospikeSets))
			u.RawQuery = q.Encode()

			var (
				s   *utxoaerospike.Store
				err error
			)

			// The namespace can refuse writes for a few seconds after the port opens.
			require.Eventually(t, func() bool {
				s, err = utxoaerospike.New(t.Context(), ulogger.TestLogger{}, tSettings, &u)

				return err == nil
			}, time.Minute, 250*time.Millisecond, "open the aerospike store: %v", err)

			s.SetExternalStore(blob_memory.New())

			return s
		}},
		{name: "utxoset", open: func(t *testing.T, tSettings *settings.Settings) utxostore.Store {
			// New refuses lanes on utxoset, so a lanes store opens at shadow, which turns lane positions
			// on in the store, and the setting moves to lanes afterwards. The lane schema is installed and
			// the store reopened so that it finds every column.
			lanes := tSettings.UtxoStore.LaneMigration.StopsMinedWrites()
			if lanes {
				tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			}

			dsn, cleanup, err := tpostgres.SetupTestPostgresContainer()
			test.SkipIfContainerUnavailable(t, err)
			require.NoError(t, err)
			t.Cleanup(func() { _ = cleanup() })

			u, err := url.Parse(dsn)
			require.NoError(t, err)

			s, err := utxoset.New(context.Background(), ulogger.TestLogger{}, tSettings, u)
			require.NoError(t, err)
			require.NoError(t, s.PrepareLaneSchema(context.Background()))
			require.NoError(t, s.Close(context.Background()))

			// The store finds the lane columns as it opens.
			s, err = utxoset.New(context.Background(), ulogger.TestLogger{}, tSettings, u)
			require.NoError(t, err)
			t.Cleanup(func() { _ = s.Close(context.Background()) })

			if lanes {
				tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
				requireLanePositions(t, s)
			}

			return s
		}},
	}
}

// requireLanePositions creates and deletes one transaction to require that s records a lane position.
// The unmined iterator reads it only from a store opened at shadow or later.
func requireLanePositions(t *testing.T, s *utxoset.Store) {
	t.Helper()

	ctx := context.Background()
	s.SetLanePositionSource(&countingLaneSource{})

	defer s.SetLanePositionSource(nil)

	probe := bt.NewTx()
	require.NoError(t, probe.From("0000000000000000000000000000000000000000000000000000000000000001", 0, "51", 2))
	probe.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x51})
	require.NoError(t, probe.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))
	_, _, err := s.SpendAndCreate(ctx, probe, 1, utxostore.WithCreateOnly())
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

// coinbasesWithoutBlockID reads block assembly's teranode_lane_coinbase_without_block_id_total.
func coinbasesWithoutBlockID(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != "teranode_lane_coinbase_without_block_id_total" {
			continue
		}

		for _, m := range family.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "service" && l.GetValue() == "blockassembly" {
					return m.GetCounter().GetValue()
				}
			}
		}
	}

	return 0
}
