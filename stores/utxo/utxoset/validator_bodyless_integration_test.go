package utxoset

import (
	"context"
	"net/url"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/validator"
	bcsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/kafka"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// TestValidatorFillsBodylessParentFromUTXOTable is the one cross-package proof in this
// change: everything else exercising getUtxoBlockHeightAndExtendForParentTx's UTXO-table
// fallback (services/validator package) does so against utxo.MockUtxostore, asserting only
// that the validator calls PreviousOutputsDecorate correctly. This test instead runs a REAL
// *validator.Validator against a REAL *utxoset.Store backed by the Postgres testcontainer
// (see main_test.go), so the thing actually asserted is that this store's own
// BatchPreviousOutputsDecorate SQL (decorate.go) — not a mock standing in for it — is what
// makes an honest spend of a body-less parent validate end to end: signature check, value
// conservation, and all.
//
// The parent is mined below the store's checkpoint floor with
// utxostore_skipTxBodyBelowCheckpoint on, so s.Get answers Tx: nil for it, exactly as it does
// on mainnet below the real 945,000 checkpoint — the case this whole change exists for.
func TestValidatorFillsBodylessParentFromUTXOTable(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newCheckpointStore(t, true)

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("utxoset bodyless UTXO-table fallback test key32"))

	parent := transactions.Create(t,
		transactions.WithCoinbaseData(1, "/utxoset bodyless fallback/"),
		transactions.WithP2PKHOutputs(1, 50e8, publicKey),
	)

	// parentHeight leaves 150 blocks of headroom below checkpointFloor: enough for the
	// store's own (default, 100-block) coinbase maturity rule to clear by spendHeight,
	// while parentHeight itself stays comfortably at-or-below the checkpoint so the
	// body is skipped (see newCheckpointStore / tx_body_checkpoint_test.go).
	const parentHeight = checkpointFloor - 150
	const spendHeight = parentHeight + 101

	require.NoError(t, s.SetBlockHeight(spendHeight-1))
	require.NoError(t, s.SetMedianBlockTime(1_700_000_000))

	_, err := s.Create(ctx, parent, parentHeight,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: parentHeight, OnLongestChain: true}))
	require.NoError(t, err)
	require.Equal(t, 0, bodyRows(t, s, ctx, parent),
		"the parent must be body-less for this test to actually exercise the UTXO-table fallback")

	child := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(parent, 0),
		transactions.WithP2PKHOutputs(1, 1000),
		transactions.WithChangeOutput(),
	)

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	v, err := validator.New(ctx, logger, tSettings, s,
		kafka.NewKafkaAsyncProducerMock(), kafka.NewKafkaAsyncProducerMock(), kafka.NewKafkaAsyncProducerMock(),
		nil, nil)
	require.NoError(t, err)

	_, err = v.ValidateWithOptions(ctx, child, spendHeight, &validator.Options{AddTXToBlockAssembly: false})
	require.NoError(t, err, "an honest spend of a body-less parent must validate via the real store's UTXO-table fallback")
}

// resubmitChain is a real sqlitememory blockchain of count blocks on genesis, so the validator's
// DAH grace asks a real store whether a record's block is on the current chain.
type resubmitChain struct {
	client blockchain.ClientI
	ids    map[uint32]uint32 // height -> block id
}

func newResubmitChain(t *testing.T, count int) *resubmitChain {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)

	store, err := bcsql.New(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	client, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, store, nil, nil)
	require.NoError(t, err)

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	tree, err := subtree.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, tree.AddNode(*coinbase.TxIDChainHash(), 0, 0))

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	c := &resubmitChain{client: client, ids: map[uint32]uint32{}}
	parent := tSettings.ChainCfgParams.GenesisHash

	for i := range count {
		block := &model.Block{
			Header: &model.BlockHeader{
				Version:        1,
				Timestamp:      1231469665 + uint32(i), //nolint:gosec // small test counts
				Nonce:          2573394689,
				HashPrevBlock:  parent,
				HashMerkleRoot: tree.RootHash(),
				Bits:           *nBits,
			},
			CoinbaseTx:       coinbase,
			TransactionCount: 1,
			Subtrees:         []*chainhash.Hash{tree.RootHash()},
		}

		id, height, err := store.StoreBlock(context.Background(), block, "")
		require.NoError(t, err)

		c.ids[height] = uint32(id) //nolint:gosec // sqlitememory ids are small
		parent = block.Hash()
	}

	return c
}

// resubmitTxs is a parent and a signed child spending its only output.
func resubmitTxs(t *testing.T) (parent, child *bt.Tx) {
	t.Helper()

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("utxoset resubmitted mined tx test key 32b"))

	funding := transactions.Create(t,
		transactions.WithCoinbaseData(1, "/utxoset resubmit/"),
		transactions.WithP2PKHOutputs(1, 50e8, publicKey),
	)
	parent = transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(funding, 0),
		transactions.WithP2PKHOutputs(1, 49e8, publicKey),
	)
	child = transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(parent, 0),
		transactions.WithP2PKHOutputs(1, 1000),
		transactions.WithChangeOutput(),
	)

	return parent, child
}

func newResubmitValidator(t *testing.T, ctx context.Context, s *Store, chain *resubmitChain) validator.Interface {
	t.Helper()

	v, err := validator.New(ctx, ulogger.NewErrorTestLogger(t), test.CreateBaseTestSettings(t), s,
		kafka.NewKafkaAsyncProducerMock(), kafka.NewKafkaAsyncProducerMock(), kafka.NewKafkaAsyncProducerMock(),
		nil, chain.client)
	require.NoError(t, err)

	return v
}

// A tx mined long ago is resubmitted after its parent is pruned and its containment partition has
// dropped. The store answers it from its live UTXO, with a block and no inputs, and the validator
// must answer it as already mined rather than as missing its parent.
func TestValidatorAnswersAResubmittedMinedTxFromItsLiveUTXOs(t *testing.T) {
	parallelOnOwnDatabase(t)

	s, ctx := newUncheckpointedStore(t)
	chain := newResubmitChain(t, 30)

	const parentHeight, childHeight = 10, 20

	require.NoError(t, s.SetBlockHeight(childHeight-1))
	require.NoError(t, s.SetMedianBlockTime(1_700_000_000))

	parent, child := resubmitTxs(t)

	_, err := s.Create(ctx, parent, parentHeight, utxo.WithMinedBlockInfo(
		utxo.MinedBlockInfo{BlockID: chain.ids[parentHeight], BlockHeight: parentHeight, OnLongestChain: true}))
	require.NoError(t, err)

	v := newResubmitValidator(t, ctx, s, chain)

	// The child arrives the ordinary way, spending its parent, and is then mined.
	_, err = v.ValidateWithOptions(ctx, child, childHeight, &validator.Options{AddTXToBlockAssembly: false})
	require.NoError(t, err)

	_, err = s.SetMinedMulti(ctx, hashes(child), utxo.MinedBlockInfo{
		BlockID: chain.ids[childHeight], BlockHeight: childHeight, OnLongestChain: true})
	require.NoError(t, err)

	// The stamp writes the child's block onto its UTXO and the partition drops; the journal row
	// of the parent's spend goes with its leaf.
	require.Equal(t, 1, retireWindows(t, s, ctx, 0, map[uint32]uint32{
		parentHeight: chain.ids[parentHeight], childHeight: chain.ids[childHeight]}))
	_, err = s.dropSpendJournalPartitionsBelow(ctx, 100_000)
	require.NoError(t, err)

	_, err = s.Get(ctx, parent.TxIDChainHash())
	require.ErrorIs(t, err, errors.ErrTxNotFound, "precondition: the parent is fully spent and pruned")

	record := &meta.Data{}
	require.NoError(t, s.GetMeta(ctx, child.TxIDChainHash(), record))
	require.Equal(t, []uint32{chain.ids[childHeight]}, record.BlockIDs)
	require.Equal(t, []uint32{childHeight}, record.BlockHeights)
	require.Empty(t, record.TxInpoints.ParentTxHashes, "precondition: the record is answered from the live UTXO, without inputs")

	got, err := v.ValidateWithOptions(ctx, child, s.GetBlockHeight()+1, &validator.Options{AddTXToBlockAssembly: false})
	require.NoError(t, err, "a resubmitted tx the store holds as mined on the current chain is already mined, not missing its parent")
	require.Equal(t, []uint32{chain.ids[childHeight]}, got.BlockIDs)
}

// A snapshot record names a block the snapshot chose, not the tx's own, and must not answer the
// tx as mined. A seedimport record of a tx mined in the seed block names its real block at its
// real height, so it does.
func TestValidatorOnASnapshotRecordForAResubmittedTx(t *testing.T) {
	const seedHeight = 25

	for _, tc := range []struct {
		name        string
		blockID     func(*resubmitChain) uint32
		minedHeight uint32
		blessed     bool
	}{
		// cmd/seedimport: the seed block's id, with the height the tx was mined at.
		{"seedimport, mined below the seed block", func(c *resubmitChain) uint32 { return c.ids[seedHeight] }, 20, false},
		{"seedimport, mined in the seed block", func(c *resubmitChain) uint32 { return c.ids[seedHeight] }, seedHeight, true},
		// cmd/seeder: block id 0.
		{"seeder", func(*resubmitChain) uint32 { return 0 }, 20, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parallelOnOwnDatabase(t)

			base, ctx := newUncheckpointedStore(t)
			s := openPeerStore(t, base, func(q url.Values) { q.Set("seeding", "true") })
			chain := newResubmitChain(t, 30)

			require.NoError(t, s.SetBlockHeight(seedHeight))
			require.NoError(t, s.SetMedianBlockTime(1_700_000_000))

			_, child := resubmitTxs(t)
			txid := *child.TxIDChainHash()

			// The snapshot's outputs-only rebuild, filed under the real txid, as the seed tools write it.
			rebuilt := bt.NewTx()
			rebuilt.Outputs = child.Clone().Outputs

			_, _, err := s.SpendAndCreate(ctx, rebuilt, tc.minedHeight,
				utxo.WithCreateOnly(),
				utxo.WithTXID(&txid),
				utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: tc.blockID(chain), BlockHeight: tc.minedHeight, OnLongestChain: true}),
			)
			require.NoError(t, err)

			v := newResubmitValidator(t, ctx, s, chain)

			_, err = v.ValidateWithOptions(ctx, child, seedHeight+1, &validator.Options{AddTXToBlockAssembly: false})
			if tc.blessed {
				require.NoError(t, err)

				return
			}

			require.ErrorIs(t, err, errors.ErrTxMissingParent, "a snapshot record must not be answered as mined")
		})
	}
}
