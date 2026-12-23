package validator

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// TestCheckStoredTxAtHeight pins the checks a block runs on a tx another block already stored:
// the ones whose verdict depends on the block's height. It writes nothing.
func TestCheckStoredTxAtHeight(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	maturity := uint32(tSettings.ChainCfgParams.CoinbaseMaturity)
	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("CHECK_STORED_TX_AT_HEIGHT_KEY!!!"))

	const coinbaseHeight = 200

	coinbase := transactions.Create(t,
		transactions.WithCoinbaseData(coinbaseHeight, "/check stored tx at height/"),
		transactions.WithP2PKHOutputs(1, 100_000, publicKey),
	)
	tx := transactions.Create(t,
		transactions.WithPrivateKey(privateKey),
		transactions.WithInput(coinbase, 0, privateKey),
		transactions.WithP2PKHOutputs(1, 90_000, publicKey),
	)

	blockOptions := func(parentMTP uint32) *Options {
		return ProcessOptions(WithSkipPolicyChecks(true), WithCreateConflicting(true), WithCandidateParentMedianTime(parentMTP), WithCandidateBlockTime(parentMTP))
	}

	mtp := uint32(time.Now().Unix()) //nolint:gosec

	t.Run("the coinbase maturity boundary is the store's", func(t *testing.T) {
		ctx := t.Context()
		utxoStore := newStoredAtHeightStore(t, tSettings, minedAt{tx: coinbase, height: coinbaseHeight})

		parents := []InputParent{{IsCoinbase: true, Height: coinbaseHeight}}

		immature := coinbaseHeight + maturity - 1
		_, err := utxoStore.Spend(ctx, tx, immature)
		require.True(t, errors.Is(err, errors.ErrTxCoinbaseImmature), "the store refuses the spend at %d: %v", immature, err)

		err = CheckStoredTxAtHeight(tx, parents, immature, tSettings, blockOptions(mtp))
		require.True(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
		require.True(t, errors.Is(err, errors.ErrTxCoinbaseImmature), "%v", err)

		mature := coinbaseHeight + maturity
		require.NoError(t, CheckStoredTxAtHeight(tx, parents, mature, tSettings, blockOptions(mtp)))

		_, err = utxoStore.Spend(ctx, tx, mature)
		require.NoError(t, err, "the store allows the spend at %d", mature)
	})

	t.Run("a non-coinbase parent has no maturity", func(t *testing.T) {
		require.NoError(t, CheckStoredTxAtHeight(tx, []InputParent{{Height: coinbaseHeight}}, coinbaseHeight, tSettings, blockOptions(mtp)))
	})

	t.Run("a tx not final at the block's height is invalid", func(t *testing.T) {
		height := coinbaseHeight + maturity

		nonFinal := tx.Clone()
		nonFinal.LockTime = height
		nonFinal.Inputs[0].SequenceNumber = 0

		err := CheckStoredTxAtHeight(nonFinal, []InputParent{{IsCoinbase: true, Height: coinbaseHeight}}, height, tSettings, blockOptions(mtp))
		require.True(t, errors.Is(err, errors.ErrNonFinal), "%v", err)
		requireTopLevelTxInvalid(t, err)

		require.NoError(t, CheckStoredTxAtHeight(nonFinal, []InputParent{{IsCoinbase: true, Height: coinbaseHeight}}, height+1, tSettings, blockOptions(mtp)))
	})

	t.Run("after CSV a tx is final against the candidate parent's MTP", func(t *testing.T) {
		height := max(uint32(tSettings.ChainCfgParams.CSVHeight), coinbaseHeight+maturity)
		parents := []InputParent{{IsCoinbase: true, Height: coinbaseHeight}}

		nonFinal := tx.Clone()
		nonFinal.LockTime = mtp
		nonFinal.Inputs[0].SequenceNumber = 0

		err := CheckStoredTxAtHeight(nonFinal, parents, height, tSettings, blockOptions(mtp))
		require.True(t, errors.Is(err, errors.ErrNonFinal), "%v", err)
		requireTopLevelTxInvalid(t, err)

		require.NoError(t, CheckStoredTxAtHeight(nonFinal, parents, height, tSettings, blockOptions(mtp+1)))

		// as the validator, never a fallback to the tip's time, and no verdict without the time
		err = CheckStoredTxAtHeight(nonFinal, parents, height, tSettings, blockOptions(0))
		require.True(t, errors.Is(err, errors.ErrProcessing), "%v", err)
		require.False(t, errors.Is(err, errors.ErrTxInvalid), "%v", err)
	})

	// At utxostore_laneMigration lanes a coinbase's record lists no block: its height comes from the
	// block its coinbase-lane position names. Without that source, or outside that lane, it is an error.
	t.Run("a coinbase takes its height from its coinbase-lane block at lanes", func(t *testing.T) {
		ctx := t.Context()

		utxoStoreURL, err := url.Parse("sqlitememory:///stored_at_height_lanes")
		require.NoError(t, err)

		utxoStore, err := sql.New(ctx, ulogger.NewErrorTestLogger(t), tSettings, utxoStoreURL)
		require.NoError(t, err)
		utxoStore.RawDB().SetMaxOpenConns(1)

		heights := func(_ context.Context, blockID uint32) (uint32, error) {
			if blockID == 7 {
				return coinbaseHeight, nil
			}

			return 0, errors.NewBlockNotFoundError("block %d", blockID)
		}

		inLane := transactions.Create(t, transactions.WithCoinbaseData(300, "/in lane/"), transactions.WithP2PKHOutputs(1, 100_000, publicKey))
		outOfLane := transactions.Create(t, transactions.WithCoinbaseData(301, "/out of lane/"), transactions.WithP2PKHOutputs(1, 100_000, publicKey))
		unknownBlock := transactions.Create(t, transactions.WithCoinbaseData(302, "/unknown block/"), transactions.WithP2PKHOutputs(1, 100_000, publicKey))

		for tx, pos := range map[*bt.Tx]uint64{inLane: lane.CoinbasePosition(7), outOfLane: lane.Pack(9, 7), unknownBlock: lane.CoinbasePosition(8)} {
			_, err = utxoStore.Create(ctx, tx, coinbaseHeight, utxostore.WithLanePosition(pos))
			require.NoError(t, err)
		}

		parent, err := readInputParent(ctx, utxoStore, inLane.TxIDChainHash(), heights)
		require.NoError(t, err)
		require.Equal(t, InputParent{IsCoinbase: true, Height: coinbaseHeight}, parent)

		_, err = readInputParent(ctx, utxoStore, inLane.TxIDChainHash(), nil)
		require.ErrorContains(t, err, "has no block height", "off and shadow keep today's answer")

		_, err = readInputParent(ctx, utxoStore, outOfLane.TxIDChainHash(), heights)
		require.ErrorContains(t, err, "has no block height")

		_, err = readInputParent(ctx, utxoStore, unknownBlock.TxIDChainHash(), heights)
		require.True(t, errors.Is(err, errors.ErrProcessing), "%v", err)
	})

	t.Run("one parent per input", func(t *testing.T) {
		err := CheckStoredTxAtHeight(tx, nil, coinbaseHeight, tSettings, blockOptions(mtp))
		require.True(t, errors.Is(err, errors.ErrProcessing), "%v", err)
	})
}

// TestApplyParentOutputs pins how a store answer extends an input and gives its height, as the
// validator reads them: every input overwritten, an unmined parent at the unconfirmed sentinel.
func TestApplyParentOutputs(t *testing.T) {
	script := bscript.NewFromBytes([]byte{bscript.OpTRUE})
	stale := bscript.NewFromBytes([]byte{bscript.OpFALSE})

	newTx := func(inputs int) *bt.Tx {
		tx := bt.NewTx()

		for i := 0; i < inputs; i++ {
			input := &bt.Input{PreviousTxOutIndex: uint32(i), PreviousTxSatoshis: 1, PreviousTxScript: stale} //nolint:gosec // a small index
			require.NoError(t, input.PreviousTxIDAdd(&chainhash.Hash{byte(i + 1)}))
			tx.Inputs = append(tx.Inputs, input)
		}

		return tx
	}

	t.Run("mined and not mined", func(t *testing.T) {
		tx := newTx(2)

		heights, err := ApplyParentOutputs(tx, []utxostore.ParentOutput{
			{Status: utxostore.ParentOutputMined, Height: 42, Satoshis: 7, LockingScript: script},
			{Status: utxostore.ParentOutputNotMined, Height: 99, Satoshis: 8, LockingScript: script},
		})
		require.NoError(t, err)
		require.Equal(t, []uint32{42, unconfirmedParentHeight}, heights)
		require.Equal(t, []uint32{42, 50}, UnconfirmedParentsAtHeight(heights, 50), "an unmined parent is in the block, for BIP68")

		for i, want := range []uint64{7, 8} {
			require.Equal(t, want, tx.Inputs[i].PreviousTxSatoshis, "input %d is overwritten", i)
			require.Equal(t, script, tx.Inputs[i].PreviousTxScript, "input %d is overwritten", i)
		}
	})

	tests := []struct {
		name    string
		answers []utxostore.ParentOutput
		want    error
	}{
		{name: "parent not found", answers: []utxostore.ParentOutput{{Status: utxostore.ParentOutputTxNotFound}}, want: errors.ErrTxMissingParent},
		{name: "no such output", answers: []utxostore.ParentOutput{{Status: utxostore.ParentOutputNoSuchIndex}}, want: errors.ErrTxInvalid},
		{name: "a read fault", answers: []utxostore.ParentOutput{{Err: errors.NewStorageError("down")}}, want: errors.ErrProcessing},
		{name: "no answer", answers: []utxostore.ParentOutput{{}}, want: errors.ErrProcessing},
		{name: "one answer per input", answers: nil, want: errors.ErrProcessing},
		{name: "a read fault on a later input wins over a missing parent", answers: []utxostore.ParentOutput{{Status: utxostore.ParentOutputTxNotFound}, {Err: errors.NewStorageError("down")}}, want: errors.ErrProcessing},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ApplyParentOutputs(newTx(max(1, len(tt.answers))), tt.answers)
			require.True(t, errors.Is(err, tt.want), "%v", err)
		})
	}
}

// TestBatchInputParents pins InputParents for many transactions: each parent read once, a missing
// parent a verdict for the transaction spending it, a failed read an error for all.
func TestBatchInputParents(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("BATCH_INPUT_PARENTS_KEY!!!!!!!!!"))

	coinbase := transactions.Create(t,
		transactions.WithCoinbaseData(10, "/batch input parents/"),
		transactions.WithP2PKHOutputs(2, 100_000, publicKey),
	)
	spend := func(vout uint32) *bt.Tx {
		return transactions.Create(t, transactions.WithInput(coinbase, vout, privateKey), transactions.WithP2PKHOutputs(1, 90_000, publicKey))
	}
	orphan := transactions.Create(t, transactions.WithInput(spend(0), 0, privateKey), transactions.WithP2PKHOutputs(1, 80_000, publicKey))

	// a coinbase stored without a block height: a record the store cannot answer for
	heightless := transactions.Create(t,
		transactions.WithCoinbaseData(11, "/batch input parents, no height/"),
		transactions.WithP2PKHOutputs(1, 100_000, publicKey),
	)
	spendsHeightless := transactions.Create(t, transactions.WithInput(heightless, 0, privateKey), transactions.WithP2PKHOutputs(1, 90_000, publicKey))

	// input 0's parent is missing, input 1's cannot be read: the fault wins
	missingThenFault := transactions.Create(t,
		transactions.WithInput(spend(0), 0, privateKey),
		transactions.WithInput(heightless, 0, privateKey),
		transactions.WithP2PKHOutputs(1, 80_000, publicKey),
	)

	// at lanes, coinbases with no block listed: one in block 7's coinbase-lane slot, one in a block
	// the chain does not know
	laned := transactions.Create(t, transactions.WithCoinbaseData(12, "/batch input parents, laned/"), transactions.WithP2PKHOutputs(2, 100_000, publicKey))
	unknownBlock := transactions.Create(t, transactions.WithCoinbaseData(13, "/batch input parents, unknown/"), transactions.WithP2PKHOutputs(1, 100_000, publicKey))
	spendLaned := func(vout uint32) *bt.Tx {
		return transactions.Create(t, transactions.WithInput(laned, vout, privateKey), transactions.WithP2PKHOutputs(1, 90_000, publicKey))
	}
	spendsUnknown := transactions.Create(t, transactions.WithInput(unknownBlock, 0, privateKey), transactions.WithP2PKHOutputs(1, 90_000, publicKey))

	ctx := t.Context()
	utxoStore := newStoredAtHeightStore(t, tSettings, minedAt{tx: coinbase, height: 10}, minedAt{tx: heightless},
		minedAt{tx: laned, lanePosition: lane.CoinbasePosition(7)}, minedAt{tx: unknownBlock, lanePosition: lane.CoinbasePosition(8)})

	parents, verdicts, err := BatchInputParents(ctx, utxoStore, []*bt.Tx{spend(0), orphan, spend(1), spendsHeightless, missingThenFault}, nil)
	require.NoError(t, err, "a fault in one record does not fail the others")
	require.Equal(t, []InputParent{{IsCoinbase: true, Height: 10}}, parents[0])
	require.Equal(t, []InputParent{{IsCoinbase: true, Height: 10}}, parents[2])
	require.NoError(t, verdicts[0])
	require.True(t, errors.Is(verdicts[1], errors.ErrTxMissingParent), "%v", verdicts[1])
	require.NoError(t, verdicts[2])
	require.True(t, errors.Is(verdicts[3], errors.ErrProcessing), "%v", verdicts[3])
	require.True(t, errors.Is(verdicts[4], errors.ErrProcessing), "%v", verdicts[4])
	require.False(t, errors.Is(verdicts[4], errors.ErrTxMissingParent), "%v", verdicts[4])

	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	_, _, err = BatchInputParents(cancelled, utxoStore, []*bt.Tx{spend(0)}, nil)
	require.True(t, errors.Is(err, errors.ErrProcessing), "%v", err)

	// At lanes the batch read takes a coinbase's height from its coinbase-lane block, as
	// readInputParent does, once per parent; without the source it stays a fault.
	lookups := 0
	heights := func(_ context.Context, blockID uint32) (uint32, error) {
		lookups++
		if blockID == 7 {
			return 12, nil
		}

		return 0, errors.NewBlockNotFoundError("block %d", blockID)
	}

	parents, verdicts, err = BatchInputParents(ctx, utxoStore, []*bt.Tx{spendLaned(0), spendLaned(1), spendsUnknown}, heights)
	require.NoError(t, err)
	require.Equal(t, []InputParent{{IsCoinbase: true, Height: 12}}, parents[0])
	require.Equal(t, []InputParent{{IsCoinbase: true, Height: 12}}, parents[1])
	require.NoError(t, verdicts[0])
	require.NoError(t, verdicts[1])
	require.True(t, errors.Is(verdicts[2], errors.ErrProcessing), "%v", verdicts[2])
	require.Equal(t, 2, lookups, "one lookup per distinct coinbase parent")

	_, verdicts, err = BatchInputParents(ctx, utxoStore, []*bt.Tx{spendLaned(0)}, nil)
	require.NoError(t, err)
	require.ErrorContains(t, verdicts[0], "has no block height", "off and shadow keep today's answer")
}

type minedAt struct {
	tx *bt.Tx
	// height is the height of the block holding it, 0 for a record with no block.
	height uint32
	// lanePosition is its lane position, 0 for none.
	lanePosition uint64
}

// newStoredAtHeightStore is a sqlitememory store holding txs.
func newStoredAtHeightStore(t *testing.T, tSettings *settings.Settings, txs ...minedAt) *sql.Store {
	t.Helper()

	utxoStoreURL, err := url.Parse("sqlitememory:///" + t.Name())
	require.NoError(t, err)

	utxoStore, err := sql.New(t.Context(), ulogger.NewErrorTestLogger(t), tSettings, utxoStoreURL)
	require.NoError(t, err)
	utxoStore.RawDB().SetMaxOpenConns(1)

	for _, m := range txs {
		var opts []utxostore.CreateOption
		if m.height != 0 {
			opts = append(opts, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: m.height, BlockHeight: m.height}))
		}

		if m.lanePosition != 0 {
			opts = append(opts, utxostore.WithLanePosition(m.lanePosition))
		}

		_, err = utxoStore.Create(t.Context(), m.tx, max(m.height, 1), opts...)
		require.NoError(t, err)
	}

	return utxoStore
}

// requireTopLevelTxInvalid asserts the verdict is err's own code, not one wrapped deeper.
func requireTopLevelTxInvalid(t *testing.T, err error) {
	t.Helper()

	var top *errors.Error
	require.True(t, errors.As(err, &top), "%v", err)
	require.Equal(t, errors.ERR_TX_INVALID, top.Code(), "%v", err)
}
