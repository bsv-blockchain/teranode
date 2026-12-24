package validator

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// laneReaderAnswers sums teranode_lane_reader_answers_total for reader over every kind and via,
// and for kind alone.
func laneReaderAnswers(t *testing.T, reader, kind string) (all, ofKind float64) {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != "teranode_lane_reader_answers_total" {
			continue
		}

		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["reader"] != reader {
				continue
			}

			all += m.GetCounter().GetValue()

			if labels["kind"] == kind {
				ofKind += m.GetCounter().GetValue()
			}
		}
	}

	return all, ofKind
}

// startLaneReader starts the process's lane reader at shadow on a SQLite blockchain store holding
// one block at height 1, with rows taking lane9 (positions in lane 9) or none, waits for the index
// to reach it, clears the reader when the test ends, and returns the block's ID.
func startLaneReader(t *testing.T, lane9 ...uint64) uint32 {
	t.Helper()

	u, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	store, err := blockchainsql.New(ulogger.TestLogger{}, u, tSettings)
	require.NoError(t, err)

	genesis, _, err := store.GetBestBlockHeader(context.Background())
	require.NoError(t, err)

	coinbase, err := bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff17030100002f6d312d65752f29c267ffea1adb87f33b398fffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac00000000")
	require.NoError(t, err)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	blockID, _, err := store.StoreBlock(context.Background(), &model.Block{
		Header: &model.BlockHeader{
			Version: 1, Timestamp: 1729259800, Nonce: 5, HashPrevBlock: genesis.Hash(),
			HashMerkleRoot: &chainhash.Hash{}, Bits: *bits,
		},
		Height:           1,
		CoinbaseTx:       coinbase,
		TransactionCount: 1,
	}, "")
	require.NoError(t, err)

	if len(lane9) > 0 {
		taken := roaring64.New()
		taken.AddMany(lane9)

		rows, err := lane.BuildMapRows(9, taken)
		require.NoError(t, err)

		// The mined step also lists the block's coinbase, at its ID in the coinbase lane.
		coinbaseRows, err := lane.BuildMapRows(lane.CoinbaseLane, roaring64.BitmapOf(uint64(blockID))) //nolint:gosec // the first stored block's ID
		require.NoError(t, err)

		require.NoError(t, store.InsertLaneMapRows(context.Background(), uint32(blockID), append(rows, coinbaseRows...))) //nolint:gosec // the first stored block's ID
	}

	ctx, cancel := context.WithCancel(context.Background())

	r := lanereader.Start(ctx, ulogger.TestLogger{}, tSettings, store)
	require.NotNil(t, r)

	t.Cleanup(func() {
		cancel()
		lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
		_ = store.Close(context.Background())
	})

	require.Eventually(t, func() bool { return r.Snapshot() != nil && r.Snapshot().TipHeight() == 1 }, 10*time.Second, 10*time.Millisecond)

	return uint32(blockID) //nolint:gosec // the first stored block's ID
}

// At shadow each distinct parent of the parent read is answered from the lane index beside the
// store's answer and counted, under validator for a store answer and subtree_prefetch for a
// prefetched parent; at off and at lanes nothing is counted.
func TestParentReadIsShadowedByTheLaneIndex(t *testing.T) {
	ctx := context.Background()
	base := parentOutputsStore(t)

	s0 := bscript.NewFromBytes([]byte{0x76, 0xa9, 0x00})
	mined := storedParent(t, base, 1, 120, s0, s0)
	unmined := storedParent(t, base, 2, 0, s0)

	positions := map[chainhash.Hash]uint64{
		*mined.TxIDChainHash():   lane.Pack(7, 100),
		*unmined.TxIDChainHash(): lane.Pack(8, 200),
	}

	store := &countingParentStore{Store: base}
	store.override = func(answers []utxostore.ParentOutput) ([]utxostore.ParentOutput, error) {
		for i := range answers {
			answers[i].LanePosition = positions[store.outpoints[len(store.outpoints)-len(answers)+i].TxID]
		}

		return answers, nil
	}

	// The mined parent is spent twice: it is answered once.
	tx := parentOutputsChild(t, []chainhash.Hash{*unmined.TxIDChainHash(), *mined.TxIDChainHash(), *mined.TxIDChainHash()}, []uint32{0, 0, 1})

	startLaneReader(t)

	all, notLoaded := laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindNotLoaded)
	_, agree := laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindAgree)

	heights, _, _, _, _, err := laneShadowValidator(t, store).getTransactionInputBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), &Options{})
	require.NoError(t, err)

	// The shadow never changes the read's result: the inputs are extended from the parents and the
	// heights are the store's.
	require.Equal(t, []uint32{unconfirmedParentHeight, 120, 120}, heights)
	require.Equal(t, mined.Outputs[0].Satoshis, tx.Inputs[1].PreviousTxSatoshis)
	require.Equal(t, mined.Outputs[1].Satoshis, tx.Inputs[2].PreviousTxSatoshis)
	require.Equal(t, unmined.Outputs[0].Satoshis, tx.Inputs[0].PreviousTxSatoshis)

	// The index holds no block at height 120, so the mined parent is not_loaded; both say the
	// unmined one is not mined.
	all2, notLoaded2 := laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindNotLoaded)
	_, agree2 := laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindAgree)
	require.Equal(t, all+2, all2)
	require.Equal(t, notLoaded+1, notLoaded2)
	require.Equal(t, agree+1, agree2)

	t.Run("prefetched", func(t *testing.T) {
		// The prefetched answer is the store's ParentOutputsForValidation answer, so it is judged by
		// its height, as the validator's own read is, and counted under subtree_prefetch. The index
		// holds no block at height 120, so it is not_loaded.
		prefetched := prefetchedOutputs(tx, map[chainhash.Hash]*meta.Data{
			*mined.TxIDChainHash(): {Tx: mined, BlockHeights: []uint32{120}, LanePosition: lane.Pack(9, 1)},
		})

		prefetchAll, prefetchNotLoaded := laneReaderAnswers(t, lanereader.ReaderSubtreePrefetch, lanereader.KindNotLoaded)
		validatorAll, _ := laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindAgree)

		_, _, _, _, _, err := laneShadowValidator(t, store).getTransactionInputBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), &Options{PrefetchedOutputs: prefetched})
		require.NoError(t, err)

		prefetchAll2, prefetchNotLoaded2 := laneReaderAnswers(t, lanereader.ReaderSubtreePrefetch, lanereader.KindNotLoaded)
		validatorAll2, _ := laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindAgree)
		require.Equal(t, prefetchAll+1, prefetchAll2)
		require.Equal(t, prefetchNotLoaded+1, prefetchNotLoaded2, "judged by the height, as the validator's own read")
		require.Equal(t, validatorAll+1, validatorAll2)
	})

	t.Run("off", func(t *testing.T) {
		before, _ := laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindAgree)

		_, _, _, _, _, err := parentOutputsValidator(t, store).getTransactionInputBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), &Options{})
		require.NoError(t, err)

		after, _ := laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindAgree)
		require.Equal(t, before, after)
	})

	t.Run("lanes", func(t *testing.T) {
		lanetest.Install(t, lanetest.Options{})

		// fresh has no block in its record, as a record mined after the switch: only its position
		// says it is mined.
		fresh := storedParent(t, base, 5, 0, s0, s0)
		positions[*mined.TxIDChainHash()] = lanetest.RowPos
		positions[*unmined.TxIDChainHash()] = lanetest.UnminedPos
		positions[*fresh.TxIDChainHash()] = lanetest.RowPos

		lanesTx := parentOutputsChild(t, []chainhash.Hash{*unmined.TxIDChainHash(), *mined.TxIDChainHash(), *fresh.TxIDChainHash(), *fresh.TxIDChainHash()}, []uint32{0, 0, 0, 1})
		prefetched := prefetchedOutputs(lanesTx, map[chainhash.Hash]*meta.Data{
			*mined.TxIDChainHash(): {Tx: mined, BlockHeights: []uint32{120}, LanePosition: lanetest.RowPos},
			*fresh.TxIDChainHash(): {Tx: fresh, LanePosition: lanetest.RowPos},
		})

		answers := func() float64 {
			validatorAll, _ := laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindAgree)
			prefetchAll, _ := laneReaderAnswers(t, lanereader.ReaderSubtreePrefetch, lanereader.KindAgree)

			return validatorAll + prefetchAll
		}

		before := answers()

		// The heights are the lane index's: the lower of the record's and the row's block, the row's
		// block for a record with none, and unconfirmed for a position no block took.
		for _, options := range []*Options{{}, {PrefetchedOutputs: prefetched}} {
			heights, _, _, _, _, err := laneValidatorAt(t, store, settings.LaneMigrationLanes).getTransactionInputBlockHeightsAndExtendTx(ctx, lanesTx, lanesTx.TxID(), options)
			require.NoError(t, err)
			require.Equal(t, []uint32{unconfirmedParentHeight, 120, lanetest.RowHeight, lanetest.RowHeight}, heights)
		}

		require.Equal(t, before, answers(), "nothing compares a lane answer with the old one at lanes")
	})
}

// A coinbase parent outside the coinbase lane counts coinbase under validator and subtree_prefetch:
// no row lists it, so it would otherwise count today_only, as an ordinary parent at its position
// does. A coinbase in the coinbase lane is compared like any other parent and agrees.
func TestCoinbaseParentCountsAsItsOwnKind(t *testing.T) {
	ctx := context.Background()
	base := parentOutputsStore(t)

	s0 := bscript.NewFromBytes([]byte{0x76, 0xa9, 0x00})
	coinbase := storedParent(t, base, 1, 1, s0, s0)
	ordinary := storedParent(t, base, 2, 1, s0)
	held := storedParent(t, base, 3, 1, s0)
	laneCoinbase := storedParent(t, base, 4, 1, s0)

	// The block at height 1 takes lane 9 position 1 and its coinbase's position.
	blockID := startLaneReader(t, 1)

	answers := map[chainhash.Hash]utxostore.ParentOutput{
		*coinbase.TxIDChainHash():     {LanePosition: lane.Pack(9, 50_112), IsCoinbase: true},
		*ordinary.TxIDChainHash():     {LanePosition: lane.Pack(9, 50_113)},
		*held.TxIDChainHash():         {LanePosition: lane.Pack(9, 1)},
		*laneCoinbase.TxIDChainHash(): {LanePosition: lane.CoinbasePosition(blockID), IsCoinbase: true},
	}

	store := &countingParentStore{Store: base}
	store.override = func(got []utxostore.ParentOutput) ([]utxostore.ParentOutput, error) {
		for i := range got {
			a := answers[store.outpoints[len(store.outpoints)-len(got)+i].TxID]
			got[i].LanePosition, got[i].IsCoinbase = a.LanePosition, a.IsCoinbase
		}

		return got, nil
	}

	// The coinbase is spent twice, and counted once.
	tx := parentOutputsChild(t, []chainhash.Hash{*coinbase.TxIDChainHash(), *coinbase.TxIDChainHash(), *ordinary.TxIDChainHash(), *held.TxIDChainHash(), *laneCoinbase.TxIDChainHash()},
		[]uint32{0, 1, 0, 0, 0})

	for _, tc := range []struct {
		reader     string
		prefetched map[chainhash.Hash]*meta.Data
	}{
		{reader: lanereader.ReaderValidator},
		{reader: lanereader.ReaderSubtreePrefetch, prefetched: map[chainhash.Hash]*meta.Data{}},
	} {
		for _, p := range []*bt.Tx{coinbase, ordinary, held, laneCoinbase} {
			if tc.prefetched != nil {
				a := answers[*p.TxIDChainHash()]
				tc.prefetched[*p.TxIDChainHash()] = &meta.Data{Tx: p, BlockIDs: []uint32{blockID}, BlockHeights: []uint32{1},
					LanePosition: a.LanePosition, IsCoinbase: a.IsCoinbase}
			}
		}

		counts := func() [4]float64 {
			all, cb := laneReaderAnswers(t, tc.reader, lanereader.KindCoinbase)
			_, todayOnly := laneReaderAnswers(t, tc.reader, lanereader.KindTodayOnly)
			_, agree := laneReaderAnswers(t, tc.reader, lanereader.KindAgree)

			return [4]float64{all, cb, todayOnly, agree}
		}

		before := counts()

		_, _, _, _, _, err := laneShadowValidator(t, store).getTransactionInputBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), &Options{PrefetchedOutputs: prefetchedOutputs(tx, tc.prefetched)})
		require.NoError(t, err)

		require.Equal(t, [4]float64{before[0] + 4, before[1] + 1, before[2] + 1, before[3] + 2}, counts(),
			"%s: [all, coinbase, today_only, agree]", tc.reader)
	}

	t.Run("lanes", func(t *testing.T) {
		lanetest.Install(t, lanetest.Options{})

		answers[*laneCoinbase.TxIDChainHash()] = utxostore.ParentOutput{LanePosition: lane.CoinbasePosition(lanetest.RowHeight), IsCoinbase: true}

		prefetched := map[chainhash.Hash]*meta.Data{}
		for _, p := range []*bt.Tx{coinbase, ordinary, held, laneCoinbase} {
			a := answers[*p.TxIDChainHash()]
			prefetched[*p.TxIDChainHash()] = &meta.Data{Tx: p, BlockIDs: []uint32{blockID}, BlockHeights: []uint32{1}, LanePosition: a.LanePosition, IsCoinbase: a.IsCoinbase}
		}

		for _, reader := range []string{lanereader.ReaderValidator, lanereader.ReaderSubtreePrefetch} {
			before, _ := laneReaderAnswers(t, reader, lanereader.KindCoinbase)
			beforeAll, _ := laneReaderAnswers(t, reader, lanereader.KindAgree)

			for _, options := range []*Options{{}, {PrefetchedOutputs: prefetchedOutputs(tx, prefetched)}} {
				_, _, _, _, _, err := laneValidatorAt(t, store, settings.LaneMigrationLanes).getTransactionInputBlockHeightsAndExtendTx(ctx, tx, tx.TxID(), options)
				require.NoError(t, err)
			}

			after, _ := laneReaderAnswers(t, reader, lanereader.KindCoinbase)
			afterAll, _ := laneReaderAnswers(t, reader, lanereader.KindAgree)
			require.Equal(t, before, after, "%s: no coinbase is counted at lanes", reader)
			require.Equal(t, beforeAll, afterAll, "%s: nothing is counted at lanes", reader)
		}
	})
}

// The shadow answers each distinct parent once, past the linear stretch too.
func TestParentShadowSeesEachParentOnce(t *testing.T) {
	var s parentShadow

	for round := 0; round < 2; round++ {
		for i := 0; i < 3*parentShadowLinearMax; i++ {
			require.Equal(t, round == 1, s.repeat(chainhash.Hash{byte(i)}), "round %d parent %d", round, i)
		}
	}
}
