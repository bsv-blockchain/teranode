package blockvalidation

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxoaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	testutil "github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// quickLaneSource hands out consecutive positions in one lane, as one grant does.
type quickLaneSource struct {
	lane uint8
	next atomic.Uint64
}

func (s *quickLaneSource) Next(context.Context) (uint64, error) {
	return lane.Pack(s.lane, s.next.Add(1)), nil
}

// quickLaneStore is a UTXO store the quick-validation lane tests run on. outpointOnly is the
// block's below-checkpoint mode on that store: utxoset nets the block (BV-QUICK-032); Aerospike
// spends by outpoint only there, and its other rows take the ordinary quick path.
type quickLaneStore struct {
	name         string
	outpointOnly bool
	open         func(t *testing.T, tSettings *settings.Settings) utxo.Store
}

func quickLaneStores() []quickLaneStore {
	return []quickLaneStore{
		{name: "utxoset", outpointOnly: true, open: openQuickLaneUtxoset},
		{name: "aerospike udf", open: func(t *testing.T, s *settings.Settings) utxo.Store { return openQuickLaneAerospike(t, s, false) }},
		{name: "aerospike outpoint only", outpointOnly: true, open: func(t *testing.T, s *settings.Settings) utxo.Store {
			store := openQuickLaneAerospike(t, s, false)
			if !utxo.OutpointOnlySpendReady(store) {
				t.Skip("the server's mod-teranode does not skip the utxo hash, so the node never spends by outpoint")
			}

			return store
		}},
		{name: "aerospike native", open: func(t *testing.T, s *settings.Settings) utxo.Store { return openQuickLaneAerospike(t, s, true) }},
		{name: "aerospike one at a time", open: func(t *testing.T, s *settings.Settings) utxo.Store {
			return listRefusingStore{openQuickLaneAerospike(t, s, false)}
		}},
		{name: "aerospike partial retry", open: func(t *testing.T, s *settings.Settings) utxo.Store {
			return &flakyTxStore{Store: openQuickLaneAerospike(t, s, false), spendOnly: true}
		}},
	}
}

// listRefusingStore refuses every list, as a store refuses a malformed one, so quick validation
// applies the block one transaction at a time (applyOneByOne).
type listRefusingStore struct {
	utxo.Store
}

func (s listRefusingStore) Unwrap() utxo.Store { return s.Store }

func (listRefusingStore) SpendAndCreateMulti(_ context.Context, txs []*bt.Tx, _ uint32, _ ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	_, err := utxo.PrepareSpendAndCreateMulti(append(txs, txs...))

	return nil, err
}

func openQuickLaneUtxoset(t *testing.T, tSettings *settings.Settings) utxo.Store {
	t.Helper()

	return openQuickLaneUtxosetWith(t, tSettings, false)
}

// openQuickLaneUtxosetPrepared is openQuickLaneUtxoset on a database with every lane column, as
// after prepare-lane-schema and a restart, so its coin rows carry their transactions' positions.
func openQuickLaneUtxosetPrepared(t *testing.T, tSettings *settings.Settings) utxo.Store {
	t.Helper()

	return openQuickLaneUtxosetWith(t, tSettings, true)
}

func openQuickLaneUtxosetWith(t *testing.T, tSettings *settings.Settings, prepare bool) utxo.Store {
	t.Helper()

	dsn, cleanup, err := tpostgres.SetupTestPostgresContainer()
	if err != nil {
		testutil.SkipIfContainerUnavailable(t, err)
		t.Fatalf("postgres container unavailable: %v", err)
	}

	t.Cleanup(func() { _ = cleanup() })

	storeURL, err := url.Parse(dsn)
	require.NoError(t, err)

	// The store sits at height 100 and the block at 1. A transaction held only by its containment
	// row is read for the stamp depth plus a partition (20 blocks at the test retention of 10), so
	// the store opens at the default retention, as these tests were written for. The settings stay
	// shared because tests change them after the store opens.
	retention := tSettings.GlobalBlockHeightRetention
	tSettings.GlobalBlockHeightRetention = utxoset.ReferenceRetentionBlocks

	defer func() { tSettings.GlobalBlockHeightRetention = retention }()

	if prepare {
		// At lanes the store refuses to open before the schema is prepared, so this one is off.
		step := tSettings.UtxoStore.LaneMigration
		tSettings.UtxoStore.LaneMigration = settings.LaneMigrationOff

		first, err := utxoset.New(context.Background(), ulogger.TestLogger{}, tSettings, storeURL)
		tSettings.UtxoStore.LaneMigration = step

		require.NoError(t, err)
		require.NoError(t, first.PrepareLaneSchema(context.Background()))
		require.NoError(t, first.Close(context.Background()))
	}

	store, err := utxoset.New(context.Background(), ulogger.TestLogger{}, tSettings, storeURL)
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close(context.Background()) })

	require.NoError(t, store.SetBlockHeight(100))

	return store
}

// openQuickLaneAerospike opens an Aerospike store on a set of its own on the shared container.
// native asks for the fork server's native operations; on the stock image the store's probe falls
// back to the Lua UDFs, so AEROSPIKE_CONTAINER_IMAGE names the fork image to run them natively.
func openQuickLaneAerospike(t *testing.T, tSettings *settings.Settings, native bool) utxo.Store {
	t.Helper()

	u := sharedAerospikeSet(t, "lane")

	tSettings.Aerospike.UseNativeTeranodeOps = native

	// t.Context ends with the test, and with it the store's background index self-test, while the
	// Aerospike client, shared by every set on the container, stays open.
	store, err := utxoaerospike.New(t.Context(), ulogger.TestLogger{}, tSettings, u)
	if err != nil {
		// The namespace can refuse writes for a few seconds after the port opens.
		require.Eventually(t, func() bool {
			store, err = utxoaerospike.New(t.Context(), ulogger.TestLogger{}, tSettings, u)

			return err == nil
		}, time.Minute, 250*time.Millisecond, "open the aerospike store: %v", err)
	}

	store.SetExternalStore(blobmemory.New())

	require.NoError(t, store.SetBlockHeight(100))

	return store
}

// newQuickLaneHarness is a BlockValidation at shadow over store, which takes its positions from
// lane 7 of source, with a checkpoint above the fixture blocks.
func newQuickLaneHarness(t *testing.T, kind quickLaneStore) (*BlockValidation, utxo.Store, *quickLaneSource) {
	t.Helper()

	return newQuickLaneHarnessAt(t, kind, settings.LaneMigrationShadow)
}

// newQuickLaneHarnessAt is newQuickLaneHarness at the given lane migration step.
func newQuickLaneHarnessAt(t *testing.T, kind quickLaneStore, step settings.LaneMigration) (*BlockValidation, utxo.Store, *quickLaneSource) {
	t.Helper()

	tSettings := quickTestSettings(t, true)
	tSettings.UtxoStore.LaneMigration = step

	store := kind.open(t, tSettings)

	source := &quickLaneSource{lane: 7}

	taker, ok := utxo.As[utxo.LanePositionTaker](store)
	require.True(t, ok)
	taker.SetLanePositionSource(source)

	bv := newQuickTestBlockValidation(t, tSettings, store)

	return bv, store, source
}

// quickLaneBlock is a block of two subtrees over root: subtree 0 holds the coinbase and a0 to a2,
// subtree 1 holds a3 and a4. a1 spends a0 and a3 spends a1, inside the block, so on utxoset their
// outputs are netted and never become coins; the others spend root.
func quickLaneBlock(t *testing.T, key *bec.PrivateKey, root *bt.Tx) ([][]*bt.Tx, []*bt.Tx, *model.Block) {
	t.Helper()

	a0 := spendOf(t, key, root, 0, 90_000)
	outKey, _ := bec.PrivateKeyFromBytes([]byte("netted-out"))
	a1 := spendOf(t, outKey, a0, 0, 80_000)
	a2 := spendOf(t, key, root, 1, 90_000)
	a3 := spendOf(t, outKey, a1, 0, 70_000)
	a4 := spendOf(t, key, root, 2, 90_000)

	layout := [][]*bt.Tx{{a0, a1, a2}, {a3, a4}}

	return layout, []*bt.Tx{a0, a1, a2, a3, a4}, netBlockFor(layout)
}

// quickLaneBatch is the batch of subtrees from to to of block, extended by the production stage.
func quickLaneBatch(t *testing.T, bv *BlockValidation, block *model.Block, layout [][]*bt.Tx, from, to int, outpointOnly bool) *SubtreeProcessingBatch {
	t.Helper()

	batch := &SubtreeProcessingBatch{
		subtreeData:  make([]*subtreepkg.Data, to-from),
		txRanges:     make([][2]int, to-from),
		batchStart:   from,
		batchEnd:     to,
		outpointOnly: outpointOnly,
	}

	parents := map[chainhash.Hash]*bt.Tx{}

	for i := 0; i < from; i++ {
		for _, tx := range layout[i] {
			parents[*tx.TxIDChainHash()] = tx
		}
	}

	for i := from; i < to; i++ {
		data := layout[i]
		if i == 0 {
			data = append([]*bt.Tx{nil}, data...)
		}

		batch.subtreeData[i-from] = &subtreepkg.Data{Txs: data}
	}

	require.NoError(t, bv.extendBatch(context.Background(), block, batch, parents))

	return batch
}

// quickValidateAttempt applies the batches of subtrees from to to of block as one attempt of quick
// validation, and returns the context the attempt collected its positions on.
func quickValidateAttempt(t *testing.T, bv *BlockValidation, block *model.Block, layout [][]*bt.Tx, kind quickLaneStore, from, to int) context.Context {
	t.Helper()

	ctx := bv.withQuickLanePositions(context.Background())
	require.NotNil(t, quickLanePositionsFrom(ctx))

	for i := from; i < to; i++ {
		require.NoError(t, bv.createAndSpendUTXOsForBatch(ctx, block, quickLaneBatch(t, bv, block, layout, i, i+1, kind.outpointOnly)))
	}

	return ctx
}

// storedLanePositions reads each transaction's lane position from the store.
func storedLanePositions(t *testing.T, store utxo.Store, txs []*bt.Tx) []uint64 {
	t.Helper()

	positions := make([]uint64, len(txs))

	for i, tx := range txs {
		md, err := store.Get(context.Background(), tx.TxIDChainHash(), fields.LanePosition)
		require.NoError(t, err)
		require.True(t, lane.Valid(md.LanePosition), "transaction %d is stored with a lane position", i)

		positions[i] = md.LanePosition
	}

	return positions
}

// rowsOf are the map rows of a block whose transactions took positions.
func rowsOf(t *testing.T, positions []uint64) []lane.MapRow {
	t.Helper()

	b := lane.NewBitmapsBuilder()
	for _, v := range positions {
		b.Add(v)
	}

	rows, err := lane.BuildBlockRows([]lane.LaneBitmaps{b.Subtree(chainhash.Hash{}).Lanes})
	require.NoError(t, err)

	return rows.Rows
}

// storedRowsWant is the rows the mined step stores for f's block whose records hold positions:
// theirs, and the block's coinbase at its stored ID in the coinbase lane.
func storedRowsWant(t *testing.T, f quickLaneCommitFixture, positions []uint64) []lane.MapRow {
	t.Helper()

	_, meta, err := f.client.GetBlockHeader(context.Background(), f.block.Hash())
	require.NoError(t, err)

	return rowsOf(t, append(slices.Clone(positions), lane.CoinbasePosition(meta.ID)))
}

// A block stored by quick validation at shadow gets rows listing exactly the positions its
// records were written with, and a redone block, cut off after its first subtree, gets the same
// rows and gives no record a second position.
func TestQuickValidationLaneRowsAreTheRecordsPositions(t *testing.T) {
	for _, kind := range quickLaneStores() {
		t.Run(kind.name, func(t *testing.T) {
			bv, store, _ := newQuickLaneHarness(t, kind)

			t.Run("one attempt", func(t *testing.T) {
				root, key := seedRoot(t, store, 4, "QUICK_LANE_ONE_"+kind.name)
				layout, txs, block := quickLaneBlock(t, key, root)

				// a1's spend fails once after its create, so the retry carries its parent a0 back
				// as existing; a0's position comes from the first pass.
				flaky, partial := store.(*flakyTxStore)
				if partial {
					flaky.fail = *txs[1].TxIDChainHash()
					flaky.failTimes.Store(1)
				}

				mismatches := laneMetric(t, "teranode_lane_row_count_mismatches_total", "", "")

				ctx := quickValidateAttempt(t, bv, block, layout, kind, 0, len(layout))
				positions := storedLanePositions(t, store, txs)

				if partial {
					require.LessOrEqual(t, flaky.failTimes.Load(), int32(0), "the fault fired")
				}

				require.Equal(t, rowsOf(t, positions), quickRows(t, bv, ctx, block))
				require.NotContains(t, positions, storedLanePositions(t, store, []*bt.Tx{root})[0], "the rows hold the block's records only")
				require.Equal(t, mismatches, laneMetric(t, "teranode_lane_row_count_mismatches_total", "", ""), "the rows hold every transaction besides the coinbase")
			})

			t.Run("cut off after the first subtree and redone", func(t *testing.T) {
				root, key := seedRoot(t, store, 4, "QUICK_LANE_REDO_"+kind.name)
				layout, txs, block := quickLaneBlock(t, key, root)

				quickValidateAttempt(t, bv, block, layout, kind, 0, 1)
				first := storedLanePositions(t, store, txs[:3])

				redo := quickValidateAttempt(t, bv, block, layout, kind, 0, len(layout))
				positions := storedLanePositions(t, store, txs)
				require.Equal(t, first, positions[:3], "a record keeps the position it was written with")
				require.Equal(t, rowsOf(t, positions), quickRows(t, bv, redo, block))

				again := quickValidateAttempt(t, bv, block, layout, kind, 0, len(layout))
				require.Equal(t, positions, storedLanePositions(t, store, txs))
				require.Equal(t, rowsOf(t, positions), quickRows(t, bv, again, block), "a block found whole gets the same rows")
			})
		})
	}
}

// A skipped unspendable transaction is looked up only when its batch found records already written,
// as the block-ID restamp does: a first attempt counts one stored before the block as without a
// record; a redo of a batch whose listed record was written reads it and the restamp stamps it.
func TestQuickValidationLaneRowsLeaveOutTransactionsStoredWithoutARecord(t *testing.T) {
	stores := quickLaneStores()
	// utxoset nets a block below the hardcoded checkpoint and so skips nothing; off the netting path
	// it skips. It deletes a spent coin, so a redo there cannot offer the skipped spend again.
	stores[0].outpointOnly = false

	for i, kind := range stores[:3] {
		redo := i > 0

		t.Run(kind.name, func(t *testing.T) {
			var positionReads atomic.Int32

			open := kind.open
			kind.open = func(t *testing.T, s *settings.Settings) utxo.Store {
				return laneReadCountingStore{Store: open(t, s), reads: &positionReads}
			}

			bv, store, _ := newQuickLaneHarness(t, kind)

			bv.settings.BlockValidation.QuickValidateSkipUtxoLock = true
			bv.settings.BlockValidation.SkipUnspendableTxStorageDuringCatchup = true

			root, key := seedRoot(t, store, 3, "QUICK_LANE_UNSPENDABLE_"+kind.name)

			opReturnOf := func(vout uint32, data string) *bt.Tx {
				tx := bt.NewTx()
				require.NoError(t, tx.FromUTXOs(&bt.UTXO{
					TxIDHash:      root.TxIDChainHash(),
					Vout:          vout,
					LockingScript: root.Outputs[vout].LockingScript,
					Satoshis:      root.Outputs[vout].Satoshis,
				}))
				tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x00})
				require.NoError(t, tx.AddOpReturnOutput([]byte(data)))

				return tx
			}

			opReturn := opReturnOf(0, "quick-lane-unspendable")
			storedBefore := opReturnOf(2, "quick-lane-stored-before")
			spendable := spendOf(t, key, root, 1, 90_000)

			_, _, err := store.SpendAndCreate(context.Background(), storedBefore, 100, utxo.WithCreateOnly())
			require.NoError(t, err)

			layout := [][]*bt.Tx{{opReturn, spendable, storedBefore}}
			block := netBlockFor(layout)

			blockIDs := func(tx *bt.Tx) []uint32 {
				md, err := store.Get(context.Background(), tx.TxIDChainHash(), fields.BlockIDs)
				require.NoError(t, err)

				return md.BlockIDs
			}

			initPrometheusMetrics()

			readBack := promtestutil.ToFloat64(prometheusBlockValidationQuickLaneRecords.WithLabelValues(quickLaneReadBack))
			counted := promtestutil.ToFloat64(prometheusBlockValidationQuickLaneRecords.WithLabelValues(quickLaneWithoutRecord))
			mismatches := laneMetric(t, "teranode_lane_row_count_mismatches_total", "", "")

			ctx := quickValidateAttempt(t, bv, block, layout, kind, 0, 1)

			_, err = store.Get(context.Background(), opReturn.TxIDChainHash())
			require.ErrorIs(t, err, errors.ErrTxNotFound, "the unspendable transaction is stored without a record")
			require.Zero(t, positionReads.Load(), "a first attempt reads no position back")
			require.Equal(t, readBack, promtestutil.ToFloat64(prometheusBlockValidationQuickLaneRecords.WithLabelValues(quickLaneReadBack)))
			require.Equal(t, counted+2, promtestutil.ToFloat64(prometheusBlockValidationQuickLaneRecords.WithLabelValues(quickLaneWithoutRecord)))
			require.NotContains(t, blockIDs(storedBefore), block.ID, "the restamp leaves out the record stored before the block")

			withoutRecord, complete := bv.writeQuickLaneBitmaps(ctx, block)
			require.True(t, complete)
			require.Equal(t, uint64(2), withoutRecord)
			require.Equal(t, rowsOf(t, storedLanePositions(t, store, []*bt.Tx{spendable})), quickRows(t, bv, ctx, block),
				"the rows leave out the record the restamp leaves out")

			// The count the mined step checks leaves the transactions counted without a record out.
			require.NoError(t, bv.checkLaneRowCount(block, 1, withoutRecord, 0))
			require.Equal(t, mismatches, laneMetric(t, "teranode_lane_row_count_mismatches_total", "", ""))
			require.Error(t, bv.checkLaneRowCount(block, 1, 0, 0))

			// The subtree's file lists both by their node indexes after the coinbase, the one stored
			// before the block too.
			noRecord, total := quickLanePositionsFrom(ctx).noRecordOf(1)
			require.Equal(t, uint64(2), total)
			require.Equal(t, []uint64{1, 3}, noRecord[0].ToArray())

			if !redo {
				// At strict lane input the mined step accepts the rows only when the files list them.
				bv.subtreeStore = blobmemory.New()
				block.Subtrees = []*chainhash.Hash{{1}}
				bitmaps := quickLanePositionsFrom(ctx).subtreeBitmaps(1)

				bv.settings.UtxoStore.SetLaneConversionFinished(true)
				require.True(t, bv.settings.UtxoStore.LaneStrict())

				require.NoError(t, bv.storeQuickLaneFiles(context.Background(), block, bitmaps, noRecord))

				_, err = bv.laneBlockRows(context.Background(), block, 0, nil)
				require.NoError(t, err)

				refused := lane.StrictRefusals(laneBlockValidationService, lane.StrictMinedStep, lane.StrictReasonCountMismatch)

				require.NoError(t, bv.storeQuickLaneBitmaps(context.Background(), block, bitmaps))

				_, err = bv.laneBlockRows(context.Background(), block, 0, nil)
				require.Error(t, err)
				require.Equal(t, refused+1, lane.StrictRefusals(laneBlockValidationService, lane.StrictMinedStep, lane.StrictReasonCountMismatch))

				return
			}

			// A redo finds spendable written, so it looks the unspendable ones up.
			again := quickValidateAttempt(t, bv, block, layout, kind, 0, 1)

			require.Positive(t, positionReads.Load(), "a redo reads positions back")
			require.Greater(t, promtestutil.ToFloat64(prometheusBlockValidationQuickLaneRecords.WithLabelValues(quickLaneReadBack)), readBack,
				"the positions a redo reads back are counted")
			require.Contains(t, blockIDs(storedBefore), block.ID, "the restamp reaches the record stored before the block")

			withoutRecord, complete = bv.writeQuickLaneBitmaps(again, block)
			require.True(t, complete)
			require.Equal(t, uint64(1), withoutRecord)
			require.Equal(t, rowsOf(t, storedLanePositions(t, store, []*bt.Tx{spendable, storedBefore})), quickRows(t, bv, again, block),
				"a record found on a redo keeps its position in the rows")
			require.NoError(t, bv.checkLaneRowCount(block, 2, withoutRecord, 0))

			noRecord, _ = quickLanePositionsFrom(again).noRecordOf(1)
			require.Equal(t, []uint64{1}, noRecord[0].ToArray(), "a redo lists only the transaction with no record")
		})
	}
}

// laneReadCountingStore counts the reads that ask for lane positions.
type laneReadCountingStore struct {
	utxo.Store
	reads *atomic.Int32
}

func (s laneReadCountingStore) Unwrap() utxo.Store { return s.Store }

func (s laneReadCountingStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, fieldNames ...fields.FieldName) error {
	if slices.Contains(fieldNames, fields.LanePosition) {
		s.reads.Add(1)
	}

	return s.Store.BatchDecorate(ctx, items, fieldNames...)
}

// At off an attempt collects nothing and the block gets no rows.
func TestQuickValidationLaneRowsAtOff(t *testing.T) {
	bv := &BlockValidation{logger: ulogger.TestLogger{}, settings: testutil.CreateBaseTestSettings(t)}
	require.Equal(t, settings.LaneMigrationOff, bv.settings.UtxoStore.LaneMigration)

	ctx := context.Background()
	require.Equal(t, ctx, bv.withQuickLanePositions(ctx))
	require.Nil(t, quickLanePositionsFrom(ctx))

	quickLanePositionsFrom(ctx).add(0, lane.Pack(7, 1))
	quickLanePositionsFrom(ctx).addCreated([]utxo.SpendAndCreateMultiResult{{Status: utxo.MultiTxCreated}}, []int{0})
	quickLanePositionsFrom(ctx).addNoRecord(1)
	quickLanePositionsFrom(ctx).fail(errors.NewProcessingError("read failed"))

	require.Nil(t, quickRows(t, bv, ctx, &model.Block{Subtrees: []*chainhash.Hash{{}}, TransactionCount: 2}))
}

// decorateFailingStore fails every BatchDecorate with whole, or, when whole is nil, every item
// with item, and counts the calls when calls is set. With stall set it waits for its context first.
type decorateFailingStore struct {
	utxo.Store
	whole, item error
	calls       *atomic.Int32
	stall       bool
	// late, with stall, answers without error once the context has ended, as a store that does
	// not follow its context answers after the bound.
	late bool
	// deadline, when set, receives the deadline of the context the store was given, and when the
	// store was called.
	deadline chan storeDeadline
	// hold, when set, blocks every call until it is closed, whatever the context says, as an
	// Aerospike batch read does.
	hold chan struct{}
}

// storeDeadline is the deadline a store call was given, and when it was called.
type storeDeadline struct {
	deadline, calledAt time.Time
}

func (s decorateFailingStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, _ ...fields.FieldName) error {
	if s.calls != nil {
		s.calls.Add(1)
	}

	if s.deadline != nil {
		d, _ := ctx.Deadline()
		s.deadline <- storeDeadline{deadline: d, calledAt: time.Now()}
	}

	if s.hold != nil {
		<-s.hold
	}

	if s.stall {
		<-ctx.Done()

		if s.late {
			return nil
		}

		return ctx.Err()
	}

	if s.whole != nil {
		return s.whole
	}

	for _, it := range items {
		it.Err = s.item
	}

	return nil
}

// The collection takes created records only, counts a record without a position, holds its
// positions in per-lane bitmaps past the pending bound, and a failed read of existing records
// makes the rows incomplete, counted, so the block is not stored.
func TestQuickLanePositionsCollect(t *testing.T) {
	tSettings := testutil.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	bv := &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings}
	block := &model.Block{Subtrees: []*chainhash.Hash{{}}, TransactionCount: 1 + quickLanePendingMax + 4}

	ctx := bv.withQuickLanePositions(context.Background())
	q := quickLanePositionsFrom(ctx)
	require.NotNil(t, q)

	q.addCreated([]utxo.SpendAndCreateMultiResult{
		{Status: utxo.MultiTxCreated, Meta: &meta.Data{LanePosition: lane.Pack(7, 1)}},
		{Status: utxo.MultiTxExisted, Meta: &meta.Data{LanePosition: lane.Pack(7, 2)}},
		{Status: utxo.MultiTxFailed, Meta: &meta.Data{LanePosition: lane.Pack(7, 3)}},
		{Status: utxo.MultiTxCreated},
		{Status: utxo.MultiTxCreated, Meta: &meta.Data{LanePosition: lane.Pack(9, 5)}},
	}, make([]int, 5))

	many := make([]uint64, quickLanePendingMax, quickLanePendingMax+2)
	for i := range many {
		many[i] = lane.Pack(7, uint64(10+i)) //nolint:gosec // test index
	}

	q.add(0, many...)
	require.Less(t, q.npending, quickLanePendingMax, "the pending positions went into the bitmaps at the bound")
	require.NotEmpty(t, q.subtrees[0])

	unpositioned := laneTxsWithoutPosition(t)

	rows := quickRows(t, bv, ctx, block)
	require.Equal(t, rowsOf(t, append(many, lane.Pack(7, 1), lane.Pack(9, 5))), rows)
	require.Equal(t, unpositioned+1, laneTxsWithoutPosition(t), "the created record without a position")

	// Each position goes to the subtree of its transaction, also when the subtrees alternate.
	split := quickLanePositionsFrom(bv.withQuickLanePositions(context.Background()))
	split.addCreated([]utxo.SpendAndCreateMultiResult{
		{Status: utxo.MultiTxCreated, Meta: &meta.Data{LanePosition: lane.Pack(7, 1)}},
		{Status: utxo.MultiTxCreated, Meta: &meta.Data{LanePosition: lane.Pack(7, 2)}},
		{Status: utxo.MultiTxCreated, Meta: &meta.Data{LanePosition: lane.Pack(7, 3)}},
	}, []int{0, 1, 0})
	split.add(1, lane.Pack(7, 4))

	bitmaps := split.subtreeBitmaps(2)
	require.Equal(t, []uint64{1, 3}, bitmaps[0][7].ToArray())
	require.Equal(t, []uint64{2, 4}, bitmaps[1][7].ToArray())

	for _, store := range []decorateFailingStore{
		{whole: errors.NewStorageError("decorate failed")},
		{item: errors.NewStorageError("record unreadable")},
	} {
		bv = &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: store}
		failures := laneMetric(t, "teranode_lane_row_insert_failures_total", "", "")
		unpositioned = laneTxsWithoutPosition(t)

		ctx = bv.withQuickLanePositions(context.Background())
		quickLanePositionsFrom(ctx).add(0, lane.Pack(7, 1), lane.None)
		bv.readExistingLanePositions(ctx, quickLanePositionsFrom(ctx), 0, []*chainhash.Hash{{0x01}})

		require.Nil(t, quickRows(t, bv, ctx, block))
		require.Equal(t, failures+1, laneMetric(t, "teranode_lane_row_insert_failures_total", "", ""))
		require.Equal(t, unpositioned+1, laneTxsWithoutPosition(t), "a record without a position is counted though the rows failed")
	}

	// A read of more chunks than there are slots reads every chunk when none fails.
	var read atomic.Int32

	bv = &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: decorateFailingStore{calls: &read}}
	ctx = bv.withQuickLanePositions(context.Background())
	nineChunks := make([]*chainhash.Hash, (quickLaneReadConcurrency+1)*quickLaneReadChunk)

	for i := range nineChunks {
		nineChunks[i] = &chainhash.Hash{byte(i), byte(i >> 8)}
	}

	bv.readExistingLanePositions(ctx, quickLanePositionsFrom(ctx), 0, nineChunks)
	require.False(t, quickLanePositionsFrom(ctx).hasFailed())
	require.Equal(t, int32(quickLaneReadConcurrency+1), read.Load())

	// A read that stalls ends at quickLaneReadTimeout, 30 s by default, and the attempt stores
	// nothing.
	timeout := quickLaneReadTimeout
	require.Equal(t, 30*time.Second, timeout)

	quickLaneReadTimeout = 50 * time.Millisecond

	t.Cleanup(func() { quickLaneReadTimeout = timeout })

	deadline := make(chan storeDeadline, 1)

	bv = &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: decorateFailingStore{stall: true, deadline: deadline}}
	ctx = bv.withQuickLanePositions(context.Background())
	quickLanePositionsFrom(ctx).add(0, lane.Pack(7, 1))

	start := time.Now()
	bv.readExistingLanePositions(ctx, quickLanePositionsFrom(ctx), 0, []*chainhash.Hash{{0x01}})

	// Lower and upper bounds: the read sets its deadline after start and before it calls the store,
	// so it lies at least the bound past start and at most the bound past the call. A worker that
	// reaches its deadline check late never calls the store, and then there is nothing to check.
	select {
	case given := <-deadline:
		require.False(t, given.deadline.Before(start.Add(quickLaneReadTimeout)), "the store is given the bound")
		require.False(t, given.deadline.After(given.calledAt.Add(quickLaneReadTimeout)), "the store is given the bound")
	case <-time.After(time.Second):
		t.Log("the read's worker reached its deadline before the store")
	}

	require.Nil(t, quickRows(t, bv, ctx, block))

	initPrometheusMetrics()
	readBackBeforeLate := promtestutil.ToFloat64(prometheusBlockValidationQuickLaneRecords.WithLabelValues(quickLaneReadBack))

	// Mined-row bitmap repair reads through the same helper without a quick-validation attempt.
	bv = &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: decorateFailingStore{}}
	bv.readExistingLanePositions(context.Background(), newQuickLanePositions(), 0, []*chainhash.Hash{{0x01}})
	require.Equal(t, readBackBeforeLate, promtestutil.ToFloat64(prometheusBlockValidationQuickLaneRecords.WithLabelValues(quickLaneReadBack)),
		"a mined-row repair read is not counted as quick validation")

	bv = &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: decorateFailingStore{stall: true, late: true}}
	ctx = bv.withQuickLanePositions(context.Background())
	quickLanePositionsFrom(ctx).add(0, lane.Pack(7, 1))
	bv.readExistingLanePositions(ctx, quickLanePositionsFrom(ctx), 0, []*chainhash.Hash{{0x01}})
	require.Nil(t, quickRows(t, bv, ctx, block), "an answer after the bound does not count")
	require.Eventually(t, func() bool { return len(bv.quickLaneReadSlots()) == 0 }, time.Second, time.Millisecond)
	require.Equal(t, readBackBeforeLate, promtestutil.ToFloat64(prometheusBlockValidationQuickLaneRecords.WithLabelValues(quickLaneReadBack)),
		"a read discarded after the deadline is not counted")

	// A store that ignores its context does not hold the block past the bound.
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })

	bv = &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: decorateFailingStore{hold: hold}}
	ctx = bv.withQuickLanePositions(context.Background())

	start = time.Now()
	bv.readExistingLanePositions(ctx, quickLanePositionsFrom(ctx), 0, []*chainhash.Hash{{0x01}})
	require.Less(t, time.Since(start), 2*quickLaneReadTimeout, "the read returns at the bound")
	require.True(t, quickLanePositionsFrom(ctx).hasFailed())

	// Reads stuck in such a store hold at most the shared slots: a later attempt starts no read,
	// times out, and the slots serve again once the store answers.
	var started atomic.Int32

	stuck := make(chan struct{})
	bv = &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: decorateFailingStore{hold: stuck, calls: &started}}
	stuckHashes := make([]*chainhash.Hash, quickLaneReadConcurrency*quickLaneReadChunk)

	for i := range stuckHashes {
		stuckHashes[i] = &chainhash.Hash{byte(i), byte(i >> 8)}
	}

	ctx = bv.withQuickLanePositions(context.Background())
	bv.readExistingLanePositions(ctx, quickLanePositionsFrom(ctx), 0, stuckHashes)
	require.Eventually(t, func() bool { return started.Load() == quickLaneReadConcurrency }, time.Second, time.Millisecond)

	ctx = bv.withQuickLanePositions(context.Background())
	bv.readExistingLanePositions(ctx, quickLanePositionsFrom(ctx), 0, stuckHashes[:1])
	require.True(t, quickLanePositionsFrom(ctx).hasFailed(), "no slot was free")
	require.Equal(t, int32(quickLaneReadConcurrency), started.Load(), "no ninth read started")

	close(stuck)

	require.Eventually(t, func() bool {
		ctx = bv.withQuickLanePositions(context.Background())
		bv.readExistingLanePositions(ctx, quickLanePositionsFrom(ctx), 0, stuckHashes[:1])

		return !quickLanePositionsFrom(ctx).hasFailed()
	}, time.Second, 10*time.Millisecond, "the slots serve again")

	// A read whose deadline has already passed reaches no store.
	var none atomic.Int32

	bv = &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: decorateFailingStore{calls: &none}}
	expired, cancelExpired := context.WithCancel(bv.withQuickLanePositions(context.Background()))
	cancelExpired()

	for range 20 {
		bv.readExistingLanePositions(expired, newQuickLanePositions(), 0, stuckHashes[:3*quickLaneReadChunk])
	}

	time.Sleep(50 * time.Millisecond)
	require.Zero(t, none.Load(), "no store call after the deadline")

	// A coinbase-only block has nothing to build and records no gate time.
	gates := laneMetric(t, "teranode_lane_gate_seconds", "stage", lane.GateStageBuild)
	ctx = bv.withQuickLanePositions(context.Background())
	require.Nil(t, quickRows(t, bv, ctx, &model.Block{TransactionCount: 1}))
	require.Equal(t, gates, laneMetric(t, "teranode_lane_gate_seconds", "stage", lane.GateStageBuild))

	// After a failed read no further chunk is read, in this batch or a later one. The first read
	// fails; the rest hold until released, so the reads in flight are the slots' worth.
	var calls atomic.Int32

	release := make(chan struct{})
	bv = &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: firstFailsStore{calls: &calls, release: release}}
	ctx = bv.withQuickLanePositions(context.Background())
	hashes := make([]*chainhash.Hash, 40*quickLaneReadChunk)

	for i := range hashes {
		hashes[i] = &chainhash.Hash{byte(i), byte(i >> 8)}
	}

	bv.readExistingLanePositions(ctx, quickLanePositionsFrom(ctx), 0, hashes)
	require.True(t, quickLanePositionsFrom(ctx).hasFailed())
	close(release)
	require.LessOrEqual(t, calls.Load(), int32(quickLaneReadConcurrency), "the reads stop once one has failed")

	// The reads that take the failed read's slot never reach the store, though no collector receives
	// the failure. The other reads hold, so a ninth store call could only come from that slot.
	var direct atomic.Int32

	release = make(chan struct{})
	bv = &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: firstFailsStore{calls: &direct, release: release}}
	dispatched := make(chan struct{})

	go func() {
		bv.dispatchLaneReads(context.Background(), hashes, make(chan laneChunkRead, 40))
		close(dispatched)
	}()

	select {
	case <-dispatched:
	case <-time.After(time.Second):
		require.Fail(t, "the dispatch did not stop at the failure")
	}

	// Each slot still taken is then a read held in the store, so no worker is left to check the flag.
	slots := bv.quickLaneReadSlots()
	require.Eventually(t, func() bool { return len(slots) == int(direct.Load())-1 }, time.Second, time.Millisecond)
	require.LessOrEqual(t, direct.Load(), int32(quickLaneReadConcurrency), "no read after the failure")
	close(release)

	// Reads already started may still land on the first store; a later batch reaches none.
	var later atomic.Int32

	bv = &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: decorateFailingStore{calls: &later}}
	bv.readExistingLanePositions(ctx, quickLanePositionsFrom(ctx), 0, hashes)
	require.Zero(t, later.Load(), "a later batch reads nothing")

	// A record not found is one without a position; the rest of the rows still go.
	bv = &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: decorateFailingStore{item: errors.NewTxNotFoundError("gone")}}
	unpositioned = laneTxsWithoutPosition(t)

	initPrometheusMetrics()
	readBack := promtestutil.ToFloat64(prometheusBlockValidationQuickLaneRecords.WithLabelValues(quickLaneReadBack))

	ctx = bv.withQuickLanePositions(context.Background())
	quickLanePositionsFrom(ctx).add(0, lane.Pack(7, 1))
	bv.readExistingLanePositions(ctx, quickLanePositionsFrom(ctx), 0, []*chainhash.Hash{{0x01}})

	require.Equal(t, rowsOf(t, []uint64{lane.Pack(7, 1)}), quickRows(t, bv, ctx, block))
	require.Equal(t, unpositioned+1, laneTxsWithoutPosition(t))
	require.Equal(t, readBack+1, promtestutil.ToFloat64(prometheusBlockValidationQuickLaneRecords.WithLabelValues(quickLaneReadBack)),
		"a record not found in a read that returned counts as read back")
}

// firstFailsStore fails its first BatchDecorate and holds every later one until release is closed.
type firstFailsStore struct {
	utxo.Store
	calls   *atomic.Int32
	release chan struct{}
}

func (s firstFailsStore) BatchDecorate(context.Context, []*utxo.UnresolvedMetaData, ...fields.FieldName) error {
	if s.calls.Add(1) == 1 {
		return errors.NewStorageError("decorate failed")
	}

	<-s.release

	return errors.NewStorageError("decorate failed")
}

// laneTxsWithoutPosition is teranode_lane_txs_without_position_total for quick validation.
func laneTxsWithoutPosition(t *testing.T) float64 {
	t.Helper()

	return laneServiceMetric(t, "teranode_lane_txs_without_position_total", laneQuickValidationService)
}

// laneCounter is the sum of a counter's samples.
func laneCounter(t *testing.T, metric string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, f := range families {
		if f.GetName() != metric {
			continue
		}

		for _, m := range f.GetMetric() {
			sum += m.GetCounter().GetValue()
		}
	}

	return sum
}

// laneServiceMetric is a counter's value for one service label.
func laneServiceMetric(t *testing.T, metric, service string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, f := range families {
		if f.GetName() != metric {
			continue
		}

		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "service" && l.GetValue() == service && m.GetCounter() != nil {
					sum += m.GetCounter().GetValue()
				}
			}
		}
	}

	return sum
}

// Under strict lane input the store refuses a block's spend of a parent without a lane position on
// every route, and quick validation fails the batch as a local fault, at once and again on a repeat.
func TestQuickValidationRefusesAParentWithoutALanePosition(t *testing.T) {
	kinds := append([]quickLaneStore{
		{name: "utxoset", outpointOnly: true, open: openQuickLaneUtxosetPrepared},
	}, quickLaneStores()[1:]...)

	for _, kind := range kinds {
		t.Run(kind.name, func(t *testing.T) {
			bv, store, source := newQuickLaneHarness(t, kind)

			root, key := seedRoot(t, store, 2, "STRICT_POS_"+kind.name)

			taker, ok := utxo.As[utxo.LanePositionTaker](store)
			require.True(t, ok)
			taker.SetLanePositionSource(nil)
			rootNone, keyNone := seedRoot(t, store, 2, "STRICT_NONE_"+kind.name)
			taker.SetLanePositionSource(source)

			bv.settings.UtxoStore.SetLaneConversionFinished(true)

			a0 := spendOf(t, key, root, 0, 90_000)
			a1 := spendOf(t, keyNone, rootNone, 0, 90_000)
			// c spends a0, earlier in the list, and rootNone: on Aerospike a child of a parent in the
			// list is created before its spends, so the refusal must come before that create.
			outKey, _ := bec.PrivateKeyFromBytes([]byte("netted-out"))
			c := transactions.Create(t,
				transactions.WithPrivateKey(outKey),
				transactions.WithInput(a0, 0),
				transactions.WithInput(rootNone, 1),
				transactions.WithP2PKHOutputs(1, 150_000, outKey.PubKey()),
			)
			layout := [][]*bt.Tx{{a0, a1, c}}
			block := netBlockFor(layout)

			refusals := func() float64 {
				return laneServiceMetric(t, "teranode_lane_strict_refusals_total", laneQuickValidationService)
			}
			before := refusals()

			for attempt := 0; attempt < 2; attempt++ {
				err := bv.createAndSpendUTXOsForBatch(context.Background(), block, quickLaneBatch(t, bv, block, layout, 0, 1, kind.outpointOnly))
				require.ErrorIs(t, err, errors.ErrServiceError, "attempt %d", attempt)
				require.True(t, utxo.IsLaneParentMissing(err), "attempt %d: %v", attempt, err)
			}

			require.Equal(t, before+2, refusals())

			for _, refused := range []*bt.Tx{a1, c} {
				_, err := store.Get(context.Background(), refused.TxIDChainHash(), fields.Fee)
				require.ErrorIs(t, err, errors.ErrTxNotFound, "the refused transaction is not written")
			}

			requireUnspentOutput(t, store, rootNone, 0)
			requireUnspentOutput(t, store, rootNone, 1)

			// Lenient again, the same block applies: the refusals left nothing in its way.
			bv.settings.UtxoStore.SetLaneConversionFinished(false)
			require.NoError(t, bv.createAndSpendUTXOsForBatch(context.Background(), block, quickLaneBatch(t, bv, block, layout, 0, 1, kind.outpointOnly)))
		})
	}
}

// requireUnspentOutput checks that output vout of parent has no spender.
func requireUnspentOutput(t *testing.T, store utxo.Store, parent *bt.Tx, vout uint32) {
	t.Helper()

	utxoHash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[vout], vout)
	require.NoError(t, err)

	resp, err := store.GetSpend(context.Background(), &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: vout, UTXOHash: utxoHash})
	require.NoError(t, err)
	require.Nil(t, resp.SpendingData, "%s:%d is spent", parent.TxIDChainHash(), vout)
}

// commitBlock stores a quick-validated block and its mined step gives it its rows, which the lane
// reader and the pruner's lane rule then judge; it stores nothing when its positions cannot be read.
func TestQuickValidatedBlockCommit(t *testing.T) {
	t.Run("rows reach the reader and the pruner", func(t *testing.T) {
		f := newQuickLaneCommitFixture(t, "QUICK_LANE_READER")
		bv, store, client, kind, layout, txs, block := f.bv, f.store, f.client, f.kind, f.layout, f.txs, f.block
		blockChainStore := f.blockChainStore

		ctx := context.Background()
		logger := ulogger.TestLogger{}

		withSubtreeFiles(t, f)

		attempt := quickValidateAttempt(t, bv, block, layout, kind, 0, len(layout))
		require.NoError(t, bv.commitBlock(attempt, block, "", "test"))

		positions := storedLanePositions(t, store, txs)

		stored, err := client.LaneMapRows(ctx, block.ID)
		require.NoError(t, err)
		require.Equal(t, storedRowsWant(t, f, positions), stored, "the rows went with the block")

		// The reader settles a block once it is the lane depth deep: the retention with the test
		// settings' override on, 3 here; three more blocks put it there.
		bv.settings.GlobalBlockHeightRetention = 3
		require.Equal(t, uint32(3), bv.settings.LaneDepth())

		parent := block
		for height := uint32(2); height <= 4; height++ {
			next := quickLaneChainBlock(t, parent.Hash(), height, &model.Block{TransactionCount: 1})
			_, _, err = blockChainStore.StoreBlock(ctx, next, "")
			require.NoError(t, err)

			parent = next
		}

		readerCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		r := lanereader.Start(readerCtx, logger, bv.settings, client)
		require.NotNil(t, r)
		require.Eventually(t, func() bool { return r.Snapshot() != nil && r.Snapshot().TipHeight() == 4 }, 30*time.Second, 50*time.Millisecond)

		v := r.MainView()

		for i, pos := range positions {
			require.True(t, v.Lookup(pos).Mined, "transaction %d of the quick-validated block is mined", i)
		}

		judge := r.PruneJudge(lanereader.PruneStoreUtxoset)
		defer judge.Done()

		// a0 is spent by a1, both in the quick-validated block.
		verdict := judge.Judge(lanereader.TodayDelete, &lanereader.PruneCandidate{
			ParentPos: positions[0],
			Spenders:  []lanereader.PruneSpender{{Pos: positions[1]}},
		})
		require.Equal(t, lanereader.PruneVerdict{Lanes: lanereader.PruneDelete, Reason: lanereader.ReasonSettled}, verdict)
	})

	// Full validation of the same block stores it without rows and not yet mined, finding the subtree
	// files quick validation wrote. Whichever stores it first, the block ends mined with its records'
	// rows: from quick validation's own mined step, or from the setMined worker reading the lane
	// bitmaps files quick validation wrote. A redo changes nothing.
	for _, fullFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("full validation stores the block first=%t", fullFirst), func(t *testing.T) {
			f := newQuickLaneCommitFixture(t, fmt.Sprintf("QUICK_LANE_RACE_%t", fullFirst))
			bv, store, client, kind, layout, txs, block := f.bv, f.store, f.client, f.kind, f.layout, f.txs, f.block
			withSubtreeFiles(t, f)

			ctx := context.Background()
			failures := laneMetric(t, "teranode_lane_row_insert_failures_total", "block", lane.BlockPeer)

			// Full validation's own copy of the block, with no ID: the store gives it one.
			full := &model.Block{Header: block.Header, CoinbaseTx: block.CoinbaseTx, Subtrees: block.Subtrees, TransactionCount: block.TransactionCount, Height: block.Height}
			storeInFull := func() error {
				return client.AddBlock(ctx, full, "legacy", append(bv.buildAddBlockOpts(ctx, full), blockchainoptions.WithSubtreesSet(true))...)
			}

			attempt := quickValidateAttempt(t, bv, block, layout, kind, 0, len(layout))

			if fullFirst {
				f.dropReservation(t)
				require.NoError(t, storeInFull())
			}

			require.NoError(t, bv.commitBlock(attempt, block, "", "test"))

			if !fullFirst {
				require.Error(t, storeInFull(), "the block is stored already")
			}

			want := storedRowsWant(t, f, storedLanePositions(t, store, txs))

			require.Equal(t, !fullFirst, blockMined(t, f), "quick validation's own store is mined by its own mined step")

			if fullFirst {
				require.Empty(t, storedRows(t, f), "full validation stored the block without rows")
				require.NoError(t, bv.setTxMinedStatus(ctx, block.Hash()))
			}

			require.True(t, blockMined(t, f))
			require.Equal(t, want, storedRows(t, f))

			redo := quickValidateAttempt(t, bv, block, layout, kind, 0, len(layout))
			require.NoError(t, bv.commitBlock(redo, block, "", "test"))

			require.Equal(t, want, storedRows(t, f), "a redo changes no row")
			require.Equal(t, failures, laneMetric(t, "teranode_lane_row_insert_failures_total", "block", lane.BlockPeer), "no insert failed")
		})
	}

	t.Run("a failed position read stores nothing, and the redo stores the block mined with its rows", func(t *testing.T) {
		f := newQuickLaneCommitFixture(t, "QUICK_LANE_READ_FAILS")
		bv, store, client, kind, layout, txs, block := f.bv, f.store, f.client, f.kind, f.layout, f.txs, f.block
		withSubtreeFiles(t, f)

		ctx := context.Background()

		// The first attempt is cut off after its first subtree, so the redo finds those records.
		quickValidateAttempt(t, bv, block, layout, kind, 0, 1)

		bv.utxoStore = decorateFailingStore{Store: store, whole: errors.NewStorageError("decorate failed")}

		redo := quickValidateAttempt(t, bv, block, layout, kind, 0, len(layout))
		_, complete := bv.writeQuickLaneBitmaps(redo, block)
		require.False(t, complete)

		err := bv.commitBlock(redo, block, "", "test")
		require.True(t, errors.IsTransientLocalError(err), "a local fault the legacy park keeps the block for, not a rejection: %v", err)

		exists, err := client.GetBlockExists(ctx, block.Hash())
		require.NoError(t, err)
		require.False(t, exists, "not stored")

		for i := range block.Subtrees {
			_, err = bv.subtreeStore.Get(ctx, block.Subtrees[i][:], fileformat.FileTypeSubtreeLaneBitmaps)
			require.ErrorIs(t, err, errors.ErrNotFound, "no lane bitmaps file for subtree %d", i)
		}

		bv.utxoStore = store

		again := quickValidateAttempt(t, bv, block, layout, kind, 0, len(layout))
		require.NoError(t, bv.commitBlock(again, block, "", "test"))

		require.True(t, blockMined(t, f))
		require.Equal(t, storedRowsWant(t, f, storedLanePositions(t, store, txs)), storedRows(t, f))
	})

	// A catch-up worker failing on another block cancels the run's context while the commit is past
	// AddBlock; the mined step still stores the rows and marks the block.
	t.Run("a catch-up cancelled once the block is stored still gives it its rows and marks it", func(t *testing.T) {
		f := newQuickLaneCommitFixture(t, "QUICK_LANE_CATCHUP_CANCELLED")
		withSubtreeFiles(t, f)

		attempt := quickValidateAttempt(t, f.bv, f.block, f.layout, f.kind, 0, len(f.layout))

		ctx, cancel := context.WithCancel(attempt)
		defer cancel()

		f.bv.blockchainClient = &cancelAfterAddBlockChain{ClientI: f.client, cancel: cancel}

		require.NoError(t, f.bv.commitBlock(ctx, f.block, "", "test"))
		require.Error(t, ctx.Err(), "precondition: the catch-up was cancelled during the commit")

		require.True(t, blockMined(t, f))
		require.Equal(t, storedRowsWant(t, f, storedLanePositions(t, f.store, f.txs)), storedRows(t, f))
	})

	t.Run("a lane bitmaps file not written stores nothing, counted as write_failed", func(t *testing.T) {
		f := newQuickLaneCommitFixture(t, "QUICK_LANE_WRITE_FAILS")
		bv, client, kind, layout, block := f.bv, f.client, f.kind, f.layout, f.block
		withSubtreeFiles(t, f)

		bv.subtreeStore = laneBitmapsRefusingStore{Store: bv.subtreeStore}
		writeFailed := laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsWriteFailed)

		attempt := quickValidateAttempt(t, bv, block, layout, kind, 0, len(layout))
		require.True(t, errors.IsTransientLocalError(bv.commitBlock(attempt, block, "", "test")))
		require.Equal(t, writeFailed+1, laneMetric(t, "teranode_lane_missing_bitmaps_total", "reason", lane.MissingBitmapsWriteFailed))

		exists, err := client.GetBlockExists(context.Background(), block.Hash())
		require.NoError(t, err)
		require.False(t, exists, "not stored")
	})
}

// cancelAfterAddBlockChain cancels the caller's context once AddBlock has stored the block.
type cancelAfterAddBlockChain struct {
	blockchain.ClientI
	cancel context.CancelFunc
}

func (c *cancelAfterAddBlockChain) AddBlock(ctx context.Context, block *model.Block, peerID string, opts ...blockchainoptions.StoreBlockOption) error {
	err := c.ClientI.AddBlock(ctx, block, peerID, opts...)
	c.cancel()

	return err
}

// laneBitmapsRefusingStore refuses every lane bitmaps file write, as a full disk would.
type laneBitmapsRefusingStore struct {
	blob.Store
}

func (s laneBitmapsRefusingStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...bloboptions.FileOption) error {
	if fileType == fileformat.FileTypeSubtreeLaneBitmaps {
		return errors.NewStorageError("lane bitmaps write refused")
	}

	return s.Store.Set(ctx, key, fileType, value, opts...)
}

// withQuickLaneBlockchain gives bv a blockchain client over a fresh SQLite blockchain store.
func withQuickLaneBlockchain(t *testing.T, bv *BlockValidation) (blockchain_store.Store, blockchain.ClientI) {
	t.Helper()

	blockChainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, bv.settings)
	require.NoError(t, err)
	startBlockIDsApart(t, blockChainStore)

	client, err := blockchain.NewLocalClient(ulogger.TestLogger{}, bv.settings, blockChainStore, nil, nil)
	require.NoError(t, err)

	bv.blockchainClient = client

	return blockChainStore, client
}

// quickLaneCommitFixture is a quick-validation block over a utxoset store at shadow, as block 1 of a
// real SQLite blockchain store, with its ID reserved, ready for an attempt and commitBlock.
type quickLaneCommitFixture struct {
	bv              *BlockValidation
	store           utxo.Store
	blockChainStore blockchain_store.Store
	client          blockchain.ClientI
	kind            quickLaneStore
	layout          [][]*bt.Tx
	txs             []*bt.Tx
	block           *model.Block
	source          *quickLaneSource
}

func newQuickLaneCommitFixture(t *testing.T, seed string) quickLaneCommitFixture {
	t.Helper()

	return newQuickLaneCommitFixtureOn(t, quickLaneStores()[0], seed)
}

// newQuickLaneCommitFixtureOn is newQuickLaneCommitFixture over kind. Each of extra builds a
// transaction over the block's root, appended to its last subtree.
func newQuickLaneCommitFixtureOn(t *testing.T, kind quickLaneStore, seed string, extra ...func(t *testing.T, root *bt.Tx) *bt.Tx) quickLaneCommitFixture {
	t.Helper()

	initPrometheusMetrics()

	f := quickLaneCommitFixture{kind: kind}
	f.bv, f.store, f.source = newQuickLaneHarness(t, f.kind)
	f.blockChainStore, f.client = withQuickLaneBlockchain(t, f.bv)

	root, key := seedRoot(t, f.store, 4, seed)

	var fixture *model.Block

	f.layout, f.txs, fixture = quickLaneBlock(t, key, root)

	if len(extra) > 0 {
		last := len(f.layout) - 1

		for _, build := range extra {
			tx := build(t, root)
			f.layout[last] = append(f.layout[last], tx)
			f.txs = append(f.txs, tx)
		}

		fixture = netBlockFor(f.layout)
	}

	// Block 1 on genesis, its header committing to its coinbase and transactions, with the ID
	// quick validation reserves for it.
	f.block = quickLaneChainBlock(t, f.bv.settings.ChainCfgParams.GenesisHash, 1, fixture)

	leaves := make([]chainhash.Hash, 0, 1+len(f.txs))
	leaves = append(leaves, *f.block.CoinbaseTx.TxIDChainHash())

	for _, tx := range f.txs {
		leaves = append(leaves, *tx.TxIDChainHash())
	}

	f.block.Header.HashMerkleRoot = merkleRootOf(leaves)
	for ok, _, _ := f.block.Header.HasMetTargetDifficulty(); !ok; ok, _, _ = f.block.Header.HasMetTargetDifficulty() {
		f.block.Header.Nonce++
	}

	id, err := f.client.AssignBlockID(context.Background(), f.block.Hash())
	require.NoError(t, err)

	f.block.ID, err = blockIDToUint32(id, f.block.Hash().String())
	require.NoError(t, err)

	return f
}

// dropReservation clears the block's id reservation, the durable row and this process's copy. This
// branch's StoreBlock does not check it for a block stored with no id; bsv-blockchain/teranode#2372
// refuses such a store while the reservation is held, so the tests also pass merged with it.
func (f quickLaneCommitFixture) dropReservation(t *testing.T) {
	t.Helper()

	clearer, ok := f.blockChainStore.(interface {
		ClearBlockIDReservations(ctx context.Context) (int64, error)
	})
	require.True(t, ok, "the fixture's blockchain store clears reservations")

	cleared, err := clearer.ClearBlockIDReservations(context.Background())
	require.NoError(t, err)
	require.Equal(t, int64(1), cleared, "the block's reservation was held")
}

// quickLaneChainBlock is fixture as a block at height on parent, with a header that meets the
// regtest target.
func quickLaneChainBlock(t *testing.T, parent *chainhash.Hash, height uint32, fixture *model.Block) *model.Block {
	t.Helper()

	coinbase := transactions.Create(t,
		transactions.WithCoinbaseData(height, "/quick-lane/"),
		transactions.WithP2PKHOutputs(1, 50*100_000_000, quickLaneCoinbaseKey(t)),
	)

	nBits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	header := &model.BlockHeader{
		Version:        1,
		HashPrevBlock:  parent,
		HashMerkleRoot: coinbase.TxIDChainHash(),
		Timestamp:      uint32(time.Now().Unix()) + height, //nolint:gosec // a test timestamp
		Bits:           *nBits,
	}

	for ok := false; !ok; header.Nonce++ {
		ok, _, _ = header.HasMetTargetDifficulty()
		if ok {
			break
		}
	}

	subtrees := fixture.Subtrees
	for i := range subtrees {
		subtrees[i] = &chainhash.Hash{byte(height), byte(i + 1)}
	}

	return &model.Block{
		Header:           header,
		CoinbaseTx:       coinbase,
		Subtrees:         subtrees,
		TransactionCount: fixture.TransactionCount,
		Height:           height,
	}
}

func quickLaneCoinbaseKey(t *testing.T) *bec.PublicKey {
	t.Helper()

	_, publicKey := bec.PrivateKeyFromBytes([]byte("quick-lane-coinbase"))

	return publicKey
}

// A cold allocator at the default grant settings hands out four netted ranges' positions back to
// back, as quick validation takes them, with no take failing or waiting near the 5 s take wait.
func TestQuickValidationTakesARangesPositionsWithoutStalling(t *testing.T) {
	tSettings := testutil.CreateBaseTestSettings(t)
	logger := ulogger.TestLogger{}

	blockChainStore, err := blockchain_store.NewStore(logger, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)

	client, err := blockchain.NewLocalClient(logger, tSettings, blockChainStore, nil, nil)
	require.NoError(t, err)

	a := lane.NewAllocator(client, "quick-lane-test", lane.Timings{
		Renew: tSettings.BlockChain.LaneLeaseRenewInterval,
		Stop:  tSettings.BlockChain.LaneLeaseStopAfter,
	}, logger)

	t.Cleanup(func() { _ = a.Close() })

	ctx := context.Background()

	const ranges, perRange = 4, defaultNetRange

	var longest time.Duration

	grants, waits := laneCounter(t, "teranode_lane_grants_total"), laneCounter(t, "teranode_lane_waits_total")
	start := time.Now()
	seen := map[uint64]struct{}{}

	for range ranges * perRange {
		took := time.Now()

		v, err := a.Next(ctx)
		require.NoError(t, err)

		longest = max(longest, time.Since(took))

		_, dup := seen[v]
		require.False(t, dup, "a position is handed out once")

		seen[v] = struct{}{}
	}

	t.Logf("took %d positions in %v, longest take %v, %v grants, %v takes waited for one", ranges*perRange, time.Since(start), longest,
		laneCounter(t, "teranode_lane_grants_total")-grants, laneCounter(t, "teranode_lane_waits_total")-waits)

	require.Less(t, longest, time.Second, "no take waits anywhere near the allocator's 5 s take wait")
}

// BenchmarkQuickLaneRows is what quick validation adds per block at shadow, on blocks the size of
// mainnet blocks 635,141 and 804,142, the largest of 2019 to 2021 and the largest below 945,000.
func BenchmarkQuickLaneRows(b *testing.B) {
	tSettings := testutil.CreateBaseTestSettings(b)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	bv := &BlockValidation{logger: ulogger.TestLogger{}, settings: tSettings}

	for _, blk := range []struct {
		name string
		txs  int
	}{
		{"635141", 1_324_314},
		{"804142", 7_126_502},
	} {
		b.Run(blk.name, func(b *testing.B) {
			block := &model.Block{Subtrees: []*chainhash.Hash{{}}, TransactionCount: uint64(blk.txs) + 1} //nolint:gosec // a test count

			list := make([]utxo.SpendAndCreateMultiResult, defaultNetRange)
			metas := make([]meta.Data, defaultNetRange)
			subtreeIdxs := make([]int, defaultNetRange)

			for i := range list {
				list[i] = utxo.SpendAndCreateMultiResult{Status: utxo.MultiTxCreated, Meta: &metas[i]}
			}

			var heap uint64

			var rowBytes int

			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				ctx := bv.withQuickLanePositions(context.Background())
				q := quickLanePositionsFrom(ctx)

				var position uint64

				for done := 0; done < blk.txs; done += len(list) {
					n := min(len(list), blk.txs-done)

					for i := range n {
						position++
						if position%10_000 == 0 {
							position++
						}

						metas[i].LanePosition = lane.Pack(7, position)
					}

					q.addCreated(list[:n], subtreeIdxs[:n])
				}

				rows := quickRows(b, bv, ctx, block)

				b.StopTimer()

				heap = 0
				for _, bm := range q.subtrees[0] {
					heap += bm.GetSizeInBytes()
				}

				rowBytes = 0
				for _, r := range rows {
					rowBytes += lane.RowFixedBytes + len(r.HoleData)
				}

				b.StartTimer()
			}

			b.ReportMetric(float64(heap)/(1<<20), "bitmap-MB")
			b.ReportMetric(float64(rowBytes), "row-bytes")
		})
	}
}

// quickRows writes the lane bitmaps files of the positions ctx collected for block, as quick
// validation's commit does, and returns the rows those positions make: nil when the files are
// incomplete or hold no position.
func quickRows(t testing.TB, bv *BlockValidation, ctx context.Context, block *model.Block) []lane.MapRow {
	t.Helper()

	if _, complete := bv.writeQuickLaneBitmaps(ctx, block); !complete {
		return nil
	}

	q := quickLanePositionsFrom(ctx)
	if q == nil || len(block.Subtrees) == 0 {
		return nil
	}

	built, err := lane.BuildBlockRows(q.subtreeBitmaps(len(block.Subtrees)))
	require.NoError(t, err)

	return built.Rows
}

// markHookStore runs before ahead of the first mark, and lostMined in place of the first mined write,
// which it answers as done. It records what it was asked to mark.
type markHookStore struct {
	utxo.Store
	before    func()
	lostMined func(hashes []*chainhash.Hash)
	marked    []chainhash.Hash
}

func (s *markHookStore) Unwrap() utxo.Store { return s.Store }

func (s *markHookStore) SetMinedMulti(ctx context.Context, hashes []*chainhash.Hash, info utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	if lost := s.lostMined; lost != nil {
		s.lostMined = nil

		lost(hashes)

		return map[chainhash.Hash][]uint32{}, nil
	}

	return s.Store.SetMinedMulti(ctx, hashes, info)
}

func (s *markHookStore) MarkBlockSeen(ctx context.Context, hashes []chainhash.Hash) ([]bool, error) {
	if before := s.before; before != nil {
		s.before = nil

		before()
	}

	s.marked = append(s.marked, hashes...)

	return s.Store.MarkBlockSeen(ctx, hashes)
}

// A transaction a block found already stored stays, with its input spent, whenever block assembly's
// refusal lands, and a replayed block applies again. At lanes off a mined write comes before the mark.
func TestQuickValidationKeepsWhatABlockHolds(t *testing.T) {
	for _, step := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationLanes} {
		stores := quickLaneStores()[:3]

		// At lanes utxoset opens only on a database with the lane columns.
		if step == settings.LaneMigrationLanes {
			stores[0].open = openQuickLaneUtxosetPrepared
		}

		for _, kind := range stores {
			for _, skipLock := range []bool{false, true} {
				t.Run(fmt.Sprintf("lane step %v %s skip lock %t", step, kind.name, skipLock), func(t *testing.T) {
					bv, store, _ := newQuickLaneHarnessAt(t, kind, step)
					bv.settings.BlockValidation.QuickValidateSkipUtxoLock = skipLock

					hook := &markHookStore{Store: store}
					bv.utxoStore = hook

					apply := func(t *testing.T, block *model.Block, layout [][]*bt.Tx) error {
						t.Helper()

						ctx := bv.withQuickLanePositions(context.Background())

						return bv.createAndSpendUTXOsForBatch(ctx, block, quickLaneBatch(t, bv, block, layout, 0, len(layout), kind.outpointOnly))
					}

					// fixture is a block whose transaction shed spends output 1 of root and has no child
					// in it, and a second spender of that output.
					fixture := func(t *testing.T, seed string) (layout [][]*bt.Tx, txs []*bt.Tx, block *model.Block, shed, other *bt.Tx) {
						t.Helper()

						root, key := seedRoot(t, store, 4, seed+kind.name)
						layout, txs, block = quickLaneBlock(t, key, root)

						return layout, txs, block, txs[2], spendOf(t, key, root, 1, 60_000)
					}

					// storedByValidator stores tx as the validator does before block assembly takes it.
					storedByValidator := func(t *testing.T, tx *bt.Tx) []*utxo.Spend {
						t.Helper()

						_, spends, err := store.SpendAndCreate(context.Background(), tx, 101, utxo.WithLocked(true))
						require.NoError(t, err)

						return spends
					}

					requireRefused := func(t *testing.T, err error) {
						t.Helper()

						unwind, ok := utxo.AsUnwindError(err)
						require.True(t, ok, "the delete of a transaction a block holds is refused, got %v", err)
						require.Equal(t, utxo.UnwindRefused, unwind.Outcome, "%v", err)
					}

					blockIDsOf := func(t *testing.T, tx *bt.Tx) []uint32 {
						t.Helper()

						got, err := store.Get(context.Background(), tx.TxIDChainHash(), fields.BlockIDs)
						require.NoError(t, err)

						return got.BlockIDs
					}

					requireHeld := func(t *testing.T, tx, other *bt.Tx) {
						t.Helper()

						_, err := store.Get(context.Background(), tx.TxIDChainHash())
						require.NoError(t, err, "the transaction the block holds is stored")

						_, _, err = store.SpendAndCreate(context.Background(), other, 101)
						require.ErrorIs(t, err, errors.ErrSpent, "its input stays spent")
					}

					t.Run("refused after the block", func(t *testing.T) {
						layout, _, block, shed, other := fixture(t, "LANES_HELD_AFTER_")
						spends := storedByValidator(t, shed)

						require.NoError(t, apply(t, block, layout))

						requireRefused(t, store.DeleteCompleteAndUnspend(context.Background(), shed.TxIDChainHash(), spends, true))
						requireHeld(t, shed, other)
					})

					t.Run("refused between the list and the mark", func(t *testing.T) {
						layout, _, block, shed, other := fixture(t, "LANES_HELD_BETWEEN_")
						spends := storedByValidator(t, shed)

						var (
							fired       bool
							minedAtMark []uint32
							deleteErr   error
						)

						hook.before = func() {
							fired = true
							minedAtMark = blockIDsOf(t, shed)
							deleteErr = store.DeleteCompleteAndUnspend(context.Background(), shed.TxIDChainHash(), spends, true)
						}

						err := apply(t, block, layout)
						require.True(t, fired, "the apply marks what it found stored")

						// A record already in the block refuses the delete: at lanes off the mined write comes
						// first, and utxoset's netted list records the block. Otherwise only the mark does.
						if step == settings.LaneMigrationOff || kind.name == "utxoset" {
							require.Contains(t, minedAtMark, block.ID)
							requireRefused(t, deleteErr)
							require.NoError(t, err)
						} else {
							require.Empty(t, minedAtMark)
							require.NoError(t, deleteErr, "nothing refuses the delete before the mark")
							require.ErrorIs(t, err, errors.ErrServiceError, "the block is retried")
							require.NoError(t, apply(t, block, layout), "the retry stores the transaction again")
						}

						requireHeld(t, shed, other)
					})

					// utxoset runs its delete and mined write one at a time in the database, and has no such bins.
					if step == settings.LaneMigrationOff && kind.name != "utxoset" {
						// The claim lands after the mined write's read, and the rollback overwrites the write.
						t.Run("refused too late for the mined write", func(t *testing.T) {
							layout, _, block, shed, other := fixture(t, "LANES_HELD_LOST_")
							spends := storedByValidator(t, shed)

							var (
								lost      []*chainhash.Hash
								deleteErr error
							)

							hook.lostMined = func(hashes []*chainhash.Hash) {
								lost = hashes
								deleteErr = store.DeleteCompleteAndUnspend(context.Background(), shed.TxIDChainHash(), spends, true)
							}

							err := apply(t, block, layout)
							require.Equal(t, []*chainhash.Hash{shed.TxIDChainHash()}, lost, "the one mined write is the shed transaction's")
							require.NoError(t, deleteErr, "nothing refuses the delete before the mined write")
							require.ErrorIs(t, err, errors.ErrServiceError, "the block is retried")

							require.NoError(t, apply(t, block, layout), "the retry stores the transaction again")
							requireHeld(t, shed, other)
							require.Contains(t, blockIDsOf(t, shed), block.ID)
						})

						t.Run("a creating bin with no attempt token", func(t *testing.T) {
							layout, txs, block, _, _ := fixture(t, "LANES_STALE_CREATING_")
							require.NoError(t, apply(t, block, layout))

							// a3 has its parent in the list and no child in it, so the list write leaves the bin.
							aero, ok := utxo.As[*utxoaerospike.Store](store)
							require.True(t, ok)

							key, err := aerospike.NewKey(aero.GetNamespace(), aero.GetName(), txs[3].TxIDChainHash()[:])
							require.NoError(t, err)

							policy := util.GetAerospikeWritePolicy(aero.GetSettings(), 0)
							policy.Expiration = aerospike.TTLDontUpdate
							require.NoError(t, aero.GetClient().PutBins(policy, key, aerospike.NewBin(fields.Creating.String(), true)))

							stale, err := aero.GetClient().Get(util.GetAerospikeReadPolicy(aero.GetSettings()), key, fields.Attempt.String())
							require.NoError(t, err)
							require.NotContains(t, stale.Bins, fields.Attempt.String())

							require.NoError(t, apply(t, block, layout), "the stale bin does not stop the block")

							rec, err := aero.GetClient().Get(util.GetAerospikeReadPolicy(aero.GetSettings()), key, fields.Creating.String())
							require.NoError(t, err)
							require.NotContains(t, rec.Bins, fields.Creating.String())
						})
					}

					t.Run("replayed", func(t *testing.T) {
						layout, txs, block, shed, other := fixture(t, "LANES_REPLAYED_")

						require.NoError(t, apply(t, block, layout))

						hook.marked = nil

						require.NoError(t, apply(t, block, layout), "a replayed block applies again")
						require.ElementsMatch(t, txidsOf(txs), hook.marked, "the replay marks every transaction of the block")

						requireHeld(t, shed, other)
					})
				})
			}
		}
	}
}
