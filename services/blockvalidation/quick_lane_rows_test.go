package blockvalidation

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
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
		first, err := utxoset.New(context.Background(), ulogger.TestLogger{}, tSettings, storeURL)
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

	tSettings := quickTestSettings(t, true)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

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

// attemptList is one list quick validation gave the store: its first transaction, the block attempt
// it carried and the error the store returned.
type attemptList struct {
	first   chainhash.Hash
	attempt utxo.BlockAttempt
	err     error
}

// attemptRecorder records every list the store is given and the position reads, and runs after,
// when set, once a list has returned.
type attemptRecorder struct {
	utxo.Store
	mu            sync.Mutex
	lists         []attemptList
	positionReads int
	after         func(err error)
}

func (r *attemptRecorder) Unwrap() utxo.Store        { return r.Store }
func (r *attemptRecorder) NetsBelowCheckpoint() bool { return utxo.NetsBelowCheckpoint(r.Store) }

func (r *attemptRecorder) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	o := &utxo.CreateOptions{}
	for _, opt := range opts {
		opt(o)
	}

	results, err := r.Store.SpendAndCreateMulti(ctx, txs, blockHeight, opts...)

	list := attemptList{first: *txs[0].TxIDChainHash(), err: err}
	if o.BlockAttempt != nil {
		list.attempt = *o.BlockAttempt
	}

	r.mu.Lock()
	r.lists = append(r.lists, list)
	r.mu.Unlock()

	if r.after != nil {
		r.after(err)
	}

	return results, err
}

func (r *attemptRecorder) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, names ...fields.FieldName) error {
	if slices.Contains(names, fields.LanePosition) {
		r.mu.Lock()
		r.positionReads++
		r.mu.Unlock()
	}

	return r.Store.BatchDecorate(ctx, items, names...)
}

// lanesQuickFixture is a block of one subtree, block 1 of a real blockchain store, over a utxoset
// store at utxostore_laneMigration lanes whose lists are recorded, with a connection to its database.
type lanesQuickFixture struct {
	quickLaneCommitFixture
	rec  *attemptRecorder
	dsn  *url.URL
	db   *pgx.Conn
	root *bt.Tx
}

// openLanesUtxoset opens a utxoset store on dsn at the step tSettings names, taking its positions
// from source, at the default retention.
func openLanesUtxoset(t *testing.T, tSettings *settings.Settings, dsn *url.URL, source *quickLaneSource) *utxoset.Store {
	t.Helper()

	retention := tSettings.GlobalBlockHeightRetention
	tSettings.GlobalBlockHeightRetention = utxoset.ReferenceRetentionBlocks

	defer func() { tSettings.GlobalBlockHeightRetention = retention }()

	store, err := utxoset.New(context.Background(), ulogger.TestLogger{}, tSettings, dsn)
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close(context.Background()) })

	store.SetLanePositionSource(source)
	require.NoError(t, store.SetBlockHeight(100))

	return store
}

// newLanesQuickFixture is a lanesQuickFixture whose block holds n transactions, each spending one
// output of root, handed to the store in lists of netRange positions.
func newLanesQuickFixture(t *testing.T, n, netRange int) lanesQuickFixture {
	t.Helper()

	initPrometheusMetrics()

	dsn, cleanup, err := tpostgres.SetupTestPostgresContainer()
	if err != nil {
		testutil.SkipIfContainerUnavailable(t, err)
		t.Fatalf("postgres container unavailable: %v", err)
	}

	t.Cleanup(func() { _ = cleanup() })

	f := lanesQuickFixture{}

	f.dsn, err = url.Parse(dsn)
	require.NoError(t, err)

	tSettings := quickTestSettings(t, true)
	tSettings.BlockValidation.QuickValidateNetRange = netRange

	f.source = &quickLaneSource{lane: 7}

	// The lane columns go in below lanes, as prepare-lane-schema adds them before a node switches.
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	prepare := openLanesUtxoset(t, tSettings, f.dsn, f.source)
	require.NoError(t, prepare.PrepareLaneSchema(context.Background()))
	require.NoError(t, prepare.Close(context.Background()))

	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	f.store = openLanesUtxoset(t, tSettings, f.dsn, f.source)
	f.rec = &attemptRecorder{Store: f.store}
	f.bv = newQuickTestBlockValidation(t, tSettings, f.rec)
	f.blockChainStore, f.client = withQuickLaneBlockchain(t, f.bv)

	f.db, err = pgx.Connect(context.Background(), dsn)
	require.NoError(t, err)

	t.Cleanup(func() { _ = f.db.Close(context.Background()) })

	root, key := seedRoot(t, f.store, n, "QUICK_LANES_ATTEMPT")
	f.root = root

	for i := range n {
		f.txs = append(f.txs, spendOf(t, key, root, uint32(i), 90_000)) //nolint:gosec // a test index
	}

	f.layout = [][]*bt.Tx{f.txs}
	f.block = quickLaneChainBlock(t, tSettings.ChainCfgParams.GenesisHash, 1, netBlockFor(f.layout))
	withSubtreeFiles(t, f.quickLaneCommitFixture)

	leaves := make([]chainhash.Hash, 0, 1+len(f.txs))
	leaves = append(leaves, *f.block.CoinbaseTx.TxIDChainHash())
	for _, tx := range f.txs {
		leaves = append(leaves, *tx.TxIDChainHash())
	}

	f.block.Header.HashMerkleRoot = merkleRootOf(leaves)
	for ok, _, _ := f.block.Header.HasMetTargetDifficulty(); !ok; ok, _, _ = f.block.Header.HasMetTargetDifficulty() {
		f.block.Header.Nonce++
	}

	return f
}

// sql runs statement on the store's database.
func (f lanesQuickFixture) sql(t *testing.T, statement string, args ...any) {
	t.Helper()

	_, err := f.db.Exec(context.Background(), statement, args...)
	require.NoError(t, err)
}

// count is the number statement returns.
func (f lanesQuickFixture) count(t *testing.T, statement string, args ...any) int {
	t.Helper()

	var n int
	require.NoError(t, f.db.QueryRow(context.Background(), statement, args...).Scan(&n))

	return n
}

// failRecordOf makes the database fail the first times inserts of tx's tx_below row, which fails
// the chunk that holds it and leaves the chunks committed before it.
func (f lanesQuickFixture) failRecordOf(t *testing.T, tx *bt.Tx, times int) {
	t.Helper()

	f.sql(t, `CREATE SEQUENCE quick_fault`)
	f.sql(t, `CREATE FUNCTION quick_fault() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	IF nextval('quick_fault') <= TG_ARGV[0]::bigint THEN
		RAISE EXCEPTION 'injected fault';
	END IF;
	RETURN NEW;
END $$`)
	f.sql(t, fmt.Sprintf(`CREATE TRIGGER quick_fault BEFORE INSERT ON tx_below FOR EACH ROW
WHEN (NEW.txid = '\x%x'::bytea) EXECUTE FUNCTION quick_fault('%d')`, tx.TxIDChainHash()[:], times))
}

func (f lanesQuickFixture) clearFault(t *testing.T) {
	t.Helper()

	f.sql(t, `DROP TRIGGER quick_fault ON tx_below`)
}

// records is the lane positions of every tx_below row, by transaction.
func (f lanesQuickFixture) records(t *testing.T) map[chainhash.Hash][]uint64 {
	t.Helper()

	rows, err := f.db.Query(context.Background(), `SELECT txid, lane_position FROM tx_below`)
	require.NoError(t, err)

	records := map[chainhash.Hash][]uint64{}

	var (
		txid     []byte
		position int64
	)

	_, err = pgx.ForEachRow(rows, []any{&txid, &position}, func() error {
		hash := chainhash.Hash(txid)
		records[hash] = append(records[hash], lane.FromSigned(position))

		return nil
	})
	require.NoError(t, err)

	return records
}

// recordedToken is the attempt token on record for the block, empty once two attempts have marked
// it.
func (f lanesQuickFixture) recordedToken(t *testing.T) []byte {
	t.Helper()

	var token []byte
	require.NoError(t, f.db.QueryRow(context.Background(), `SELECT attempt FROM applied_block WHERE block_hash = $1`,
		f.block.Hash()[:]).Scan(&token))

	return token
}

// requireWrittenOnce asserts every transaction of the block has one record and one coin, and that
// the block's lane rows are the positions of those records.
func (f lanesQuickFixture) requireWrittenOnce(t *testing.T) {
	t.Helper()

	records := f.records(t)
	require.Len(t, records, len(f.txs))

	positions := make([]uint64, len(f.txs))

	for i, tx := range f.txs {
		require.Len(t, records[*tx.TxIDChainHash()], 1, "transaction %d has one record", i)
		positions[i] = records[*tx.TxIDChainHash()][0]
	}

	require.Equal(t, len(f.txs), f.count(t, `SELECT count(*) FROM utxo`), "one coin for each transaction, root's all spent")
	require.Equal(t, storedRowsWant(t, f.quickLaneCommitFixture, positions), storedRows(t, f.quickLaneCommitFixture))
}

// requireLists asserts the block attempt each list carried: the block's hash, the token of the
// first list where same is true and a token no other list carried where it is false.
func (f lanesQuickFixture) requireLists(t *testing.T, same ...bool) {
	t.Helper()

	require.Len(t, f.rec.lists, len(same))

	first := f.rec.lists[0].attempt.Token
	require.NotZero(t, first)

	seen := map[[16]byte]bool{first: true}

	for i, list := range f.rec.lists {
		require.Equal(t, *f.block.Hash(), list.attempt.BlockHash, "list %d", i)

		if same[i] {
			require.Equal(t, first, list.attempt.Token, "list %d carries the attempt's token", i)
			continue
		}

		require.False(t, seen[list.attempt.Token], "list %d carries a new token", i)
		seen[list.attempt.Token] = true
	}
}

// quickValidate runs a whole quick validation of the block on one of the two drivers.
func (f lanesQuickFixture) quickValidate(t *testing.T, ctx context.Context, async bool) error {
	t.Helper()

	block := sameBlock(f.block)

	if !async {
		return f.bv.quickValidateBlock(ctx, block, "", "")
	}

	writeJobsChan := make(chan *SubtreeWriteJob, 16)

	var workers errgroup.Group

	workers.Go(func() error { return f.bv.subtreeWriteWorker(context.Background(), writeJobsChan) })

	_, _, err := f.bv.quickValidateBlockAsync(ctx, block, "", "", writeJobsChan)

	close(writeJobsChan)
	require.NoError(t, workers.Wait())

	return err
}

// At lanes quick validation names each list's block and attempt: one token on every list of an
// attempt, a new one on a list it writes again, so the store looks for what is already written.
func TestQuickValidationAtLanesSendsABlockAttempt(t *testing.T) {
	ctx := context.Background()

	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("a clean block, async=%t", async), func(t *testing.T) {
			f := newLanesQuickFixture(t, 7, 4)

			require.NoError(t, f.quickValidate(t, ctx, async))

			f.requireLists(t, true, true)
			require.Equal(t, f.rec.lists[0].attempt.Token[:], f.recordedToken(t), "the lists found their own token on record")
			require.Zero(t, f.rec.positionReads)
			f.requireWrittenOnce(t)
		})
	}

	// 300 transactions on one worker are a chunk of 256 and then one of 44.
	for _, faults := range []int{1, 2} {
		t.Run(fmt.Sprintf("a fault after the first chunk, on %d passes", faults), func(t *testing.T) {
			f := newLanesQuickFixture(t, 300, 65_536)
			f.bv.settings.UtxoStore.NettedBelowWorkers = 1
			f.failRecordOf(t, f.txs[299], faults)

			var first map[chainhash.Hash][]uint64

			f.rec.after = func(error) {
				if first == nil {
					first = f.records(t)
				}
			}

			require.NoError(t, f.quickValidate(t, ctx, false))

			require.Len(t, first, 256, "the first chunk committed")

			same := make([]bool, faults+1)
			same[0] = true
			f.requireLists(t, same...)
			require.Empty(t, f.recordedToken(t), "two attempts marked the block")

			records := f.records(t)
			for txid, positions := range first {
				require.Equal(t, positions, records[txid], "a record keeps its position")
			}

			require.Zero(t, f.rec.positionReads, "the store answered every position")
			f.requireWrittenOnce(t)
		})
	}

	t.Run("a process stopped after the first chunk", func(t *testing.T) {
		f := newLanesQuickFixture(t, 300, 65_536)
		f.bv.settings.UtxoStore.NettedBelowWorkers = 1
		f.failRecordOf(t, f.txs[299], 1_000)

		stopped, stop := context.WithCancel(ctx)
		defer stop()

		f.rec.after = func(error) { stop() }

		require.Error(t, f.quickValidate(t, stopped, false))

		first := f.records(t)
		require.Len(t, first, 256)

		token := f.rec.lists[0].attempt.Token
		require.Equal(t, token[:], f.recordedToken(t))

		require.NoError(t, f.store.(*utxoset.Store).Close(ctx))
		f.clearFault(t)

		f.rec = &attemptRecorder{Store: openLanesUtxoset(t, f.bv.settings, f.dsn, f.source)}
		f.store = f.rec.Store

		restarted := newQuickTestBlockValidation(t, f.bv.settings, f.rec)
		restarted.blockchainClient, restarted.subtreeStore = f.client, f.bv.subtreeStore
		f.bv = restarted

		require.NoError(t, f.quickValidate(t, ctx, false))

		require.Len(t, f.rec.lists, 1)
		require.NotEqual(t, token, f.rec.lists[0].attempt.Token)
		require.Empty(t, f.recordedToken(t), "two attempts marked the block")

		records := f.records(t)
		for txid, positions := range first {
			require.Equal(t, positions, records[txid], "a record keeps its position")
		}

		require.Zero(t, f.rec.positionReads)
		f.requireWrittenOnce(t)
	})

	t.Run("the first list written again before the second starts", func(t *testing.T) {
		f := newLanesQuickFixture(t, 7, 4)
		f.failRecordOf(t, f.txs[0], 1)

		require.NoError(t, f.quickValidate(t, ctx, false))

		f.requireLists(t, true, false, true)
		require.Empty(t, f.recordedToken(t), "two attempts marked the block")
		f.requireWrittenOnce(t)
	})

	// The heal enters at processBlockSubtrees, on a context that carries no attempt.
	t.Run("the heal pass makes its own tokens", func(t *testing.T) {
		f := newLanesQuickFixture(t, 7, 4)
		f.failRecordOf(t, f.txs[6], 1_000)

		require.Error(t, f.quickValidate(t, ctx, false))

		first := f.records(t)
		require.Len(t, first, 3, "the first list committed")

		token := f.rec.lists[0].attempt.Token

		f.clearFault(t)
		f.rec.lists = nil

		block := sameBlock(f.block)
		_, err := f.bv.processBlockSubtrees(withHealPass(ctx, nil), block, true, nil)
		require.NoError(t, err)

		require.Len(t, f.rec.lists, 2)
		require.NotEqual(t, token, f.rec.lists[0].attempt.Token)
		require.NotEqual(t, token, f.rec.lists[1].attempt.Token)
		require.NotEqual(t, f.rec.lists[0].attempt.Token, f.rec.lists[1].attempt.Token)
		require.Equal(t, *block.Hash(), f.rec.lists[1].attempt.BlockHash)

		records := f.records(t)
		require.Len(t, records, 7)

		for txid, positions := range records {
			require.Len(t, positions, 1)

			if was, ok := first[txid]; ok {
				require.Equal(t, was, positions)
			}
		}

		require.Equal(t, 7, f.count(t, `SELECT count(*) FROM utxo`))
	})

	t.Run("two lists of a block at once do not wait on each other", func(t *testing.T) {
		f := newLanesQuickFixture(t, 7, 4)
		block := sameBlock(f.block)
		block.ID = 1

		f.sql(t, `CREATE FUNCTION quick_hold() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
	PERFORM pg_advisory_xact_lock(424242);
	RETURN NEW;
END $$`)
		f.sql(t, fmt.Sprintf(`CREATE TRIGGER quick_hold BEFORE INSERT ON tx_below FOR EACH ROW
WHEN (NEW.txid = '\x%x'::bytea) EXECUTE FUNCTION quick_hold()`, f.txs[0].TxIDChainHash()[:]))
		f.sql(t, `SELECT pg_advisory_lock(424242)`)

		apply := func(ctx context.Context, txs []*bt.Tx) error {
			return f.bv.applyList(ctx, block, txs, txidsOf(txs), make([]int, len(txs)), false, true, func(*bt.Tx, int) {})
		}

		held := make(chan error, 1)

		go func() { held <- apply(ctx, f.txs[:3]) }()

		require.Eventually(t, func() bool {
			return f.count(t, `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND objid = 424242 AND NOT granted`) == 1
		}, 30*time.Second, 10*time.Millisecond, "the first list is inside its chunk")

		bounded, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		require.NoError(t, apply(bounded, f.txs[3:]))

		f.sql(t, `SELECT pg_advisory_unlock(424242)`)
		require.NoError(t, <-held)
		require.Len(t, f.records(t), 7)
	})

	// The floor passes the partition the block's records went into, so the pass drops it.
	t.Run("a block offered again after its partition dropped", func(t *testing.T) {
		f := newLanesQuickFixture(t, 7, 4)
		f.failRecordOf(t, f.txs[6], 1_000)

		require.Error(t, f.quickValidate(t, ctx, false))
		require.Len(t, f.records(t), 3, "the first list committed")
		f.clearFault(t)

		// Another block at the height, which the chain keeps and anchors the floor.
		sibling := quickLaneChainBlock(t, f.bv.settings.ChainCfgParams.GenesisHash, 1, &model.Block{TransactionCount: 1})
		_, _, err := f.blockChainStore.StoreBlock(ctx, sibling, "")
		require.NoError(t, err)

		// And one it leaves behind, with another timestamp, which anchors the first floor.
		orphan := quickLaneChainBlock(t, f.bv.settings.ChainCfgParams.GenesisHash, 1, &model.Block{TransactionCount: 1})
		orphan.Header.Timestamp++

		for ok := false; !ok; orphan.Header.Nonce++ {
			if ok, _, _ = orphan.Header.HasMetTargetDifficulty(); ok {
				break
			}
		}

		_, _, err = f.blockChainStore.StoreBlock(ctx, orphan, "")
		require.NoError(t, err)

		late, err := f.client.LaneLateRows(ctx)
		require.NoError(t, err)

		floors := []lane.Floor{{Lane: 7, Position: 40_000_000}}
		require.NoError(t, f.client.InsertLaneFloors(ctx, orphan.Hash(), late, floors))

		store := f.store.(*utxoset.Store)
		store.SetLaneFloorSource(f.client)

		pruner, err := store.GetPrunerService()
		require.NoError(t, err)

		prune := func(tip *model.Block, heights ...uint32) {
			for _, height := range heights {
				_, err := pruner.Prune(ctx, height, tip.Hash().String())
				require.NoError(t, err)
			}
		}

		partitions := `SELECT count(*) FROM pg_class WHERE relkind = 'r' AND relname ~ '^tx_below_l7_p'`

		prune(sibling, 100, 100_000)
		require.Equal(t, 1, f.count(t, partitions), "a floor anchored off the chain drops nothing")

		child := quickLaneChainBlock(t, sibling.Hash(), 2, &model.Block{TransactionCount: 1})
		_, _, err = f.blockChainStore.StoreBlock(ctx, child, "")
		require.NoError(t, err)
		require.NoError(t, f.client.InsertLaneFloors(ctx, child.Hash(), late, floors))

		prune(child, 200_000, 300_000)

		require.Zero(t, f.count(t, partitions), "the partition dropped")

		coins := f.count(t, `SELECT count(*) FROM utxo`)

		err = f.quickValidate(t, ctx, false)
		require.ErrorContains(t, err, "is refused")
		require.Empty(t, f.records(t))
		require.Equal(t, coins, f.count(t, `SELECT count(*) FROM utxo`), "nothing written")
	})
}
