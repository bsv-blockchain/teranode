package smoke

import (
	"net/url"
	"slices"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/daemon"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxofactory "github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/test"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// laneReaderAnswers is teranode_lane_reader_answers_total for one reader, over every via and the
// given kinds, or every kind when none is given.
func laneReaderAnswers(t *testing.T, reader string, kinds ...string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, f := range families {
		if f.GetName() != "teranode_lane_reader_answers_total" {
			continue
		}

		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["reader"] == reader && (len(kinds) == 0 || slices.Contains(kinds, labels["kind"])) {
				sum += m.GetCounter().GetValue()
			}
		}
	}

	return sum
}

// lanePositionSettings is the lane migration at shadow, with small grants.
func lanePositionSettings(extra func(*settings.Settings)) func(*settings.Settings) {
	return test.ComposeSettings(
		test.SystemTestSettings(),
		func(s *settings.Settings) {
			s.ChainCfgParams.CoinbaseMaturity = 2
			s.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			s.BlockChain.LaneGrantMin = 1000

			if extra != nil {
				extra(s)
			}
		},
	)
}

// TestLanePositionsOnNewRecords runs a node on Aerospike with lane positions on.
func TestLanePositionsOnNewRecords(t *testing.T) {
	settingsFunc := lanePositionSettings(nil)

	td := daemon.NewTestDaemon(t, daemon.TestOptions{
		UTXOStoreType:        "aerospike",
		SkipContainerCleanup: true,
		SettingsOverrideFunc: settingsFunc,
	})

	containerManager := td.GetContainerManager()
	defer func() {
		if containerManager != nil {
			_ = containerManager.Cleanup()
		}
	}()

	runLanePositionsScenario(t, td, func() *daemon.TestDaemon {
		return daemon.NewTestDaemon(t, daemon.TestOptions{
			ContainerManager:     containerManager,
			SkipRemoveDataDir:    true,
			SkipContainerCleanup: true,
			SettingsOverrideFunc: settingsFunc,
		})
	})
}

// TestLanePositionsOnNewRecordsUtxoset runs the same node on utxoset, the Postgres store mainnet runs.
// The test daemon has no utxoset container of its own, so the store's URL comes from the settings. The
// flag gives the database its column at the first open.
func TestLanePositionsOnNewRecordsUtxoset(t *testing.T) {
	dsn, cleanup, err := tpostgres.SetupTestPostgresContainer()
	require.NoError(t, err)

	defer func() { _ = cleanup() }()

	storeURL, err := url.Parse(dsn)
	require.NoError(t, err)

	storeURL.Scheme = "utxoset"

	settingsFunc := lanePositionSettings(func(s *settings.Settings) { s.UtxoStore.UtxoStore = storeURL })

	td := daemon.NewTestDaemon(t, daemon.TestOptions{SettingsOverrideFunc: settingsFunc})

	runLanePositionsScenario(t, td, func() *daemon.TestDaemon {
		return daemon.NewTestDaemon(t, daemon.TestOptions{
			SkipRemoveDataDir:    true,
			SettingsOverrideFunc: settingsFunc,
		})
	})
}

// runLanePositionsScenario checks what the records carry: a transaction validated by the node gets a
// lane position, a second process creating records against the same blockchain service gets a
// different lane, and after a restart the node takes a lease again and its records still carry
// positions. The node runs every service in one process, so its release at the stop goes out, and
// the restarted node continues its lane right after the last position the old run took.
func runLanePositionsScenario(t *testing.T, td *daemon.TestDaemon, restart func() *daemon.TestDaemon) {
	t.Helper()

	require.NoError(t, td.BlockchainClient.Run(td.Ctx, "test"))
	// One block at a time, each listed in the lane index before the next: with a coinbase maturity
	// of 2 the index folds a block 2 deep, and a block it loaded before its mined step and folded
	// before reading its rows again stays without them until the next rebuild.
	for height := uint32(1); height <= 4; height++ {
		require.NoError(t, td.BlockAssemblyClient.GenerateBlocks(td.Ctx, &blockassembly_api.GenerateBlocksRequest{Count: 1}))

		b, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, height)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			s := lanereader.Current().Snapshot() // nil-safe: nil until the index connects
			return s != nil && s.Main().Lookup(lane.CoinbasePosition(b.ID)).Mined
		}, 10*time.Second, 50*time.Millisecond, "the lane index answers block %d's coinbase as mined", height)
	}

	block1, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, 1)
	require.NoError(t, err)

	block2, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, 2)
	require.NoError(t, err)

	block4, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, 4)
	require.NoError(t, err)

	td.WaitForBlockHeight(t, block4, 10*time.Second, true)

	lanePosition := func(td *daemon.TestDaemon, tx *bt.Tx) uint64 {
		t.Helper()

		md, err := td.UtxoStore.Get(td.Ctx, tx.TxIDChainHash(), fields.LanePosition)
		require.NoError(t, err)

		return md.LanePosition
	}

	// The node keeps a lane index of the map, following the chain to its tip.
	require.Eventually(t, func() bool {
		s := lanereader.Current().Snapshot() // nil-safe: nil until the index connects
		return s != nil && s.TipHeight() == block4.Height
	}, 10*time.Second, 50*time.Millisecond)

	validatorAnswers := laneReaderAnswers(t, lanereader.ReaderValidator)
	validatorCoinbases := laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindCoinbase)
	validatorAgreements := laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindAgree)
	validatorDisagreements := laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindTodayOnly, lanereader.KindLanesOnly, lanereader.KindDifferentBlock)

	// The node validates tx0 and its validator stamps it.
	tx0 := td.CreateTransactionWithOptions(t,
		transactions.WithInput(block1.CoinbaseTx, 0),
		transactions.WithP2PKHOutputs(2, 100_000),
	)

	require.Eventually(t, func() bool {
		// Retried only for the store's readiness just after start, as the
		// other daemon tests do.
		return td.PropagationClient.ProcessTransaction(td.Ctx, tx0) == nil
	}, 10*time.Second, 200*time.Millisecond)

	first := lanePosition(td, tx0)
	require.True(t, lane.Valid(first), "a record the node validated carries a lane position")

	// Its parent check was answered from the lane index too, beside the store's answer, and counted.
	require.Greater(t, laneReaderAnswers(t, lanereader.ReaderValidator), validatorAnswers)

	// tx0's parent is block1's coinbase, at block1's ID in the coinbase lane, which block1's row
	// lists: it is compared like any other parent and agrees, and is not counted apart as a coinbase.
	require.Greater(t, laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindAgree), validatorAgreements)
	require.Equal(t, validatorCoinbases, laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindCoinbase))
	require.Equal(t, validatorDisagreements, laneReaderAnswers(t, lanereader.ReaderValidator, lanereader.KindTodayOnly, lanereader.KindLanesOnly, lanereader.KindDifferentBlock))

	firstLane, firstPos := lane.Unpack(first)
	t.Logf("tx0 %s: lane %d position %d", tx0.TxIDChainHash(), firstLane, firstPos)

	// A second process, against the same blockchain service, gets its own lane.
	other, err := utxofactory.NewStore(td.Ctx, td.Logger, td.Settings, "lane-test", false)
	require.NoError(t, err)

	alloc := lane.NewAllocator(td.BlockchainClient, "second-process@test", lane.Timings{
		Renew: td.Settings.BlockChain.LaneLeaseRenewInterval,
		Stop:  td.Settings.BlockChain.LaneLeaseStopAfter,
	}, td.Logger)
	defer func() { require.NoError(t, alloc.Close()) }()

	taker, ok := utxo.As[utxo.LanePositionTaker](other)
	require.True(t, ok)
	taker.SetLanePositionSource(alloc)

	otherTx := td.CreateTransactionWithOptions(t,
		transactions.WithInput(block2.CoinbaseTx, 0),
		transactions.WithP2PKHOutputs(1, 100_000),
	)

	_, _, err = other.SpendAndCreate(td.Ctx, otherTx, 5, utxo.WithIgnoreLocked(true))
	require.NoError(t, err)

	otherLane, otherPos := lane.Unpack(lanePosition(td, otherTx))
	t.Logf("second process tx %s: lane %d position %d", otherTx.TxIDChainHash(), otherLane, otherPos)
	require.NotEqual(t, firstLane, otherLane, "two processes take two lanes")
	require.Equal(t, lane.FirstPosition, otherPos, "a new lane starts at position 1")

	// Restart the node on the same data folder and store.
	td.Stop(t)
	td.ResetServiceManagerContext(t)

	td = restart()
	defer td.Stop(t)

	tx1 := td.CreateTransactionWithOptions(t,
		transactions.WithInput(tx0, 0),
		transactions.WithP2PKHOutputs(1, 90_000),
	)

	require.Eventually(t, func() bool {
		return td.PropagationClient.ProcessTransaction(td.Ctx, tx1) == nil
	}, 10*time.Second, 200*time.Millisecond)

	afterLane, afterPos := lane.Unpack(lanePosition(td, tx1))

	// The stop released the lease with a handover, and the new lease took the same lane right after.
	var lastTaken, newFirst int64

	db := td.BlockchainStore.GetDB()
	require.NoError(t, db.QueryRowContext(td.Ctx,
		`SELECT settles_last_taken FROM lane_close WHERE lane = $1 AND kind = 'clean' AND settles_first IS NULL AND settles_last_taken IS NOT NULL`,
		int(firstLane)).Scan(&lastTaken), "the stop released the node's lease with its last taken")
	require.NoError(t, db.QueryRowContext(td.Ctx,
		`SELECT h.first FROM lane_handout h JOIN lane_lease l ON l.lane = h.lane AND l.lease_id = h.lease_id WHERE h.lane = $1 ORDER BY h.first LIMIT 1`,
		int(firstLane)).Scan(&newFirst), "the restarted node holds the same lane")
	require.GreaterOrEqual(t, lastTaken, int64(firstPos))
	require.Equal(t, lastTaken+1, newFirst, "the new lease starts right after the old one's last taken")
	require.Equal(t, firstLane, afterLane, "the restarted node's records are on its old lane")
	require.GreaterOrEqual(t, afterPos, uint64(newFirst))

	// Every coinbase the node mined is at its block's ID in the coinbase lane 254, and every other
	// record this run created carries a position in a lane a lease can hold: never 254 or the
	// backfill lane 255.
	for _, b := range []*model.Block{block1, block2, block4} {
		require.Equal(t, lane.CoinbasePosition(b.ID), lanePosition(td, b.CoinbaseTx), "the coinbase of block %d", b.Height)
	}

	for i, tx := range []*bt.Tx{tx0, otherTx, tx1} {
		v := lanePosition(td, tx)
		require.True(t, lane.Valid(v), "record %d carries a lane position", i)
		require.Less(t, int(lane.Lane(v)), int(lane.CoinbaseLane), "record %d is in a leasable lane", i)
	}

	t.Logf("tx1 after restart %s: lane %d position %d", tx1.TxIDChainHash(), afterLane, afterPos)
}

// laneReaderAnswersEverywhere is teranode_lane_reader_answers_total summed over every reader, kind and via.
func laneReaderAnswersEverywhere(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var sum float64

	for _, f := range families {
		if f.GetName() != "teranode_lane_reader_answers_total" {
			continue
		}

		for _, m := range f.GetMetric() {
			sum += m.GetCounter().GetValue()
		}
	}

	return sum
}

// TestNoOldPathAtLanes runs a node on Aerospike at utxostore_laneMigration lanes. A transaction
// mined since the switch gets no block IDs and keeps its unminedSince, and no reader compares a lane
// answer with the old one, while the chain still accepts the block and a spender of the mined parent.
func TestNoOldPathAtLanes(t *testing.T) {
	shadowSettings := lanePositionSettings(nil)
	lanesSettings := lanePositionSettings(func(s *settings.Settings) { s.UtxoStore.LaneMigration = settings.LaneMigrationLanes })

	td := daemon.NewTestDaemon(t, daemon.TestOptions{
		UTXOStoreType:        "aerospike",
		SkipContainerCleanup: true,
		SettingsOverrideFunc: shadowSettings,
	})

	containerManager := td.GetContainerManager()
	defer func() {
		if containerManager != nil {
			_ = containerManager.Cleanup()
		}
	}()

	// A node starts at lanes only once the blockchain store records a complete historical conversion.
	// The empty chain has nothing to convert, so one segment that assigns no position marks it.
	require.NoError(t, td.BlockchainStore.InsertLaneConversionSegment(td.Ctx, lane.ConversionSegment{
		ID:            1,
		First:         lane.BackfillFirstPosition,
		PrefixLast:    lane.BackfillFirstPosition - 1,
		Last:          lane.BackfillFirstPosition - 1,
		SourceTipHash: *td.Settings.ChainCfgParams.GenesisHash,
	}))
	require.NoError(t, td.BlockchainStore.CompleteLaneConversionSegment(td.Ctx, 1, chainhash.Hash{}))

	td.Stop(t)
	td.ResetServiceManagerContext(t)

	td = daemon.NewTestDaemon(t, daemon.TestOptions{
		ContainerManager:     containerManager,
		SkipRemoveDataDir:    true,
		SkipContainerCleanup: true,
		EnablePruner:         true,
		SettingsOverrideFunc: lanesSettings,
	})
	defer td.Stop(t)

	require.NoError(t, td.BlockchainClient.Run(td.Ctx, "test"))

	// One block at a time, each listed in the lane index before the next, as the other scenario does.
	for height := uint32(1); height <= 4; height++ {
		require.NoError(t, td.BlockAssemblyClient.GenerateBlocks(td.Ctx, &blockassembly_api.GenerateBlocksRequest{Count: 1}))

		b, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, height)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			s := lanereader.Current().Snapshot() // nil-safe: nil until the index connects
			return s != nil && s.Main().Lookup(lane.CoinbasePosition(b.ID)).Mined
		}, 10*time.Second, 50*time.Millisecond, "the lane index answers block %d's coinbase as mined", height)
	}

	block1, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, 1)
	require.NoError(t, err)

	answersBefore := laneReaderAnswersEverywhere(t)

	// txB spends txA, which spends a coinbase, so the block holds a mined parent and its child.
	txA := td.CreateTransactionWithOptions(t,
		transactions.WithInput(block1.CoinbaseTx, 0),
		transactions.WithP2PKHOutputs(2, 100_000),
	)
	require.Eventually(t, func() bool {
		return td.PropagationClient.ProcessTransaction(td.Ctx, txA) == nil
	}, 10*time.Second, 200*time.Millisecond)

	txB := td.CreateTransactionWithOptions(t,
		transactions.WithInput(txA, 0),
		transactions.WithP2PKHOutputs(1, 90_000),
	)
	require.NoError(t, td.PropagationClient.ProcessTransaction(td.Ctx, txB))

	require.NoError(t, td.WaitForTransactionInBlockAssembly(txA, 10*time.Second))
	require.NoError(t, td.WaitForTransactionInBlockAssembly(txB, 10*time.Second))

	block5 := td.MineAndWait(t, 1)
	td.WaitForBlockBeingMined(t, block5)

	positions := map[string]uint64{}

	for name, tx := range map[string]*bt.Tx{"txA": txA, "txB": txB} {
		md, getErr := td.UtxoStore.Get(td.Ctx, tx.TxIDChainHash(), fields.LanePosition, fields.BlockIDs, fields.UnminedSince)
		require.NoError(t, getErr)
		require.True(t, lane.Valid(md.LanePosition), "%s carries a lane position", name)

		positions[name] = md.LanePosition

		// The mined write has stopped: the record lists no block and is still marked unmined.
		require.Empty(t, md.BlockIDs, "%s lists no block at lanes", name)
		require.NotZero(t, md.UnminedSince, "%s keeps its unminedSince at lanes", name)
	}

	require.Eventually(t, func() bool {
		for _, pos := range positions {
			if mined, _ := lanereader.Current().MinedOnMainChain(pos); !mined {
				return false
			}
		}

		return true
	}, 10*time.Second, 50*time.Millisecond, "the lane index answers txA and txB as mined")

	// txC spends mined txB: its parent is judged by the lane rows alone.
	txC := td.CreateTransactionWithOptions(t,
		transactions.WithInput(txB, 0),
		transactions.WithP2PKHOutputs(1, 80_000),
	)
	require.NoError(t, td.PropagationClient.ProcessTransaction(td.Ctx, txC))

	require.Equal(t, answersBefore, laneReaderAnswersEverywhere(t), "no reader compared a lane answer with the old one")
}
