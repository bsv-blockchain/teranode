package smoke

import (
	"bytes"
	"database/sql"
	"encoding/binary"
	"fmt"
	"math"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/teranode/cmd/seeder"
	"github.com/bsv-blockchain/teranode/daemon"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxofactory "github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/test"
	"github.com/bsv-blockchain/teranode/test/utils/containers"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/klauspost/compress/zstd"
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

// The seed of TestSeededStoreAtLanesAcceptsBlocks: a chain of mined regtest headers and a UTXO set
// in the two files the seeder reads.
const (
	seededTipHeight = uint32(16)
	seededMaturity  = 2
	seededRetention = 3
	seededSatoshis  = uint64(50_000_000)
)

// seededOrdinaryHeights is the height of each ordinary seeded output, one record each.
var seededOrdinaryHeights = []uint32{2, 2, 3, 7, 8, 10, 11, 12, 12}

// seededCoinbaseOnlyHeight is a block of its coinbase alone; every other block of the chain
// claims three transactions.
const seededCoinbaseOnlyHeight = uint32(6)

// seededSpentHeight has a header but no surviving record in the snapshot.
const seededSpentHeight = uint32(14)

type seededSnapshot struct {
	dir, name string
	tip       chainhash.Hash
	ordinary  []*bt.Tx
	coinbases map[uint32]*bt.Tx
}

// seededSnapshotPieces is how many zstd pieces a compressed seeded snapshot is split into.
const seededSnapshotPieces = 3

// writeSeededSnapshot writes the seed's two files into dir. The UTXO set is the plain
// <hash>.utxo-set file, or with compressed a <hash>.utxo-set.zst directory of zstd pieces and no plain file.
func writeSeededSnapshot(t *testing.T, dir string, key *bec.PrivateKey, compressed bool) *seededSnapshot {
	t.Helper()

	script, err := bscript.NewP2PKHFromPubKeyBytes(key.PubKey().Compressed())
	require.NoError(t, err)

	address, err := bscript.NewAddressFromPublicKey(key.PubKey(), true)
	require.NoError(t, err)

	genesisStore, err := blockchainstore.NewStore(ulogger.TestLogger{}, mustSeededURL(t, "sqlitememory:///"), settings.NewSettings())
	require.NoError(t, err)

	genesis, err := genesisStore.GetBlockByID(t.Context(), 0)
	require.NoError(t, err)

	snapshot := &seededSnapshot{dir: dir, coinbases: map[uint32]*bt.Tx{}}
	records := []*utxopersister.UTXOWrapper{}

	for i, height := range seededOrdinaryHeights {
		funding := bt.NewTx()
		require.NoError(t, funding.FromUTXOs(&bt.UTXO{
			TxIDHash:      &chainhash.Hash{0x5e, byte(i)},
			Vout:          0,
			LockingScript: script,
			Satoshis:      seededSatoshis + uint64(i) + 1, //nolint:gosec // small index
		}))
		funding.AddOutput(&bt.Output{Satoshis: seededSatoshis + uint64(i), LockingScript: script}) //nolint:gosec // small index

		snapshot.ordinary = append(snapshot.ordinary, funding)
		records = append(records, &utxopersister.UTXOWrapper{
			TxID: *funding.TxIDChainHash(), Height: height,
			UTXOs: []*utxopersister.UTXO{{Index: 0, Value: funding.Outputs[0].Satoshis, Script: *funding.Outputs[0].LockingScript}},
		})
	}

	headers := []byte{}
	record := func(block *model.Block) {
		index := &utxopersister.BlockIndex{
			Hash: block.Header.Hash(), Height: block.Height, TxCount: block.TransactionCount,
			BlockHeader: block.Header, CoinbaseTx: block.CoinbaseTx,
		}

		var buf bytes.Buffer
		require.NoError(t, index.Serialise(&buf))

		headers = append(headers, buf.Bytes()...)
	}

	record(genesis)

	prev := genesis.Header.Hash()
	base := uint32(time.Now().Unix()) - 86400 //nolint:gosec // seconds since the epoch fit

	for height := uint32(1); height <= seededTipHeight; height++ {
		coinbase, cbErr := model.CreateCoinbase(height, 50e8, "seed", []string{address.AddressString})
		require.NoError(t, cbErr)

		count := uint64(3)
		if height == seededCoinbaseOnlyHeight {
			count = 1
		}

		block := &model.Block{
			Header: &model.BlockHeader{Version: 536870912, Timestamp: base + 60*height, HashPrevBlock: prev,
				HashMerkleRoot: coinbase.TxIDChainHash(), Bits: genesis.Header.Bits},
			CoinbaseTx: coinbase, TransactionCount: count, Height: height,
		}

		for {
			if met, _, _ := block.Header.HasMetTargetDifficulty(); met {
				break
			}

			block.Header.Nonce++
		}

		record(block)

		prev = block.Header.Hash()

		if height == seededSpentHeight {
			continue
		}

		// The set holds every other coinbase output unspent.
		snapshot.coinbases[height] = coinbase

		wrapper := &utxopersister.UTXOWrapper{TxID: *coinbase.TxIDChainHash(), Height: height, Coinbase: true}
		for index, output := range coinbase.Outputs {
			wrapper.UTXOs = append(wrapper.UTXOs, &utxopersister.UTXO{Index: uint32(index), Value: output.Satoshis, Script: *output.LockingScript}) //nolint:gosec // few outputs
		}

		records = append(records, wrapper)
	}

	snapshot.tip = *prev
	snapshot.name = prev.String()

	sort.Slice(records, func(i, j int) bool { return bytes.Compare(records[i].TxID[:], records[j].TxID[:]) < 0 })

	headerFile := fileformat.NewHeader(fileformat.FileTypeUtxoHeaders).Bytes()
	headerFile = append(headerFile, snapshot.tip[:]...)
	headerFile = binary.LittleEndian.AppendUint32(headerFile, seededTipHeight)
	headerFile = append(headerFile, headers...)
	require.NoError(t, os.WriteFile(filepath.Join(dir, snapshot.name+".utxo-headers"), headerFile, 0o600))

	setFile := fileformat.NewHeader(fileformat.FileTypeUtxoSet).Bytes()
	setFile = append(setFile, snapshot.tip[:]...)
	setFile = binary.LittleEndian.AppendUint32(setFile, seededTipHeight)
	setFile = append(setFile, make([]byte, 32)...)

	var utxos uint64

	for _, w := range records {
		setFile = append(setFile, w.Bytes()...)
		utxos += uint64(len(w.UTXOs))
	}

	setFile = binary.LittleEndian.AppendUint64(setFile, uint64(len(records)))
	setFile = binary.LittleEndian.AppendUint64(setFile, utxos)

	setPath := filepath.Join(dir, snapshot.name+".utxo-set")

	if compressed {
		writeSeededPieces(t, setPath+".zst", setFile)
	} else {
		require.NoError(t, os.WriteFile(setPath, setFile, 0o600))
	}

	return snapshot
}

// writeSeededPieces splits data into seededSnapshotPieces byte ranges, each one a zstd frame in its
// own file of dir, named so that name order is stream order.
func writeSeededPieces(t *testing.T, dir string, data []byte) {
	t.Helper()

	enc, err := zstd.NewWriter(nil)
	require.NoError(t, err)

	defer func() { _ = enc.Close() }()

	require.NoError(t, os.Mkdir(dir, 0o700))

	size := (len(data) + seededSnapshotPieces - 1) / seededSnapshotPieces

	for i := range seededSnapshotPieces {
		piece := enc.EncodeAll(data[min(i*size, len(data)):min((i+1)*size, len(data))], nil)
		require.NoError(t, os.WriteFile(filepath.Join(dir, fmt.Sprintf("%03d.zst", i)), piece, 0o600))
	}
}

func mustSeededURL(t *testing.T, raw string) *url.URL {
	t.Helper()

	parsed, err := url.Parse(raw)
	require.NoError(t, err)

	return parsed
}

// requireSeededIndexes checks the PostgreSQL blocks table right after a seed: idx_height exists and an
// index made only outside seeder mode does not, so no ordinary open of the store has run yet.
func requireSeededIndexes(t *testing.T, dsn string) {
	t.Helper()

	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)

	defer func() { _ = db.Close() }()

	indexExists := func(name string) bool {
		var exists bool

		require.NoError(t, db.QueryRowContext(t.Context(), `SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE tablename = 'blocks' AND indexname = $1)`, name).Scan(&exists))

		return exists
	}

	require.True(t, indexExists("idx_height"), "the seeder created idx_height on blocks")
	require.False(t, indexExists("idx_parent_id"), "idx_parent_id, made outside seeder mode, does not exist yet")
}

// laneRowsOf returns the lane rows of the main-chain blocks at heights 1 to the seed tip.
func laneRowsOf(t *testing.T, store blockchainstore.Store, tip uint32) (ids map[uint32]uint32, rows map[uint32][]lane.MapRow) {
	t.Helper()

	ids, rows = map[uint32]uint32{}, map[uint32][]lane.MapRow{}

	_, metas, err := store.GetBlockHeadersByHeight(t.Context(), 1, tip)
	require.NoError(t, err)
	require.Len(t, metas, int(tip))

	for _, meta := range metas {
		ids[meta.Height] = meta.ID

		blockRows, rowsErr := store.LaneMapRows(t.Context(), meta.ID)
		require.NoError(t, rowsErr)

		rows[meta.Height] = blockRows
	}

	return ids, rows
}

// TestSeededStoreAtLanesAcceptsBlocks seeds a chain some of whose blocks have no surviving record, then
// runs the node at lanes: it accepts blocks spending seeded outputs and coinbases, across restarts.
// SQLite reads a plain snapshot, PostgreSQL one in compressed pieces.
func TestSeededStoreAtLanesAcceptsBlocks(t *testing.T) {
	for _, tc := range []struct {
		name     string
		postgres bool
	}{{"sqlite", false}, {"postgres", true}} {
		t.Run(tc.name, func(t *testing.T) {
			testSeededStoreAtLanes(t, tc.postgres)
		})
	}
}

// testSeededStoreAtLanes is the body of TestSeededStoreAtLanesAcceptsBlocks for one blockchain
// database: with postgres the database is PostgreSQL and the snapshot is a directory of zstd pieces.
func testSeededStoreAtLanes(t *testing.T, postgres bool) {
	ctx := t.Context()

	dataDir := filepath.Join("data", "test_"+strings.ReplaceAll(t.Name(), "/", "_"))
	require.NoError(t, os.RemoveAll(dataDir))
	require.NoError(t, os.MkdirAll(dataDir, 0o755))

	absDataDir, err := filepath.Abs(dataDir)
	require.NoError(t, err)

	containerManager, err := containers.NewContainerManager(containers.UTXOStoreAerospike)
	require.NoError(t, err)
	containerManager.SetExternalStorePath(filepath.Join(absDataDir, "externalStore"))

	utxoURL, err := containerManager.Initialize(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = containerManager.Cleanup() })

	var postgresDSN string

	if postgres {
		dsn, cleanup, pgErr := tpostgres.SetupTestPostgresContainer()
		require.NoError(t, pgErr)

		postgresDSN = dsn

		// The cleanup is registered here, so it runs after the deferred node stop in this body.
		t.Cleanup(func() { _ = cleanup() })
	}

	settingsAt := func(step settings.LaneMigration) func(*settings.Settings) {
		return test.ComposeSettings(test.SystemTestSettings(), func(s *settings.Settings) {
			s.ChainCfgParams.CoinbaseMaturity = seededMaturity
			s.GlobalBlockHeightRetention = seededRetention
			s.UtxoStore.UnminedTxRetention = 1
			s.Pruner.BlockTrigger = settings.PrunerBlockTriggerOnBlockMined
			s.UtxoStore.LaneMigration = step
			s.BlockChain.LaneGrantMin = 1000

			// Each use parses its own copy, since the seeder adds a query parameter to the URL it gets.
			if postgres {
				s.BlockChain.StoreURL = mustSeededURL(t, postgresDSN)
			}
		})
	}

	// The seed is made with the settings the node runs on, but for the migration step.
	seedSettings := settings.NewSettings()
	seedSettings.DataFolder = dataDir
	seedSettings.GRPCAdminAPIKey = "teranode-testdaemon-admin-key"
	seedSettings.ProfilerAddr = ""
	chainParams := chaincfg.RegressionNetParams
	seedSettings.ChainCfgParams = &chainParams
	settingsAt(settings.LaneMigrationShadow)(seedSettings)
	seedSettings.UtxoStore.UtxoStore = utxoURL
	require.Equal(t, uint32(3), seedSettings.LaneDepth())

	snapshotKey, err := bec.PrivateKeyFromWif(seedSettings.BlockAssembly.MinerWalletPrivateKeys[0])
	require.NoError(t, err)

	inputDir := t.TempDir()
	snapshot := writeSeededSnapshot(t, inputDir, snapshotKey, postgres)

	if postgres {
		_, statErr := os.Stat(filepath.Join(inputDir, snapshot.name+".utxo-set"))
		require.ErrorIs(t, statErr, os.ErrNotExist, "the snapshot is read from its compressed pieces")
	}

	// The seeder takes no context, so a hang is turned into a failure by name here.
	seedDone := make(chan error, 1)

	go func() {
		seedDone <- seeder.Seeder(ulogger.TestLogger{}, seedSettings, inputDir, snapshot.name, false, false, false, false, true)
	}()

	select {
	case seedErr := <-seedDone:
		require.NoError(t, seedErr)
	case <-time.After(2 * time.Minute):
		require.FailNow(t, "the seeder did not finish within 2 minutes")
	}

	if postgres {
		requireSeededIndexes(t, postgresDSN)
	}

	// The conversion is recorded complete at the seed tip, empty, as for a store made at shadow.
	seedStore, err := blockchainstore.NewStore(ulogger.TestLogger{}, seedSettings.BlockChain.StoreURL, seedSettings)
	require.NoError(t, err)

	// No node has run yet, so the floors are the ones the seeder stored.
	seededFloors, err := seedStore.NewestLaneFloors(ctx, math.MaxUint32)
	require.NoError(t, err)
	require.True(t, slices.ContainsFunc(seededFloors, func(floor lane.StoredFloor) bool { return floor.Lane == lane.CoinbaseLane }), "the seeder stored a floor for the coinbase lane")

	tipHeaders, tipMetas, err := seedStore.GetBlockHeadersByHeight(ctx, seededTipHeight, seededTipHeight)
	require.NoError(t, err)
	require.Len(t, tipHeaders, 1)
	require.Equal(t, snapshot.tip, *tipHeaders[0].Hash(), "the blockchain store holds the seed's tip")

	segment := lane.ConversionSegment{
		ID: 1, First: lane.BackfillFirstPosition, PrefixLast: lane.BackfillFirstPosition - 1, Last: lane.BackfillFirstPosition - 1,
		SourceTipBlockID: tipMetas[0].ID, SourceTipHash: snapshot.tip, ManifestDigest: chainhash.HashH([]byte("seeded store test manifest")),
	}
	// A store opened on a seeded database rebuilds on_main_chain in the background, and a write that
	// lands inside that rebuild is refused with SQLITE_BUSY. Retry only that refusal, so any other error fails.
	requireWrittenOnceIdle := func(write func() error) {
		var last error

		require.Eventually(t, func() bool {
			last = write()

			return last == nil || !strings.Contains(last.Error(), "SQLITE_BUSY")
		}, 30*time.Second, 100*time.Millisecond)
		require.NoError(t, last)
	}

	requireWrittenOnceIdle(func() error { return seedStore.InsertLaneConversionSegment(ctx, segment) })
	requireWrittenOnceIdle(func() error {
		return seedStore.CompleteLaneConversionSegment(ctx, segment.ID, chainhash.HashH([]byte("seeded store test audit")))
	})

	seededIDs, seededRows := laneRowsOf(t, seedStore, seededTipHeight)
	require.NoError(t, seedStore.Close(ctx))

	for height := uint32(1); height <= seededTipHeight; height++ {
		id := uint64(seededIDs[height])
		require.Contains(t, seededRows[height], lane.MapRow{Lane: lane.CoinbaseLane, First: id, Last: id, Tag: lane.RowTagSeededRange}, "the coinbase row of the block at height %d", height)
	}

	startNode := func() *daemon.TestDaemon {
		return daemon.NewTestDaemon(t, daemon.TestOptions{
			ContainerManager:     containerManager,
			DataDir:              dataDir,
			SkipRemoveDataDir:    true,
			SkipContainerCleanup: true,
			EnablePruner:         true,
			EnableValidator:      true,
			UseUnifiedLogger:     true,
			SettingsOverrideFunc: settingsAt(settings.LaneMigrationLanes),
		})
	}

	td := startNode()
	defer func() { td.Stop(t) }()

	require.NoError(t, td.BlockchainClient.Run(td.Ctx, "test"))

	restart := func() {
		td.Stop(t)
		td.ResetServiceManagerContext(t)
		td = startNode()
	}

	bestAt := func(height uint32) *model.Block {
		t.Helper()

		best, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, height)
		require.NoError(t, err)

		return best
	}

	tipHeader, tipMeta, err := td.BlockchainClient.GetBestBlockHeader(td.Ctx)
	require.NoError(t, err)
	require.Equal(t, seededTipHeight, tipMeta.Height)
	require.Equal(t, snapshot.tip, *tipHeader.Hash(), "the node starts on the seed's tip")

	for height, coinbase := range snapshot.coinbases {
		data, getErr := td.UtxoStore.Get(td.Ctx, coinbase.TxIDChainHash(), fields.LanePosition)
		require.NoError(t, getErr)

		require.Equal(t, lane.CoinbasePosition(seededIDs[height]), data.LanePosition, "the coinbase record of the block at height %d", height)
	}

	// requireAccepted checks a block the node took: best block, mined, valid, its lane rows stored,
	// each spend recorded on its parent, and the seeded blocks' rows as the seed left them.
	requireAccepted := func(block *model.Block, txs ...*bt.Tx) {
		t.Helper()

		hash := block.Header.Hash()

		require.Eventually(t, func() bool {
			header, meta, headerErr := td.BlockchainClient.GetBlockHeader(td.Ctx, hash)
			if headerErr != nil || header == nil {
				return false
			}

			_, bestMeta, bestErr := td.BlockchainClient.GetBestBlockHeader(td.Ctx)

			return bestErr == nil && bestMeta.Height == block.Height && meta.MinedSet && !meta.Invalid
		}, 30*time.Second, 100*time.Millisecond, "block %d is the best block, mined_set and not invalid", block.Height)

		bestHeader, _, err := td.BlockchainClient.GetBestBlockHeader(td.Ctx)
		require.NoError(t, err)
		require.Equal(t, *hash, *bestHeader.Hash())

		_, meta, err := td.BlockchainClient.GetBlockHeader(td.Ctx, hash)
		require.NoError(t, err)

		require.Eventually(t, func() bool {
			rows, rowsErr := td.BlockchainStore.LaneMapRows(td.Ctx, meta.ID)
			if rowsErr != nil {
				return false
			}

			own, coinbase := false, false

			for _, row := range rows {
				own = own || row.Lane < lane.CoinbaseLane
				coinbase = coinbase || row.Lane == lane.CoinbaseLane
			}

			return own && coinbase
		}, 30*time.Second, 100*time.Millisecond, "block %d has rows in its own lane and in lane 254", block.Height)

		for _, tx := range txs {
			for _, input := range tx.Inputs {
				parent := input.PreviousTxIDChainHash()

				utxoHash, hashErr := util.UTXOHashFromOutput(parent, &bt.Output{Satoshis: input.PreviousTxSatoshis, LockingScript: input.PreviousTxScript}, input.PreviousTxOutIndex)
				require.NoError(t, hashErr)

				status, spendErr := td.UtxoStore.GetSpend(td.Ctx, &utxo.Spend{TxID: parent, Vout: input.PreviousTxOutIndex, UTXOHash: utxoHash})
				require.NoError(t, spendErr)
				require.Equal(t, int(utxo.Status_SPENT), status.Status, "the parent %s output %d is spent", parent, input.PreviousTxOutIndex)
				require.NotNil(t, status.SpendingData)
				require.Equal(t, *tx.TxIDChainHash(), *status.SpendingData.TxID)
			}
		}

		for height := uint32(1); height <= seededTipHeight; height++ {
			rows, rowsErr := td.BlockchainStore.LaneMapRows(td.Ctx, seededIDs[height])
			require.NoError(t, rowsErr)
			require.Equal(t, seededRows[height], rows, "the seed's rows of block %d are unchanged", height)
		}
	}

	nonce := uint32(1)

	// submit builds a block on previous holding txs and gives it to block validation.
	submit := func(previous *model.Block, txs ...*bt.Tx) (*model.Block, error) {
		t.Helper()

		nonce++

		_, block := td.CreateTestBlock(t, previous, nonce, txs...)

		return block, td.BlockValidationClient.ProcessBlock(td.Ctx, block, block.Height, "", "legacy", 0, false)
	}

	// requireRefused checks a block that repeats a transaction mined on its chain ends up invalid
	// and leaves the best block where it was. The duplicate check runs in the mined step, after
	// ProcessBlock has returned.
	requireRefused := func(previous *model.Block, repeated *bt.Tx) {
		t.Helper()

		block, submitErr := submit(previous, repeated)
		t.Logf("the block repeating %s was given to block validation, which returned: %v", repeated.TxIDChainHash(), submitErr)

		require.Eventually(t, func() bool {
			header, meta, headerErr := td.BlockchainClient.GetBlockHeader(td.Ctx, block.Header.Hash())

			return headerErr == nil && header != nil && meta.Invalid
		}, 30*time.Second, 100*time.Millisecond, "the block that repeats a mined transaction becomes invalid")

		require.Eventually(t, func() bool {
			bestHeader, bestMeta, bestErr := td.BlockchainClient.GetBestBlockHeader(td.Ctx)

			return bestErr == nil && bestMeta.Height == previous.Height && *bestHeader.Hash() == *previous.Header.Hash()
		}, 30*time.Second, 100*time.Millisecond, "the best block is the one before the refused block")
	}

	// Block A spends an ordinary seeded output and a seeded coinbase.
	txA1 := td.CreateTransactionWithOptions(t, transactions.WithInput(snapshot.ordinary[0], 0), transactions.WithP2PKHOutputs(2, 100_000))
	txA2 := td.CreateTransactionWithOptions(t, transactions.WithInput(snapshot.coinbases[3], 0), transactions.WithP2PKHOutputs(1, 100_000))

	blockA, err := submit(bestAt(seededTipHeight), txA1, txA2)
	require.NoError(t, err, "block A, the first block after the seed, is accepted")
	requireAccepted(blockA, txA1, txA2)

	// Block B spends an output of a transaction mined in block A.
	txB := td.CreateTransactionWithOptions(t, transactions.WithInput(txA1, 0), transactions.WithP2PKHOutputs(1, 90_000))

	blockB, err := submit(blockA, txB)
	require.NoError(t, err, "block B is accepted")
	requireAccepted(blockB, txB)

	// The node stops and starts on the same stores.
	restart()

	txC := td.CreateTransactionWithOptions(t, transactions.WithInput(snapshot.ordinary[1], 0), transactions.WithP2PKHOutputs(1, 100_000))

	blockC, err := submit(bestAt(blockB.Height), txC)
	require.NoError(t, err, "block C is accepted after the restart")
	requireAccepted(blockC, txC)

	// The pruner stores floors above the seeder's, which are at the anchor seededRetention blocks
	// below the seeded tip.
	var floors []lane.StoredFloor

	require.Eventually(t, func() bool {
		var floorsErr error

		floors, floorsErr = td.BlockchainStore.NewestLaneFloors(td.Ctx, math.MaxUint32)
		if floorsErr != nil {
			return false
		}

		return slices.ContainsFunc(floors, func(floor lane.StoredFloor) bool {
			return floor.Lane == lane.CoinbaseLane && floor.AnchorHeight > seededTipHeight-seededRetention
		})
	}, 60*time.Second, 200*time.Millisecond, "the pruner stores floors above the seeder's")

	for _, floor := range floors {
		t.Logf("lane %d floor: position %d, listed %d bytes, anchor block %d at height %d", floor.Lane, floor.Position, len(floor.Listed), floor.AnchorBlockID, floor.AnchorHeight)
	}

	txD := td.CreateTransactionWithOptions(t, transactions.WithInput(snapshot.ordinary[2], 0), transactions.WithP2PKHOutputs(1, 100_000))

	blockD, err := submit(bestAt(blockC.Height), txD)
	require.NoError(t, err, "block D is accepted after the first floors")
	requireAccepted(blockD, txD)

	// The index starts from stored floors.
	restart()

	txE := td.CreateTransactionWithOptions(t, transactions.WithInput(snapshot.coinbases[5], 0), transactions.WithP2PKHOutputs(1, 100_000))

	blockE, err := submit(bestAt(blockD.Height), txE)
	require.NoError(t, err, "block E is accepted from stored floors")
	requireAccepted(blockE, txE)

	requireRefused(blockE, txA1)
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
