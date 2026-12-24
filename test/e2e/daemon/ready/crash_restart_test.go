package smoke

import (
	"context"
	"encoding/hex"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/daemon"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/test"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/require"
)

// recordingUtxoStore counts the transaction writes and closes that reach the
// real UTXO store.
type recordingUtxoStore struct {
	utxo.Store
	spendAndCreates atomic.Int32
	closes          atomic.Int32
}

func (s *recordingUtxoStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	s.spendAndCreates.Add(1)
	return s.Store.SpendAndCreate(ctx, tx, blockHeight, opts...)
}

func (s *recordingUtxoStore) Close(ctx context.Context) error {
	s.closes.Add(1)
	return s.Store.Close(ctx)
}

func crashTestOptions(store *recordingUtxoStore, restart bool) daemon.TestOptions {
	return daemon.TestOptions{
		EnableRPC:         true,
		EnableP2P:         true,
		EnableValidator:   true,
		SkipRemoveDataDir: restart,
		SettingsOverrideFunc: test.ComposeSettings(
			test.SystemTestSettings(),
		),
		StoreWrappers: daemon.StoreWrappers{
			UtxoStore: func(s utxo.Store) utxo.Store {
				store.Store = s
				return store
			},
		},
	}
}

// TestTestDaemonStoreWrappers checks that a StoreWrappers wrapper sits in front of
// the UTXO store every service uses, and that Stop closes the store through it.
func TestTestDaemonStoreWrappers(t *testing.T) {
	store := &recordingUtxoStore{}

	td := daemon.NewTestDaemon(t, crashTestOptions(store, false))

	require.Same(t, store, td.UtxoStore)

	coinbaseTx := td.MineToMaturityAndGetSpendableCoinbaseTx(t, td.Ctx)
	tx := td.CreateTransaction(t, coinbaseTx)

	_, err := td.CallRPC(td.Ctx, "sendrawtransaction", []any{hex.EncodeToString(tx.ExtendedBytes())})
	require.NoError(t, err)

	require.Positive(t, store.spendAndCreates.Load(), "the validator must write the transaction through the wrapper")

	td.Stop(t)

	require.EqualValues(t, 1, store.closes.Load(), "Stop must close the UTXO store through the wrapper")
}

// TestTestDaemonCrashRestart crashes a node, checks that no graceful store close
// ran and the store's database is gone, then restarts on the same data directory
// and checks that the committed chain survived and the node still mines.
func TestTestDaemonCrashRestart(t *testing.T) {
	store := &recordingUtxoStore{}

	td := daemon.NewTestDaemon(t, crashTestOptions(store, false))

	block3 := td.MineAndWait(t, 3)

	td.Crash(t)

	require.Zero(t, store.closes.Load(), "Crash must not close the UTXO store gracefully")

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	_, err := store.Get(ctx, block3.CoinbaseTx.TxIDChainHash())
	require.Error(t, err, "the crashed UTXO store's database must be closed")

	td.Stop(t) // a no-op after Crash

	restarted := &recordingUtxoStore{}

	td = daemon.NewTestDaemon(t, crashTestOptions(restarted, true))
	defer td.Stop(t)

	td.WaitForBlockHeight(t, block3, blockWait, true)

	_, err = td.UtxoStore.Get(td.Ctx, block3.CoinbaseTx.TxIDChainHash())
	require.NoError(t, err, "a coinbase committed before the crash must survive it")

	block4 := td.MineAndWait(t, 1)
	require.EqualValues(t, 4, block4.Height)
}

// crashScenario is where a node on a chain of four blocks is killed around a fifth block, called the
// block, which block assembly saved as its own tip.
type crashScenario int

const (
	// crashLostReorg: the block is good and loses a reorg. The node dies when block assembly is to save
	// its move to the winning chain.
	crashLostReorg crashScenario = iota
	// crashRefusedBack: the block repeats a transaction mined on its own chain and is refused. The node
	// dies when block assembly is to save its move back off the block.
	crashRefusedBack
	// crashRefusedAtStart: as crashRefusedBack, but the node dies right after block assembly saved the
	// block, before the block was marked invalid.
	crashRefusedAtStart
	// crashNotJudged: the block is good and the best tip. The node dies right after block assembly saved
	// it, with the block's lane rows and mined_set not yet written.
	crashNotJudged
)

// crashKillStore is the blockchain store the killed node runs on. For the block it carries out the
// scenario's kill: from then on it refuses block assembly's saved tip and the writes the scenario holds,
// which the crash then drops.
type crashKillStore struct {
	*blockchainsql.SQL

	scenario crashScenario
	block    atomic.Pointer[chainhash.Hash]
	// saved is closed when block assembly has saved the block as its tip, killed when the node is to die.
	saved, killed         chan struct{}
	savedOnce, killedOnce sync.Once
}

func newCrashKillStore(scenario crashScenario) *crashKillStore {
	return &crashKillStore{scenario: scenario, saved: make(chan struct{}), killed: make(chan struct{})}
}

func (s *crashKillStore) kill() { s.killedOnce.Do(func() { close(s.killed) }) }

func (s *crashKillStore) isKilled() bool {
	select {
	case <-s.killed:
		return true
	default:
		return false
	}
}

// holdUntilKilled holds a write the scenario keeps from the store, and then refuses it.
func (s *crashKillStore) holdUntilKilled(ctx context.Context) error {
	select {
	case <-s.killed:
	case <-ctx.Done():
		return ctx.Err()
	}

	return errors.NewServiceError("killed")
}

func (s *crashKillStore) SetState(ctx context.Context, key string, data []byte) error {
	block := s.block.Load()
	if key != blockassembly.StateKey || block == nil {
		return s.SQL.SetState(ctx, key, data)
	}

	if s.isKilled() {
		return errors.NewServiceError("killed")
	}

	tip, _, err := blockassembly.DecodeState(data)
	if err != nil {
		return err
	}

	if tip.Hash().IsEqual(block) {
		err = s.SQL.SetState(ctx, key, data)

		if s.scenario == crashRefusedAtStart || s.scenario == crashNotJudged {
			s.kill()
		}

		s.savedOnce.Do(func() { close(s.saved) })

		return err
	}

	// the first tip block assembly saves after the block
	select {
	case <-s.saved:
		s.kill()

		return errors.NewServiceError("killed")
	default:
		return s.SQL.SetState(ctx, key, data)
	}
}

func (s *crashKillStore) InvalidateBlock(ctx context.Context, hash *chainhash.Hash) ([]chainhash.Hash, error) {
	if block := s.block.Load(); block == nil || !hash.IsEqual(block) {
		return s.SQL.InvalidateBlock(ctx, hash)
	}

	// block assembly saves the block before the refusal lands
	select {
	case <-s.saved:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	if s.scenario == crashRefusedAtStart {
		return nil, errors.NewServiceError("killed")
	}

	return s.SQL.InvalidateBlock(ctx, hash)
}

func (s *crashKillStore) SetBlockMinedSet(ctx context.Context, hash *chainhash.Hash, expectedGeneration *uint64) error {
	if block := s.block.Load(); s.scenario == crashNotJudged && block != nil && hash.IsEqual(block) {
		return s.holdUntilKilled(ctx)
	}

	return s.SQL.SetBlockMinedSet(ctx, hash, expectedGeneration)
}

func (s *crashKillStore) InsertLaneMapRows(ctx context.Context, blockID uint32, rows []lane.MapRow) error {
	if block := s.block.Load(); s.scenario == crashNotJudged && block != nil {
		if _, meta, err := s.SQL.GetBlockHeader(ctx, block); err == nil && meta.ID == blockID {
			return s.holdUntilKilled(ctx)
		}
	}

	return s.SQL.InsertLaneMapRows(ctx, blockID, rows)
}

// crashLeft is what the kill left in the blockchain store.
type crashLeft struct {
	// savedTipIsBlock: block assembly's saved tip is the block.
	savedTipIsBlock bool
	blockInvalid    bool
	blockMinedSet   bool
	// anyMinedSet leaves blockMinedSet out of the comparison: for a refused block its value at the kill depends
	// on timing, since the refusal clears mined_set and block validation sets it again.
	anyMinedSet bool
	// bestTipIsBlock: the block is the best tip.
	bestTipIsBlock bool
}

// A node killed with block assembly's saved tip on a block the best chain does not end in comes back
// up on the right block, with the next block taken. Each case runs at off, the reference, and at lanes.
func TestCrashRestartAtLanesOffTheBestChain(t *testing.T) {
	// what the kill leaves, per scenario, whatever the lane migration is
	lostReorg := crashLeft{savedTipIsBlock: true, blockMinedSet: true}
	refusedBack := crashLeft{savedTipIsBlock: true, blockInvalid: true, anyMinedSet: true}
	refusedAtStart := crashLeft{savedTipIsBlock: true, bestTipIsBlock: true}
	notJudged := crashLeft{savedTipIsBlock: true, bestTipIsBlock: true}

	for _, tc := range []struct {
		name          string
		scenario      crashScenario
		before, after settings.LaneMigration
		left          crashLeft
	}{
		{"a good block that lost a reorg, at off", crashLostReorg, settings.LaneMigrationOff, settings.LaneMigrationOff, lostReorg},
		{"a good block that lost a reorg, at lanes", crashLostReorg, settings.LaneMigrationShadow, settings.LaneMigrationLanes, lostReorg},
		{"a refused block, at off", crashRefusedBack, settings.LaneMigrationOff, settings.LaneMigrationOff, refusedBack},
		{"a refused block, at lanes", crashRefusedBack, settings.LaneMigrationShadow, settings.LaneMigrationLanes, refusedBack},
		{"a refused block whose refusal lands during the start, at off", crashRefusedAtStart, settings.LaneMigrationOff, settings.LaneMigrationOff, refusedAtStart},
		{"a refused block whose refusal lands during the start, at lanes", crashRefusedAtStart, settings.LaneMigrationShadow, settings.LaneMigrationLanes, refusedAtStart},
		{"a good block not judged yet, at off", crashNotJudged, settings.LaneMigrationOff, settings.LaneMigrationOff, notJudged},
		{"a good block not judged yet, at lanes", crashNotJudged, settings.LaneMigrationShadow, settings.LaneMigrationLanes, notJudged},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runCrashRestartAtLanes(t, tc.scenario, tc.before, tc.after, tc.left)
		})
	}
}

// crashWait waits for ch, failing the test when it is not closed within d.
func crashWait(t *testing.T, ch <-chan struct{}, d time.Duration, what string) {
	t.Helper()

	select {
	case <-ch:
	case <-time.After(d):
		t.Fatalf("%s did not happen within %s", what, d)
	}
}

func runCrashRestartAtLanes(t *testing.T, scenario crashScenario, before, after settings.LaneMigration, left crashLeft) {
	settingsAt := func(m settings.LaneMigration) func(*settings.Settings) {
		return lanePositionSettings(func(s *settings.Settings) {
			s.UtxoStore.LaneMigration = m
			// At lanes a reload within the retention of a rule change (height 2 here) leaves out a
			// transaction it cannot date. The restarts below are at height 6, past it.
			s.UtxoStore.UnminedTxRetention = 3
		})
	}

	td := daemon.NewTestDaemon(t, daemon.TestOptions{
		UTXOStoreType:        "aerospike",
		SkipContainerCleanup: true,
		SettingsOverrideFunc: settingsAt(before),
	})

	// the Aerospike container outlives each daemon, and goes with the test
	containerManager := td.GetContainerManager()
	defer func() { _ = containerManager.Cleanup() }()

	kill := newCrashKillStore(scenario)
	wrappers := daemon.StoreWrappers{BlockchainStore: func(inner blockchainstore.Store) blockchainstore.Store {
		kill.SQL = inner.(*blockchainsql.SQL)

		return kill
	}}

	// start runs the node again on the data the last one left, at migration m.
	start := func(m settings.LaneMigration) {
		td = daemon.NewTestDaemon(t, daemon.TestOptions{
			ContainerManager:     containerManager,
			SkipRemoveDataDir:    true,
			SkipContainerCleanup: true,
			SettingsOverrideFunc: settingsAt(m),
			StoreWrappers:        wrappers,
		})
	}

	require.NoError(t, td.BlockchainClient.Run(td.Ctx, "test"))

	for height := uint32(1); height <= 4; height++ {
		require.NoError(t, td.BlockAssemblyClient.GenerateBlocks(td.Ctx, &blockassembly_api.GenerateBlocksRequest{Count: 1}))

		b, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, height)
		require.NoError(t, err)

		td.WaitForBlockBeingMined(t, b)
	}

	b1, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, 1)
	require.NoError(t, err)

	b2, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, 2)
	require.NoError(t, err)

	b3, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, 3)
	require.NoError(t, err)

	b4, err := td.BlockchainClient.GetBlockByHeight(td.Ctx, 4)
	require.NoError(t, err)

	// The conversion the lane index needs to start from; at off there is none.
	if after != settings.LaneMigrationOff {
		segment := lane.ConversionSegment{
			ID: 1, First: lane.BackfillFirstPosition, PrefixLast: lane.BackfillFirstPosition - 1, Last: lane.BackfillFirstPosition - 1,
			SourceTipBlockID: b4.ID, SourceTipHash: *b4.Hash(), ManifestDigest: chainhash.HashH([]byte("manifest")),
		}

		require.NoError(t, td.BlockchainStore.InsertLaneConversionSegment(td.Ctx, segment))
		require.NoError(t, td.BlockchainStore.CompleteLaneConversionSegment(td.Ctx, 1, chainhash.HashH([]byte("audit"))))
	}

	td.Stop(t)
	td.ResetServiceManagerContext(t)
	start(after)

	spend := func(coinbase *bt.Tx) *bt.Tx {
		return td.CreateTransactionWithOptions(t, transactions.WithInput(coinbase, 0), transactions.WithP2PKHOutputs(1, 100_000))
	}

	var inflight sync.WaitGroup

	// submit hands the block to block validation, which may not answer before the node dies.
	submit := func(b *model.Block) {
		client, ctx := td.BlockValidationClient, td.Ctx

		inflight.Add(1)

		go func() {
			defer inflight.Done()

			_ = client.ProcessBlock(ctx, b, b.Height, "", "legacy", 0, false)
		}()
	}

	var (
		block, want *model.Block
		// settledPool says whether block assembly's pool is what the case expects
		settledPool = func() (bool, error) { return true, nil }
	)

	switch scenario {
	case crashLostReorg:
		// The block holds a transaction only it holds, and one the winning chain holds too. The winning
		// chain holds one more.
		onlyLost, shared, onlyWinner := spend(b1.CoinbaseTx), spend(b2.CoinbaseTx), spend(b3.CoinbaseTx)

		_, block = td.CreateTestBlock(t, b4, 12, onlyLost, shared)
		kill.block.Store(block.Hash())
		submit(block)
		crashWait(t, kill.saved, 40*time.Second, "block assembly saving the block")
		td.WaitForBlockBeingMined(t, block)

		_, rival := td.CreateTestBlock(t, b4, 13, shared)
		require.NoError(t, td.BlockValidationClient.ProcessBlock(td.Ctx, rival, rival.Height, "", "legacy", 0, false))

		_, want = td.CreateTestBlock(t, rival, 14, onlyWinner)
		submit(want)

		settledPool = func() (bool, error) {
			hashes, err := td.BlockAssemblyClient.GetTransactionHashes(td.Ctx)
			if err != nil {
				return false, err
			}

			in := func(tx *bt.Tx) bool { return slices.Contains(hashes, tx.TxIDChainHash().String()) }

			return in(onlyLost) && !in(shared) && !in(onlyWinner), nil
		}

	case crashRefusedBack, crashRefusedAtStart:
		repeated := spend(b1.CoinbaseTx)

		_, good := td.CreateTestBlock(t, b4, 11, repeated)
		require.NoError(t, td.BlockValidationClient.ProcessBlock(td.Ctx, good, good.Height, "", "legacy", 0, false))
		td.WaitForBlockBeingMined(t, good)

		_, block = td.CreateTestBlock(t, good, 12, repeated)
		want = good
		kill.block.Store(block.Hash())
		submit(block)

	case crashNotJudged:
		_, block = td.CreateTestBlock(t, b4, 12, spend(b1.CoinbaseTx))
		want = block
		kill.block.Store(block.Hash())
		submit(block)
	}

	crashWait(t, kill.killed, 40*time.Second, "the kill")
	td.Crash(t)

	inflightDone := make(chan struct{})

	go func() {
		inflight.Wait()
		close(inflightDone)
	}()

	crashWait(t, inflightDone, 30*time.Second, "the block submissions ending after the crash")

	// what the kill left
	{
		db, err := blockchainstore.NewStore(ulogger.TestLogger{}, td.Settings.BlockChain.StoreURL, td.Settings)
		require.NoError(t, err)

		state, err := db.GetState(t.Context(), blockassembly.StateKey)
		require.NoError(t, err)

		saved, _, err := blockassembly.DecodeState(state)
		require.NoError(t, err)

		_, meta, err := db.GetBlockHeader(t.Context(), block.Hash())
		require.NoError(t, err)

		best, _, err := db.GetBestBlockHeader(t.Context())
		require.NoError(t, err)

		rows, err := db.LaneMapRows(t.Context(), meta.ID)
		require.NoError(t, err)

		require.NoError(t, db.Close(t.Context()))

		got := crashLeft{
			savedTipIsBlock: saved.Hash().IsEqual(block.Hash()),
			blockInvalid:    meta.Invalid,
			blockMinedSet:   meta.MinedSet,
			bestTipIsBlock:  best.Hash().IsEqual(block.Hash()),
			anyMinedSet:     left.anyMinedSet,
		}
		if left.anyMinedSet {
			got.blockMinedSet = left.blockMinedSet
		}

		require.Equal(t, left, got, "what the kill left: block assembly's saved tip, invalid, mined_set, the best tip")

		if scenario == crashNotJudged {
			require.Empty(t, rows, "the block has no lane rows")
		}
	}

	td.ResetServiceManagerContext(t)
	wrappers = daemon.StoreWrappers{}
	start(after)

	// settledOn says whether the best tip and block assembly's saved tip are b, which is mined and not invalid.
	settledOn := func(b *model.Block) (bool, error) {
		best, _, err := td.BlockchainClient.GetBestBlockHeader(td.Ctx)
		if err != nil {
			return false, err
		}

		_, meta, err := td.BlockchainClient.GetBlockHeader(td.Ctx, b.Hash())
		if err != nil {
			return false, err
		}

		state, err := td.BlockchainStore.GetState(td.Ctx, blockassembly.StateKey)
		if err != nil {
			return false, err
		}

		saved, _, err := blockassembly.DecodeState(state)
		if err != nil {
			return false, err
		}

		return best.Hash().IsEqual(b.Hash()) && saved.Hash().IsEqual(b.Hash()) && meta.MinedSet && !meta.Invalid, nil
	}

	settled := func() (bool, error) {
		ok, err := settledOn(want)
		if err != nil || !ok {
			return false, err
		}

		return settledPool()
	}

	require.Eventually(t, func() bool { ok, _ := settled(); return ok }, 60*time.Second, 100*time.Millisecond,
		"the node is on the right block, mined, with block assembly on it and its pool right")

	// and stays so
	require.Never(t, func() bool { ok, err := settled(); return err == nil && !ok }, 5*time.Second, 200*time.Millisecond)

	if scenario == crashRefusedBack || scenario == crashRefusedAtStart {
		_, meta, err := td.BlockchainClient.GetBlockHeader(td.Ctx, block.Hash())
		require.NoError(t, err)
		require.True(t, meta.Invalid, "the refused block is invalid")
	}

	// the next good block on that tip is taken, and block assembly follows it
	_, next := td.CreateTestBlock(t, want, 21)
	require.NoError(t, td.BlockValidationClient.ProcessBlock(td.Ctx, next, next.Height, "", "legacy", 0, false))
	require.Eventually(t, func() bool { ok, _ := settledOn(next); return ok }, 60*time.Second, 100*time.Millisecond,
		"the next block is the best tip, mined, and block assembly follows it")

	td.Stop(t)
}
