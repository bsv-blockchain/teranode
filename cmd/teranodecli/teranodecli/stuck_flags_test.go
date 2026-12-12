package teranodecli

import (
	"bytes"
	"context"
	"encoding/binary"
	"flag"
	"io"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// failingChecker fails every main-chain question.
type failingChecker struct{}

func (failingChecker) CheckBlockIsInCurrentChain(context.Context, []uint32) (bool, error) {
	return false, errors.NewServiceError("chain down")
}

// tipAtReadStore records the store's height at its first stuck-flag read.
type tipAtReadStore struct {
	*utxosql.Store
	firstRead *uint32
}

func (s tipAtReadStore) note() {
	if *s.firstRead == 0 {
		*s.firstRead = s.GetBlockHeight()
	}
}

func (s tipAtReadStore) ReadStuckFlags(ctx context.Context, hash chainhash.Hash) (*utxostore.StuckFlagState, error) {
	s.note()

	return s.Store.ReadStuckFlags(ctx, hash)
}

func (s tipAtReadStore) ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide utxostore.StuckFlagDecision) (*utxostore.StuckFlagState, []utxostore.StuckFlagRecord, error) {
	s.note()

	return s.Store.ClearStuckFlags(ctx, hash, decide)
}

// tipFailingChain fails to read the chain tip; tipFailingStore fails to take it.
type tipFailingChain struct{ blockchain.ClientI }

func (tipFailingChain) GetBestHeightAndTime(context.Context) (uint32, uint32, error) {
	return 0, 0, errors.NewServiceError("chain down")
}

type tipFailingStore struct{ utxostore.Store }

func (tipFailingStore) SetBlockState(uint32, uint32) error {
	return errors.NewStorageError("store down")
}

// failingSubtrees fails to open any subtree file.
type failingSubtrees struct{ blob.Store }

func (failingSubtrees) GetIoReader(context.Context, []byte, fileformat.FileType, ...options.FileOption) (io.ReadCloser, error) {
	return nil, errors.NewProcessingError("disk gone")
}

// stuckFlagsCounted sums teranode_utxo_stuck_flags_total for one caller.
func stuckFlagsCounted(t *testing.T, caller string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	var total float64

	for _, family := range families {
		if family.GetName() != "teranode_utxo_stuck_flags_total" {
			continue
		}

		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "caller" && label.GetValue() == caller {
					total += metric.GetCounter().GetValue()
				}
			}
		}
	}

	return total
}

// stuckFlagsCLIChain puts block 5 on the main chain and nothing else.
type stuckFlagsCLIChain struct{}

func (stuckFlagsCLIChain) CheckBlockIsInCurrentChain(_ context.Context, ids []uint32) (bool, error) {
	for _, id := range ids {
		if id == 5 {
			return true, nil
		}
	}

	return false, nil
}

// TestClearStuckFlagsCommand runs the command over a mined locked transaction, an unmined locked one,
// a clean one and one the store does not hold: check-only reports and clears nothing, the clear
// clears only the mined one, and both exit with an error for the refusals.
func TestClearStuckFlagsCommand(t *testing.T) {
	ctx := context.Background()

	u, err := url.Parse("sqlitememory:///clear_stuck_flags_command")
	require.NoError(t, err)

	store, err := utxosql.New(ctx, ulogger.TestLogger{}, test.CreateBaseTestSettings(t), u)
	require.NoError(t, err)

	newTx := func(seed uint32) chainhash.Hash {
		tx := bt.NewTx()
		require.NoError(t, tx.From("4ff7de8f0b6d5c4a3e2f1d0c9b8a7968574635241302f1e0d9c8b7a695847362", seed, "51", 10_000))
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 9_000))
		tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})

		_, createErr := store.Create(ctx, tx, 0)
		require.NoError(t, createErr)

		return *tx.TxIDChainHash()
	}

	mined, unmined, clean := newTx(1), newTx(2), newTx(3)
	absent := chainhash.Hash{0xab}

	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{&mined}, utxostore.MinedBlockInfo{BlockID: 5, BlockHeight: 1, OnLongestChain: true})
	require.NoError(t, err)
	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{mined, unmined}, true))

	judge := utxostore.BlockIDJudge{Chain: stuckFlagsCLIChain{}}
	txIDs := []chainhash.Hash{mined, unmined, clean, absent}

	counted := stuckFlagsCounted(t, "cli")

	var out bytes.Buffer
	require.Error(t, clearStuckFlagsFrom(ctx, store, judge, txTargets(txIDs), true, &out))
	require.Greater(t, stuckFlagsCounted(t, "cli"), counted, "the command counts under caller cli")
	require.Contains(t, out.String(), "WOULD     "+mined.String()+": would clear locked on the master\n")
	require.Contains(t, out.String(), "REFUSED   "+unmined.String()+": not_mined (still set: locked on the master)\n")
	require.Contains(t, out.String(), "REFUSED   "+absent.String()+": not_found\n")
	require.Contains(t, out.String(), "4 transaction(s): 0 cleared, 1 would clear, 2 refused, 0 failed, 1 with no flag")

	meta, err := store.Get(ctx, &mined)
	require.NoError(t, err)
	require.True(t, meta.Locked, "check-only clears nothing")

	out.Reset()
	require.Error(t, clearStuckFlagsFrom(ctx, store, judge, txTargets(txIDs), false, &out))
	require.Contains(t, out.String(), "CLEARED   "+mined.String()+": locked on the master\n")
	require.Contains(t, out.String(), "4 transaction(s): 1 cleared, 0 would clear, 2 refused, 0 failed, 1 with no flag")

	meta, err = store.Get(ctx, &mined)
	require.NoError(t, err)
	require.False(t, meta.Locked)

	meta, err = store.Get(ctx, &unmined)
	require.NoError(t, err)
	require.True(t, meta.Locked, "an unmined lock is left alone")

	out.Reset()
	require.NoError(t, clearStuckFlagsFrom(ctx, store, judge, txTargets([]chainhash.Hash{mined, clean}), false, &out), "nothing refused is success")

	// A check that fails is printed and counted, and the run goes on to the next transaction.
	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{mined}, true))

	out.Reset()
	err = clearStuckFlagsFrom(ctx, store, utxostore.BlockIDJudge{Chain: failingChecker{}}, txTargets([]chainhash.Hash{mined, mined}), false, &out)
	require.ErrorContains(t, err, "0 transaction(s) not cleared, 2 failed")
	require.Equal(t, 2, bytes.Count(out.Bytes(), []byte("ERROR     "+mined.String())))
	require.Contains(t, out.String(), "2 transaction(s): 0 cleared, 0 would clear, 0 refused, 2 failed, 0 with no flag")

	// A cancelled run stops before its first transaction.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()

	err = clearStuckFlagsFrom(cancelled, store, judge, txTargets([]chainhash.Hash{mined, unmined}), false, &out)
	require.ErrorContains(t, err, "stopped before "+mined.String())
}

// A refused clear that had already written a page says so, and what is still set.
func TestDescribeAPartlyClearedRefusal(t *testing.T) {
	require.Empty(t, describePartlyCleared(nil))
	require.Equal(t, " (already cleared: locked on page 2)", describePartlyCleared([]utxostore.StuckFlagRecord{{Index: 2, Locked: true}}))
	require.Equal(t, " (still set: creating on the master)", describeStillStuck([]utxostore.StuckFlagRecord{{Creating: true}}))

	require.Contains(t, describeStuckFlagWarning(utxostore.StuckFlagMissingPage), "stays missing")
	require.Contains(t, describeStuckFlagWarning(utxostore.StuckFlagMissingRawData), "blob store")
	require.Equal(t, "other", describeStuckFlagWarning("other"))
}

// partlyClearingStore clears page 1, then fails on the master, as an Aerospike write error would.
type partlyClearingStore struct {
	utxostore.Store

	// cancel, when set, stops the run's context before the clear returns, as a SIGINT would.
	cancel context.CancelFunc
}

func (partlyClearingStore) ReadStuckFlags(_ context.Context, hash chainhash.Hash) (*utxostore.StuckFlagState, error) {
	return &utxostore.StuckFlagState{TxHash: hash, Records: []utxostore.StuckFlagRecord{{Index: 0, Locked: true}, {Index: 1, Locked: true}}}, nil
}

func (s partlyClearingStore) ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide utxostore.StuckFlagDecision) (*utxostore.StuckFlagState, []utxostore.StuckFlagRecord, error) {
	state, _ := s.ReadStuckFlags(ctx, hash)
	if err := decide(ctx, state); err != nil {
		return state, nil, err
	}

	if s.cancel != nil {
		s.cancel()
	}

	return state, []utxostore.StuckFlagRecord{state.Records[1]}, errors.NewStorageError("master write failed")
}

// A clear that fails after writing a page names the page it already cleared, also when the run is stopped.
func TestClearStuckFlagsErrorNamesWhatItAlreadyCleared(t *testing.T) {
	var out bytes.Buffer

	hash := chainhash.Hash{0x51}
	err := clearStuckFlagsFrom(context.Background(), partlyClearingStore{}, fixedMinedJudge{}, txTargets([]chainhash.Hash{hash}), false, &out)
	require.ErrorContains(t, err, "1 failed")
	require.Contains(t, out.String(), "ERROR     "+hash.String()+": ")
	require.Contains(t, out.String(), "master write failed (already cleared: locked on page 1)\n")

	out.Reset()

	ctx, cancel := context.WithCancel(context.Background())
	err = clearStuckFlagsFrom(ctx, partlyClearingStore{cancel: cancel}, fixedMinedJudge{}, txTargets([]chainhash.Hash{hash, hash}), false, &out)
	require.ErrorContains(t, err, "stopped at")
	require.Equal(t, 1, strings.Count(out.String(), "(already cleared: locked on page 1)\n"), "the stop is printed with its progress, and the run goes no further")
	require.Contains(t, out.String(), "1 transaction(s): 0 cleared, 0 would clear, 0 refused, 1 failed, 0 with no flag", "the totals print after a stop, the stopped one failed")

	// Reading the targets fails after a batch was checked, as a truncated subtree does: the totals
	// still print, with the error.
	out.Reset()

	err = clearStuckFlagsFrom(context.Background(), partlyClearingStore{}, fixedMinedJudge{}, func(each func([]chainhash.Hash) error) error {
		if eachErr := each([]chainhash.Hash{hash}); eachErr != nil {
			return eachErr
		}

		return errors.NewProcessingError("subtree is shorter than its node count")
	}, false, &out)
	require.ErrorContains(t, err, "shorter than its node count")
	require.Contains(t, out.String(), "1 transaction(s): 0 cleared, 0 would clear, 0 refused, 1 failed, 0 with no flag", "the totals print when reading the targets fails")
}

// cleanStore has no flag on any transaction and takes no context, as Aerospike's reads take none.
type cleanStore struct{ utxostore.Store }

func (cleanStore) ReadStuckFlags(_ context.Context, hash chainhash.Hash) (*utxostore.StuckFlagState, error) {
	return &utxostore.StuckFlagState{TxHash: hash, Records: []utxostore.StuckFlagRecord{{Index: 0}}}, nil
}

func (s cleanStore) ClearStuckFlags(ctx context.Context, hash chainhash.Hash, decide utxostore.StuckFlagDecision) (*utxostore.StuckFlagState, []utxostore.StuckFlagRecord, error) {
	state, _ := s.ReadStuckFlags(ctx, hash)

	return state, nil, decide(ctx, state)
}

// A stopped run stops before its next transaction, even on a store that takes no context.
func TestClearStuckFlagsStopsBeforeTheNextTransaction(t *testing.T) {
	var out bytes.Buffer

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := clearStuckFlagsFrom(ctx, cleanStore{}, fixedMinedJudge{}, txTargets([]chainhash.Hash{{0x51}, {0x52}}), false, &out)
	require.ErrorContains(t, err, "stopped before")
	require.Contains(t, out.String(), "0 transaction(s): 0 cleared")
}

// fixedMinedJudge judges every transaction mined on the main chain.
type fixedMinedJudge struct{}

func (fixedMinedJudge) MinedOnMainChain(context.Context, *utxostore.StuckFlagState) (bool, string, error) {
	return true, utxostore.StuckFlagBasisBlockIDs, nil
}

func (fixedMinedJudge) Basis() string { return utxostore.StuckFlagBasisBlockIDs }

// Start reaches the command: --help prints the flags it registered, and a run without a target
// reaches its Execute, which refuses it. The child is a copy of this test binary, since Start exits.
func TestClearStuckFlagsIsDispatched(t *testing.T) {
	if startCLIChild() {
		return
	}

	out, err := runCLIChild("TestClearStuckFlagsIsDispatched", clearStuckFlagsCommand, "--help")
	require.NoError(t, err, out)
	require.Regexp(t, "(?m)^  -check-only$", out, "the registered flag, not the help text's mention")

	out, err = runCLIChild("TestClearStuckFlagsIsDispatched", clearStuckFlagsCommand)
	require.Error(t, err, "a run without a target exits non-zero")
	require.Contains(t, out, "exactly one of --tx and --block")
}

// The command takes exactly one of --tx and --block, and says so before it connects to anything.
func TestClearStuckFlagsCommandNeedsOneTarget(t *testing.T) {
	for args, want := range map[string]string{
		"":                 "exactly one of --tx and --block",
		"-tx aa -block bb": "exactly one of --tx and --block",
		"-tx zz":           "--tx is not a transaction id",
		"-block zz":        "--block is not a block hash",
	} {
		fs := flag.NewFlagSet("clear-stuck-flags", flag.ContinueOnError)
		f := registerClearStuckFlagsFlags(fs)
		require.NoError(t, fs.Parse(strings.Fields(args)))

		err := clearStuckFlagsExecute(ulogger.TestLogger{}, test.CreateBaseTestSettings(t), f, &bytes.Buffer{})(nil)
		require.ErrorContains(t, err, want, args)
	}

	for _, args := range [][]string{{"-tx", "aa"}, {"-block", "bb"}} {
		fs := flag.NewFlagSet(clearStuckFlagsCommand, flag.ContinueOnError)
		f := registerClearStuckFlagsFlags(fs)
		require.NoError(t, fs.Parse(args))
		require.NoError(t, f.validate(), args)
	}

	require.NotEmpty(t, commandHelp[clearStuckFlagsCommand])
	require.Equal(t, clearStuckFlagsLongHelp, commandLongHelp[clearStuckFlagsCommand])
}

// --block lists the coinbase and every subtree's transactions, and at off the clear judges them
// against the real chain: a block on it is mined. A subtree file that is gone stops the command.
// recordingJudge judges with the embedded judge, then runs after.
type recordingJudge struct {
	utxostore.StuckFlagJudge
	after func()
}

func (j *recordingJudge) MinedOnMainChain(ctx context.Context, state *utxostore.StuckFlagState) (bool, string, error) {
	mined, reason, err := j.StuckFlagJudge.MinedOnMainChain(ctx, state)
	j.after()

	return mined, reason, err
}

func TestClearStuckFlagsForABlock(t *testing.T) {
	h := newMinedSetAuditHarness(t)

	chain, ok := h.auditor.chain.(blockchain.ClientI)
	require.True(t, ok)

	first, second := h.auditTx(), h.auditTx()
	block, id := h.storeBlock(true, false, []*bt.Tx{first}, []*bt.Tx{second})

	for _, tx := range []*bt.Tx{block.CoinbaseTx, first, second} {
		h.createTagged(tx, id)
	}

	// second is fully spent, so its unlock stamps a delete-at height from the store's height.
	spender := bt.NewTx()
	require.NoError(t, spender.From(second.TxID(), 0, second.Outputs[0].LockingScript.String(), second.Outputs[0].Satoshis))
	spender.AddOutput(&bt.Output{Satoshis: 8_000, LockingScript: second.Outputs[0].LockingScript})
	spender.Inputs[0].UnlockingScript = first.Inputs[0].UnlockingScript

	_, err := h.utxo.Spend(h.ctx, spender, uint32(h.height))
	require.NoError(t, err)

	require.NoError(t, h.utxo.SetLocked(h.ctx, []chainhash.Hash{*first.TxIDChainHash(), *second.TxIDChainHash()}, true))

	blockFlag, noTx := block.Hash().String(), ""

	targets, err := clearStuckFlagsTargets(h.ctx, &clearStuckFlagsFlags{tx: &noTx, block: &blockFlag}, chain, func() (blob.Store, error) { return h.subtrees, nil })
	require.NoError(t, err)

	batches := collectTargets(t, targets)
	require.Equal(t, [][]chainhash.Hash{{*block.CoinbaseTx.TxIDChainHash()}, {*first.TxIDChainHash()}, {*second.TxIDChainHash()}}, batches, "the coinbase, then one batch per subtree")

	txIDs := slices.Concat(batches...)

	basis, err := clearStuckFlagsJudge(h.ctx, ulogger.TestLogger{}, h.settings, chain)
	require.NoError(t, err)
	require.Equal(t, utxostore.StuckFlagBasisBlockIDs, basis.Basis())

	// A block whose lane row takes positions 4 and 9 of lane 3, for the rows judge below.
	_, laneBlockID := h.storeBlock(true, false)
	laneRows, err := lane.BuildMapRows(3, roaring64.BitmapOf(4, 9))
	require.NoError(t, err)
	require.NoError(t, h.chain.InsertLaneMapRows(h.ctx, laneBlockID, laneRows))

	// The store starts away from the tip; each judgement gives it the live tip before its clear.
	tip, _, err := chain.GetBestHeightAndTime(h.ctx)
	require.NoError(t, err)
	require.NoError(t, h.utxo.SetBlockHeight(tip+1000))

	// The command's run: --check-only clears nothing, and its judge gives the store the chain's tip.
	checkOnly := true
	blockTarget := &clearStuckFlagsFlags{tx: &noTx, block: &blockFlag, checkOnly: &checkOnly}
	openSubtrees := func() (blob.Store, error) { return h.subtrees, nil }

	var runOut bytes.Buffer
	require.NoError(t, runClearStuckFlags(h.ctx, ulogger.TestLogger{}, h.settings, blockTarget, chain, h.utxo, openSubtrees, &runOut))
	require.Contains(t, runOut.String(), "3 transaction(s): 0 cleared, 2 would clear, 0 refused, 0 failed, 1 with no flag")
	require.Equal(t, tip, h.utxo.GetBlockHeight())

	badTx := "zz"
	require.ErrorContains(t, runClearStuckFlags(h.ctx, ulogger.TestLogger{}, h.settings, &clearStuckFlagsFlags{tx: &badTx, block: &noTx, checkOnly: &checkOnly}, chain, h.utxo, openSubtrees, &runOut), "--tx is not a transaction id")
	require.NoError(t, h.utxo.SetBlockHeight(tip+1000))

	// At rows the judge waits for the lane index's first load, and a run that cannot load it stops.
	// Under a hole budget of zero, the lane row of the block stored above spills.
	rowsSettings := test.CreateBaseTestSettings(t)
	rowsSettings.UtxoStore.LaneMigration = settings.LaneMigrationRows
	rowsSettings.UtxoStore.LaneReaderHoleBudget = 0

	rowsCtx, stopRows := context.WithCancel(h.ctx)
	defer stopRows()

	rows, err := clearStuckFlagsJudge(rowsCtx, ulogger.TestLogger{}, rowsSettings, chain)
	require.NoError(t, err)
	require.Equal(t, utxostore.StuckFlagBasisRows, rows.Basis())

	_, reason, err := rows.MinedOnMainChain(h.ctx, &utxostore.StuckFlagState{LanePosition: 1})
	require.NoError(t, err)
	require.NotEqual(t, utxostore.StuckFlagNotReady, reason, "judged from a loaded lane index")

	// 9 is above the spilled row's first hole, 5: the run waits for the row's read, as each run
	// starts with nothing cached and would otherwise answer not_loaded every time.
	mined, reason, err := rows.MinedOnMainChain(h.ctx, &utxostore.StuckFlagState{LanePosition: lane.Pack(3, 9)})
	require.NoError(t, err)
	require.Equal(t, []any{true, ""}, []any{mined, reason})

	cancelled, cancel := context.WithCancel(h.ctx)
	cancel()

	stopped := make(chan error, 1)

	go func() {
		stopped <- runClearStuckFlags(cancelled, ulogger.TestLogger{}, rowsSettings, blockTarget, chain, h.utxo, openSubtrees, io.Discard)
	}()

	select {
	case err = <-stopped:
		require.ErrorContains(t, err, "the lane index did not load")
	case <-time.After(10 * time.Second):
		t.Fatal("the wait for the lane index ignores its deadline")
	}

	// The tip the judge gives the store must be read and taken, or the judgement fails.
	_, _, err = chainTipJudge{StuckFlagJudge: basis, chain: tipFailingChain{chain}, store: h.utxo}.MinedOnMainChain(h.ctx, &utxostore.StuckFlagState{})
	require.ErrorContains(t, err, "failed to read the chain tip")

	_, _, err = chainTipJudge{StuckFlagJudge: basis, chain: chain, store: tipFailingStore{h.utxo}}.MinedOnMainChain(h.ctx, &utxostore.StuckFlagState{})
	require.ErrorContains(t, err, "failed to set the UTXO store's chain tip")

	// A block lands after the first clear's judgement; the second clear counts from it.
	var heights []uint32

	judge := chainTipJudge{StuckFlagJudge: &recordingJudge{StuckFlagJudge: basis, after: func() {
		heights = append(heights, h.utxo.GetBlockHeight())
		if len(heights) == 1 {
			h.storeBlock(true, false, []*bt.Tx{h.auditTx()})
		}
	}}, chain: chain, store: h.utxo}

	var out bytes.Buffer
	require.NoError(t, clearStuckFlagsFrom(h.ctx, h.utxo, judge, txTargets(txIDs), false, &out))
	require.Contains(t, out.String(), "3 transaction(s): 2 cleared, 0 would clear, 0 refused, 0 failed, 1 with no flag")
	require.Equal(t, []uint32{tip, tip + 1}, heights, "each clear counts delete-at heights from the live tip")

	retention := h.settings.GetUtxoStoreSpentDeleteRetention()
	require.Positive(t, retention)

	var deleteAt int64

	secondHash := second.TxIDChainHash()
	require.NoError(t, h.utxo.RawDB().QueryRowContext(h.ctx, "SELECT delete_at_height FROM transactions WHERE hash = $1", secondHash[:]).Scan(&deleteAt))
	require.Equal(t, int64(tip+1+1+retention), deleteAt, "the second clear stamps from the tip after the new block")

	for _, tx := range []*bt.Tx{first, second} {
		meta, getErr := h.utxo.Get(h.ctx, tx.TxIDChainHash())
		require.NoError(t, getErr)
		require.False(t, meta.Locked)
	}

	// A record the seeder imported carries block ID 0, its stand-in for the snapshot's block. The
	// real chain holds block 0, so the record counts as mined and its stuck lock is cleared.
	seeded := h.auditTx()
	h.createTagged(seeded, 0)
	require.NoError(t, h.utxo.SetLocked(h.ctx, []chainhash.Hash{*seeded.TxIDChainHash()}, true))

	seededTx, clearIt := seeded.TxID(), false

	out.Reset()
	require.NoError(t, runClearStuckFlags(h.ctx, ulogger.TestLogger{}, h.settings, &clearStuckFlagsFlags{tx: &seededTx, block: &noTx, checkOnly: &clearIt}, chain, h.utxo, openSubtrees, &out))
	require.Contains(t, out.String(), "1 transaction(s): 1 cleared")

	// The store has the tip at its first read, even when no transaction is judged.
	require.NoError(t, h.utxo.SetBlockHeight(1))

	var firstRead uint32

	out.Reset()
	require.NoError(t, runClearStuckFlags(h.ctx, ulogger.TestLogger{}, h.settings, &clearStuckFlagsFlags{tx: &seededTx, block: &noTx, checkOnly: &clearIt}, chain, tipAtReadStore{Store: h.utxo, firstRead: &firstRead}, openSubtrees, &out))
	require.Contains(t, out.String(), "1 with no flag")

	nowTip, _, err := chain.GetBestHeightAndTime(h.ctx)
	require.NoError(t, err)
	require.Greater(t, nowTip, uint32(1))
	require.Equal(t, nowTip, firstRead)

	missing, _ := h.storeBlock(true, true, []*bt.Tx{h.auditTx()})

	none := func([]chainhash.Hash) error { return nil }

	require.ErrorContains(t, blockTxIDs(h.ctx, chain, h.subtrees, missing.Hash(), none), "is not in the subtree store")
	require.ErrorContains(t, blockTxIDs(h.ctx, chain, h.subtrees, &chainhash.Hash{0x42}, none), "failed to read block")
	require.ErrorContains(t, blockTxIDs(h.ctx, chain, failingSubtrees{h.subtrees}, block.Hash(), none), "failed to open subtree")

	// A subtree file that ends early: the transactions before its end are checked, then the run fails.
	var handed int

	countHanded := func(txIDs []chainhash.Hash) error {
		handed += len(txIDs)

		return nil
	}

	require.ErrorContains(t, blockTxIDs(h.ctx, chain, fakeSubtrees{count: 1 << 32, nodes: 1_000}, block.Hash(), countHanded), "is shorter than its node count 4294967296")
	require.Equal(t, 1+1_000, handed, "the coinbase, then the 1,000 nodes the file holds")

	require.ErrorContains(t, blockTxIDs(h.ctx, chain, fakeSubtrees{}, block.Hash(), none), "its subtrees and coinbase hold 1 transactions, the block 3")

	// Each subtree is read a batch at a time: with batches of 2, a subtree of three gives 2 then 1.
	batch := stuckFlagBatch
	stuckFlagBatch = 2

	defer func() { stuckFlagBatch = batch }()

	var sizes []int

	err = blockTxIDs(h.ctx, chain, fakeSubtrees{count: 3, nodes: 3}, block.Hash(), func(txIDs []chainhash.Hash) error {
		sizes = append(sizes, len(txIDs))

		return nil
	})
	require.ErrorContains(t, err, "hold 7 transactions, the block 3")
	require.Equal(t, []int{1, 2, 1, 2, 1}, sizes)

	// A batch's error stops the walk: the coinbase's here, so no subtree is read.
	stop := errors.NewProcessingError("stop")
	require.ErrorIs(t, blockTxIDs(h.ctx, chain, failingSubtrees{h.subtrees}, block.Hash(), func([]chainhash.Hash) error { return stop }), stop)
}

// txTargets hands out txIDs as one batch.
func txTargets(txIDs []chainhash.Hash) stuckFlagTargets {
	return func(each func([]chainhash.Hash) error) error { return each(txIDs) }
}

// collectTargets reads every batch targets hands out.
func collectTargets(t *testing.T, targets stuckFlagTargets) [][]chainhash.Hash {
	t.Helper()

	var batches [][]chainhash.Hash

	require.NoError(t, targets(func(txIDs []chainhash.Hash) error {
		batches = append(batches, txIDs)

		return nil
	}))

	return batches
}

// fakeSubtrees serves each subtree as a header naming it with node count count, then nodes nodes,
// node i holding hash {i+1}.
type fakeSubtrees struct {
	blob.Store

	count uint64
	nodes int
}

func (s fakeSubtrees) GetIoReader(_ context.Context, key []byte, _ fileformat.FileType, _ ...options.FileOption) (io.ReadCloser, error) {
	file := make([]byte, subtreeHeaderBytes+s.nodes*subtreeNodeBytes)
	copy(file, key)
	binary.LittleEndian.PutUint64(file[subtreeNodeCountOffset:], s.count)

	for i := range s.nodes {
		file[subtreeHeaderBytes+i*subtreeNodeBytes] = byte(i + 1)
	}

	return io.NopCloser(bytes.NewReader(file)), nil
}

// --tx and --block are parsed before anything is opened, and the subtree store only for --block.
func TestClearStuckFlagsTargets(t *testing.T) {
	ctx := context.Background()
	txID := chainhash.Hash{0x11}
	opened := false
	open := func() (blob.Store, error) {
		opened = true

		return nil, errors.NewStorageError("no subtree store")
	}

	target := func(tx, block string) *clearStuckFlagsFlags { return &clearStuckFlagsFlags{tx: &tx, block: &block} }

	got, err := clearStuckFlagsTargets(ctx, target(txID.String(), ""), nil, open)
	require.NoError(t, err)
	require.Equal(t, [][]chainhash.Hash{{txID}}, collectTargets(t, got))
	require.False(t, opened)

	_, err = clearStuckFlagsTargets(ctx, target("zz", ""), nil, open)
	require.ErrorContains(t, err, "--tx is not a transaction id")

	_, err = clearStuckFlagsTargets(ctx, target("", "zz"), nil, open)
	require.ErrorContains(t, err, "--block is not a block hash")
	require.False(t, opened)

	_, err = clearStuckFlagsTargets(ctx, target("", txID.String()), nil, open)
	require.ErrorContains(t, err, "no subtree store")
	require.True(t, opened)
}
