package teranodecli

import (
	"bytes"
	"context"
	"flag"
	"net/url"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/stores/blob"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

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

	var out bytes.Buffer
	require.Error(t, clearStuckFlags(ctx, store, judge, txIDs, true, &out))
	require.Contains(t, out.String(), "WOULD     "+mined.String()+": would clear locked on the master\n")
	require.Contains(t, out.String(), "REFUSED   "+unmined.String()+": not_mined (still set: locked on the master)\n")
	require.Contains(t, out.String(), "REFUSED   "+absent.String()+": not_found\n")
	require.Contains(t, out.String(), "4 transaction(s): 0 cleared, 1 would clear, 2 refused, 0 failed, 1 with no flag")

	meta, err := store.Get(ctx, &mined)
	require.NoError(t, err)
	require.True(t, meta.Locked, "check-only clears nothing")

	out.Reset()
	require.Error(t, clearStuckFlags(ctx, store, judge, txIDs, false, &out))
	require.Contains(t, out.String(), "CLEARED   "+mined.String()+": locked on the master\n")
	require.Contains(t, out.String(), "4 transaction(s): 1 cleared, 0 would clear, 2 refused, 0 failed, 1 with no flag")

	meta, err = store.Get(ctx, &mined)
	require.NoError(t, err)
	require.False(t, meta.Locked)

	meta, err = store.Get(ctx, &unmined)
	require.NoError(t, err)
	require.True(t, meta.Locked, "an unmined lock is left alone")

	out.Reset()
	require.NoError(t, clearStuckFlags(ctx, store, judge, []chainhash.Hash{mined, clean}, false, &out), "nothing refused is success")
}

// A refused clear that had already written a page says so, and what is still set.
func TestDescribeAPartlyClearedRefusal(t *testing.T) {
	require.Empty(t, describePartlyCleared(nil))
	require.Equal(t, " (already cleared: locked on page 2)", describePartlyCleared([]utxostore.StuckFlagRecord{{Index: 2, Locked: true}}))
	require.Equal(t, " (still set: creating on the master)", describeStillStuck(&utxostore.StuckFlagState{Records: []utxostore.StuckFlagRecord{{Creating: true}}}))

	require.Contains(t, describeStuckFlagWarning(utxostore.StuckFlagMissingPage), "stays missing")
	require.Contains(t, describeStuckFlagWarning(utxostore.StuckFlagMissingRawData), "blob store")
	require.Equal(t, "other", describeStuckFlagWarning("other"))
}

// The command takes exactly one of --tx and --block, and says so before it connects to anything.
func TestClearStuckFlagsCommandNeedsOneTarget(t *testing.T) {
	for _, args := range [][]string{nil, {"-tx", "aa", "-block", "bb"}} {
		fs := flag.NewFlagSet("clear-stuck-flags", flag.ContinueOnError)
		f := registerClearStuckFlagsFlags(fs)
		require.NoError(t, fs.Parse(args))

		err := clearStuckFlagsExecute(ulogger.TestLogger{}, test.CreateBaseTestSettings(t), f, &bytes.Buffer{})(nil)
		require.ErrorContains(t, err, "exactly one of --tx and --block")
	}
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
	var txIDs []chainhash.Hash

	txIDs, err = clearStuckFlagsTargets(h.ctx, &clearStuckFlagsFlags{tx: &noTx, block: &blockFlag}, chain, func() (blob.Store, error) { return h.subtrees, nil })
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{*block.CoinbaseTx.TxIDChainHash(), *first.TxIDChainHash(), *second.TxIDChainHash()}, txIDs)

	basis, err := clearStuckFlagsJudge(h.ctx, ulogger.TestLogger{}, h.settings, chain)
	require.NoError(t, err)
	require.Equal(t, utxostore.StuckFlagBasisBlockIDs, basis.Basis())

	// The store starts away from the tip; each judgement gives it the live tip before its clear.
	tip, _, err := chain.GetBestHeightAndTime(h.ctx)
	require.NoError(t, err)
	require.NoError(t, h.utxo.SetBlockHeight(tip+1000))

	// A block lands after the first clear's judgement; the second clear counts from it.
	var heights []uint32

	judge := chainTipJudge{StuckFlagJudge: &recordingJudge{StuckFlagJudge: basis, after: func() {
		heights = append(heights, h.utxo.GetBlockHeight())
		if len(heights) == 1 {
			h.storeBlock(true, false, []*bt.Tx{h.auditTx()})
		}
	}}, chain: chain, store: h.utxo}

	var out bytes.Buffer
	require.NoError(t, clearStuckFlags(h.ctx, h.utxo, judge, txIDs, false, &out))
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

	out.Reset()
	require.NoError(t, clearStuckFlags(h.ctx, h.utxo, judge, []chainhash.Hash{*seeded.TxIDChainHash()}, false, &out))
	require.Contains(t, out.String(), "1 cleared")

	missing, _ := h.storeBlock(true, true, []*bt.Tx{h.auditTx()})

	_, err = blockTxIDs(h.ctx, chain, h.subtrees, missing.Hash())
	require.ErrorContains(t, err, "is not in the subtree store")

	_, err = blockTxIDs(h.ctx, chain, h.subtrees, &chainhash.Hash{0x42})
	require.ErrorContains(t, err, "failed to read block")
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
	require.Equal(t, []chainhash.Hash{txID}, got)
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
