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
