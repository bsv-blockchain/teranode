package aerospike_test

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// TestSpendPaginatedStampsDAHAtSpendBlockHeight is a regression test for the
// early-pruning bug on the spend path for PAGINATED transactions.
//
// A non-paginated tx gets its delete-at-height from the spend UDF / expression
// using the per-call spend block height (correct). But for a paginated tx the
// final "all spent" transition is detected while accounting the extra records
// (incrementSpentExtraRecs), and that path stamped the master DAH from the store's
// cached chain tip (GetBlockHeight) instead of the spend's block height. During
// catchup/sync the cached tip lags behind the block being validated, so the DAH
// was stamped too low and the pruner deleted large/paginated txs before the
// retention window elapsed.
//
// Uses the Lua spend path (utxoBatchSize > 1). The same increment-path fix also
// covers IncrementSpentRecordsMulti, used by the filter-expression spend path and
// the setMined extra-records accounting. At utxostore_laneMigration lanes an
// unmined parent is stamped the same way, and at off it is not.
func TestSpendPaginatedStampsDAHAtSpendBlockHeight(t *testing.T) {
	t.Parallel()

	if testing.Short() {
		t.Skip("Skipping Aerospike integration test in short mode")
	}

	const addr = "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa"
	const numOutputs = 6 // with utxoBatchSize=4 => master(4) + one pagination record(2)

	ctx := context.Background()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = 4

	retention := tSettings.GetUtxoStoreSpentDeleteRetention()
	require.Greater(t, retention, uint32(0), "test requires a non-zero block height retention")

	client, store, _, cleanup := initAerospike(t, tSettings, logger)
	defer cleanup()

	// Cached chain tip lags far behind the block doing the spends — the catchup /
	// sync condition that triggered the bug.
	const cachedTip uint32 = 100
	const spendHeight uint32 = 900_000
	require.NoError(t, store.SetBlockHeight(cachedTip))

	cases := []struct {
		name  string
		mined bool
		step  settings.LaneMigration
		// stamped: the master gets spendHeight + retention once every output is spent.
		stamped bool
	}{
		{name: "mined", mined: true, step: settings.LaneMigrationOff, stamped: true},
		{name: "unmined at off", step: settings.LaneMigrationOff},
		{name: "unmined at lanes", step: settings.LaneMigrationLanes, stamped: true},
	}

	for i, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			// A paginated parent with spendable outputs (still unspent, so no DAH yet). Non-zero
			// previous txid keeps it from being a coinbase.
			parent := uniqueTx(bt.NewTx())
			require.NoError(t, parent.From(
				"1111111111111111111111111111111111111111111111111111111111111111",
				uint32(i), //nolint:gosec
				"76a914000000000000000000000000000000000000000088ac",
				1_000_000,
			))
			parent.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x6a})
			for range numOutputs {
				require.NoError(t, parent.PayToAddress(addr, 1000))
			}
			parentHash := parent.TxIDChainHash()

			var opts []utxo.CreateOption
			if c.mined {
				opts = append(opts, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 500, SubtreeIdx: 0, OnLongestChain: true}))
			}

			_, err := store.Create(ctx, parent, 500, opts...)
			require.NoError(t, err)

			tSettings.UtxoStore.LaneMigration = c.step
			defer func() { tSettings.UtxoStore.LaneMigration = settings.LaneMigrationOff }()

			// Spend every output, each in its own tx and in vout order: the master record's
			// outputs first, then the pagination record. Spending the last extra-record
			// output triggers the increment-path "all spent" transition that stamps the DAH.
			for out := 0; out < numOutputs; out++ {
				child := bt.NewTx()
				require.NoError(t, child.From(parentHash.String(), uint32(out), parent.Outputs[out].LockingScript.String(), parent.Outputs[out].Satoshis)) //nolint:gosec
				require.NoError(t, child.PayToAddress(addr, 500))
				_, err := store.Spend(ctx, child, spendHeight)
				require.NoError(t, err, "spending output %d should succeed", out)
			}

			// The master record's DAH must be relative to the spend block height, not the
			// lagging cached tip.
			key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(parentHash, 0))
			require.NoError(t, err)
			rec, err := client.Get(nil, key)
			require.NoError(t, err)
			require.NotNil(t, rec)

			dah, ok := rec.Bins[fields.DeleteAtHeight.String()]
			if !c.stamped {
				require.False(t, ok, "an unmined paginated tx gets no deleteAtHeight before lanes")
				return
			}

			require.True(t, ok, "a fully-spent paginated tx must have a deleteAtHeight")
			require.Equal(t, int(spendHeight+retention), dah,
				"master deleteAtHeight must be spendHeight + retention, not the lagging cachedTip + retention")
		})
	}
}
