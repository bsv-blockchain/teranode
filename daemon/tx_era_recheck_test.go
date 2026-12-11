package daemon

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-bt/v2/unlocker"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	crypto "github.com/bsv-blockchain/go-sdk/primitives/hash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// TestTxEraRechecker pins block assembly's recheck of stored, unmined transactions: script and
// policy, coinbase maturity and finality at the height given, the parent's own height deciding the
// script rules, and a store failure returned as an error rather than as a verdict.
func TestTxEraRechecker(t *testing.T) {
	logger := ulogger.TestLogger{}
	appSettings := settings.NewSettings()
	params := appSettings.ChainCfgParams
	genesis := params.GenesisActivationHeight

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("TX_ERA_RECHECKER_DETERMINISTIC_KEY"))

	coinbase := transactions.Create(t,
		transactions.WithCoinbaseData(1, "tx-era-recheck"),
		transactions.WithP2PKHOutputs(1, 100_000_000, publicKey),
	)

	parent := transactions.Create(t,
		transactions.WithInput(coinbase, 0, privateKey),
		transactions.WithP2PKHOutputs(2, 49_000_000, publicKey),
	)

	child := func(vout uint32) *bt.Tx {
		return transactions.Create(t,
			transactions.WithInput(parent, vout, privateKey),
			transactions.WithP2PKHOutputs(1, 48_000_000, publicKey),
		)
	}

	brokenSignature := child(1)
	script := *brokenSignature.Inputs[0].UnlockingScript
	script[5] ^= 0xff
	brokenSignature.Inputs[0].UnlockingScript = &script

	// Not final below its lock height: a non-final sequence makes nLockTime count.
	nonFinal := child(0)
	nonFinal.LockTime = 250
	nonFinal.Inputs[0].SequenceNumber = 0xfffffffe
	require.NoError(t, nonFinal.FillAllInputs(context.Background(), &unlocker.Getter{PrivateKey: privateKey}))

	spendsCoinbase := transactions.Create(t,
		transactions.WithInput(coinbase, 0, privateKey),
		transactions.WithP2PKHOutputs(1, 99_000_000, publicKey),
	)

	// A P2SH output whose redeem script fails when run. Created before Genesis it is P2SH, so the
	// redeem script runs and the spend fails; created after, it is a plain hash check and passes.
	redeem := bscript.NewFromBytes([]byte{bscript.Op0})
	p2sh := &bscript.Script{}
	require.NoError(t, p2sh.AppendOpcodes(bscript.OpHASH160))
	require.NoError(t, p2sh.AppendPushData(crypto.Hash160(*redeem)))
	require.NoError(t, p2sh.AppendOpcodes(bscript.OpEQUAL))

	p2shParent := transactions.Create(t,
		transactions.WithInput(coinbase, 0, privateKey),
		transactions.WithOutput(99_000_000, p2sh),
	)

	p2shSpend := bt.NewTx()
	require.NoError(t, p2shSpend.From(p2shParent.TxID(), 0, p2sh.String(), 99_000_000))

	unlocking := &bscript.Script{}
	require.NoError(t, unlocking.AppendPushData(*redeem))
	p2shSpend.Inputs[0].UnlockingScript = unlocking
	require.NoError(t, p2shSpend.PayToAddress(mustAddress(t, publicKey), 98_000_000))

	type stored struct {
		tx *bt.Tx
		// minedAt is the height of the block holding it, 0 when unmined.
		minedAt uint32
	}

	tests := []struct {
		name    string
		parents []stored
		tx      *bt.Tx
		missing bool
		at      uint32
		// wantVerdict is part of the verdict; wantErr part of the error, when the check fails.
		wantVerdict string
		wantErr     string
		cancelled   bool
	}{
		{name: "valid, parent mined", parents: []stored{{parent, 50}}, tx: child(0), at: 200},
		{name: "valid, parent unmined", parents: []stored{{parent, 0}}, tx: child(0), at: 200},
		{name: "broken signature", parents: []stored{{parent, 50}}, tx: brokenSignature, at: 200, wantVerdict: "signature"},
		{name: "not in the store", parents: []stored{{parent, 50}}, tx: child(0), missing: true, at: 200, wantVerdict: "no transaction body"},
		{name: "parent not in the store", tx: child(0), at: 200, wantVerdict: "TX_MISSING_PARENT"},
		{name: "not final at the height", parents: []stored{{parent, 50}}, tx: nonFinal, at: 200, wantVerdict: "not final"},
		{name: "final once the height is reached", parents: []stored{{parent, 50}}, tx: nonFinal, at: 251},
		{name: "spends a coinbase not yet mature", parents: []stored{{coinbase, 150}}, tx: spendsCoinbase, at: 200, wantVerdict: "not yet mature"},
		{name: "spends a mature coinbase", parents: []stored{{coinbase, 150}}, tx: spendsCoinbase, at: 150 + uint32(params.CoinbaseMaturity)},
		{name: "the parent's height decides: P2SH created before Genesis", parents: []stored{{p2shParent, genesis - 1}}, tx: p2shSpend, at: genesis + 1, wantVerdict: "false"},
		{name: "the parent's height decides: P2SH output not yet mined", parents: []stored{{p2shParent, 0}}, tx: p2shSpend, at: genesis + 1},
		{name: "a failing store is an error, not a verdict", parents: []stored{{parent, 50}}, tx: child(0), at: 200, cancelled: true, wantErr: "context canceled"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			store, err := utxosql.New(ctx, logger, appSettings, mustParseURL(t, "sqlitememory:///tx_era_recheck"))
			require.NoError(t, err)
			require.NoError(t, store.SetBlockState(tt.at-1, 1_700_000_000))

			for _, p := range tt.parents {
				var opts []utxo.CreateOption
				if p.minedAt != 0 {
					opts = append(opts, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: p.minedAt, BlockHeight: p.minedAt, OnLongestChain: true}))
				}

				_, err = store.Create(ctx, p.tx, max(p.minedAt, 1), opts...)
				require.NoError(t, err)
			}

			if !tt.missing {
				_, err = store.Create(ctx, tt.tx, tt.at-1)
				require.NoError(t, err)
			}

			recheck := newTxEraRechecker(logger, appSettings, store)
			require.NotNil(t, recheck)

			if tt.cancelled {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}

			verdicts, err := recheck(ctx, []chainhash.Hash{*tt.tx.TxIDChainHash()}, tt.at)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			require.Len(t, verdicts, 1)

			if tt.wantVerdict != "" {
				require.ErrorContains(t, verdicts[0], tt.wantVerdict)
				return
			}

			require.NoError(t, verdicts[0])
		})
	}

	t.Run("a batch: one verdict per transaction, in order", func(t *testing.T) {
		ctx := context.Background()

		store, err := utxosql.New(ctx, logger, appSettings, mustParseURL(t, "sqlitememory:///tx_era_recheck_batch"))
		require.NoError(t, err)
		require.NoError(t, store.SetBlockState(199, 1_700_000_000))

		_, err = store.Create(ctx, parent, 50, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 50, OnLongestChain: true}))
		require.NoError(t, err)

		valid := child(0)
		for _, tx := range []*bt.Tx{valid, brokenSignature} {
			_, err = store.Create(ctx, tx, 199)
			require.NoError(t, err)
		}

		missing := chainhash.HashH([]byte("not stored"))

		verdicts, err := newTxEraRechecker(logger, appSettings, store)(ctx, []chainhash.Hash{*brokenSignature.TxIDChainHash(), missing, *valid.TxIDChainHash()}, 200)
		require.NoError(t, err)
		require.Len(t, verdicts, 3)
		require.Error(t, verdicts[0])
		require.True(t, errors.Is(verdicts[1], errors.ErrTxNotFound))
		require.NoError(t, verdicts[2])
	})

	t.Run("a network the script engine does not know has no rechecker", func(t *testing.T) {
		unknown := *params
		unknown.Name = "no-such-network"

		other := *appSettings
		other.ChainCfgParams = &unknown

		require.Nil(t, newTxEraRechecker(logger, &other, nil))
	})
}

func mustAddress(t *testing.T, publicKey *bec.PublicKey) string {
	address, err := bscript.NewAddressFromPublicKey(publicKey, true)
	require.NoError(t, err)

	return address.AddressString
}
