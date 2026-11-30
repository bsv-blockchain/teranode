package daemon

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// TestTxEraRechecker pins block assembly's recheck of a stored, unmined transaction: valid
// with its parent mined or unmined, refused with a broken signature or when the store lacks it.
func TestTxEraRechecker(t *testing.T) {
	ctx := context.Background()
	logger := ulogger.TestLogger{}
	appSettings := settings.NewSettings()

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

	tests := []struct {
		name        string
		parentMined bool
		tx          *bt.Tx
		stored      bool
		wantErr     string
	}{
		{name: "valid, parent mined", parentMined: true, tx: child(0), stored: true},
		{name: "valid, parent unmined", tx: child(0), stored: true},
		{name: "broken signature", parentMined: true, tx: brokenSignature, stored: true, wantErr: "signature"},
		{name: "not in the store", parentMined: true, tx: child(0), wantErr: "not found"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, err := utxosql.New(ctx, logger, appSettings, mustParseURL(t, "sqlitememory:///tx_era_recheck"))
			require.NoError(t, err)

			var parentOpts []utxo.CreateOption
			if tt.parentMined {
				parentOpts = append(parentOpts, utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 1, BlockHeight: 50, OnLongestChain: true}))
			}

			_, err = store.Create(ctx, parent, 50, parentOpts...)
			require.NoError(t, err)

			if tt.stored {
				_, err = store.Create(ctx, tt.tx, 199)
				require.NoError(t, err)
			}

			recheck := newTxEraRechecker(logger, appSettings, store)

			err = recheck(ctx, chainhash.Hash(*tt.tx.TxIDChainHash()), 200)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
		})
	}
}
