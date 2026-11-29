package blockvalidation

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestShouldSkipUnspendableCreate(t *testing.T) {
	newSettings := func(enabled bool) *settings.Settings {
		s := test.CreateBaseTestSettings(t)
		s.BlockValidation.SkipUnspendableTxStorageDuringCatchup = enabled
		return s
	}
	opReturnTx := func() *bt.Tx {
		tx := bt.NewTx()
		require.NoError(t, tx.AddOpReturnOutput([]byte("data")))
		return tx
	}
	spendableTx := func() *bt.Tx {
		tx := bt.NewTx()
		tx.AddOutput(&bt.Output{Satoshis: 1000, LockingScript: &bscript.Script{}})
		return tx
	}

	const h = uint32(1000)

	t.Run("lock on (lockUTXOs true) never skips", func(t *testing.T) {
		assert.False(t, shouldSkipUnspendableCreate(true, newSettings(true), opReturnTx(), h))
	})
	t.Run("lock off, setting off, no skip", func(t *testing.T) {
		assert.False(t, shouldSkipUnspendableCreate(false, newSettings(false), opReturnTx(), h))
	})
	t.Run("lock off, setting on, unspendable -> skip", func(t *testing.T) {
		assert.True(t, shouldSkipUnspendableCreate(false, newSettings(true), opReturnTx(), h))
	})
	t.Run("lock off, setting on, spendable -> no skip", func(t *testing.T) {
		assert.False(t, shouldSkipUnspendableCreate(false, newSettings(true), spendableTx(), h))
	})
}

// TestSetTxMinedStatus_SkippedUnspendableRecords marks a block legacy stored before quick validation
// could: a missing record of a transaction with no spendable output is accepted, and any other
// missing record still fails the block, as it did before.
func TestSetTxMinedStatus_SkippedUnspendableRecords(t *testing.T) {
	tests := []struct {
		name    string
		setup   func(t *testing.T, f *setMinedFixture)
		wantErr bool
	}{
		{name: "the skipped records are accepted"},
		{
			name: "a missing spendable record still fails",
			setup: func(t *testing.T, f *setMinedFixture) {
				require.NoError(t, f.utxoStore.Delete(context.Background(), f.spendable[3].TxIDChainHash()))
			},
			wantErr: true,
		},
		{
			name: "with the skip setting off a missing record fails",
			setup: func(_ *testing.T, f *setMinedFixture) {
				f.bv.settings.BlockValidation.SkipUnspendableTxStorageDuringCatchup = false
			},
			wantErr: true,
		},
		{
			name: "where quick validation keeps the lock a missing record fails",
			setup: func(_ *testing.T, f *setMinedFixture) {
				f.bv.settings.BlockValidation.QuickValidateSkipUtxoLock = false
			},
			wantErr: true,
		},
		{
			name: "with the subtree data gone and no peer to ask it fails",
			setup: func(t *testing.T, f *setMinedFixture) {
				require.NoError(t, f.subtreeStore.Del(context.Background(), f.subtree.RootHash()[:], fileformat.FileTypeSubtreeData))
			},
			wantErr: true,
		},
		{
			name: "an unspendable transaction that has a record is tagged",
			setup: func(t *testing.T, f *setMinedFixture) {
				_, err := f.utxoStore.Create(context.Background(), f.unspendable[0], f.block.Height)
				require.NoError(t, err)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			f := newSetMinedFixture(t, 10, 2)

			if tt.setup != nil {
				tt.setup(t, f)
			}

			err := f.bv.setTxMinedStatus(ctx, f.block.Hash())

			mined, minedErr := f.blockchainClient.GetBlockIsMined(ctx, f.block.Hash())
			require.NoError(t, minedErr)

			if tt.wantErr {
				require.Error(t, err)
				require.False(t, mined, "a block with a record really missing must stay unmarked")

				return
			}

			require.NoError(t, err)
			require.True(t, mined)

			_, meta, err := f.blockchainClient.GetBlockHeader(ctx, f.block.Hash())
			require.NoError(t, err)

			for _, tx := range f.spendable {
				data, getErr := f.utxoStore.Get(ctx, tx.TxIDChainHash())
				require.NoError(t, getErr)
				require.Contains(t, data.BlockIDs, meta.ID, "every spendable transaction carries the block's tag")
			}

			for _, tx := range f.unspendable {
				data, getErr := f.utxoStore.Get(ctx, tx.TxIDChainHash())
				if errors.Is(getErr, errors.ErrTxNotFound) {
					continue
				}

				require.NoError(t, getErr)
				require.Contains(t, data.BlockIDs, meta.ID, "an unspendable transaction with a record is tagged too")
			}
		})
	}
}
