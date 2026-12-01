package blockvalidation

import (
	"bytes"
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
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
			name: "a block off the current chain fails as before",
			setup: func(t *testing.T, f *setMinedFixture) {
				f.storeLongerBranch(t)
			},
			wantErr: true,
		},
		{
			name: "a store that nets below the checkpoint fails as before",
			setup: func(_ *testing.T, f *setMinedFixture) {
				f.bv.utxoStore = &nettingStore{Store: f.bv.utxoStore}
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
			// Quick validation tags its creates with the id it reserved, which legacy's store does
			// not take, so the records carry an id with no blocks row. That must not invalidate.
			name: "records carrying a reserved id with no block are marked, not invalidated",
			setup: func(t *testing.T, f *setMinedFixture) {
				hashes := make([]*chainhash.Hash, 0, len(f.spendable))
				for _, tx := range f.spendable {
					hashes = append(hashes, tx.TxIDChainHash())
				}

				_, err := f.utxoStore.SetMinedMulti(context.Background(), hashes, utxo.MinedBlockInfo{BlockID: 987654, BlockHeight: f.block.Height, OnLongestChain: true})
				require.NoError(t, err)
			},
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
			require.False(t, meta.Invalid, "the block is marked mined, not invalid")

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

// nettingStore is a UTXO store that nets below the checkpoint, to which quick validation hands
// unspendable transactions too.
type nettingStore struct {
	utxo.Store
}

func (*nettingStore) NetsBelowCheckpoint() bool { return true }

func (*nettingStore) SupportsOutpointOnlySpend() bool { return true }

// scriptedSetMinedStore answers SetMinedMulti with answer and records every call.
type scriptedSetMinedStore struct {
	calls  [][]*chainhash.Hash
	answer func(hashes []*chainhash.Hash) (map[chainhash.Hash][]uint32, error)
}

func (s *scriptedSetMinedStore) SetMinedMulti(_ context.Context, hashes []*chainhash.Hash, _ utxo.MinedBlockInfo) (map[chainhash.Hash][]uint32, error) {
	s.calls = append(s.calls, append([]*chainhash.Hash(nil), hashes...))

	return s.answer(hashes)
}

// TestSkippedRecordStore_StoreAnswers pins how the wrapper treats what the store answers: a failure
// that is not a missing record is returned as it is, and a candidate whose record exists reports the
// block ids the store gave it, which the double-spend check reads.
func TestSkippedRecordStore_StoreAnswers(t *testing.T) {
	const blockID = uint32(42)

	ctx := context.Background()
	f := newSetMinedFixture(t, 4, 2)
	f.block.SubtreeSlices = []*subtreepkg.Subtree{f.subtree}

	hashes := make([]*chainhash.Hash, 0, len(f.subtree.Nodes)-1)
	for i := 1; i < len(f.subtree.Nodes); i++ {
		hashes = append(hashes, &f.subtree.Nodes[i].Hash)
	}

	withRecord := *f.unspendable[0].TxIDChainHash()
	missing := *f.unspendable[1].TxIDChainHash()
	info := utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: f.block.Height}

	t.Run("a failure that is not a missing record is returned as it is", func(t *testing.T) {
		storageErr := errors.NewStorageError("injected store failure")
		store := &scriptedSetMinedStore{answer: func([]*chainhash.Hash) (map[chainhash.Hash][]uint32, error) {
			return nil, storageErr
		}}

		_, err := (&skippedRecordStore{store: store, bv: f.bv, block: f.block}).SetMinedMulti(ctx, hashes, info)
		require.ErrorIs(t, err, storageErr)
		require.Len(t, store.calls, 1, "no subtree is read and nothing is sent again")
	})

	t.Run("a candidate with a record reports its own block ids", func(t *testing.T) {
		store := &scriptedSetMinedStore{answer: func(batch []*chainhash.Hash) (map[chainhash.Hash][]uint32, error) {
			out := make(map[chainhash.Hash][]uint32, len(batch))

			for _, h := range batch {
				if *h == missing {
					return nil, errors.NewTxNotFoundError("transaction not found: %s", h)
				}

				out[*h] = []uint32{blockID}
				if *h == withRecord {
					out[*h] = []uint32{7, blockID}
				}
			}

			return out, nil
		}}

		result, err := (&skippedRecordStore{store: store, bv: f.bv, block: f.block}).SetMinedMulti(ctx, hashes, info)
		require.NoError(t, err)
		require.Len(t, result, len(hashes), "every submitted hash is answered, so the caller sees no coverage gap")
		require.Equal(t, []uint32{7, blockID}, result[withRecord])
		require.Equal(t, []uint32{blockID}, result[missing])
	})

	t.Run("a resend answered with no map does not panic", func(t *testing.T) {
		store := &scriptedSetMinedStore{answer: func(batch []*chainhash.Hash) (map[chainhash.Hash][]uint32, error) {
			for _, h := range batch {
				if *h == missing {
					return nil, errors.NewTxNotFoundError("transaction not found")
				}
			}

			return nil, nil
		}}

		result, err := (&skippedRecordStore{store: store, bv: f.bv, block: f.block}).SetMinedMulti(ctx, hashes, info)
		require.NoError(t, err)
		require.Equal(t, []uint32{blockID}, result[missing])
	})

	t.Run("a record the failed batch tagged keeps the older block ids it reported", func(t *testing.T) {
		// Like Aerospike's expressions path: the failed batch tags every record that exists and
		// reports its whole list, and a repeat of this block reports only this block.
		ancestor := *f.spendable[0].TxIDChainHash()
		tagged := make(map[chainhash.Hash]bool)
		store := &scriptedSetMinedStore{answer: func(batch []*chainhash.Hash) (map[chainhash.Hash][]uint32, error) {
			out := make(map[chainhash.Hash][]uint32, len(batch))

			var err error

			for _, h := range batch {
				switch {
				case *h == missing:
					err = errors.NewTxNotFoundError("transaction not found: %s", h)
				case tagged[*h]:
					out[*h] = []uint32{blockID}
				case *h == ancestor || *h == withRecord:
					tagged[*h] = true
					out[*h] = []uint32{7, blockID}
				default:
					tagged[*h] = true
					out[*h] = []uint32{blockID}
				}
			}

			return out, err
		}}

		result, err := (&skippedRecordStore{store: store, bv: f.bv, block: f.block}).SetMinedMulti(ctx, hashes, info)
		require.NoError(t, err)
		require.Len(t, result, len(hashes))
		require.Equal(t, []uint32{7, blockID}, result[ancestor], "the double-spend check must see the older block")
		require.Equal(t, []uint32{7, blockID}, result[withRecord], "the double-spend check must see the older block")
		require.Equal(t, []uint32{blockID}, result[missing])
	})

	t.Run("an entry the failed batch did not tag is sent again", func(t *testing.T) {
		// A store that reports a record's ids without tagging it: only an entry holding this block
		// shows the record was tagged.
		ancestor := *f.spendable[0].TxIDChainHash()
		store := &scriptedSetMinedStore{answer: func(batch []*chainhash.Hash) (map[chainhash.Hash][]uint32, error) {
			out := make(map[chainhash.Hash][]uint32, len(batch))

			for _, h := range batch {
				if *h == missing {
					out[ancestor] = []uint32{7}

					return out, errors.NewTxNotFoundError("transaction not found: %s", h)
				}

				out[*h] = []uint32{blockID}
				if *h == ancestor {
					out[*h] = []uint32{7, blockID}
				}
			}

			return out, nil
		}}

		result, err := (&skippedRecordStore{store: store, bv: f.bv, block: f.block}).SetMinedMulti(ctx, hashes, info)
		require.NoError(t, err)
		require.Equal(t, []uint32{7, blockID}, result[ancestor], "an untagged record is tagged by the resend")
	})

	t.Run("candidates with records are marked in halving batches, not one call each", func(t *testing.T) {
		many := newSetMinedFixture(t, 4, 32)
		many.block.SubtreeSlices = []*subtreepkg.Subtree{many.subtree}

		all := make([]*chainhash.Hash, 0, len(many.subtree.Nodes)-1)
		for i := 1; i < len(many.subtree.Nodes); i++ {
			all = append(all, &many.subtree.Nodes[i].Hash)
		}

		gone := *many.unspendable[5].TxIDChainHash()
		store := &scriptedSetMinedStore{answer: func(batch []*chainhash.Hash) (map[chainhash.Hash][]uint32, error) {
			out := make(map[chainhash.Hash][]uint32, len(batch))

			for _, h := range batch {
				if *h == gone {
					return nil, errors.NewTxNotFoundError("transaction not found: %s", h)
				}

				out[*h] = []uint32{7}
			}

			return out, nil
		}}

		result, err := (&skippedRecordStore{store: store, bv: many.bv, block: many.block}).SetMinedMulti(ctx, all, info)
		require.NoError(t, err)
		require.Len(t, result, len(all))
		require.Equal(t, []uint32{blockID}, result[gone])
		require.Equal(t, []uint32{7}, result[*many.unspendable[6].TxIDChainHash()])

		// The first batch, the resend without candidates, then one halving path of 32 candidates.
		require.LessOrEqual(t, len(store.calls), 2+1+2*5, "one missing record of 32 costs a halving path, not 32 calls")
	})

	t.Run("a subtree whose data cannot be read is read once per attempt", func(t *testing.T) {
		require.NoError(t, f.subtreeStore.Del(ctx, f.subtree.RootHash()[:], fileformat.FileTypeSubtreeData))

		recovery := &countingSubtreeRecovery{}
		f.bv.subtreeRecovery = recovery

		notFound := errors.NewTxNotFoundError("transaction not found")
		store := &scriptedSetMinedStore{answer: func([]*chainhash.Hash) (map[chainhash.Hash][]uint32, error) {
			return nil, notFound
		}}

		wrapper := &skippedRecordStore{store: store, bv: f.bv, block: f.block}

		for range 3 {
			_, err := wrapper.SetMinedMulti(ctx, hashes, info)
			require.ErrorIs(t, err, notFound)
		}

		require.Equal(t, 1, recovery.dataFetches, "a failed read is not tried again within one setMined attempt")
	})
}

// countingSubtreeRecovery serves nothing and counts the subtree data fetches asked of it.
type countingSubtreeRecovery struct {
	dataFetches int
}

func (*countingSubtreeRecovery) fetchSubtree(context.Context, *model.Block, *chainhash.Hash, uint64) error {
	return errors.NewExternalError("no peer")
}

func (r *countingSubtreeRecovery) fetchSubtreeData(context.Context, *model.Block, *chainhash.Hash, *subtreepkg.Subtree) error {
	r.dataFetches++

	return errors.NewExternalError("no peer")
}

// TestUnspendableTransactions pins the subtree data read the wrapper relies on: a coinbase at the
// front is passed over, and a transaction that does not match its node fails the read.
func TestUnspendableTransactions(t *testing.T) {
	f := newSetMinedFixture(t, 4, 2)
	ctx := context.Background()

	data, err := f.subtreeStore.Get(ctx, f.subtree.RootHash()[:], fileformat.FileTypeSubtreeData)
	require.NoError(t, err)

	skip := func(tx *bt.Tx) bool { return shouldSkipUnspendableCreate(false, f.bv.settings, tx, f.block.Height) }
	want := map[chainhash.Hash]struct{}{*f.unspendable[0].TxIDChainHash(): {}, *f.unspendable[1].TxIDChainHash(): {}}

	got, err := unspendableTransactions(bytes.NewReader(data), f.subtree, skip)
	require.NoError(t, err)
	require.Equal(t, want, got)

	got, err = unspendableTransactions(bytes.NewReader(append(f.block.CoinbaseTx.Bytes(), data...)), f.subtree, skip)
	require.NoError(t, err)
	require.Equal(t, want, got, "a coinbase at the front of the first subtree is passed over")

	_, err = unspendableTransactions(bytes.NewReader(append(f.spendable[0].Bytes(), data...)), f.subtree, skip)
	require.ErrorIs(t, err, subtreepkg.ErrTxHashMismatch)

	// A file that stops short of the subtree's last node is refused rather than read as complete.
	longer := f.subtree.Duplicate()
	require.NoError(t, longer.AddNode(chainhash.HashH([]byte("one node more")), 1, 0))

	_, err = unspendableTransactions(bytes.NewReader(data), longer, skip)
	require.Error(t, err)
}
