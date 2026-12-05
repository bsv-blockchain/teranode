package aerospike

import (
	"context"
	"encoding/binary"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-batcher/v2/completion"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// spendListHeight is the block height the list tests create parents at and spend them at.
const spendListHeight = 1000

// spendListFixture is a store on the shared server, with the size of every batch it sends kept.
type spendListFixture struct {
	store   *Store
	client  *uaerospike.Client
	mu      sync.Mutex
	batches []int
}

func newSpendListFixture(t *testing.T, utxoBatchSize int) *spendListFixture {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = utxoBatchSize

	store, client := newSharedTestStore(t, ulogger.NewErrorTestLogger(t), tSettings, "&externalStore=file://"+t.TempDir()+"?hashPrefix=2")
	require.NoError(t, store.SetBlockHeight(spendListHeight))

	f := &spendListFixture{store: store, client: client}
	store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		f.mu.Lock()
		f.batches = append(f.batches, len(records))
		f.mu.Unlock()

		return client.BatchOperate(policy, records)
	}

	return f
}

// parent creates a mined transaction with n outputs and returns it.
func (f *spendListFixture) parent(t *testing.T, n int) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	tx.LockTime = NextUniqueLockTime()
	require.NoError(t, tx.From("0101010101010101010101010101010101010101010101010101010101010101", 0,
		"76a914000000000000000000000000000000000000000088ac", 100_000_000))

	for range n {
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000))
	}

	_, err := f.store.Create(context.Background(), tx, spendListHeight,
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 7, BlockHeight: spendListHeight}))
	require.NoError(t, err)

	return tx
}

// spender returns a transaction of its own that spends output vout of parent.
func spender(t *testing.T, parent *bt.Tx, vout uint32) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	tx.LockTime = NextUniqueLockTime()
	out := parent.Outputs[vout]
	require.NoError(t, tx.From(parent.TxIDChainHash().String(), vout, out.LockingScript.String(), out.Satoshis))
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))

	return tx
}

// spendItems turns each spender's spends into batch items, all answered on one group, with the
// lane position of spender i in item i when positions is not nil.
func spendItems(t *testing.T, spenders []*bt.Tx, positions []uint64) ([]*batchSpend, *completion.Group) {
	t.Helper()

	var items []*batchSpend

	for i, tx := range spenders {
		spends, err := utxo.GetSpends(tx)
		require.NoError(t, err)

		for _, sp := range spends {
			item := &batchSpend{spend: sp, blockHeight: spendListHeight, ignoreLocked: true}
			if positions != nil {
				item.lanePos = positions[i]
			}

			items = append(items, item)
		}
	}

	group := completion.NewGroup(int32(len(items))) //nolint:gosec // a test batch fits int32
	for _, item := range items {
		item.group = group
	}

	return items, group
}

// send sends items as one batch, the way the batcher's sink receives one, and waits for every
// answer. It returns how many record operations the spend batch held: the first batch the send
// makes, before any follow-up write a spend's signal asks for.
func (f *spendListFixture) send(t *testing.T, items []*batchSpend, group *completion.Group) int {
	t.Helper()

	f.mu.Lock()
	first := len(f.batches)
	f.mu.Unlock()

	f.store.sendSpendBatchLua(items)
	require.NoError(t, group.Wait(context.Background(), 30*time.Second))

	f.mu.Lock()
	defer f.mu.Unlock()

	require.Greater(t, len(f.batches), first, "the send made no batch")

	return f.batches[first]
}

func (f *spendListFixture) bins(t *testing.T, parent *bt.Tx, vout uint32) aerospike.BinMap {
	t.Helper()

	key, err := aerospike.NewKey(f.store.namespace, f.store.setName, uaerospike.CalculateKeySource(parent.TxIDChainHash(), vout, f.store.utxoBatchSize))
	require.NoError(t, err)

	rec, err := f.client.Get(nil, key)
	require.NoError(t, err)

	return rec.Bins
}

func spenders(t *testing.T, parent *bt.Tx, vouts ...uint32) []*bt.Tx {
	t.Helper()

	txs := make([]*bt.Tx, len(vouts))
	for i, vout := range vouts {
		txs[i] = spender(t, parent, vout)
	}

	return txs
}

func vouts(from, to uint32) []uint32 {
	v := make([]uint32, 0, to-from)
	for i := from; i < to; i++ {
		v = append(v, i)
	}

	return v
}

// The spends of one parent record from many spending transactions go to the server as one record
// operation, on the Lua route and on the native route alike, and each spend keeps its own answer.
func TestSpendList_OneRecordOperationPerParentRecord(t *testing.T) {
	t.Run("one record, many spenders", func(t *testing.T) {
		f := newSpendListFixture(t, 128)
		parent := f.parent(t, 100)

		items, group := spendItems(t, spenders(t, parent, vouts(0, 100)...), nil)
		require.Equal(t, 1, f.send(t, items, group))

		for _, item := range items {
			require.NoError(t, item.spend.Err)
		}

		bins := f.bins(t, parent, 0)
		require.Equal(t, 100, bins[fields.SpentUtxos.String()])
		require.NotNil(t, bins[fields.DeleteAtHeight.String()], "the last spend of the record sets its delete-at-height")
	})

	t.Run("a repeat and a double spend fail only their own items", func(t *testing.T) {
		f := newSpendListFixture(t, 128)
		parent := f.parent(t, 10)
		txs := spenders(t, parent, vouts(0, 10)...)

		earlier, group := spendItems(t, txs[:2], nil)
		f.send(t, earlier, group)

		// txs[0] repeats its own spend, a stranger takes output 1 that txs[1] already holds, and
		// txs[2:] spend fresh outputs.
		stranger := spender(t, parent, 1)
		items, group := spendItems(t, append([]*bt.Tx{txs[0], stranger}, txs[2:]...), nil)
		require.Equal(t, 1, f.send(t, items, group))

		require.NoError(t, items[0].spend.Err)
		require.True(t, items[0].idempotent, "the repeat is matched, not written again")
		require.Error(t, items[1].spend.Err)
		require.True(t, errors.Is(items[1].spend.Err, errors.ErrSpent), "got %v", items[1].spend.Err)

		for _, item := range items[2:] {
			require.NoError(t, item.spend.Err)
		}

		require.Equal(t, 10, f.bins(t, parent, 0)[fields.SpentUtxos.String()])
	})

	t.Run("each spend writes its own spender's lane position", func(t *testing.T) {
		f := newSpendListFixture(t, 128)
		parent := f.parent(t, 5)

		positions := []uint64{lane.Pack(1, 11), lane.Pack(2, 22), lane.Pack(3, 33), lane.Pack(1, 44), lane.Pack(2, 55)}
		items, group := spendItems(t, spenders(t, parent, vouts(0, 5)...), positions)
		require.Equal(t, 1, f.send(t, items, group))

		slots, ok := f.bins(t, parent, 0)[fields.SpendingLanePositions.String()].([]byte)
		require.True(t, ok, "the record holds a lane slot per spent output")

		for vout, want := range positions {
			require.Equal(t, want, binary.LittleEndian.Uint64(slots[vout*8:]), "output %d", vout)
		}
	})

	t.Run("page records each take one operation and the master learns they are spent", func(t *testing.T) {
		f := newSpendListFixture(t, 128)
		parent := f.parent(t, 300) // a master and two page records

		items, group := spendItems(t, spenders(t, parent, vouts(0, 300)...), nil)
		require.Equal(t, 3, f.send(t, items, group))

		for _, item := range items {
			require.NoError(t, item.spend.Err)
		}

		require.Eventually(t, func() bool {
			return f.bins(t, parent, 0)[fields.DeleteAtHeight.String()] != nil
		}, 10*time.Second, 50*time.Millisecond, "the master's delete-at-height is set once every page is spent")
	})

	t.Run("a full page of 1,024 spends in one operation", func(t *testing.T) {
		f := newSpendListFixture(t, 1024)
		parent := f.parent(t, 1024)

		items, group := spendItems(t, spenders(t, parent, vouts(0, 1024)...), nil)
		require.Equal(t, 1, f.send(t, items, group))

		for _, item := range items {
			require.NoError(t, item.spend.Err)
		}

		require.Equal(t, 1024, f.bins(t, parent, 0)[fields.SpentUtxos.String()])
	})
}
