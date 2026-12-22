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
	"github.com/bsv-blockchain/teranode/settings"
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
	// digests holds the key digest of every record operation sent, in order.
	digests []string
}

func newSpendListFixture(t *testing.T, utxoBatchSize int, adjust ...func(*settings.Settings)) *spendListFixture {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = utxoBatchSize

	for _, a := range adjust {
		a(tSettings)
	}

	store, client := newSharedTestStore(t, ulogger.NewErrorTestLogger(t), tSettings, "&externalStore=file://"+t.TempDir()+"?hashPrefix=2")
	require.NoError(t, store.SetBlockHeight(spendListHeight))

	f := &spendListFixture{store: store, client: client}
	store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		f.mu.Lock()
		f.batches = append(f.batches, len(records))

		for _, record := range records {
			f.digests = append(f.digests, string(record.BatchRec().Key.Digest()))
		}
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

	items := make([]*batchSpend, 0, len(spenders))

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

// operationsOn returns how many record operations went to parent's first record after the first
// skip operations the store sent.
func (f *spendListFixture) operationsOn(t *testing.T, parent *bt.Tx, skip int) int {
	t.Helper()

	key, err := aerospike.NewKey(f.store.namespace, f.store.setName, uaerospike.CalculateKeySource(parent.TxIDChainHash(), 0, f.store.utxoBatchSize))
	require.NoError(t, err)

	f.mu.Lock()
	defer f.mu.Unlock()

	n := 0
	for _, digest := range f.digests[skip:] {
		if digest == string(key.Digest()) {
			n++
		}
	}

	return n
}

// sent returns how many record operations the store has sent so far.
func (f *spendListFixture) sent() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	return len(f.digests)
}

// records returns how many record operations the store has sent so far.
func (f *spendListFixture) records() int {
	f.mu.Lock()
	defer f.mu.Unlock()

	n := 0
	for _, b := range f.batches {
		n += b
	}

	return n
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

	t.Run("spends that need different flags take an operation each", func(t *testing.T) {
		f := newSpendListFixture(t, 128)
		parent := f.parent(t, 4)

		items, group := spendItems(t, spenders(t, parent, vouts(0, 4)...), nil)
		items[1].ignoreLocked = false
		items[3].ignoreLocked = false
		require.Equal(t, 2, f.send(t, items, group))

		for _, item := range items {
			require.NoError(t, item.spend.Err)
		}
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

// SpendMulti sorts many transactions' spends by parent record before they go into the spend batcher,
// so a record's spends land together and share an operation within a batch, and each transaction
// gets the answer and rollback its own spend-only call would.
func TestSpendMulti(t *testing.T) {
	smallBatches := func(s *settings.Settings) { s.UtxoStore.SpendBatcherSize = 10 }

	t.Run("sorting puts each record's spends in one batch and one operation", func(t *testing.T) {
		f := newSpendListFixture(t, 128, smallBatches)
		parentA, parentB := f.parent(t, 11), f.parent(t, 11)

		// Interleaved, so unsorted batches of 10 would each hold five spends of each parent.
		txs := make([]*bt.Tx, 0, 20)
		positions := make([]uint64, 0, 20)

		for vout := range uint32(10) {
			txs = append(txs, spender(t, parentA, vout), spender(t, parentB, vout))
			positions = append(positions, lane.Pack(1, uint64(2*vout+1)), lane.Pack(1, uint64(2*vout+2)))
		}

		before := f.records()
		results := f.store.SpendMulti(context.Background(), txs, spendListHeight, positions, utxo.WithIgnoreLocked(true))
		require.Equal(t, 2, f.records()-before)

		for i, result := range results {
			require.NoError(t, result.Err, "transaction %d", i)
			require.Len(t, result.Spends, 1)
		}

		slots, ok := f.bins(t, parentA, 0)[fields.SpendingLanePositions.String()].([]byte)
		require.True(t, ok)

		for vout := range 10 {
			require.Equal(t, positions[2*vout], binary.LittleEndian.Uint64(slots[vout*8:]), "output %d", vout)
		}
	})

	t.Run("a failed transaction rolls back only its own spends", func(t *testing.T) {
		f := newSpendListFixture(t, 128)
		shared, other := f.parent(t, 5), f.parent(t, 2)

		_, err := f.store.Spend(context.Background(), spender(t, other, 0), spendListHeight, utxo.IgnoreFlags{IgnoreLocked: true})
		require.NoError(t, err)

		// failing spends shared:0 and other:0, which a stranger already holds; neighbour spends
		// shared:1 in the same operation; first and second both claim shared:2.
		failing := bt.NewTx()
		failing.LockTime = NextUniqueLockTime()
		require.NoError(t, failing.From(shared.TxIDChainHash().String(), 0, shared.Outputs[0].LockingScript.String(), shared.Outputs[0].Satoshis))
		require.NoError(t, failing.From(other.TxIDChainHash().String(), 0, other.Outputs[0].LockingScript.String(), other.Outputs[0].Satoshis))
		require.NoError(t, failing.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))

		neighbour, first, second := spender(t, shared, 1), spender(t, shared, 2), spender(t, shared, 2)

		results := f.store.SpendMulti(context.Background(), []*bt.Tx{failing, neighbour, first, second}, spendListHeight, nil,
			utxo.WithIgnoreLocked(true))

		require.Error(t, results[0].Err)
		require.True(t, errors.Is(results[0].Err, errors.ErrSpent), "got %v", results[0].Err)
		require.NoError(t, results[1].Err)
		require.NoError(t, results[2].Err)
		require.True(t, errors.Is(results[3].Err, errors.ErrSpent), "the later claim to one output loses, got %v", results[3].Err)

		require.Equal(t, 2, f.bins(t, shared, 0)[fields.SpentUtxos.String()], "the failed spend of shared:0 is reversed")
	})

	t.Run("a part's transactions share one wait", func(t *testing.T) {
		f := newSpendListFixture(t, 128, func(s *settings.Settings) { s.UtxoStore.SpendWaitTimeout = 300 * time.Millisecond })
		parent := f.parent(t, 5)

		// One finish at a time, so only the shared deadline keeps the five waits from adding up.
		savedWidth := spendMultiFinishWidth
		spendMultiFinishWidth = 1
		t.Cleanup(func() { spendMultiFinishWidth = savedWidth })

		release := make(chan struct{})
		f.store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			<-release
			return f.client.BatchOperate(policy, records)
		}
		t.Cleanup(func() { close(release) })

		start := time.Now()
		results := f.store.SpendMulti(context.Background(), spenders(t, parent, vouts(0, 5)...), spendListHeight, nil, utxo.WithIgnoreLocked(true))

		require.Less(t, time.Since(start), time.Second, "five waits of 300 ms one after another would take 1.5 s")

		for _, result := range results {
			require.Error(t, result.Err)
		}
	})

	t.Run("an invalid lane position fails its own transaction before any spend", func(t *testing.T) {
		f := newSpendListFixture(t, 128)
		parent := f.parent(t, 3)

		positions := []uint64{lane.Pack(1, 1), lane.Pack(3, 0), lane.Pack(1, 3)}
		results := f.store.SpendMulti(context.Background(), spenders(t, parent, vouts(0, 3)...), spendListHeight, positions,
			utxo.WithIgnoreLocked(true))

		require.NoError(t, results[0].Err)
		require.True(t, errors.Is(results[1].Err, errors.ErrInvalidArgument), "got %v", results[1].Err)
		require.NoError(t, results[2].Err)
		require.Equal(t, 2, f.bins(t, parent, 0)[fields.SpentUtxos.String()], "output 1 is not spent")
	})

	t.Run("a positions list of the wrong length fails every transaction", func(t *testing.T) {
		f := newSpendListFixture(t, 128)
		parent := f.parent(t, 2)

		done := make(chan []utxo.SpendMultiResult, 1)
		go func() {
			done <- f.store.SpendMulti(context.Background(), spenders(t, parent, vouts(0, 2)...), spendListHeight,
				[]uint64{lane.Pack(1, 1)}, utxo.WithIgnoreLocked(true))
		}()

		select {
		case results := <-done:
			for _, result := range results {
				require.True(t, errors.Is(result.Err, errors.ErrInvalidArgument), "got %v", result.Err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("SpendMulti did not return")
		}

		require.Equal(t, 0, f.bins(t, parent, 0)[fields.SpentUtxos.String()], "nothing is spent")
	})

	t.Run("a large wave goes in parts of whole transactions", func(t *testing.T) {
		f := newSpendListFixture(t, 128)
		parent := f.parent(t, 8)

		saved := spendMultiChunkSpends
		spendMultiChunkSpends = 3
		t.Cleanup(func() { spendMultiChunkSpends = saved })

		f.mu.Lock()
		first := len(f.batches)
		f.mu.Unlock()

		results := f.store.SpendMulti(context.Background(), spenders(t, parent, vouts(0, 7)...), spendListHeight, nil, utxo.WithIgnoreLocked(true))

		for _, result := range results {
			require.NoError(t, result.Err)
		}

		f.mu.Lock()
		require.Equal(t, []int{1, 1, 1}, f.batches[first:], "parts of three, three and one transaction")
		f.mu.Unlock()

		require.Equal(t, 7, f.bins(t, parent, 0)[fields.SpentUtxos.String()])
	})

	t.Run("breaker refusals still count toward a part", func(t *testing.T) {
		f := newSpendListFixture(t, 128)
		parent := f.parent(t, 7)

		saved := spendMultiChunkSpends
		spendMultiChunkSpends = 3
		t.Cleanup(func() { spendMultiChunkSpends = saved })

		f.store.spendCircuitBreaker = newCircuitBreaker(1, 1, time.Hour)
		f.store.spendCircuitBreaker.RecordFailure(breakerSlot{})

		txs := spenders(t, parent, vouts(0, 7)...)
		results := make([]utxo.SpendMultiResult, len(txs))
		options, err := utxo.ParseCreateOptions(utxo.WithIgnoreLocked(true))
		require.NoError(t, err)

		next := f.store.spendMultiPart(context.Background(), txs, 0, spendListHeight, nil, options, results)
		require.Equal(t, 3, next, "only the first three refused spends belong to this part")
		for i := 0; i < next; i++ {
			require.Error(t, results[i].Err)
		}
	})

	t.Run("cancellation leaves later parts unstarted", func(t *testing.T) {
		f := newSpendListFixture(t, 128)
		parent := f.parent(t, 2)
		saved := spendMultiChunkSpends
		spendMultiChunkSpends = 1
		t.Cleanup(func() { spendMultiChunkSpends = saved })

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var once sync.Once
		f.store.batchOperateFn = func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			err := f.client.BatchOperate(policy, records)
			once.Do(cancel)
			return err
		}

		results := f.store.SpendMulti(ctx, spenders(t, parent, vouts(0, 2)...), spendListHeight,
			[]uint64{lane.Pack(1, 1), lane.Pack(3, 0)}, utxo.WithIgnoreLocked(true))
		require.ErrorIs(t, results[1].Err, context.Canceled, "the second part was never prepared")
	})

	t.Run("a below-checkpoint list's second wave sends a record's spends together, and a repeat ends the same", func(t *testing.T) {
		f := newSpendListFixture(t, 128, smallBatches)
		funding, outside := f.parent(t, 1), f.parent(t, 11)

		// parent is in the list; each child spends one of its outputs, so it spends in the second
		// wave, and one output of outside. Unsorted, batches of 10 would hold five of outside's
		// spends each.
		parent := spender(t, funding, 0)
		parent.Outputs = nil

		for range 10 {
			require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 50))
		}

		txs := make([]*bt.Tx, 0, 11)
		txs = append(txs, parent)

		for vout := range uint32(10) {
			child := bt.NewTx()
			child.LockTime = NextUniqueLockTime()
			require.NoError(t, child.From(parent.TxIDChainHash().String(), vout, parent.Outputs[vout].LockingScript.String(), parent.Outputs[vout].Satoshis))
			require.NoError(t, child.From(outside.TxIDChainHash().String(), vout, outside.Outputs[vout].LockingScript.String(), outside.Outputs[vout].Satoshis))
			require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))
			txs = append(txs, child)
		}

		apply := func() []utxo.SpendAndCreateMultiResult {
			results, err := f.store.SpendAndCreateMulti(context.Background(), txs, spendListHeight, utxo.WithBelowCheckpoint(),
				utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 8, BlockHeight: spendListHeight}), utxo.WithIgnoreLocked(true))
			require.NoError(t, err)

			return results
		}

		before := f.sent()
		for i, result := range apply() {
			require.Equal(t, utxo.MultiTxCreated, result.Status, "transaction %d: %v", i, result.Err)
		}

		require.Equal(t, 1, f.operationsOn(t, outside, before), "outside's ten spends go as one operation")
		require.Equal(t, 10, f.bins(t, outside, 0)[fields.SpentUtxos.String()])
		require.Equal(t, 10, f.bins(t, parent, 0)[fields.SpentUtxos.String()])

		for i, result := range apply() {
			require.Equal(t, utxo.MultiTxExisted, result.Status, "transaction %d on the repeat: %v", i, result.Err)
		}

		require.Equal(t, 10, f.bins(t, outside, 0)[fields.SpentUtxos.String()])
		require.Equal(t, 10, f.bins(t, parent, 0)[fields.SpentUtxos.String()])
	})

	t.Run("a data-only pass with the checkpoint marker repeats cleanly", func(t *testing.T) {
		f := newSpendListFixture(t, 128)
		parent := f.parent(t, 6)
		txs := spenders(t, parent, vouts(0, 5)...)

		for attempt := range 2 {
			for i, result := range f.store.SpendMulti(context.Background(), txs, spendListHeight, nil,
				utxo.WithIgnoreLocked(true), utxo.WithLanePosition(lane.CheckpointSpender)) {
				require.NoError(t, result.Err, "attempt %d, transaction %d", attempt, i)
			}
		}

		bins := f.bins(t, parent, 0)
		require.Equal(t, 5, bins[fields.SpentUtxos.String()])

		slots, ok := bins[fields.SpendingLanePositions.String()].([]byte)
		require.True(t, ok)

		for vout := range 5 {
			require.Equal(t, lane.CheckpointSpender, binary.LittleEndian.Uint64(slots[vout*8:]), "output %d", vout)
		}
	})
}
