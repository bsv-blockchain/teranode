package aerospike

import (
	"bytes"
	"context"
	"io"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-batcher/v2"
	"github.com/bsv-blockchain/go-batcher/v2/completion"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// failingReadStore wraps a blob store and replaces the GetIoReader result for one
// file type, so a test can distinguish "the object is not there" from "the store
// failed".
type failingReadStore struct {
	blob.Store

	failFileType fileformat.FileType
	failWith     error
}

func (f *failingReadStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	if fileType == f.failFileType {
		return nil, f.failWith
	}

	return f.Store.GetIoReader(ctx, key, fileType, opts...)
}

// recordingReadStore counts GetIoReader calls per file type, and can fail one of
// them, so a test can assert which representations were consulted rather than only
// what came back. Proving a blob was never read is the point: "it hard-fails" and
// "it hard-fails without quietly reaching for the other representation" are
// different guarantees, and only the second is the one being made here.
type recordingReadStore struct {
	blob.Store

	mu     sync.Mutex
	counts map[fileformat.FileType]int

	failFileType fileformat.FileType
	failWith     error
}

type cancelAwareReadStore struct {
	blob.Store
	started chan struct{}
	stopped chan struct{}
	release chan struct{}
}

func (r *cancelAwareReadStore) GetIoReader(ctx context.Context, _ []byte, _ fileformat.FileType, _ ...options.FileOption) (io.ReadCloser, error) {
	close(r.started)
	select {
	case <-ctx.Done():
		close(r.stopped)
		return nil, ctx.Err()
	case <-r.release:
		return nil, errors.NewStorageError("test reader released")
	}
}

func (r *recordingReadStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	r.mu.Lock()
	if r.counts == nil {
		r.counts = map[fileformat.FileType]int{}
	}
	r.counts[fileType]++
	r.mu.Unlock()

	if r.failWith != nil && fileType == r.failFileType {
		return nil, r.failWith
	}

	return r.Store.GetIoReader(ctx, key, fileType, opts...)
}

func (r *recordingReadStore) reads(fileType fileformat.FileType) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.counts[fileType]
}

// newOutputsOnlyStore builds a store whose external blob store holds only the
// .outputs (UTXO-set) representation of a transaction: the shape written by
// create.go for an input-less transaction, which is what cmd/seeder produces when
// bootstrapping from a snapshot. liveIndexes are the output indexes that were
// still unspent when the snapshot was taken.
func newOutputsOnlyStore(t *testing.T, liveIndexes ...uint32) (*Store, blob.Store, *bt.Tx) {
	t.Helper()

	s := newExternalOutputsStore(t)
	mem := s.externalStore

	// A transaction with three outputs, of which only liveIndexes survive.
	tx := &bt.Tx{
		Version: 1,
		Inputs:  []*bt.Input{{PreviousTxOutIndex: 0}},
		Outputs: []*bt.Output{
			{Satoshis: 1000, LockingScript: bscript.NewFromBytes([]byte{0x51})},
			{Satoshis: 2000, LockingScript: bscript.NewFromBytes([]byte{0x52})},
			{Satoshis: 3000, LockingScript: bscript.NewFromBytes([]byte{0x53})},
		},
	}

	txHash := *tx.TxIDChainHash()

	wrapper := utxopersister.UTXOWrapper{
		TxID:   txHash,
		Height: 1,
	}

	for _, idx := range liveIndexes {
		wrapper.UTXOs = append(wrapper.UTXOs, &utxopersister.UTXO{
			Index:  idx,
			Value:  tx.Outputs[idx].Satoshis,
			Script: *tx.Outputs[idx].LockingScript,
		})
	}

	require.NoError(t, mem.Set(context.Background(), txHash[:], fileformat.FileTypeOutputs, wrapper.Bytes()))

	return s, mem, tx
}

// TestGetExternalTransaction_OutputsFallbackShape documents the shape at the root
// of issue 1306. The .outputs blob retains only the outputs that were live at
// snapshot time — no inputs, no version, no locktime, and no record that a spent
// output ever existed — so the reconstruction cannot be the transaction. It is
// still exactly what the outpoint-decoration and validator-extension callers need,
// which is why the fallback exists.
func TestGetExternalTransaction_OutputsFallbackShape(t *testing.T) {
	// Output 0 was already spent at snapshot time; 1 and 2 survived, so the hole
	// at index 0 stays in bounds.
	s, _, tx := newOutputsOnlyStore(t, 1, 2)

	got, err := s.getExternalTransaction(context.Background(), *tx.TxIDChainHash())
	require.NoError(t, err)

	require.Len(t, got.Outputs, 3)
	require.Nil(t, got.Outputs[0], "a spent index must stay nil — that is the store's encoding for 'not a live UTXO'")
	require.NotNil(t, got.Outputs[1])
	require.NotNil(t, got.Outputs[2])

	// The reconstruction is not the transaction and must never be mistaken for it.
	require.Empty(t, got.Inputs, "the .outputs blob retains no inputs")
	require.Zero(t, got.Version, "the .outputs blob retains no version")

	// It cannot even be identified: computing its txid would mean serializing it,
	// and serialization dereferences the nil hole — go-bt's Output.Size() and
	// appendTo() both fault, and TxIDChainHash() reaches them. That crash is the
	// reason meta.Data.TxIsSerializable exists, so assert the predicate the callers
	// actually gate on rather than the panic itself: a future go-bt that returned an
	// error instead of faulting would break a require.Panics here for a good reason,
	// while this assertion would keep meaning what it says.
	require.False(t, (&meta.Data{Tx: got}).TxIsSerializable(),
		"the reconstruction must fail the gate that every serializing caller checks")

	// Sanity: the source transaction is serializable, so the predicate is
	// discriminating rather than always-false.
	require.True(t, (&meta.Data{Tx: tx}).TxIsSerializable())
}

// TestGetExternalTransaction_CorruptTxDoesNotDegradeToOutputs pins that a .tx blob
// which is present but does not parse fails without consulting .outputs. Nothing
// else proves a parse failure never reaches the other representation, which is why
// it asserts read counts rather than only the returned error.
//
// This is not a guard on the absence-only gate. The fallback is decided on the
// error from opening the .tx blob; this body opens fine and fails later, in
// tx.ReadFrom, a branch that has never fallen back. The gate itself is pinned by
// TestGetExternalTransactionFallbackOnlyOnAbsence.
//
// An unparseable body is classified as a storage fault, never a transaction fault:
// the blob was written from this node's own bytes, so bytes that no longer parse
// mean this node's stored copy is torn, which is never evidence about the block or
// the peer that served it.
func TestGetExternalTransaction_CorruptTxDoesNotDegradeToOutputs(t *testing.T) {
	t.Run("an unparseable .tx body is a storage fault, not a miss", func(t *testing.T) {
		s, mem, tx := newOutputsOnlyStore(t, 1, 2)
		txHash := *tx.TxIDChainHash()

		// A .tx blob that exists and carries a valid store header, but whose contents
		// are not a transaction — a truncated or garbled write.
		require.NoError(t, mem.Set(context.Background(), txHash[:], fileformat.FileTypeTx,
			[]byte{0xff, 0xff, 0xff, 0xff}))

		rec := &recordingReadStore{Store: mem}
		s.externalStore = rec

		got, err := s.getExternalTransaction(context.Background(), txHash)

		require.Error(t, err)
		require.Nil(t, got)
		require.True(t, errors.Is(err, errors.ErrStorageError),
			"a .tx blob that will not parse is this node's stored copy being wrong, got %v", err)
		require.False(t, errors.Is(err, errors.ErrTxNotFound),
			"a corrupt blob is present, not absent — calling it not-found would invite the fallback")
		require.Equal(t, 1, rec.reads(fileformat.FileTypeTx))
		require.Zero(t, rec.reads(fileformat.FileTypeOutputs),
			"the reconstruction must not be substituted for a transaction the node does hold")
	})
}

// TestGetExternalTransaction_FallsBackOnlyOnNotFound covers the corners of the
// fallback contract that TestGetExternalTransactionFallbackOnlyOnAbsence does not:
// the public entry point, a failure of the fallback read itself, and the case
// where neither representation is stored. The plain cases — absent .tx falls back,
// a failed .tx read does not — are pinned there and are not repeated here.
func TestGetExternalTransaction_FallsBackOnlyOnNotFound(t *testing.T) {
	t.Run("the public reader falls back too", func(t *testing.T) {
		// A snapshot-seeded parent has only .outputs, and the validator reads such a
		// parent through this entry point to extend a child — so denying it the
		// fallback rejects valid spends as missing-parent. Covered end to end against
		// a real store by TestExternalOutputsOnlyParentIsReadableForExtension; this
		// keeps it pinned without a container.
		s, _, tx := newOutputsOnlyStore(t, 1, 2)

		got, err := s.GetTxFromExternalStore(context.Background(), *tx.TxIDChainHash())
		require.NoError(t, err, "a seeded parent must stay readable through the public entry point")
		require.Len(t, got.Outputs, 3)
		require.NotNil(t, got.Outputs[1], "the live indexes are what the extension path reads")
	})

	t.Run("transient .outputs read failure is surfaced, not reported as not-found", func(t *testing.T) {
		s, mem, tx := newOutputsOnlyStore(t, 1, 2)

		// .tx is genuinely absent, so the fallback is taken; the fallback read
		// itself then fails. That is a store failure, not "this node does not have
		// the transaction", and the caller must be able to tell them apart.
		s.externalStore = &failingReadStore{
			Store:        mem,
			failFileType: fileformat.FileTypeOutputs,
			failWith:     errors.NewServiceUnavailableError("read permits exhausted"),
		}

		got, err := s.getExternalTransaction(context.Background(), *tx.TxIDChainHash())

		require.Error(t, err)
		require.Nil(t, got)
		require.False(t, errors.Is(err, errors.ErrTxNotFound),
			"a failure to read the outputs blob must not masquerade as the tx being absent")
		require.True(t, errors.Is(err, errors.ErrServiceUnavailable),
			"the original failure must be preserved, got %v", err)
	})

	t.Run("neither representation stored is our fault, not the sending peer's", func(t *testing.T) {
		// An external record with neither blob is this node's storage contradicting
		// itself: create.go writes the blob before the Aerospike record, and the
		// pruner deletes the record before the blob, so no step in the normal
		// lifecycle leaves an external record without one.
		//
		// It must therefore stay classified as a storage fault, because
		// errors.IsTransientLocalError keys on ErrStorageError, and that predicate is
		// what decides whose fault a failed block is: legacy/netsync's
		// block_park_policy parks on it instead of rejecting, and blockvalidation's
		// peer metrics withhold blame for it. A weaker class here blames the peer
		// that merely sent a block spending such a parent, and then each replacement
		// peer in turn.
		s, _, tx := newOutputsOnlyStore(t)

		require.NoError(t, s.externalStore.Del(context.Background(), tx.TxIDChainHash()[:], fileformat.FileTypeOutputs))

		got, err := s.getExternalTransaction(context.Background(), *tx.TxIDChainHash())
		require.Error(t, err)
		require.Nil(t, got)

		require.True(t, errors.Is(err, errors.ErrStorageError),
			"whose fault it is must stay visible: this is a local storage fault, got %v", err)
		require.True(t, errors.IsTransientLocalError(err),
			"a missing blob of ours must not be attributed to the peer that sent the block, got %v", err)

		// The error also matches ErrNotFound: the memory store's not-found error is
		// wrapped as its cause, and errors.Is matches a code anywhere in the chain.
		// parkReadFailure and parkCommitFailure in legacy/netsync's
		// block_park_policy.go classify it correctly only because they test
		// IsTransientLocalError before ErrNotFound, which maps to blob-unusable and
		// files-gone respectively. Any consumer must keep that order, or a fault of
		// ours stops being retried.
		require.True(t, errors.Is(err, errors.ErrNotFound),
			"the chain carries the store's not-found cause, so consumers must test transient first, got %v", err)
	})
}

// newExternalBatchStore is newExternalOutputsStore with what sendOutpointBatch touches: an
// Aerospike stand-in that answers every parent record as external and mined at
// postGenesisHeight, and the outpoint batcher, batchSize outpoints per batch.
func newExternalBatchStore(t testing.TB, batchSize int) *Store {
	t.Helper()

	InitPrometheusMetrics()

	s := newExternalOutputsStore(t)
	s.namespace, s.setName = "test-ns", "test-set"
	s.settings.Aerospike.UseDefaultPolicies = true
	s.settings.UtxoStore.OutpointBatcherSize = 4096
	s.batcherWait = 10 * time.Second
	s.batchOperateFn = func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, record := range records {
			record.BatchRec().Record = &aerospike.Record{Bins: aerospike.BinMap{
				fields.External.String():     true,
				fields.BlockHeights.String(): []interface{}{postGenesisHeight},
			}}
		}

		return nil
	}

	outpoints := batcher.NewWithPool[batchOutpoint](batchSize, time.Millisecond, s.sendOutpointBatch, false)
	t.Cleanup(outpoints.Close)
	s.outpointBatcher = outpoints

	return s
}

func TestParentOutputsForValidationCancelsExternalRead(t *testing.T) {
	s := newExternalBatchStore(t, 1)
	reader := &cancelAwareReadStore{
		Store:   s.externalStore,
		started: make(chan struct{}),
		stopped: make(chan struct{}),
		release: make(chan struct{}),
	}
	defer close(reader.release)
	s.externalStore = reader

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	parentHash := *fanOutParent(t, 2).TxIDChainHash()

	finished := make(chan error, 1)
	go func() {
		_, err := s.ParentOutputsForValidation(ctx, []utxo.Outpoint{{TxID: parentHash, Vout: 0}})
		finished <- err
	}()

	select {
	case <-reader.started:
	case <-time.After(2 * time.Second):
		t.Fatal("external read did not start")
	}
	cancel()

	select {
	case err := <-finished:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled call did not return")
	}
	select {
	case <-reader.stopped:
	case <-time.After(2 * time.Second):
		t.Fatal("external read continued after its caller was cancelled")
	}
}

// consolidation spends every output of parent, as the wave blocks from 823,236 do.
func consolidation(parent *bt.Tx) *bt.Tx {
	tx := bt.NewTx()

	for vout := range parent.Outputs {
		input := &bt.Input{PreviousTxOutIndex: uint32(vout)}
		_ = input.PreviousTxIDAdd(parent.TxIDChainHash())
		tx.Inputs = append(tx.Inputs, input)
	}

	return tx
}

// TestBatchPreviousOutputsDecorate_ReadsEachConsolidatedParentOnce pins the mainnet-aero stall at
// 823,236 and 823,258: consolidations of more external parents than the cache holds, decorated
// together, each read their parent once, not once per batch their inputs fell into.
func TestBatchPreviousOutputsDecorate_ReadsEachConsolidatedParentOnce(t *testing.T) {
	ctx := context.Background()

	const (
		parents = 24
		outputs = 300
	)

	s := newExternalBatchStore(t, 16)
	reads := &recordingReadStore{Store: s.externalStore}
	s.externalStore = reads

	// Room for about two parents, so the cache cannot hold the working set.
	s.externalOutputsCache = util.NewExpiringConcurrentCacheWithMaxWeight[outpointsCacheKey, *externalOutputs](time.Minute, 2*outputs*40, (*externalOutputs).heldBytes)
	t.Cleanup(s.externalOutputsCache.Stop)

	txs := make([]*bt.Tx, parents)

	for i := range txs {
		parent := fanOutParent(t, outputs)
		parent.Inputs[0].PreviousTxOutIndex = uint32(i) // a distinct parent each time
		parentHash := *parent.TxIDChainHash()
		require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes()))

		txs[i] = consolidation(parent)
	}

	require.NoError(t, s.BatchPreviousOutputsDecorate(ctx, txs))

	for _, tx := range txs {
		for vout, input := range tx.Inputs {
			require.NotNil(t, input.PreviousTxScript, "input %d not decorated", vout)
			require.Equal(t, uint64(1000+vout), input.PreviousTxSatoshis)
		}
	}

	require.Equal(t, parents, reads.counts[fileformat.FileTypeTx], "one read per consolidated parent")
}

// heapAtRead runs a garbage collection when each blob is opened and records the live heap, so a
// test can see what a batch still holds from the parents it read before.
type heapAtRead struct {
	blob.Store

	live []uint64
}

func (h *heapAtRead) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	var stats runtime.MemStats

	runtime.GC()
	runtime.ReadMemStats(&stats)
	h.live = append(h.live, stats.HeapAlloc)

	return h.Store.GetIoReader(ctx, key, fileType, opts...)
}

// TestSendOutpointBatch_HoldsOneUncachedExternalParent pins the other half of the stall: a batch
// kept every external parent it read until all its items were answered, so with the cache full
// it held one private copy per parent, about 12,000 parents of 250 KB at 823,236.
func TestSendOutpointBatch_HoldsOneUncachedExternalParent(t *testing.T) {
	ctx := context.Background()

	const (
		parents = 16
		outputs = 20000
	)

	s := newExternalBatchStore(t, 16)
	heap := &heapAtRead{Store: s.externalStore}
	s.externalStore = heap

	var (
		batch      []*batchOutpoint
		parentSize int64
	)

	group := completion.NewGroup(parents)

	for i := 0; i < parents; i++ {
		parent := fanOutParent(t, outputs)
		parent.Inputs[0].PreviousTxOutIndex = uint32(i)
		parentHash := *parent.TxIDChainHash()
		require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes()))

		if i == 0 {
			parentOutputs, err := s.readExternalOutputsForTest(ctx, parentHash)
			require.NoError(t, err)

			parentSize = parentOutputs.heldBytes()
			heap.live = nil
		}

		// One input per parent, so the decorated children hold almost nothing.
		child := bt.NewTx()
		input := &bt.Input{PreviousTxOutIndex: 7}
		_ = input.PreviousTxIDAdd(&parentHash)
		child.Inputs = append(child.Inputs, input)

		childItems, err := decorateItems(child)
		require.NoError(t, err)

		for _, item := range childItems {
			item.group = group
			batch = append(batch, item)
		}
	}

	s.sendOutpointBatch(batch)
	requireGroupCompleted(t, group, 5*time.Second)

	for _, item := range batch {
		require.NoError(t, item.result)
		require.NotNil(t, item.outpoints[0].PreviousTxScript)
	}

	require.Len(t, heap.live, parents)

	// By the last read, every earlier parent has been answered. Holding them all would add
	// about fifteen parents' worth.
	grown := int64(heap.live[parents-1]) - int64(heap.live[0])
	require.Less(t, grown, 2*parentSize, "the batch held %d bytes more at its last read than its first; one parent is %d", grown, parentSize)
}

// readExternalOutputsForTest reads one parent's outputs without the cache, to size it.
func (s *Store) readExternalOutputsForTest(ctx context.Context, parentHash chainhash.Hash) (*externalOutputs, error) {
	outputs, _, err := s.readExternalOutputs(ctx, parentHash, postGenesisHeight)

	return outputs, err
}

// TestDecorateItems_GroupsInputsByParent pins that a transaction's inputs become one item per
// parent wherever they sit in the input list, skipping those already decorated.
func TestDecorateItems_GroupsInputsByParent(t *testing.T) {
	parentA, parentB, parentC := chainhash.Hash{0xa}, chainhash.Hash{0xb}, chainhash.Hash{0xc}

	input := func(parent chainhash.Hash, vout uint32, decorated bool) *bt.Input {
		in := &bt.Input{PreviousTxOutIndex: vout}
		_ = in.PreviousTxIDAdd(&parent)

		if decorated {
			in.PreviousTxScript = &bscript.Script{}
		}

		return in
	}

	tests := []struct {
		name   string
		inputs []*bt.Input
		want   map[chainhash.Hash][]uint32
	}{
		{"adjacent inputs of one parent", []*bt.Input{input(parentA, 0, false), input(parentA, 1, false)},
			map[chainhash.Hash][]uint32{parentA: {0, 1}}},
		{"inputs of one parent apart", []*bt.Input{input(parentA, 0, false), input(parentB, 0, false), input(parentA, 2, false), input(parentC, 1, false), input(parentB, 3, false)},
			map[chainhash.Hash][]uint32{parentA: {0, 2}, parentB: {0, 3}, parentC: {1}}},
		{"decorated inputs are left out", []*bt.Input{input(parentA, 0, true), input(parentB, 0, false), input(parentA, 1, false)},
			map[chainhash.Hash][]uint32{parentA: {1}, parentB: {0}}},
		{"nothing to decorate", []*bt.Input{input(parentA, 0, true)}, map[chainhash.Hash][]uint32{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tx := bt.NewTx()
			tx.Inputs = tt.inputs

			got := map[chainhash.Hash][]uint32{}

			items, err := decorateItems(tx)
			require.NoError(t, err)

			for _, item := range items {
				_, seen := got[item.parentTxID()]
				require.False(t, seen, "parent %s has two items", item.parentTxID())

				for _, in := range item.outpoints {
					require.Equal(t, item.parentTxID(), *in.PreviousTxIDChainHash())
					got[item.parentTxID()] = append(got[item.parentTxID()], in.PreviousTxOutIndex)
				}
			}

			require.Equal(t, tt.want, got)
		})
	}

	t.Run("an input with no previous txid is refused, not a panic", func(t *testing.T) {
		tx := bt.NewTx()
		tx.Inputs = []*bt.Input{input(parentA, 0, false), {PreviousTxOutIndex: 1}}

		items, err := decorateItems(tx)
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrTxInvalid))
		require.Nil(t, items)
	})
}

// scriptParent is a parent whose outputs have the given scripts, the first output's value 1000
// and each later one 1 more.
func scriptParent(t testing.TB, scripts ...[]byte) *bt.Tx {
	t.Helper()

	parent := fanOutParent(t, 0)

	for i, script := range scripts {
		s := bscript.Script(script)
		parent.AddOutput(&bt.Output{Satoshis: uint64(1000 + i), LockingScript: &s})
	}

	return parent
}

// spendingInputs is count inputs, each spending output vout of parent.
func spendingInputs(parent *bt.Tx, vout uint32, count int) []*bt.Input {
	inputs := make([]*bt.Input, count)

	for i := range inputs {
		inputs[i] = &bt.Input{PreviousTxOutIndex: vout}
		_ = inputs[i].PreviousTxIDAdd(parent.TxIDChainHash())
	}

	return inputs
}

// almostShared is a script one byte short of sharedScriptBytes, so every lookup copies it.
func almostShared(fill byte) []byte {
	return bytes.Repeat([]byte{fill}, sharedScriptBytes-1)
}

// TestPreviousOutputsDecorate_OneScriptCopyPerOutpoint pins that inputs on one external output
// whose script is onceScriptBytes or more share one copy, across the items and transactions of a
// batch, so many inputs on one output do not each copy its script.
func TestPreviousOutputsDecorate_OneScriptCopyPerOutpoint(t *testing.T) {
	ctx := context.Background()
	s := newExternalBatchStore(t, 16)

	// Output 1 is exactly onceScriptBytes; output 3 is shorter, so each input gets its own copy.
	parentA := scriptParent(t, almostShared(0xa0), bytes.Repeat([]byte{0xa1}, onceScriptBytes), almostShared(0xa2), []byte{0x51})
	parentB := scriptParent(t, almostShared(0xb0))

	for _, parent := range []*bt.Tx{parentA, parentB} {
		require.NoError(t, s.externalStore.Set(ctx, parent.TxIDChainHash()[:], fileformat.FileTypeTx, parent.ExtendedBytes()))
	}

	// Inputs on one outpoint are interleaved with inputs on another outpoint of the same parent and
	// on another parent, and a second transaction spends the first outpoint too.
	tx := bt.NewTx()
	for range 50 {
		tx.Inputs = append(tx.Inputs, spendingInputs(parentA, 0, 1)...)
		tx.Inputs = append(tx.Inputs, spendingInputs(parentA, 1, 1)...)
		tx.Inputs = append(tx.Inputs, spendingInputs(parentA, 2, 1)...)
		tx.Inputs = append(tx.Inputs, spendingInputs(parentB, 0, 1)...)
		tx.Inputs = append(tx.Inputs, spendingInputs(parentA, 3, 1)...)
	}

	other := bt.NewTx()
	other.Inputs = spendingInputs(parentA, 0, 3)

	// Both transactions' items in one batch, as the batcher groups them when they arrive together.
	var batch []*batchOutpoint

	for _, spender := range []*bt.Tx{tx, other} {
		items, err := decorateItems(spender)
		require.NoError(t, err)

		batch = append(batch, items...)
	}

	group := completion.NewGroup(int32(len(batch)))
	for _, item := range batch {
		item.group = group
	}

	s.sendOutpointBatch(batch)
	requireGroupCompleted(t, group, 5*time.Second)

	for _, item := range batch {
		require.NoError(t, item.result)
	}

	parents := map[chainhash.Hash]*bt.Tx{*parentA.TxIDChainHash(): parentA, *parentB.TxIDChainHash(): parentB}
	firstCopy := map[utxo.Outpoint]*byte{}

	for _, input := range append(tx.Inputs, other.Inputs...) {
		outpoint := utxo.Outpoint{TxID: *input.PreviousTxIDChainHash(), Vout: input.PreviousTxOutIndex}
		want := parents[outpoint.TxID].Outputs[outpoint.Vout]

		require.NotNil(t, input.PreviousTxScript, "%v not decorated", outpoint)
		require.Equal(t, want.Satoshis, input.PreviousTxSatoshis, "%v", outpoint)
		require.Equal(t, []byte(*want.LockingScript), []byte(*input.PreviousTxScript), "%v", outpoint)

		script := *input.PreviousTxScript
		if len(script) < onceScriptBytes {
			continue
		}

		if first, seen := firstCopy[outpoint]; seen {
			require.Same(t, first, &script[0], "%v: every input on one outpoint shares one copy", outpoint)
		} else {
			firstCopy[outpoint] = &script[0]
		}
	}

	require.Len(t, firstCopy, 4, "every outpoint with a script of onceScriptBytes or more was checked")
}

// BenchmarkPreviousOutputsDecorate_InputsOnOneOutpoint decorates one transaction whose inputs all
// spend one external output with a script just under sharedScriptBytes, and, for what answering
// each index once costs when no index repeats, a consolidation of a 20,000-output parent. B/op is
// what one decoration allocates.
func BenchmarkPreviousOutputsDecorate_InputsOnOneOutpoint(b *testing.B) {
	ctx := context.Background()

	onOneOutpoint := func(inputs int) func(b *testing.B) (*bt.Tx, func() []*bt.Input) {
		return func(b *testing.B) (*bt.Tx, func() []*bt.Input) {
			parent := scriptParent(b, almostShared(0xa0))

			return parent, func() []*bt.Input { return spendingInputs(parent, 0, inputs) }
		}
	}

	cases := []struct {
		name  string
		setup func(b *testing.B) (*bt.Tx, func() []*bt.Input)
	}{
		{"one outpoint, inputs=1", onOneOutpoint(1)},
		{"one outpoint, inputs=100", onOneOutpoint(100)},
		{"one outpoint, inputs=10000", onOneOutpoint(10000)},
		{"consolidation of 20000 distinct outputs", func(b *testing.B) (*bt.Tx, func() []*bt.Input) {
			parent := fanOutParent(b, 20000)

			return parent, func() []*bt.Input { return consolidation(parent).Inputs }
		}},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			s := newExternalBatchStore(b, 16)
			parent, inputs := tc.setup(b)
			require.NoError(b, s.externalStore.Set(ctx, parent.TxIDChainHash()[:], fileformat.FileTypeTx, parent.ExtendedBytes()))

			tx := bt.NewTx()

			b.ReportAllocs()
			b.ResetTimer()

			for range b.N {
				b.StopTimer()
				tx.Inputs = inputs()
				b.StartTimer()

				if err := s.PreviousOutputsDecorate(ctx, tx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestExternalParentReadsCostTheOutputsUsed pins what reading a large external parent costs on each
// route an outpoint lookup takes: the outputs it answers plus readSlack, or one read of the parent
// where the route must read it whole, never a cost that grows with the parent per input or per batch.
func TestExternalParentReadsCostTheOutputsUsed(t *testing.T) {
	ctx := context.Background()
	spent := []uint32{0, 1}

	t.Run("parent outputs read by position", func(t *testing.T) {
		s, _ := newIndexedStore(t)
		asOutpointBatchStore(s)

		parent := dataCarrierFanOut(t, 180_000, 4<<20)
		parentHash := *parent.TxIDChainHash()
		require.NoError(t, s.writeExternalFile(ctx, &parentHash, fileformat.FileTypeTx, parent.ExtendedBytes()))
		s.batchOperateFn = answerExternalParent(t, parent, spent)

		var batch []*batchOutpoint

		before := externalReadRoutesNow()
		allocated := allocatedBy(func() {
			batch = parentOutputItems(parentHash, spent)
			s.sendOutpointBatch(batch)
		})
		routes := externalReadRoutesNow().since(before)

		t.Logf("2.0 file of %d outputs: %d bytes allocated", len(parent.Outputs), allocated)
		require.LessOrEqual(t, int64(allocated), readSlack+scriptBytes(parent, spent...), "a lookup by position allocated by the parent's size")
		requireParentAnswers(t, parent, batch)
		require.Equal(t, externalReadRoutes{"indexed": 1}, routes)
	})

	t.Run("parent outputs read whole", func(t *testing.T) {
		parent := dataCarrierFanOut(t, 180_000, 4<<20)

		for _, file := range []struct {
			name     string
			fileType fileformat.FileType
			blob     []byte
		}{
			{"tx file", fileformat.FileTypeTx, parent.ExtendedBytes()},
			{"outputs file", fileformat.FileTypeOutputs, outputsBlob(parent, nil)},
		} {
			t.Run(file.name, func(t *testing.T) {
				s := newExternalBatchStore(t, 16)
				parentHash := *parent.TxIDChainHash()
				require.NoError(t, s.externalStore.Set(ctx, parentHash[:], file.fileType, file.blob))

				var batch []*batchOutpoint

				read := func() {
					batch = parentOutputItems(parentHash, spent)
					s.sendOutpointBatch(batch)
				}

				before := externalReadRoutesNow()
				objects := allocsInCall(t, 3, read)
				allocated := allocatedBy(read)
				routes := externalReadRoutesNow().since(before)

				t.Logf("%s of %d bytes: %d bytes and %.0f objects allocated", file.name, len(file.blob), allocated, objects)
				require.LessOrEqual(t, objects, float64(wholeReadObjects), "a whole read allocated objects by the parent's outputs")
				require.LessOrEqual(t, int64(allocated), wholeReadBytes(s, parent, len(file.blob)), "a whole read allocated more than one read of the parent")
				requireParentAnswers(t, parent, batch)
				require.Equal(t, externalReadRoutes{"whole": 5}, routes)
			})
		}
	})

	t.Run("inputs on one output share its script", func(t *testing.T) {
		s := newExternalBatchStore(t, 16)
		parent := scriptParent(t, almostShared(0xa0), []byte{0x51})
		parentHash := *parent.TxIDChainHash()
		require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes()))

		child := bt.NewTx()
		child.Inputs = spendingInputs(parent, 0, 2000)

		items, err := decorateItems(child)
		require.NoError(t, err)

		retained := retainedBy(func() any {
			s.sendOutpointBatch(items)
			return child
		})

		t.Logf("%d inputs on one %d-byte script retain %d bytes", len(child.Inputs), scriptBytes(parent, 0), retained)
		require.LessOrEqual(t, retained, readSlack+scriptBytes(parent, 0), "inputs on one output each hold a copy of its script")

		for _, item := range items {
			require.NoError(t, item.result)
		}

		for _, input := range child.Inputs {
			require.Equal(t, parent.Outputs[0].Satoshis, input.PreviousTxSatoshis)
		}
	})

	t.Run("outputs read through BatchDecorate", func(t *testing.T) {
		s := newExternalBatchStore(t, 16)
		parent := dataCarrierFanOut(t, 2, 8<<20)
		parentHash := *parent.TxIDChainHash()
		require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes()))

		items := []*utxo.UnresolvedMetaData{{Hash: parentHash}}

		var decorateErr error

		retained := retainedBy(func() any {
			decorateErr = s.BatchDecorate(ctx, items, fields.Outputs)
			return items
		})

		t.Logf("the outputs of a data carrier retain %d bytes", retained)
		require.LessOrEqual(t, retained, readSlack+scriptBytes(parent, spent...), "the outputs read keeps the data carrier's payload")
		require.NoError(t, decorateErr)
		require.NoError(t, items[0].Err)
		require.Len(t, items[0].Data.Tx.Outputs, len(parent.Outputs))
		require.Nil(t, items[0].Data.Tx.Outputs[2], "the OP_FALSE OP_RETURN output is not an output")
	})

	t.Run("a consolidation reads its parent once", func(t *testing.T) {
		s := newExternalBatchStore(t, 16)
		parent := dataCarrierFanOut(t, 180_000, 4<<20)
		parentHash := *parent.TxIDChainHash()
		blob := parent.ExtendedBytes()
		require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, blob))

		child := bt.NewTx()
		for vout := range uint32(1024) {
			input := &bt.Input{PreviousTxOutIndex: vout}
			require.NoError(t, input.PreviousTxIDAdd(&parentHash))
			child.Inputs = append(child.Inputs, input)
		}

		var decorateErr error

		before := externalReadRoutesNow()
		allocated := allocatedThrough(sendOutpointBatchName, func() { decorateErr = s.PreviousOutputsDecorate(ctx, child) })
		routes := externalReadRoutesNow().since(before)

		ceiling := wholeReadBytes(s, parent, len(blob)) + int64(len(child.Inputs))*decoratedInputBytes

		t.Logf("%d inputs on a %d-byte parent: %d bytes allocated by the outpoint batches", len(child.Inputs), len(blob), allocated)
		require.Greater(t, allocated, int64(len(blob)), "the measurement must see the batcher's read")
		require.LessOrEqual(t, allocated, ceiling, "a consolidation read its parent once per batch, not once")
		require.NoError(t, decorateErr)
		require.Equal(t, externalReadRoutes{"whole": 1}, routes)
	})

	t.Run("a batch holds one uncached parent", func(t *testing.T) {
		const parents = 32

		s := newExternalBatchStore(t, parents)
		live := &liveAtRead{Store: s.externalStore, anchor: sendOutpointBatchName}
		s.externalStore = live

		batch := make([]*batchOutpoint, 0, parents)

		var held int64

		for i := range parents {
			parent := fanOutParent(t, 20_000)
			parent.Inputs[0].PreviousTxOutIndex = uint32(i) //nolint:gosec // a small loop index
			parentHash := *parent.TxIDChainHash()
			require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes()))

			held = heldWhole(s, parent)

			child := bt.NewTx()
			child.Inputs = spendingInputs(parent, 7, 1)

			items, err := decorateItems(child)
			require.NoError(t, err)

			batch = append(batch, items...)
		}

		before := externalReadRoutesNow()
		profileEveryAllocation(t)
		s.sendOutpointBatch(batch)
		routes := externalReadRoutesNow().since(before)

		require.Len(t, live.live, parents)

		grown := live.live[parents-1] - live.live[0]
		t.Logf("one parent holds %d bytes; the batch held %d bytes more at its last read than at its first", held, grown)
		require.LessOrEqual(t, grown, 2*held+readSlack, "a batch held the parents it had answered")

		for _, item := range batch {
			require.NoError(t, item.result)
		}

		require.Equal(t, externalReadRoutes{"whole": parents}, routes)
	})

	t.Run("answers for a level hold only the outputs spent", func(t *testing.T) {
		const parents = 8

		s := newExternalBatchStore(t, parents)

		var spent int64

		hashes := make([]chainhash.Hash, 0, parents)
		parentTxs := make([]*bt.Tx, 0, parents)

		for i := range parents {
			parent := fanOutParent(t, 20_000)
			parent.Inputs[0].PreviousTxOutIndex = uint32(i) //nolint:gosec // a small loop index
			parentHash := *parent.TxIDChainHash()
			require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes()))

			spent += scriptBytes(parent, 3, 7)
			hashes = append(hashes, parentHash)
			parentTxs = append(parentTxs, parent)
		}

		var items [][]*batchOutpoint

		before := externalReadRoutesNow()
		retained := retainedBy(func() any {
			batch := make([]*batchOutpoint, 0, 2*parents)

			for _, parentHash := range hashes {
				answered := parentOutputItems(parentHash, []uint32{3, 7})
				items = append(items, answered)
				batch = append(batch, answered...)
			}

			s.sendOutpointBatch(batch)

			return items
		})
		routes := externalReadRoutesNow().since(before)

		t.Logf("%d parents answered for %d spent script bytes retain %d bytes", parents, spent, retained)
		require.LessOrEqual(t, retained, readSlack+spent, "a level's answers held more than the outputs they answer")

		for i, parent := range parentTxs {
			requireParentAnswers(t, parent, items[i])
		}

		require.Equal(t, externalReadRoutes{"whole": parents}, routes)
	})

	t.Run("the outputs cache keeps to its byte budget", func(t *testing.T) {
		const parents = 16

		tSettings := test.CreateBaseTestSettings(t)
		tSettings.UtxoStore.UseExternalTxCache = true
		tSettings.UtxoStore.ExternalTxCacheMaxItems = 1024

		parentTxs := make([]*bt.Tx, parents)
		for i := range parentTxs {
			parentTxs[i] = fanOutParent(t, 20_000)
			parentTxs[i].Inputs[0].PreviousTxOutIndex = uint32(i) //nolint:gosec // a small loop index
		}

		held := int64(len(parentTxs[0].Outputs))*externalOutputSlotBytes + scriptBytes(parentTxs[0])
		budget := 2*held + held/2
		tSettings.UtxoStore.ExternalOutputsCacheMaxBytes = budget

		s, _ := newSharedTestStore(t, ulogger.TestLogger{}, tSettings, "&externalStore=file://"+t.TempDir())

		for _, parent := range parentTxs {
			parentHash := *parent.TxIDChainHash()
			require.NoError(t, s.externalStore.Set(ctx, parentHash[:], fileformat.FileTypeTx, parent.ExtendedBytes()))

			_, err := s.externalParentOutputs(ctx, parentHash, postGenesisHeight)
			require.NoError(t, err)
		}

		cached := 0
		preGenesis := postGenesisHeight < s.settings.ChainCfgParams.GenesisActivationHeight

		for _, parent := range parentTxs {
			if _, ok := s.externalOutputsCache.Get(outpointsCacheKey{txid: *parent.TxIDChainHash(), preGenesis: preGenesis}); ok {
				cached++
			}
		}

		t.Logf("%d of %d parents of %d bytes each kept under a %d-byte budget", cached, parents, held, budget)
		require.Positive(t, cached, "the cache keeps what fits")
		require.LessOrEqual(t, int64(cached)*held, budget, "the cache kept more parents than its byte budget holds")
	})
}

// readSlack is what an external parent read may allocate beyond the outputs it answers with:
// buffers, a 2.0 file's index and bookkeeping.
const readSlack = 64 << 10

// wholeReadObjects bounds the objects one batch reading one parent whole may allocate: the blob,
// the table, the slab and the answers, however many outputs the parent has.
const wholeReadObjects = 256

// decoratedInputBytes is what decorating one input from a small output may allocate: the output
// and its own copy of the script.
const decoratedInputBytes = 200

// sendOutpointBatchName is (*Store).sendOutpointBatch's name in a stack trace, for counting what
// the outpoint batcher allocates on its own goroutines.
var sendOutpointBatchName = runtime.FuncForPC(reflect.ValueOf((*Store).sendOutpointBatch).Pointer()).Name()

// dataCarrierFanOut is fanOutParent with one OP_FALSE OP_RETURN output of payload bytes after
// the fan-out: a large parent of which each child spends one or two outputs.
func dataCarrierFanOut(t testing.TB, outputs, payload int) *bt.Tx {
	t.Helper()

	tx := fanOutParent(t, outputs)

	script := &bscript.Script{}
	require.NoError(t, script.AppendOpcodes(bscript.OpFALSE, bscript.OpRETURN))
	require.NoError(t, script.AppendPushData(make([]byte, payload)))
	tx.AddOutput(&bt.Output{LockingScript: script})

	return tx
}

// scriptBytes is the length of the locking scripts of parent's outputs at vouts, or of all its
// outputs when vouts is empty.
func scriptBytes(parent *bt.Tx, vouts ...uint32) int64 {
	var n int64

	if len(vouts) == 0 {
		for _, out := range parent.Outputs {
			n += int64(len(*out.LockingScript))
		}

		return n
	}

	for _, vout := range vouts {
		n += int64(len(*parent.Outputs[vout].LockingScript))
	}

	return n
}

// heldWhole is what s keeps of parent read whole: a table entry per output and each script the
// era rule keeps.
func heldWhole(s *Store, parent *bt.Tx) int64 {
	held := int64(len(parent.Outputs)) * externalOutputSlotBytes

	for _, out := range parent.Outputs {
		if utxo.ShouldStoreOutputAsUTXO(out, postGenesisHeight, s.settings.ChainCfgParams.GenesisActivationHeight) {
			held += int64(len(*out.LockingScript))
		}
	}

	return held
}

// wholeReadBytes bounds what one read of parent's blob of blobLen bytes may allocate: the blob,
// what heldWhole keeps, and readSlack.
func wholeReadBytes(s *Store, parent *bt.Tx, blobLen int) int64 {
	return int64(blobLen) + heldWhole(s, parent) + readSlack
}

// asOutpointBatchStore gives s what sendOutpointBatch needs besides its records: a namespace, a
// set, batch policies and the page size of a utxo record.
func asOutpointBatchStore(s *Store) {
	InitPrometheusMetrics()

	s.namespace, s.setName = "test-ns", "test-set"
	s.settings.Aerospike.UseDefaultPolicies = true
	s.utxoBatchSize = 128
}

// answerExternalParent answers an outpoint batch's reads as Aerospike does for parent stored
// externally and mined post-Genesis: its record, and the utxo hashes of vouts, which must be the
// first outputs of its first page, in order.
func answerExternalParent(t *testing.T, parent *bt.Tx, vouts []uint32) func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error {
	t.Helper()

	parentHash := *parent.TxIDChainHash()
	slots := make([]interface{}, len(vouts))

	for i, vout := range vouts {
		require.Equal(t, uint32(i), vout) //nolint:gosec // a small loop index

		hash, err := util.UTXOHash(&parentHash, vout, parent.Outputs[vout].LockingScript, parent.Outputs[vout].Satoshis)
		require.NoError(t, err)

		slots[i] = hash[:]
	}

	record := aerospike.BinMap{fields.External.String(): true, fields.BlockHeights.String(): []interface{}{postGenesisHeight}}
	page := aerospike.BinMap{fields.Utxos.String(): slots}

	return func(_ *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, batchRecord := range records {
			bins := record
			if read, ok := batchRecord.(*aerospike.BatchRead); ok && read.Ops != nil {
				bins = page
			}

			batchRecord.BatchRec().Record = &aerospike.Record{Bins: bins}
		}

		return nil
	}
}

// parentOutputItems is one parent-output item per vout of parentHash, as
// ParentOutputsForValidation submits them.
func parentOutputItems(parentHash chainhash.Hash, vouts []uint32) []*batchOutpoint {
	items := make([]*batchOutpoint, len(vouts))

	for i, vout := range vouts {
		items[i] = &batchOutpoint{parent: &utxo.Outpoint{TxID: parentHash, Vout: vout}}
	}

	return items
}

// requireParentAnswers checks each parent-output item was answered with its output of parent.
func requireParentAnswers(t *testing.T, parent *bt.Tx, items []*batchOutpoint) {
	t.Helper()

	for _, item := range items {
		require.NoError(t, item.result)
		require.NoError(t, item.answer.Err)
		require.Equal(t, parent.Outputs[item.parent.Vout].Satoshis, item.answer.Satoshis)
	}
}

// externalReadRoutes counts external parent reads by the path they took (countExternalOutputRead).
type externalReadRoutes map[string]float64

// externalReadPaths are the paths countExternalOutputRead names.
var externalReadPaths = []string{"whole", "indexed", "indexed_reread_whole", "indexed_fault_whole"}

// externalReadRoutesNow reads the counters of every path.
func externalReadRoutesNow() externalReadRoutes {
	routes := externalReadRoutes{}

	for _, path := range externalReadPaths {
		routes[path] = testutil.ToFloat64(prometheusExternalOutputReads.WithLabelValues(path))
	}

	return routes
}

// since is the reads on each path after before, leaving out the paths none took.
func (r externalReadRoutes) since(before externalReadRoutes) externalReadRoutes {
	taken := externalReadRoutes{}

	for path, n := range r {
		if n != before[path] {
			taken[path] = n - before[path]
		}
	}

	return taken
}

// allocatedThrough returns the bytes allocated while fn runs by calls that pass through the
// function named anchor, on any goroutine.
func allocatedThrough(anchor string, fn func()) int64 {
	checkHeapAttribution()

	allocated, _ := measureHeapThrough(anchor, func() any {
		fn()
		return nil
	})

	return allocated
}

// profileEveryAllocation records every allocation in the heap profile until t ends.
func profileEveryAllocation(t *testing.T) {
	rate := runtime.MemProfileRate
	runtime.MemProfileRate = 1

	t.Cleanup(func() { runtime.MemProfileRate = rate })
}

// liveAtRead records, each time a blob is opened, how many bytes allocated through anchor are
// still live: what a batch still holds of the parents it read before. It needs every allocation
// profiled (profileEveryAllocation).
type liveAtRead struct {
	blob.Store

	anchor string
	live   []int64
}

func (l *liveAtRead) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	runtime.GC()

	through, _ := heapRecordsThrough(l.anchor)

	var live int64
	for _, record := range through {
		live += record.AllocBytes - record.FreeBytes
	}

	l.live = append(l.live, live)

	return l.Store.GetIoReader(ctx, key, fileType, opts...)
}
