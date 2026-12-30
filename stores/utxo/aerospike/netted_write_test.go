package aerospike_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/stretchr/testify/require"
)

// The calls of a netted list, by round.
const (
	callCombined = "SpendAndCreate"
	callCreate   = "Create"
	callClaims   = "WriteClaims"
	callSpend    = "SpendInputs"
	callFinalize = "FinalizeTransaction"
)

var nettedWave = map[string]int{callCombined: 1, callCreate: 1, callClaims: 2, callSpend: 2, callFinalize: 3}

type nettedCall struct {
	kind       string
	start, end time.Time
}

// nettedRecorder wraps a real store for DefaultSpendAndCreateMulti and records the netted calls.
// failFinalize fails every finalize the list sends, which stops the list after its second round.
type nettedRecorder struct {
	*teranode_aerospike.Store

	failFinalize bool
	// failFinalizeOf fails the finalize of only that transaction.
	failFinalizeOf *chainhash.Hash
	// failSpendOf fails the spend of that transaction's inputs with no answer, so its outcome is unknown.
	failSpendOf *chainhash.Hash
	// onCreate runs after every tentative create, and afterSpend after every spend of inputs.
	onCreate   func()
	afterSpend func()
	// onFinalize runs before every finalize, and dropRepair drops the list's repair of its copies, as
	// a stop before the list settles does.
	onFinalize func(tx *bt.Tx)
	dropRepair bool
	// repaired is the records the list's settle asked to have repaired.
	repaired []chainhash.Hash

	mu    sync.Mutex
	calls []nettedCall
}

func newNettedRecorder(store *teranode_aerospike.Store) *nettedRecorder {
	return &nettedRecorder{Store: store}
}

func (r *nettedRecorder) record(kind string, start time.Time) {
	r.mu.Lock()
	r.calls = append(r.calls, nettedCall{kind: kind, start: start, end: time.Now()})
	r.mu.Unlock()
}

func (r *nettedRecorder) count(kind string) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	n := 0

	for _, c := range r.calls {
		if c.kind == kind {
			n++
		}
	}

	return n
}

func (r *nettedRecorder) SpendAndCreate(ctx context.Context, tx *bt.Tx, h uint32, opts ...utxostore.CreateOption) (*meta.Data, []*utxostore.Spend, error) {
	defer r.record(callCombined, time.Now())

	return r.Store.SpendAndCreate(ctx, tx, h, opts...)
}

func (r *nettedRecorder) Create(ctx context.Context, tx *bt.Tx, h uint32, opts ...utxostore.CreateOption) (*meta.Data, error) {
	defer r.record(callCreate, time.Now())

	md, err := r.Store.Create(ctx, tx, h, opts...)

	if r.onCreate != nil {
		r.onCreate()
	}

	return md, err
}

func (r *nettedRecorder) WriteClaims(ctx context.Context, parents []*bt.Tx, attempts [][]byte, claims [][]utxostore.PrefilledSpend, h uint32, ignoreLocked bool) []error {
	defer r.record(callClaims, time.Now())

	return r.Store.WriteClaims(ctx, parents, attempts, claims, h, ignoreLocked)
}

func (r *nettedRecorder) SpendInputs(ctx context.Context, tx *bt.Tx, h uint32, lanePos uint64, inputs []bool, flags utxostore.IgnoreFlags) ([]*utxostore.Spend, error) {
	defer r.record(callSpend, time.Now())

	if r.failSpendOf != nil && tx.TxIDChainHash().IsEqual(r.failSpendOf) {
		return nil, errors.NewStorageError("injected spend timeout")
	}

	spends, err := r.Store.SpendInputs(ctx, tx, h, lanePos, inputs, flags)

	if r.afterSpend != nil {
		r.afterSpend()
	}

	return spends, err
}

func (r *nettedRecorder) FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error {
	defer r.record(callFinalize, time.Now())

	if r.onFinalize != nil {
		r.onFinalize(tx)
	}

	if r.failFinalize || (r.failFinalizeOf != nil && tx.TxIDChainHash().IsEqual(r.failFinalizeOf)) {
		return errors.NewStorageError("injected finalize failure")
	}

	return r.Store.FinalizeTransaction(ctx, tx, attempt, lease)
}

func (r *nettedRecorder) RepairParentLanePositions(ctx context.Context, txids []chainhash.Hash, own []uint64, parents, held [][]uint64) error {
	r.mu.Lock()
	r.repaired = append(r.repaired, txids...)
	r.mu.Unlock()

	if r.dropRepair {
		return nil
	}

	return r.Store.RepairParentLanePositions(ctx, txids, own, parents, held)
}

// listWriteSpy counts, by record, the batch writes of parent lane-position lists a store sends, and
// fails those of the records set to fail.
type listWriteSpy struct {
	mu   sync.Mutex
	sent map[string]int
	fail map[string]bool
}

// watchListWrites sees every batch store sends from here on. store must be the test's own.
func watchListWrites(client *uaerospike.Client, store *teranode_aerospike.Store) *listWriteSpy {
	spy := &listWriteSpy{sent: map[string]int{}, fail: map[string]bool{}}

	store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		send := make([]aerospike.BatchRecordIfc, 0, len(records))

		for _, record := range records {
			write, ok := record.(*aerospike.BatchWrite)
			if ok && len(write.Ops) == 1 && strings.Contains(fmt.Sprintf("%+v", *write.Ops[0]), fields.ParentLanePositions.String()) &&
				spy.sees(write.Key) {
				write.Err = aerospike.ErrTimeout

				continue
			}

			send = append(send, record)
		}

		if len(send) == 0 {
			return nil
		}

		return client.BatchOperate(policy, send)
	})

	return spy
}

// sees counts a write of the record of key and reports whether it is to fail.
func (s *listWriteSpy) sees(key *aerospike.Key) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.sent[string(key.Digest())]++

	return s.fail[string(key.Digest())]
}

func (s *listWriteSpy) failFor(t *testing.T, store *teranode_aerospike.Store, tx *bt.Tx, fail bool) {
	t.Helper()

	key := masterRecordKey(t, store, tx.TxIDChainHash())

	s.mu.Lock()
	defer s.mu.Unlock()

	s.fail[string(key.Digest())] = fail
}

func (s *listWriteSpy) count(t *testing.T, store *teranode_aerospike.Store, tx *bt.Tx) int {
	t.Helper()

	key := masterRecordKey(t, store, tx.TxIDChainHash())

	s.mu.Lock()
	defer s.mu.Unlock()

	return s.sent[string(key.Digest())]
}

// spendingTx returns a transaction of outputs outputs that spends output vouts[i] of parents[i].
func childSpending(t *testing.T, outputs int, parents []*bt.Tx, vouts []uint32) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()

	var total uint64

	for i, parent := range parents {
		require.NoError(t, tx.FromUTXOs(&bt.UTXO{
			TxIDHash:      parent.TxIDChainHash(),
			Vout:          vouts[i],
			LockingScript: parent.Outputs[vouts[i]].LockingScript,
			Satoshis:      parent.Outputs[vouts[i]].Satoshis,
		}))

		total += parent.Outputs[vouts[i]].Satoshis
	}

	// The outputs share what the inputs hold: a create refuses a negative fee.
	for range outputs {
		require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", total/uint64(outputs))) //nolint:gosec // a small test count
	}

	return uniqueTx(tx)
}

// storedParent stores a transaction of outputs outputs at position, as an earlier write left it: a
// list that repeats it takes another position for it, which no record holds. With more outputs than
// one record holds, its page records hold no copy of the position.
func storedParent(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, seed uint32, position uint64, outputs int) *bt.Tx {
	t.Helper()

	ctx := context.Background()
	grand := laneParent(t, seed, 1)
	grand.Outputs[0].Satoshis = 900_000 // enough for many outputs two generations down
	_, err := store.Create(ctx, grand, 100, utxostore.WithLanePosition(lane.Pack(2, uint64(seed))))
	require.NoError(t, err)

	parent := childSpending(t, outputs, []*bt.Tx{grand}, []uint32{0})
	_, err = store.Create(ctx, parent, 100, utxostore.WithLanePosition(position))
	require.NoError(t, err)

	for page := 1; page*128 < outputs; page++ {
		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(parent.TxIDChainHash(), uint32(page)))
		require.NoError(t, err)
		require.NoError(t, client.PutBins(nil, key, aerospike.NewBin(fields.LanePosition.String(), nil)))
	}

	return parent
}

// listCopy is the record's list of its parents' positions, nil without one.
func listCopy(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, tx *bt.Tx) interface{} {
	t.Helper()

	v, _ := recordBin(t, client, store, tx, 0, fields.ParentLanePositions)

	return v
}

func isCreating(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, tx *bt.Tx) bool {
	t.Helper()

	_, creating := recordBin(t, client, store, tx, 0, fields.Creating)

	return creating
}

// At lanes a record's list of its parents' positions is right before the record is finished: a
// netted list writes it before the finalize, and leaves a record it cannot write it on creating.
func TestNettedListWritesParentListsBeforeTheFinalize(t *testing.T) {
	const height = 1500

	ctx := context.Background()
	widths := utxostore.UniformSpendAndCreateMultiWidths(8)
	stored := lane.Pack(2, 101)

	lanes := func(t *testing.T, configure ...func(*settings.Settings)) (*uaerospike.Client, *teranode_aerospike.Store) {
		t.Helper()

		store := newMultiStore(t, true, settings.LaneMigrationLanes, configure...)

		return store.GetClient(), store
	}

	t.Run("a stored parent at another position than the list took, stopped before the finalize", func(t *testing.T) {
		client, store := lanes(t)
		parent := storedParent(t, client, store, 0x7a00, stored, 1)
		child := childSpending(t, 1, []*bt.Tx{parent}, []uint32{0})

		rec := newNettedRecorder(store)
		rec.failFinalize, rec.dropRepair = true, true

		_, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, widths, []*bt.Tx{parent, child}, height)
		require.NoError(t, err)

		require.True(t, isCreating(t, client, store, child))
		require.Equal(t, signedPositions([]uint64{stored}), listCopy(t, client, store, child))
	})

	t.Run("the same, finished and stopped before the list settles", func(t *testing.T) {
		client, store := lanes(t)
		parent := storedParent(t, client, store, 0x7a10, stored, 1)
		child := childSpending(t, 1, []*bt.Tx{parent}, []uint32{0})

		var atFinalize interface{}

		rec := newNettedRecorder(store)
		rec.dropRepair = true
		rec.onFinalize = func(tx *bt.Tx) {
			key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), tx.TxIDChainHash()[:])
			if err != nil {
				return
			}

			if got, getErr := client.Get(nil, key); getErr == nil {
				atFinalize = got.Bins[fields.ParentLanePositions.String()]
			}
		}

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, widths, []*bt.Tx{parent, child}, height)
		require.NoError(t, err)
		require.Equal(t, utxostore.MultiTxCreated, results[1].Status, "%v", results[1].Err)

		require.Equal(t, signedPositions([]uint64{stored}), atFinalize, "the list is right when the finalize is sent")
		require.False(t, isCreating(t, client, store, child))
		require.Equal(t, signedPositions([]uint64{stored}), listCopy(t, client, store, child))
	})

	t.Run("a list that needs a correction is sent one", func(t *testing.T) {
		client, store := lanes(t)
		parent := storedParent(t, client, store, 0x7a20, stored, 1)
		child := childSpending(t, 1, []*bt.Tx{parent}, []uint32{0})
		spy := watchListWrites(client, store)

		_, err := utxostore.DefaultSpendAndCreateMulti(ctx, newNettedRecorder(store), widths, []*bt.Tx{parent, child}, height)
		require.NoError(t, err)

		require.Equal(t, 1, spy.count(t, store, child))
		require.Equal(t, signedPositions([]uint64{stored}), listCopy(t, client, store, child))
	})

	for _, tc := range []struct {
		name    string
		seed    uint32
		outside bool
	}{
		{name: "a parent on a page record that answers no position", seed: 0x7a30},
		{name: "a page parent and a parent outside the list, so the create carried no list", seed: 0x7a40, outside: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, store := lanes(t)
			parent := storedParent(t, client, store, tc.seed, stored, 130)
			parents, vouts, want := []*bt.Tx{parent}, []uint32{129}, []uint64{stored}

			if tc.outside {
				other := storedParent(t, client, store, tc.seed+4, lane.Pack(2, 102), 1)
				parents, vouts, want = append(parents, other), append(vouts, 0), append(want, lane.Pack(2, 102))
			}

			child := childSpending(t, 1, parents, vouts)

			results, err := utxostore.DefaultSpendAndCreateMulti(ctx, newNettedRecorder(store), widths, []*bt.Tx{parent, child}, height)
			require.NoError(t, err)
			require.Equal(t, utxostore.MultiTxCreated, results[1].Status, "%v", results[1].Err)

			require.False(t, isCreating(t, client, store, child))
			require.Equal(t, signedPositions(want), listCopy(t, client, store, child))
		})
	}

	t.Run("a child written level by level under create-first, spending a page parent", func(t *testing.T) {
		client, store := lanes(t, func(s *settings.Settings) { s.UtxoStore.UseCreateFirstOrder = true })
		parent := storedParent(t, client, store, 0x7a50, stored, 130)
		// Too many outputs for one record, so the netted write leaves it to the levels.
		child := childSpending(t, 130, []*bt.Tx{parent}, []uint32{129})
		spy := watchListWrites(client, store)

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, newNettedRecorder(store), widths, []*bt.Tx{parent, child}, height)
		require.NoError(t, err)
		require.Equal(t, utxostore.MultiTxCreated, results[1].Status, "%v", results[1].Err)

		require.False(t, isCreating(t, client, store, child))
		require.Equal(t, signedPositions([]uint64{stored}), listCopy(t, client, store, child))
		require.Equal(t, 1, spy.count(t, store, child))
	})

	for _, tc := range []struct {
		name    string
		seed    uint32
		outputs int // of the parent, whose last one the child spends
	}{
		{name: "a page parent that answers no position", seed: 0x7a58, outputs: 130},
		{name: "a parent that answers", seed: 0x7a5c, outputs: 1},
	} {
		t.Run("a child left to the tail under spend-first, spending "+tc.name, func(t *testing.T) {
			client, store := lanes(t)
			parent := storedParent(t, client, store, tc.seed, stored, tc.outputs)
			// Too many outputs for one record, so the netted write leaves it to the tail.
			child := childSpending(t, 130, []*bt.Tx{parent}, []uint32{uint32(tc.outputs - 1)}) //nolint:gosec // a small test count

			rec := newNettedRecorder(store)
			rec.dropRepair = true

			results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, widths, []*bt.Tx{parent, child}, height)
			require.NoError(t, err)
			require.Equal(t, utxostore.MultiTxCreated, results[1].Status, "%v", results[1].Err)

			require.False(t, isCreating(t, client, store, child))
			require.Equal(t, signedPositions([]uint64{stored}), listCopy(t, client, store, child))
			require.NotContains(t, rec.repaired, *child.TxIDChainHash(), "no second write of its list")
		})
	}

	t.Run("a child written level by level under spend-first, beside a stored chained child", func(t *testing.T) {
		client, store := lanes(t)
		parent := storedParent(t, client, store, 0x7a5e, stored, 2)
		older := childSpending(t, 1, []*bt.Tx{parent}, []uint32{0})
		_, _, err := store.SpendAndCreate(ctx, older, height)
		require.NoError(t, err)

		child := childSpending(t, 1, []*bt.Tx{parent}, []uint32{1})
		rec := newNettedRecorder(store)
		rec.dropRepair = true

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, widths, []*bt.Tx{parent, older, child}, height)
		require.NoError(t, err)
		require.Equal(t, utxostore.MultiTxExisted, results[1].Status, "%v", results[1].Err)
		require.Equal(t, utxostore.MultiTxCreated, results[2].Status, "%v", results[2].Err)
		require.Zero(t, rec.count(callFinalize), "the levels wrote the chained part")

		require.False(t, isCreating(t, client, store, child))
		require.Equal(t, signedPositions([]uint64{stored}), listCopy(t, client, store, child))
		require.NotContains(t, rec.repaired, *child.TxIDChainHash(), "no second write of its list")
	})

	for _, step := range []settings.LaneMigration{settings.LaneMigrationLanes, settings.LaneMigrationShadow} {
		t.Run("the write of a list fails at "+string(step), func(t *testing.T) {
			store := newMultiStore(t, true, step)
			client := store.GetClient()
			parent := storedParent(t, client, store, 0x7a60, stored, 1)
			child := childSpending(t, 2, []*bt.Tx{parent}, []uint32{0})
			grandchild := childSpending(t, 1, []*bt.Tx{child}, []uint32{0})
			list := []*bt.Tx{parent, child, grandchild}

			spy := watchListWrites(client, store)
			spy.failFor(t, store, child, true)

			run := func() []utxostore.SpendAndCreateMultiResult {
				results, err := utxostore.DefaultSpendAndCreateMulti(ctx, newNettedRecorder(store), widths, list, height)
				require.NoError(t, err)

				return results
			}

			results := run()

			if step == settings.LaneMigrationShadow {
				require.Equal(t, utxostore.MultiTxCreated, results[1].Status, "%v", results[1].Err)
				require.Equal(t, utxostore.MultiTxCreated, results[2].Status, "%v", results[2].Err)
				require.False(t, isCreating(t, client, store, child))
				require.False(t, isCreating(t, client, store, grandchild))

				return
			}

			require.Equal(t, utxostore.MultiTxFailed, results[1].Status, "%v", results[1].Err)
			require.NotNil(t, results[1].Meta)
			require.Len(t, results[1].Spends, 1)
			require.Equal(t, utxostore.MultiTxParentFailed, results[2].Status, "%v", results[2].Err)
			require.True(t, isCreating(t, client, store, child))
			require.True(t, isCreating(t, client, store, grandchild))

			md := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, child.TxIDChainHash(), md))
			live, err := store.SpendLeasesLive(ctx, child.TxIDChainHash(), md.Attempt)
			require.NoError(t, err)
			require.True(t, live, "a write that may still land keeps the lease")

			_, spends, err := store.SpendAndCreate(ctx, childSpending(t, 1, []*bt.Tx{child}, []uint32{1}), height,
				utxostore.WithSpendOnly(), utxostore.WithLanePosition(lane.Pack(3, 1)))
			require.Error(t, err)
			require.ErrorIs(t, spends[0].Err, errors.ErrTxCreating)

			results = run()
			require.Equal(t, utxostore.MultiTxFailed, results[1].Status, "%v", results[1].Err)
			require.True(t, isCreating(t, client, store, child), "still failing, so still creating")
			require.True(t, isCreating(t, client, store, grandchild))

			spy.failFor(t, store, child, false)

			run()

			require.False(t, isCreating(t, client, store, child))
			require.False(t, isCreating(t, client, store, grandchild))
			require.Equal(t, signedPositions([]uint64{stored}), listCopy(t, client, store, child))

			position, ok := recordBin(t, client, store, child, 0, fields.LanePosition)
			require.True(t, ok)
			require.Equal(t, []interface{}{position}, listCopy(t, client, store, grandchild))
		})
	}
}

// newNettedStore is a store with the netted list write on, each configure applied to its settings.
func newNettedStore(t *testing.T, configure ...func(*settings.Settings)) (*uaerospike.Client, *teranode_aerospike.Store) {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.NettedListWrite = true

	for _, c := range configure {
		c(tSettings)
	}

	client, store, _, deferFn := initAerospike(t, tSettings, ulogger.NewErrorTestLogger(t))
	t.Cleanup(deferFn)

	return client, store
}

// newNettedStoreAt is newNettedStore at a lane migration step. Off and lanes write the same workload,
// so lanes gets a set of its own, and there every create takes a lane position, as on a node.
func newNettedStoreAt(t *testing.T, step settings.LaneMigration) *teranode_aerospike.Store {
	t.Helper()

	if !step.Stamps() {
		_, store := newNettedStore(t, func(s *settings.Settings) { s.UtxoStore.LaneMigration = step })

		return store
	}

	return newMultiStore(t, true, step)
}

// rawRecord is the bins of a record that a spend writes, the txids inside the utxos entries left out
// (they differ between two workloads of the same shape).
type rawRecord struct {
	Exists                   bool
	Creating                 bool
	SpentUtxos, RecordUtxos  int
	UtxoEntryLengths         []int
	SpendHeights, LaneSlots  []byte
	UnminedSince, TotalExtra int
}

func readRaw(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, txid *chainhash.Hash) rawRecord {
	t.Helper()

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), txid[:])
	require.NoError(t, err)

	rec, aErr := client.Get(nil, key)
	if aErr != nil {
		require.True(t, aErr.Matches(types.KEY_NOT_FOUND_ERROR), "reading %s: %v", txid, aErr)

		return rawRecord{}
	}

	r := rawRecord{Exists: true}
	r.Creating, _ = rec.Bins[fields.Creating.String()].(bool)
	r.SpentUtxos, _ = rec.Bins[fields.SpentUtxos.String()].(int)
	r.RecordUtxos, _ = rec.Bins[fields.RecordUtxos.String()].(int)
	r.UnminedSince, _ = rec.Bins[fields.UnminedSince.String()].(int)
	r.TotalExtra, _ = rec.Bins[fields.TotalExtraRecs.String()].(int)
	r.SpendHeights, _ = rec.Bins[fields.SpendHeights.String()].([]byte)
	r.LaneSlots, _ = rec.Bins[fields.SpendingLanePositions.String()].([]byte)

	utxos, _ := rec.Bins[fields.Utxos.String()].([]interface{})
	for _, u := range utxos {
		b, _ := u.([]byte)
		r.UtxoEntryLengths = append(r.UtxoEntryLengths, len(b))
	}

	return r
}

func rawRecords(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, txs []*bt.Tx) []rawRecord {
	t.Helper()

	out := make([]rawRecord, len(txs))
	for i, tx := range txs {
		out[i] = readRaw(t, client, store, tx.TxIDChainHash())
	}

	return out
}

func TestNettedListWrite(t *testing.T) {
	t.Run("leaves every bin a loop of SpendAndCreate leaves", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1200

		loop := tests.BuildMultiWorkload(t, 0x44, 5, 7)
		netted := tests.BuildMultiWorkload(t, 0x45, 5, 7)

		loop.StoreRoots(t, store, height-1)
		netted.StoreRoots(t, store, height-1)

		for _, tx := range loop.Txs {
			_, _, err := store.SpendAndCreate(ctx, tx, height, utxostore.WithIgnoreLocked(true))
			require.NoError(t, err)
		}

		rec := newNettedRecorder(store)

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(64), netted.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)

		for i, r := range results {
			require.Equal(t, utxostore.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)
			require.Len(t, r.Spends, len(netted.Txs[i].Inputs), "tx %d", i)

			for vin, sp := range r.Spends {
				require.NotNil(t, sp, "tx %d input %d", i, vin)
				require.Equal(t, *netted.Txs[i].Inputs[vin].PreviousTxIDChainHash(), *sp.TxID, "tx %d input %d", i, vin)
			}
		}

		require.Equal(t, len(netted.Txs)-7, rec.count(callCreate), "every transaction with a parent in the list is created tentative")
		require.Equal(t, loop.Records(t, store), netted.Records(t, store))
		require.Equal(t, loop.RootSpends(t, store), netted.RootSpends(t, store))
		require.Equal(t, rawRecords(t, client, store, loop.Txs), rawRecords(t, client, store, netted.Txs))

		loop.MarkMined(t, store, 1201, height)
		netted.MarkMined(t, store, 1201, height)

		require.Equal(t, loop.Records(t, store), netted.Records(t, store), "after the record-mined write")
		require.Equal(t, rawRecords(t, client, store, loop.Txs), rawRecords(t, client, store, netted.Txs), "after the record-mined write")
	})

	for _, shape := range []struct {
		name          string
		levels, width int
	}{
		{"344 levels in three rounds", 344, 3},
		{"a chain of 7,437 in three rounds", 7437, 1},
	} {
		seed := byte(shape.width)

		t.Run(shape.name, func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			const height = 1300

			w := deepWorkload(t, seed, shape.levels, shape.width)
			w.StoreRoots(t, store, height-1)

			rec := newNettedRecorder(store)

			results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(256), w.Txs, height, utxostore.WithIgnoreLocked(true))
			require.NoError(t, err)

			for i, r := range results {
				require.Equal(t, utxostore.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)
			}

			// The first level spends outside coins, the second spends the first level's outputs, and
			// every deeper input is a claim: the depth adds no call and no round.
			require.Equal(t, shape.width, rec.count(callCombined))
			require.Equal(t, len(w.Txs)-shape.width, rec.count(callCreate))
			require.Equal(t, min(shape.width, len(w.Txs)-shape.width), rec.count(callSpend))
			require.Equal(t, 1, rec.count(callClaims))
			require.Equal(t, len(w.Txs)-shape.width, rec.count(callFinalize))

			noOutputs := w.Txs[len(w.Txs)-1].Clone()
			noOutputs.Outputs = nil
			require.True(t, store.ClaimableRecord(w.Txs[len(w.Txs)-1]))
			require.False(t, store.ClaimableRecord(noOutputs), "a transaction with no outputs takes claims")

			// Over the limit of inputs it takes the ordinary create, which alone writes a list in parts.
			restore := teranode_aerospike.SetMaxParentLanePositions(0)
			require.False(t, store.ClaimableRecord(w.Txs[len(w.Txs)-1]))
			restore()

			requireWavesInOrder(t, rec.calls)

			for _, i := range []int{0, len(w.Txs) / 2, len(w.Txs) - 1} {
				raw := readRaw(t, client, store, w.Txs[i].TxIDChainHash())
				require.True(t, raw.Exists, "tx %d", i)
				require.False(t, raw.Creating, "tx %d is still tentative", i)
			}

			for _, i := range []int{0, len(w.Txs) / 2, len(w.Txs) - 1 - shape.width} {
				requireSpender(t, store, w.Txs[i], 0, w.Txs[i+shape.width], 0)
			}
		})
	}

	t.Run("a refused outside input leaves its transaction and descendants tentative without leases", func(t *testing.T) {
		_, store := newNettedStore(t)
		ctx := context.Background()

		root, parent, child := refusableList(t, ctx, store)

		rec := newNettedRecorder(store)

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(8), []*bt.Tx{root, parent, child}, 100)
		require.NoError(t, err)
		require.Equal(t, utxostore.MultiTxCreated, results[0].Status, "%v", results[0].Err)
		require.Equal(t, utxostore.MultiTxFailed, results[1].Status)
		require.ErrorIs(t, results[1].Err, errors.ErrSpent)
		require.Equal(t, utxostore.MultiTxParentFailed, results[2].Status)
		require.Zero(t, rec.count(callFinalize), "nothing is finalized above a refused parent")

		requireTentativeWithoutLease(t, ctx, store, parent)
		requireTentativeWithoutLease(t, ctx, store, child)

		requireSpender(t, store, root, 0, parent, 0)
		requireSpender(t, store, parent, 0, child, 0)
	})

	t.Run("a list stopped after its second round is completed in block order when its block is mined", func(t *testing.T) {
		_, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1400

		w := deepWorkload(t, 0x61, 4, 2)
		w.StoreRoots(t, store, height-1)

		rec := newNettedRecorder(store)
		rec.failFinalize = true

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(16), w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)

		for i, r := range results {
			if i < 2 {
				require.Equal(t, utxostore.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)

				continue
			}

			require.Equal(t, utxostore.MultiTxFailed, r.Status, "tx %d", i)

			// A failed finalize may still land, so the record keeps its lease until it goes stale.
			got := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, w.Txs[i].TxIDChainHash(), got))
			require.True(t, got.Creating, "tx %d is tentative", i)

			live, err := store.SpendLeasesLive(ctx, w.Txs[i].TxIDChainHash(), got.Attempt)
			require.NoError(t, err)
			require.True(t, live, "tx %d keeps its lease", i)
		}

		w.MarkMined(t, store, 1401, height+1)

		for i, tx := range w.Txs {
			got := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, tx.TxIDChainHash(), got))
			require.False(t, got.Creating, "tx %d is completed by the setMined pre-flight", i)
		}

		for i := 0; i+2 < len(w.Txs); i++ {
			requireSpender(t, store, w.Txs[i], 0, w.Txs[i+2], 0)
		}
	})
	t.Run("a repeat of a stopped list rolls its tentative records forward level by level", func(t *testing.T) {
		for _, step := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationLanes} {
			t.Run(string(step), func(t *testing.T) {
				store := newNettedStoreAt(t, step)

				ctx := context.Background()

				const height = 1500

				w := deepWorkload(t, 0x62, 4, 2)
				w.StoreRoots(t, store, height-1)

				stalled := newNettedRecorder(store)
				stalled.failFinalize = true

				_, err := utxostore.DefaultSpendAndCreateMulti(ctx, stalled, utxostore.UniformSpendAndCreateMultiWidths(16), w.Txs, height, utxostore.WithIgnoreLocked(true))
				require.NoError(t, err)

				rec := newNettedRecorder(store)

				results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(16), w.Txs, height, utxostore.WithIgnoreLocked(true))
				require.NoError(t, err)
				require.Zero(t, rec.count(callClaims), "a repeat that finds records writes no claims")

				for i, r := range results {
					require.Equal(t, utxostore.MultiTxExisted, r.Status, "tx %d: %v", i, r.Err)

					got := &meta.Data{}
					require.NoError(t, store.GetMeta(ctx, w.Txs[i].TxIDChainHash(), got))
					require.False(t, got.Creating, "tx %d is final", i)
				}
			})
		}
	})

	t.Run("a spend whose outcome is unknown keeps its lease, and its descendants are left tentative", func(t *testing.T) {
		_, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1600

		w := deepWorkload(t, 0x63, 3, 2)
		w.StoreRoots(t, store, height-1)

		// The first chained transaction with an input from outside the list: an even column at level 1.
		doubtful := w.Txs[2]

		rec := newNettedRecorder(store)
		rec.failSpendOf = doubtful.TxIDChainHash()

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(16), w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)
		require.Equal(t, utxostore.MultiTxFailed, results[2].Status)
		require.Equal(t, utxostore.MultiTxParentFailed, results[4].Status)

		got := &meta.Data{}
		require.NoError(t, store.GetMeta(ctx, doubtful.TxIDChainHash(), got))
		require.True(t, got.Creating)

		live, err := store.SpendLeasesLive(ctx, doubtful.TxIDChainHash(), got.Attempt)
		require.NoError(t, err)
		require.True(t, live, "a spend that may still land keeps the lease")

		requireTentativeWithoutLease(t, ctx, store, w.Txs[4])
	})

	t.Run("a finalize that failed keeps its lease and its parent's until they go stale", func(t *testing.T) {
		_, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1760

		w := deepWorkload(t, 0x66, 3, 1)
		w.StoreRoots(t, store, height-1)

		// Txs: level 0 (a root), level 1 (P), level 2 (C). Only C's finalize fails, after it may have
		// been sent, so C's lease must stay until it goes stale.
		parent, child := w.Txs[1], w.Txs[2]

		rec := newNettedRecorder(store)
		rec.failFinalizeOf = child.TxIDChainHash()

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(16), w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)
		require.Equal(t, utxostore.MultiTxCreated, results[1].Status, "%v", results[1].Err)
		require.Equal(t, utxostore.MultiTxFailed, results[2].Status)

		got := &meta.Data{}
		require.NoError(t, store.GetMeta(ctx, child.TxIDChainHash(), got))
		require.True(t, got.Creating)

		live, err := store.SpendLeasesLive(ctx, child.TxIDChainHash(), got.Attempt)
		require.NoError(t, err)
		require.True(t, live, "the child's lease stays while its finalize may land")

		require.NoError(t, store.GetMeta(ctx, parent.TxIDChainHash(), got))
		require.False(t, got.Creating, "precondition: the parent's own finalize landed")
	})

	t.Run("no finalize starts once the leases may be stale", func(t *testing.T) {
		_, store := newNettedStore(t, func(s *settings.Settings) { s.UtxoStore.SpendRollbackTimeout = 2 * time.Second })
		ctx := context.Background()

		const height = 1750

		w := deepWorkload(t, 0x65, 3, 2)
		w.StoreRoots(t, store, height-1)

		rec := newNettedRecorder(store)
		rec.afterSpend = func() { time.Sleep(2500 * time.Millisecond) }

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(16), w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)
		require.Zero(t, rec.count(callFinalize), "no finalize is sent after the deadline")

		for i := 2; i < len(w.Txs); i++ {
			require.Equal(t, utxostore.MultiTxFailed, results[i].Status, "tx %d", i)

			got := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, w.Txs[i].TxIDChainHash(), got))
			require.True(t, got.Creating, "tx %d is left tentative", i)
		}
	})

	t.Run("a list cancelled after its creates leaves its records tentative without leases", func(t *testing.T) {
		for _, step := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationLanes} {
			t.Run(string(step), func(t *testing.T) {
				store := newNettedStoreAt(t, step)

				const height = 1700

				w := deepWorkload(t, 0x64, 3, 1)
				w.StoreRoots(t, store, height-1)

				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()

				rec := newNettedRecorder(store)
				rec.onCreate = cancel

				_, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(16), w.Txs, height, utxostore.WithIgnoreLocked(true))
				require.ErrorIs(t, err, context.Canceled)
				require.Zero(t, rec.count(callClaims), "nothing is spent after the cancel")

				created := 0

				for _, tx := range w.Txs[1:] {
					got := &meta.Data{}
					if err := store.GetMeta(context.Background(), tx.TxIDChainHash(), got); errors.Is(err, errors.ErrTxNotFound) {
						continue
					}

					requireTentativeWithoutLease(t, context.Background(), store, tx)

					created++
				}

				require.Positive(t, created, "precondition: a create landed before the cancel")
			})
		}
	})
}

// A claim writes only into a record still creating under the caller's attempt: a wrong token, a
// record rolling back, a final record and a locked one (unless the list ignores locks) each answer
// ErrTxExists, and a malformed claim writes nothing.
func TestWriteClaimsTokenFilter(t *testing.T) {
	_, store := newNettedStore(t)
	ctx := context.Background()

	const height = 1800

	grand := bt.NewTx()
	require.NoError(t, grand.From(strings.Repeat("7b", 32), 0, "51", 5_000_000))
	require.NoError(t, grand.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 4_000_000))

	_, err := store.Create(ctx, grand, height-1)
	require.NoError(t, err)

	parent := spendableChildTx(t, grand, 0)
	child := spendableChildTx(t, parent, 0)

	md, err := store.Create(ctx, parent, height, utxostore.WithCreating(true))
	require.NoError(t, err)

	utxoHash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[0], 0)
	require.NoError(t, err)

	claim := [][]utxostore.PrefilledSpend{{{Vout: 0, SpendingData: spend.NewSpendingData(child.TxIDChainHash(), 0), SpenderLanePosition: lane.None, UTXOHash: utxoHash}}}

	errs := store.WriteClaims(ctx, []*bt.Tx{parent}, [][]byte{{0xde, 0xad}}, claim, height, true)
	require.ErrorIs(t, errs[0], errors.ErrTxExists, "a wrong token is refused")
	requireUnspent(t, store, parent, 0)

	errs = store.WriteClaims(ctx, []*bt.Tx{parent}, [][]byte{md.Attempt}, claim, height, true)
	require.NoError(t, errs[0])
	requireSpender(t, store, parent, 0, child, 0)

	other := spendableChildTx(t, grand, 0)
	other.Version = 7
	otherMd, err := store.Create(ctx, other, height, utxostore.WithCreating(true))
	require.NoError(t, err)
	require.NoError(t, store.ReleaseSpendLease(ctx, other.TxIDChainHash(), otherMd.Attempt, otherMd.Attempt))

	began, err := store.BeginCreateFirstRollback(ctx, other.TxIDChainHash(), otherMd.Attempt)
	require.NoError(t, err)
	require.True(t, began)

	otherHash, err := util.UTXOHashFromOutput(other.TxIDChainHash(), other.Outputs[0], 0)
	require.NoError(t, err)

	errs = store.WriteClaims(ctx, []*bt.Tx{other}, [][]byte{otherMd.Attempt}, [][]utxostore.PrefilledSpend{{{Vout: 0, SpendingData: spend.NewSpendingData(child.TxIDChainHash(), 0), SpenderLanePosition: lane.None, UTXOHash: otherHash}}}, height, true)
	require.ErrorIs(t, errs[0], errors.ErrTxExists, "a record rolling back is refused")

	require.NoError(t, store.FinalizeTransaction(ctx, parent, md.Attempt, md.Attempt))

	errs = store.WriteClaims(ctx, []*bt.Tx{parent}, [][]byte{md.Attempt}, claim, height, true)
	require.ErrorIs(t, errs[0], errors.ErrTxExists, "a final record is refused")

	// A second claim on one output, and a claim whose input does not match the output, write nothing.
	twin := spendableChildTx(t, grand, 0)
	twin.Version = 8
	twinMd, err := store.Create(ctx, twin, height, utxostore.WithCreating(true))
	require.NoError(t, err)

	twinHash, err := util.UTXOHashFromOutput(twin.TxIDChainHash(), twin.Outputs[0], 0)
	require.NoError(t, err)

	twice := []utxostore.PrefilledSpend{
		{Vout: 0, SpendingData: spend.NewSpendingData(child.TxIDChainHash(), 0), SpenderLanePosition: lane.None, UTXOHash: twinHash},
		{Vout: 0, SpendingData: spend.NewSpendingData(child.TxIDChainHash(), 1), SpenderLanePosition: lane.None, UTXOHash: twinHash},
	}

	errs = store.WriteClaims(ctx, []*bt.Tx{twin}, [][]byte{twinMd.Attempt}, [][]utxostore.PrefilledSpend{twice}, height, true)
	require.ErrorIs(t, errs[0], errors.ErrProcessing, "two claims on one output are refused")
	requireUnspent(t, store, twin, 0)

	mismatched := []utxostore.PrefilledSpend{{Vout: 0, SpendingData: spend.NewSpendingData(child.TxIDChainHash(), 0), SpenderLanePosition: lane.None, UTXOHash: utxoHash}}

	errs = store.WriteClaims(ctx, []*bt.Tx{twin}, [][]byte{twinMd.Attempt}, [][]utxostore.PrefilledSpend{mismatched}, height, true)
	require.ErrorIs(t, errs[0], errors.ErrUtxoHashMismatch, "a claim whose input does not match the output is refused")
	requireUnspent(t, store, twin, 0)

	// A locked parent takes a claim only from a list that ignores locks.
	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*twin.TxIDChainHash()}, true))

	matched := [][]utxostore.PrefilledSpend{{{Vout: 0, SpendingData: spend.NewSpendingData(child.TxIDChainHash(), 0), SpenderLanePosition: lane.None, UTXOHash: twinHash}}}

	errs = store.WriteClaims(ctx, []*bt.Tx{twin}, [][]byte{twinMd.Attempt}, matched, height, false)
	require.ErrorIs(t, errs[0], errors.ErrTxExists, "a locked parent is refused when the list does not ignore locks")
	requireUnspent(t, store, twin, 0)

	errs = store.WriteClaims(ctx, []*bt.Tx{twin}, [][]byte{twinMd.Attempt}, matched, height, true)
	require.NoError(t, errs[0])
	requireSpender(t, store, twin, 0, child, 0)
}

// refusableList stores a grandparent G and returns a list R, P, C: R spends G:0, P spends R:0 and
// G:1, and C spends P:0. Another transaction already spent G:1, so P's spend of it is refused.
func refusableList(t *testing.T, ctx context.Context, store *teranode_aerospike.Store) (root, parent, child *bt.Tx) {
	t.Helper()

	grand := bt.NewTx()
	require.NoError(t, grand.From(strings.Repeat("7a", 32), 0, "51", 5_000_000))

	for range 2 {
		require.NoError(t, grand.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 2_000_000))
	}

	_, err := store.Create(ctx, grand, 99)
	require.NoError(t, err)

	other := spendableChildTx(t, grand, 1)
	other.Version = 9

	_, err = store.Spend(ctx, other, 99)
	require.NoError(t, err)

	root = spendableChildTx(t, grand, 0)
	parent = spendableChildTx(t, root, 0)
	require.NoError(t, parent.From(grand.TxIDChainHash().String(), 1, grand.Outputs[1].LockingScript.String(), grand.Outputs[1].Satoshis))
	child = spendableChildTx(t, parent, 0)

	return root, parent, child
}

// requireTentativeWithoutLease checks that tx's record is a create-first record still creating, with
// no live spend lease, so a healer can end it at once, and returns it.
func requireTentativeWithoutLease(t *testing.T, ctx context.Context, store *teranode_aerospike.Store, tx *bt.Tx) *meta.Data {
	t.Helper()

	got := &meta.Data{}
	require.NoError(t, store.GetMeta(ctx, tx.TxIDChainHash(), got))
	require.True(t, got.Creating, "%s is tentative", tx.TxIDChainHash())
	require.NotEmpty(t, got.Attempt)

	live, err := store.SpendLeasesLive(ctx, tx.TxIDChainHash(), got.Attempt)
	require.NoError(t, err)
	require.False(t, live, "the list let go of the lease of %s", tx.TxIDChainHash())

	return got
}

// requireWavesInOrder checks that no call of a wave started before every call of an earlier wave
// had returned.
func requireWavesInOrder(t *testing.T, calls []nettedCall) {
	t.Helper()

	for _, a := range calls {
		for _, b := range calls {
			if nettedWave[a.kind] < nettedWave[b.kind] {
				require.False(t, b.start.Before(a.end), "a %s started before a %s returned", b.kind, a.kind)
			}
		}
	}
}

func nettedSpendOutput(t *testing.T, parent *bt.Tx, vout uint32) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	tx.LockTime = 0xbeef
	require.NoError(t, tx.FromUTXOs(&bt.UTXO{
		TxIDHash:      parent.TxIDChainHash(),
		Vout:          vout,
		LockingScript: parent.Outputs[vout].LockingScript,
		Satoshis:      parent.Outputs[vout].Satoshis,
	}))
	tx.Inputs[0].UnlockingScript = tests.Tx.Inputs[0].UnlockingScript
	pay := parent.Outputs[vout].Satoshis
	if pay > 200 {
		pay -= 200
	}

	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", pay))

	return tx
}

func spendState(t *testing.T, store *teranode_aerospike.Store, parent *bt.Tx, vout uint32) *utxostore.SpendResponse {
	t.Helper()

	utxoHash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[vout], vout)
	require.NoError(t, err)

	resp, err := store.GetSpend(context.Background(), &utxostore.Spend{TxID: parent.TxIDChainHash(), Vout: vout, UTXOHash: utxoHash})
	require.NoError(t, err)

	return resp
}

func requireSpender(t *testing.T, store *teranode_aerospike.Store, parent *bt.Tx, vout uint32, child *bt.Tx, vin int) {
	t.Helper()

	resp := spendState(t, store, parent, vout)
	require.NotNil(t, resp.SpendingData, "%s:%d is unspent", parent.TxIDChainHash(), vout)
	require.Equal(t, *child.TxIDChainHash(), *resp.SpendingData.TxID, "%s:%d", parent.TxIDChainHash(), vout)
	require.Equal(t, vin, resp.SpendingData.Vin)
}

func requireUnspent(t *testing.T, store *teranode_aerospike.Store, parent *bt.Tx, vout uint32) {
	t.Helper()

	require.Nil(t, spendState(t, store, parent, vout).SpendingData, "%s:%d is spent", parent.TxIDChainHash(), vout)
}

// deepWorkload is tests.BuildMultiWorkload's shape at any depth: each transaction pays a fee of 10
// satoshis and one satoshi to its second output, instead of halving its value at every level.
func deepWorkload(t *testing.T, seed byte, levels, width int) *tests.MultiWorkload {
	t.Helper()

	w := &tests.MultiWorkload{}

	for i := 0; i < width; i++ {
		root := bt.NewTx()

		var prev chainhash.Hash
		prev[0] = seed
		prev[1] = byte(i)
		prev[3] = 0xde

		require.NoError(t, root.FromUTXOs(&bt.UTXO{
			TxIDHash:      &prev,
			LockingScript: tests.Tx.Inputs[0].PreviousTxScript,
			Satoshis:      4_000_000_000,
		}))
		root.Inputs[0].UnlockingScript = tests.Tx.Inputs[0].UnlockingScript

		for o := 0; o < 2; o++ {
			require.NoError(t, root.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000_000_000))
		}

		w.Roots = append(w.Roots, root)
	}

	prevLevel := w.Roots

	for level := 0; level < levels; level++ {
		row := make([]*bt.Tx, width)

		for i := 0; i < width; i++ {
			tx := bt.NewTx()
			tx.LockTime = uint32(seed)<<24 | uint32(level) //nolint:gosec // test data

			inputs := []struct {
				parent *bt.Tx
				vout   uint32
			}{{prevLevel[i], 0}}

			if level == 0 && i%2 == 0 {
				inputs = append(inputs, struct {
					parent *bt.Tx
					vout   uint32
				}{prevLevel[i], 1})
			}

			if level > 0 && i%3 == 0 && i+1 < width {
				inputs = append(inputs, struct {
					parent *bt.Tx
					vout   uint32
				}{prevLevel[i+1], 1})
			}

			var in uint64

			for _, input := range inputs {
				out := input.parent.Outputs[input.vout]
				require.NoError(t, tx.FromUTXOs(&bt.UTXO{
					TxIDHash:      input.parent.TxIDChainHash(),
					Vout:          input.vout,
					LockingScript: out.LockingScript,
					Satoshis:      out.Satoshis,
				}))
				tx.Inputs[len(tx.Inputs)-1].UnlockingScript = tests.Tx.Inputs[0].UnlockingScript
				in += out.Satoshis
			}

			require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", in-11))
			require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1))

			row[i] = tx
			w.Txs = append(w.Txs, tx)
		}

		prevLevel = row
	}

	return w
}

// A netted write's batch policy has its timeouts cut to what is left of the call's deadline, and the
// configured policy is left as it is. Only the policy values are checked, not a batch sent with them.
func TestBoundedBatchPolicy(t *testing.T) {
	configured := aerospike.NewBatchPolicy()
	configured.TotalTimeout = 5 * time.Minute
	configured.SocketTimeout = time.Minute

	shortCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	longCtx, cancelLong := context.WithTimeout(context.Background(), time.Hour)
	defer cancelLong()

	for _, row := range []struct {
		name          string
		ctx           context.Context
		total, socket time.Duration
	}{
		{name: "no deadline keeps the policy", ctx: context.Background(), total: 5 * time.Minute, socket: time.Minute},
		{name: "a shorter deadline cuts both", ctx: shortCtx, total: 2 * time.Second, socket: 2 * time.Second},
		{name: "a longer deadline keeps the policy", ctx: longCtx, total: 5 * time.Minute, socket: time.Minute},
	} {
		t.Run(row.name, func(t *testing.T) {
			got := teranode_aerospike.BoundedBatchPolicy(row.ctx, configured)

			require.LessOrEqual(t, got.TotalTimeout, row.total)
			require.Greater(t, got.TotalTimeout, row.total-time.Second)
			require.LessOrEqual(t, got.SocketTimeout, row.socket)
			require.Greater(t, got.SocketTimeout, row.socket-time.Second)
			require.Equal(t, 5*time.Minute, configured.TotalTimeout, "the configured policy is not changed")
		})
	}
}

// A chained transaction's outside input that another validator spent first, at its own lane
// position, follows the chained record's position once the second wave spends it.
func TestNettedListWriteMovesARacedSlotToTheRecordPosition(t *testing.T) {
	ctx := context.Background()
	client, store := newNettedStore(t, func(s *settings.Settings) { s.UtxoStore.LaneMigration = settings.LaneMigrationShadow })

	outside := laneParent(t, 0x3f00, 1)
	_, err := store.Create(ctx, outside, 100, utxostore.WithLanePosition(lane.Pack(2, 0x3f00)))
	require.NoError(t, err)

	grandparent := laneParent(t, 0x3f01, 1)
	_, err = store.Create(ctx, grandparent, 100, utxostore.WithLanePosition(lane.Pack(2, 0x3f01)))
	require.NoError(t, err)

	parent := laneChild(t, grandparent, 0)

	chained := laneChild(t, parent, 0)
	require.NoError(t, chained.FromUTXOs(&bt.UTXO{
		TxIDHash:      outside.TxIDChainHash(),
		Vout:          0,
		LockingScript: outside.Outputs[0].LockingScript,
		Satoshis:      outside.Outputs[0].Satoshis,
	}))

	pod9 := lane.Pack(13, 0x3f02)
	_, err = store.SpendInputsWithLanePosition(ctx, chained, 101, pod9, 1)
	require.NoError(t, err)

	store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(202, 0x3f03), lane.Pack(202, 0x3f04)))
	t.Cleanup(func() { store.SetLanePositionSource(nil) })

	results, err := store.SpendAndCreateMulti(ctx, []*bt.Tx{parent, chained}, 101)
	require.NoError(t, err)

	for _, r := range results {
		require.NoError(t, r.Err)
		require.Equal(t, utxostore.MultiTxCreated, r.Status)
	}

	own := results[1].Meta.LanePosition
	require.NotEqual(t, pod9, own, "the chained record was written before its spends, at its own position")

	v, ok := recordBin(t, client, store, outside, 0, fields.SpendingLanePositions)
	require.True(t, ok)
	require.Equal(t, own, slotLanes(t, v)[0], "the raced slot follows the chained record's position")
}
