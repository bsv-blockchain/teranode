package aerospike_test

import (
	"context"
	"encoding/binary"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/txmetacache"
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

// The calls of a netted list, by wave.
const (
	callCombined   = "SpendAndCreate"
	callCreate     = "CreateUnfinished"
	callClaims     = "WriteClaims"
	callSpend      = "SpendInputs"
	callFinish     = "FinishUnfinished"
	callFinishSeen = "FinishFoundUnfinished"
)

var nettedWave = map[string]int{callCombined: 1, callCreate: 1, callClaims: 2, callSpend: 2, callFinish: 3, callFinishSeen: 3}

type nettedCall struct {
	kind       string
	start, end time.Time
}

// nettedRecorder wraps a real store for DefaultSpendAndCreateMulti, records the netted calls, and
// can simulate a crash at a point by failing calls: kill[kind] = n fails that kind's calls from
// zero-based index n on. Once one fails so, every call of a later wave fails without reaching the
// store; the other kinds of the same wave still run, as calls already in flight would. finishOnly,
// when set, lets the first finish write the txids it accepts, then fails that call and every later one.
type nettedRecorder struct {
	*teranode_aerospike.Store

	kill       map[string]int
	finishOnly func(chainhash.Hash) bool
	failSpend  *chainhash.Hash
	failErr    error
	failCreate *chainhash.Hash
	onCall     func(kind string)
	// before[kind] runs once, before the call of that kind that takes it. The waves call
	// concurrently, so another call of the same kind can reach the store while it runs.
	before map[string]func()
	// beforeCombined runs before every combined SpendAndCreate call, with its transaction.
	beforeCombined func(tx *bt.Tx)
	// combinedErr, when it answers an error for a transaction, fails its combined call with it.
	combinedErr func(tx *bt.Tx) error
	// releaseErr, when it answers an error for a txid, fails its ReleaseUnfinished call with it.
	releaseErr func(txid chainhash.Hash) error
	// unfitting, when set, is a transaction whose record the store answers it cannot write unfinished.
	unfitting *chainhash.Hash
	// beforeClaims runs before the claim call, with its arguments.
	beforeClaims func(ctx context.Context, parents []*bt.Tx, claims [][]utxostore.PrefilledSpend, h uint32, ignoreLocked bool)
	// beforeReverse runs before each ReverseMissing call, with its context and transaction.
	beforeReverse func(ctx context.Context, txid chainhash.Hash)
	// unchecked collects what the list reported as left unchecked for a release.
	unchecked []chainhash.Hash
	// burned counts the lane positions the list reported burned, by reason.
	burned map[string]int

	mu         sync.Mutex
	calls      []nettedCall
	counts     map[string]int
	killedWave int
	// unmarked counts the spend calls made without utxostore.IgnoreFlags.ListSpend.
	unmarked int
}

func newNettedRecorder(store *teranode_aerospike.Store) *nettedRecorder {
	return &nettedRecorder{Store: store, counts: map[string]int{}}
}

var errCrashed = errors.NewStorageError("injected failure simulating a crash")

// enter reports whether the call fails as a simulated crash.
func (r *nettedRecorder) enter(kind string) bool {
	if r.onCall != nil {
		r.onCall(kind)
	}

	r.mu.Lock()
	once := r.before[kind]
	delete(r.before, kind)
	r.mu.Unlock()

	if once != nil {
		once()
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	n := r.counts[kind]
	r.counts[kind]++

	if r.killedWave > 0 && nettedWave[kind] > r.killedWave {
		return true
	}

	if from, ok := r.kill[kind]; ok && n >= from {
		if r.killedWave == 0 {
			r.killedWave = nettedWave[kind]
		}

		return true
	}

	return false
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
	if r.enter(callCombined) {
		return nil, nil, errCrashed
	}

	defer r.record(callCombined, time.Now())

	if r.beforeCombined != nil {
		r.beforeCombined(tx)
	}

	if r.combinedErr != nil {
		if err := r.combinedErr(tx); err != nil {
			return nil, nil, err
		}
	}

	options := &utxostore.CreateOptions{}
	for _, opt := range opts {
		opt(options)
	}

	r.markSpend(options.IgnoreFlags)

	return r.Store.SpendAndCreate(ctx, tx, h, opts...)
}

func (r *nettedRecorder) markSpend(flags utxostore.IgnoreFlags) {
	if flags.ListSpend {
		return
	}

	r.mu.Lock()
	r.unmarked++
	r.mu.Unlock()
}

func (r *nettedRecorder) CreateUnfinished(ctx context.Context, tx *bt.Tx, h uint32, opts ...utxostore.CreateOption) (*meta.Data, error) {
	if r.enter(callCreate) {
		return nil, errCrashed
	}

	defer r.record(callCreate, time.Now())

	if r.failCreate != nil && *tx.TxIDChainHash() == *r.failCreate {
		return nil, errors.NewStorageError("injected create failure")
	}

	return r.Store.CreateUnfinished(ctx, tx, h, opts...)
}

func (r *nettedRecorder) WriteClaims(ctx context.Context, parents []*bt.Tx, claims [][]utxostore.PrefilledSpend, h uint32, ignoreLocked bool) []error {
	if r.enter(callClaims) {
		return killedAll(len(parents))
	}

	defer r.record(callClaims, time.Now())

	if r.beforeClaims != nil {
		r.beforeClaims(ctx, parents, claims, h, ignoreLocked)
	}

	return r.Store.WriteClaims(ctx, parents, claims, h, ignoreLocked)
}

// refusedByFinished is a spend of output 0 of parent refused because winner, a finished record,
// spent it first.
func refusedByFinished(parent, winner *bt.Tx) []*utxostore.Spend {
	return []*utxostore.Spend{{
		TxID: parent.TxIDChainHash(), Vout: 0, ConflictingTxID: winner.TxIDChainHash(),
		Err: errors.NewUtxoSpentError(*parent.TxIDChainHash(), 0, chainhash.Hash{}, spend.NewSpendingData(winner.TxIDChainHash(), 0)),
	}}
}

func (r *nettedRecorder) ReportUncheckedReleases(txids []chainhash.Hash) {
	r.mu.Lock()
	r.unchecked = append(r.unchecked, txids...)
	r.mu.Unlock()

	r.Store.ReportUncheckedReleases(txids)
}

func (r *nettedRecorder) ReleaseUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, h uint32) (bool, error) {
	if r.releaseErr != nil {
		if err := r.releaseErr(txid); err != nil {
			return false, err
		}
	}

	return r.Store.ReleaseUnfinished(ctx, tx, txid, h)
}

func (r *nettedRecorder) UnfinishedRecordFits(tx *bt.Tx) bool {
	if r.unfitting != nil && tx.TxIDChainHash().IsEqual(r.unfitting) {
		return false
	}

	return r.Store.UnfinishedRecordFits(tx)
}

func (r *nettedRecorder) FinishFoundUnfinished(ctx context.Context, tx *bt.Tx, txid chainhash.Hash) error {
	if r.enter(callFinishSeen) {
		return errCrashed
	}

	defer r.record(callFinishSeen, time.Now())

	return r.Store.FinishFoundUnfinished(ctx, tx, txid)
}

func (r *nettedRecorder) ReverseMissing(ctx context.Context, tx *bt.Tx, txid chainhash.Hash, h uint32) (bool, error) {
	if r.beforeReverse != nil {
		r.beforeReverse(ctx, txid)
	}

	return r.Store.ReverseMissing(ctx, tx, txid, h)
}

func (r *nettedRecorder) SpendInputs(ctx context.Context, tx *bt.Tx, h uint32, lanePos uint64, inputs []bool, flags utxostore.IgnoreFlags) ([]*utxostore.Spend, error) {
	if r.enter(callSpend) {
		return nil, errCrashed
	}

	defer r.record(callSpend, time.Now())

	r.markSpend(flags)

	if r.failSpend != nil && *tx.TxIDChainHash() == *r.failSpend {
		if r.failErr != nil {
			return nil, r.failErr
		}

		// A refusal that holds for every writer: each input it spends is spent by a transaction whose
		// record is finished. The output's own transaction, a finished record, stands in for it.
		all, err := utxostore.GetSpends(tx)
		if err != nil {
			return nil, err
		}

		var refused []*utxostore.Spend

		for vin, sp := range all {
			if inputs[vin] {
				sp.ConflictingTxID = sp.TxID
				sp.Err = errors.NewUtxoSpentError(*sp.TxID, sp.Vout, *sp.UTXOHash, spend.NewSpendingData(sp.TxID, 0))
				refused = append(refused, sp)
			}
		}

		return refused, errors.NewUtxoError("injected refusal")
	}

	return r.Store.SpendInputs(ctx, tx, h, lanePos, inputs, flags)
}

func (r *nettedRecorder) FinishUnfinished(ctx context.Context, txids []chainhash.Hash) []error {
	if r.finishOnly != nil {
		var some []chainhash.Hash

		for _, id := range txids {
			if r.finishOnly(id) {
				some = append(some, id)
			}
		}

		r.Store.FinishUnfinished(ctx, some)
		r.kill = map[string]int{callFinish: 0}
		r.finishOnly = nil
	}

	if r.enter(callFinish) {
		return killedAll(len(txids))
	}

	defer r.record(callFinish, time.Now())

	return r.Store.FinishUnfinished(ctx, txids)
}

func (r *nettedRecorder) BurnLanePositions(caller utxostore.Caller, reason string, n int) {
	r.mu.Lock()
	if r.burned == nil {
		r.burned = map[string]int{}
	}

	r.burned[reason] += n
	r.mu.Unlock()

	r.Store.BurnLanePositions(caller, reason, n)
}

func killedAll(n int) []error {
	errs := make([]error, n)
	for k := range errs {
		errs[k] = errCrashed
	}

	return errs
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

		require.Equal(t, len(netted.Txs)-7, rec.count(callCreate), "every transaction with a parent in the list is created unfinished")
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
			require.Equal(t, 1, rec.count(callFinish))
			require.Zero(t, rec.unmarked, "a spend of the list went out unmarked, so its rollback could reverse a finished record's spend")

			noOutputs := w.Txs[len(w.Txs)-1].Clone()
			noOutputs.Outputs = nil
			require.True(t, store.UnfinishedRecordFits(w.Txs[len(w.Txs)-1]))
			require.False(t, store.UnfinishedRecordFits(noOutputs), "a transaction with no outputs is written unfinished")

			requireWavesInOrder(t, rec.calls)

			for _, i := range []int{0, len(w.Txs) / 2, len(w.Txs) - 1} {
				raw := readRaw(t, client, store, w.Txs[i].TxIDChainHash())
				require.True(t, raw.Exists, "tx %d", i)
				require.False(t, raw.Creating, "tx %d is still unfinished", i)
			}

			for _, i := range []int{0, len(w.Txs) / 2, len(w.Txs) - 1 - shape.width} {
				requireSpender(t, store, w.Txs[i], 0, w.Txs[i+shape.width], 0)
			}
		})
	}

	// The server can refuse a record the store's own size check passed. An unfinished create then fails,
	// and is never rebuilt as a finished external record before its spends land.
	t.Run("an unfinished create the server refuses as too big fails and writes nothing", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		tx := nettedSpendOutput(t, nettedOutside(t, 0x7d100730), 0)

		var refused atomic.Bool

		store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			if !refused.Swap(true) {
				for _, record := range records {
					record.BatchRec().Err = &aerospike.AerospikeError{ResultCode: types.RECORD_TOO_BIG}
				}

				return nil
			}

			return client.BatchOperate(policy, records)
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })

		_, err := store.CreateUnfinished(ctx, tx, 1500)
		require.True(t, errors.Is(err, errors.ErrProcessing), "%v", err)
		require.True(t, refused.Load(), "the create went through the refusal")
		require.False(t, readRaw(t, client, store, tx.TxIDChainHash()).Exists)
	})

	t.Run("an unfinished record is flagged to the metadata reads and missing to a spend, the parent-output read and the reload", func(t *testing.T) {
		_, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1400

		w := tests.BuildMultiWorkload(t, 0x46, 2, 2)
		w.StoreRoots(t, store, height-1)

		first, second := w.Txs[0], w.Txs[2]

		_, _, err := store.SpendAndCreate(ctx, first, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)

		_, err = store.CreateUnfinished(ctx, second, height)
		require.NoError(t, err)

		// The subtree pre-check's two reads, one by one and batched, return the creating flag.
		requireCreating := func(want bool) {
			t.Helper()

			var md meta.Data
			require.NoError(t, store.GetMeta(ctx, second.TxIDChainHash(), &md))
			require.Equal(t, want, md.Creating, "GetMeta")

			batch := []*utxostore.UnresolvedMetaData{{Hash: *second.TxIDChainHash(), Fields: []fields.FieldName{fields.Creating, fields.Fee}}}
			require.NoError(t, store.BatchDecorate(ctx, batch, fields.Creating, fields.Fee))
			require.NoError(t, batch[0].Err)
			require.NotNil(t, batch[0].Data)
			require.Equal(t, want, batch[0].Data.Creating, "BatchDecorate")

			// A read with the default fields brings the inpoints a cache stores, so the flag too.
			batch = []*utxostore.UnresolvedMetaData{{Hash: *second.TxIDChainHash()}}
			require.NoError(t, store.BatchDecorate(ctx, batch))
			require.NoError(t, batch[0].Err)
			require.NotNil(t, batch[0].Data)
			require.Equal(t, want, batch[0].Data.Creating, "BatchDecorate with the default fields")
		}

		requireCreating(true)

		// An unspent output of it answers not found to a spend lookup.
		unspentResp, err := store.GetSpend(ctx, &utxostore.Spend{TxID: second.TxIDChainHash(), Vout: 0})
		require.NoError(t, err)
		require.Equal(t, int(utxostore.Status_NOT_FOUND), unspentResp.Status)

		// Read through the meta cache, it is stored only once finished, whichever field list the read
		// names. Each read gets a cache of its own.
		cacheReads := map[string]func(*txmetacache.TxMetaCache) error{
			"the call's fields": func(c *txmetacache.TxMetaCache) error {
				return c.BatchDecorate(ctx, []*utxostore.UnresolvedMetaData{{Hash: *second.TxIDChainHash()}}, fields.Fee, fields.TxInpoints)
			},
			"the item's fields": func(c *txmetacache.TxMetaCache) error {
				return c.BatchDecorate(ctx, []*utxostore.UnresolvedMetaData{{Hash: *second.TxIDChainHash(), Fields: []fields.FieldName{fields.Fee, fields.TxInpoints}}})
			},
			"GetMeta": func(c *txmetacache.TxMetaCache) error {
				return c.GetMeta(ctx, second.TxIDChainHash(), &meta.Data{})
			},
		}

		requireCachedThrough := func(want bool) {
			t.Helper()

			for name, read := range cacheReads {
				cached, err := txmetacache.NewTxMetaCache(ctx, test.CreateBaseTestSettings(t), ulogger.TestLogger{}, store, txmetacache.Unallocated)
				require.NoError(t, err)

				c := cached.(*txmetacache.TxMetaCache)
				require.NoError(t, read(c), name)

				_, found := c.GetMetaCached(ctx, *second.TxIDChainHash())
				require.Equal(t, want, found, "read with %s", name)
			}
		}

		requireCachedThrough(false)

		// A spend refuses it whatever the caller's flags.
		child := nettedSpendOutput(t, second, 0)
		_, _, err = store.SpendAndCreate(ctx, child, height, utxostore.WithIgnoreLocked(true))
		require.Error(t, err)
		require.True(t, errors.Is(err, errors.ErrTxCreating), "got %v", err)

		// The parent-output read answers not found.
		answers, err := store.ParentOutputsForValidation(ctx, []utxostore.Outpoint{{TxID: *second.TxIDChainHash(), Vout: 0}})
		require.NoError(t, err)
		require.NoError(t, answers[0].Err)
		require.Equal(t, utxostore.ParentOutputTxNotFound, answers[0].Status)

		// A spend of it whose parent is missing is not blessed by its unfinished record.
		spends, err := store.Spend(ctx, second, height, utxostore.IgnoreFlags{IgnoreLocked: true})
		require.Error(t, err)

		missing := *w.Txs[1].TxIDChainHash()
		blessed := true

		for _, sp := range spends {
			if sp != nil && *sp.TxID == missing {
				blessed = sp.Err == nil
			}
		}

		require.False(t, blessed, "the missing parent's spend was blessed: %v", err)

		// The unmined reload leaves it out.
		require.True(t, unminedSkips(t, ctx, store, second.TxIDChainHash()), "the reload yielded the unfinished record")

		require.Nil(t, store.FinishUnfinished(ctx, []chainhash.Hash{*second.TxIDChainHash()})[0])

		answers, err = store.ParentOutputsForValidation(ctx, []utxostore.Outpoint{{TxID: *second.TxIDChainHash(), Vout: 0}})
		require.NoError(t, err)
		require.NoError(t, answers[0].Err)
		require.NotEqual(t, utxostore.ParentOutputTxNotFound, answers[0].Status)
		require.False(t, unminedSkips(t, ctx, store, second.TxIDChainHash()), "the reload left out the finished record")
		requireCreating(false)
		requireCachedThrough(true)
	})

	t.Run("a found record keeps a claim whose spender is created after it is read", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1500

		w := tests.BuildMultiWorkload(t, 0x47, 1, 1)
		w.StoreRoots(t, store, height-1)

		parent := w.Txs[0]
		later := nettedSpendOutput(t, parent, 1)

		_, err := store.CreateUnfinished(ctx, parent, height)
		require.NoError(t, err)

		// A claim whose spender's input does not match the output writes nothing, as a spend refuses it.
		wrong := chainhash.Hash{0x4c}
		errs := store.WriteClaims(ctx, []*bt.Tx{parent}, [][]utxostore.PrefilledSpend{{
			{Vout: 1, SpendingData: spend.NewSpendingData(later.TxIDChainHash(), 0), SpenderLanePosition: lane.None, UTXOHash: &wrong},
		}}, height, false)
		require.True(t, errors.Is(errs[0], errors.ErrUtxoHashMismatch), "got %v", errs[0])
		requireUnspent(t, store, parent, 1)

		right, err := util.UTXOHashFromInput(later.Inputs[0])
		require.NoError(t, err)

		errs = store.WriteClaims(ctx, []*bt.Tx{parent}, [][]utxostore.PrefilledSpend{{
			{Vout: 1, SpendingData: spend.NewSpendingData(later.TxIDChainHash(), 0), SpenderLanePosition: lane.None, UTXOHash: right},
		}}, height, false)
		require.NoError(t, errs[0])

		// A retry of a claim that landed writes nothing: the output no longer holds its bare entry.
		errs = store.WriteClaims(ctx, []*bt.Tx{parent}, [][]utxostore.PrefilledSpend{{
			{Vout: 1, SpendingData: spend.NewSpendingData(later.TxIDChainHash(), 0), SpenderLanePosition: lane.None},
		}}, height, false)
		require.True(t, errors.Is(errs[0], errors.ErrTxExists), "got %v", errs[0])
		require.Equal(t, 1, readRaw(t, client, store, parent.TxIDChainHash()).SpentUtxos)

		// The repeat of the parent finishes it while its claimant has no record yet.
		_, _, err = store.SpendAndCreate(ctx, parent, height, utxostore.WithIgnoreLocked(true))
		require.True(t, errors.Is(err, errors.ErrTxExists), "got %v", err)

		md, err := store.Get(ctx, parent.TxIDChainHash(), fields.Creating)
		require.NoError(t, err)
		require.False(t, md.Creating)
		requireSpender(t, store, parent, 1, later, 0)

		// The claimant's own write then finds its spend in place.
		_, _, err = store.SpendAndCreate(ctx, later, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)
		requireSpender(t, store, parent, 1, later, 0)

		// A claim write on a finished record writes nothing.
		errs = store.WriteClaims(ctx, []*bt.Tx{parent}, [][]utxostore.PrefilledSpend{{
			{Vout: 0, SpendingData: spend.NewSpendingData(later.TxIDChainHash(), 1), SpenderLanePosition: lane.None},
		}}, height, false)
		require.True(t, errors.Is(errs[0], errors.ErrTxExists), "got %v", errs[0])
		requireUnspent(t, store, parent, 0)
	})

	// Lists that overlap on a record created again can both claim on it, each its own outputs.
	t.Run("a second claim write keeps the first one's spend heights and lane positions", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1500

		w := tests.BuildMultiWorkload(t, 0x07, 1, 1)
		w.StoreRoots(t, store, height-1)

		parent := w.Txs[0]
		first, second := nettedSpendOutput(t, parent, 1), nettedSpendOutput(t, parent, 0)
		firstLane, secondLane := lane.Pack(1, 7), lane.Pack(2, 9)

		_, err := store.CreateUnfinished(ctx, parent, height)
		require.NoError(t, err)

		errs := store.WriteClaims(ctx, []*bt.Tx{parent}, [][]utxostore.PrefilledSpend{{
			{Vout: 1, SpendingData: spend.NewSpendingData(first.TxIDChainHash(), 0), SpenderLanePosition: firstLane},
		}}, height, false)
		require.NoError(t, errs[0])

		errs = store.WriteClaims(ctx, []*bt.Tx{parent}, [][]utxostore.PrefilledSpend{{
			{Vout: 0, SpendingData: spend.NewSpendingData(second.TxIDChainHash(), 0), SpenderLanePosition: secondLane},
		}}, height+1, false)
		require.NoError(t, errs[0])

		raw := readRaw(t, client, store, parent.TxIDChainHash())
		require.GreaterOrEqual(t, len(raw.SpendHeights), 8)
		require.GreaterOrEqual(t, len(raw.LaneSlots), 16)
		require.Equal(t, uint32(height+1), binary.LittleEndian.Uint32(raw.SpendHeights[0:]))
		require.Equal(t, uint32(height), binary.LittleEndian.Uint32(raw.SpendHeights[4:]), "the first claim's height was overwritten")
		require.Equal(t, secondLane, binary.LittleEndian.Uint64(raw.LaneSlots[0:]))
		require.Equal(t, firstLane, binary.LittleEndian.Uint64(raw.LaneSlots[8:]), "the first claim's lane position was overwritten")
	})

	t.Run("a found record a release deletes before its finish has the repeat's spends given back", func(t *testing.T) {
		client, store := newNettedStore(t)

		// The caller ends at the same moment, and the give-back still runs.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		const height = 1500

		x := nettedOutside(t, 0x7e000100)
		_, _, err := store.SpendAndCreate(ctx, x, height-1, utxostore.WithCreateOnly())
		require.NoError(t, err)

		tx := nettedSpendOutput(t, x, 0)
		tx.LockTime = 0x7e000101

		_, err = store.CreateUnfinished(ctx, tx, height)
		require.NoError(t, err)

		// The repeat spends x:0 and finds T's record, which a release deletes before the finish.
		rec := newNettedRecorder(store)
		rec.before = map[string]func(){callFinishSeen: func() {
			key, keyErr := aerospike.NewKey(store.GetNamespace(), store.GetName(), tx.TxIDChainHash()[:])
			require.NoError(t, keyErr)

			_, delErr := client.Delete(nil, key)
			require.Nil(t, delErr)

			cancel()
		}}

		_, spends, err := utxostore.SequentialSpendAndCreate(ctx, ulogger.TestLogger{}, rec, tx, height, false, utxostore.WithIgnoreLocked(true))
		require.True(t, errors.Is(err, errors.ErrProcessing), "got %v", err)
		require.Nil(t, spends, "spends given back are not returned as live")
		requireUnspent(t, store, x, 0)
	})

	// The pruner's creating sweep clears a record with no attempt token by a finalize with none, and the
	// mark on the longest chain settles such records first. Neither opens a list's unfinished record.
	t.Run("a failed outside spend leaves the transaction and its descendants unfinished for the fallback", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1600

		w := tests.BuildMultiWorkload(t, 0x48, 4, 3)
		w.StoreRoots(t, store, height-1)

		rec := newNettedRecorder(store)
		rec.failSpend = w.Txs[3].TxIDChainHash() // second level, first chain

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(64), w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)

		require.Equal(t, utxostore.MultiTxFailed, results[3].Status)
		require.Equal(t, utxostore.MultiTxParentFailed, results[6].Status)
		require.Equal(t, utxostore.MultiTxParentFailed, results[9].Status)
		require.Equal(t, utxostore.MultiTxCreated, results[4].Status, "an unrelated chain is written: %v", results[4].Err)

		for _, i := range []int{3, 6, 9} {
			require.True(t, readRaw(t, client, store, w.Txs[i].TxIDChainHash()).Creating, "tx %d", i)
		}

		// The caller's fallback spends the same inputs again, level by level, which finishes each record.
		for _, i := range []int{3, 6, 9} {
			_, _, err := store.SpendAndCreate(ctx, w.Txs[i], height, utxostore.WithIgnoreLocked(true))
			require.True(t, err == nil || errors.Is(err, errors.ErrTxExists), "tx %d: %v", i, err)
			require.False(t, readRaw(t, client, store, w.Txs[i].TxIDChainHash()).Creating, "tx %d", i)
		}

		requireSpender(t, store, w.Txs[0], 0, w.Txs[3], 0)
		requireSpender(t, store, w.Txs[6], 0, w.Txs[9], 0)
	})

	for k, tc := range []struct {
		name    string
		deleted bool // the record is deleted, as a release does, between A's spends and its finish
	}{
		{name: "a record a settle marks before its level-by-level finish is not reported created"},
		{name: "a record deleted before its level-by-level finish is checked for a release once", deleted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			const height = 1660

			lock := uint32(0x7d000000) + uint32(k)*0x10 //nolint:gosec // two rows

			o1, o2 := nettedOutside(t, lock), nettedOutside(t, lock+1)
			for _, tx := range []*bt.Tx{o1, o2} {
				_, _, err := store.SpendAndCreate(ctx, tx, height-1, utxostore.WithCreateOnly())
				require.NoError(t, err)
			}

			r1, r2 := nettedSpendOutput(t, o1, 0), nettedSpendOutput(t, o2, 0)
			r1.LockTime, r2.LockTime = lock+2, lock+3
			a, b := nettedSpendOutput(t, r1, 0), nettedSpendOutput(t, r2, 0)
			a.LockTime, b.LockTime = lock+4, lock+5

			// B's record already exists, so the list is written level by level.
			for _, tx := range []*bt.Tx{r2, b} {
				_, _, err := store.SpendAndCreate(ctx, tx, height)
				require.NoError(t, err)
			}

			rec := newNettedRecorder(store)
			widths := utxostore.UniformSpendAndCreateMultiWidths(64)

			var reverses atomic.Int32

			listCtx, cancelList := context.WithCancel(ctx)
			defer cancelList()

			if tc.deleted {
				// The caller cancels during the check of A, so it fails and is reported; a second check,
				// before the list returns, would wait out the bound and be reported again.
				widths.CallBound = time.Second
				rec.before = map[string]func(){callFinish: func() { require.NoError(t, store.Delete(ctx, a.TxIDChainHash())) }}
				rec.beforeReverse = func(ctx context.Context, txid chainhash.Hash) {
					if txid.IsEqual(a.TxIDChainHash()) {
						reverses.Add(1)
						cancelList()
						<-ctx.Done()
					}
				}
			} else {
				rec.beforeCombined = func(tx *bt.Tx) {
					if !tx.TxIDChainHash().IsEqual(a.TxIDChainHash()) {
						return
					}

					// A concurrent validator of A marks it conflicting and stops before its give-back.
					store.SetSettleAfterStepForTest(func(int) bool { return true })
					_, err := utxostore.SettleRefusedUnfinished(ctx, store, a, height)
					require.Error(t, err)
					store.SetSettleAfterStepForTest(nil)
				}
			}

			results, err := utxostore.DefaultSpendAndCreateMulti(listCtx, rec, widths, []*bt.Tx{r1, a, r2, b}, height, utxostore.WithIgnoreLocked(true))

			if tc.deleted {
				require.Equal(t, int32(1), reverses.Load(), "A was checked for a release more than once")
				require.Equal(t, []chainhash.Hash{*a.TxIDChainHash()}, rec.unchecked)

				return
			}

			require.NoError(t, err)
			require.Equal(t, utxostore.MultiTxFailed, results[1].Status, "%v", results[1].Err)
			require.True(t, errors.Is(results[1].Err, errors.ErrTxConflicting), "a conflicting record is answered by the fallback: %v", results[1].Err)
			require.True(t, readRaw(t, client, store, a.TxIDChainHash()).Creating)
		})
	}

	t.Run("a spend that fails without a refusal leaves the records unfinished for the fallback", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1650

		w := tests.BuildMultiWorkload(t, 0x49, 4, 3)
		w.StoreRoots(t, store, height-1)

		rec := newNettedRecorder(store)
		rec.failSpend = w.Txs[3].TxIDChainHash()
		rec.failErr = errors.NewStorageError("injected timeout")
		rec.failCreate = w.Txs[7].TxIDChainHash() // third level, second chain

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(64), w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)

		require.Equal(t, utxostore.MultiTxFailed, results[3].Status)

		// A chained create that failed writes no claim, and neither does its child on it.
		require.Equal(t, utxostore.MultiTxFailed, results[7].Status)
		require.Equal(t, utxostore.MultiTxParentFailed, results[10].Status)
		require.False(t, readRaw(t, client, store, w.Txs[7].TxIDChainHash()).Exists)
		requireUnspent(t, store, w.Txs[4], 0)

		for _, i := range []int{3, 6, 9} {
			require.True(t, readRaw(t, client, store, w.Txs[i].TxIDChainHash()).Creating, "tx %d was not left unfinished", i)
		}

		requireEveryClaimBacked(t, client, store, w)

		// The fallback writes every transaction not written, level by level: tx 9 spends tx 7 too.
		for _, i := range []int{3, 6, 7, 9, 10} {
			_, _, err := store.SpendAndCreate(ctx, w.Txs[i], height, utxostore.WithIgnoreLocked(true))
			if err != nil {
				require.True(t, errors.Is(err, errors.ErrTxExists), "tx %d: %v", i, err)
			}

			require.False(t, readRaw(t, client, store, w.Txs[i].TxIDChainHash()).Creating, "tx %d", i)
		}

		requireSpender(t, store, w.Txs[0], 0, w.Txs[3], 0)
		requireSpender(t, store, w.Txs[6], 0, w.Txs[9], 0)
	})

	for _, tc := range []struct {
		name     string
		seed     byte
		finished bool
		// validator: the record is settled by the validator's conflicting create, not after a repeat.
		validator bool
	}{
		{"a double spend by a finished transaction leaves the records, and the repeat's fallback settles them as conflicting", 0x4c, true, false},
		{"a double spend by a transaction still being validated leaves the records for the fallback", 0x4d, false, false},
		{"a double spend by a finished transaction lets the validator settle the record as conflicting", 0x50, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			const height = 1680

			w := deepWorkload(t, tc.seed, 3, 1)
			w.StoreRoots(t, store, height-1)
			root, parent, child := w.Txs[0], w.Txs[1], w.Txs[2]
			other := nettedSpendOutput(t, root, 0)

			// Another transaction spends the root's output the parent spends, just before it does.
			rec := newNettedRecorder(store)
			rec.before = map[string]func(){callSpend: func() {
				if tc.finished {
					_, _, err := store.SpendAndCreate(ctx, other, height, utxostore.WithIgnoreLocked(true))
					require.NoError(t, err)

					return
				}

				_, err := store.Spend(ctx, other, height, utxostore.IgnoreFlags{IgnoreLocked: true})
				require.NoError(t, err)
			}}

			_, _ = utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(8), w.Txs, height, utxostore.WithIgnoreLocked(true))

			require.True(t, readRaw(t, client, store, parent.TxIDChainHash()).Creating)
			require.True(t, readRaw(t, client, store, child.TxIDChainHash()).Creating)

			if !tc.finished {
				// Its validation rolls back, so the repeat spends the output.
				otherSpends, err := utxostore.GetSpends(other)
				require.NoError(t, err)
				require.NoError(t, store.Unspend(ctx, otherSpends))
			}

			if tc.validator {
				// The validator's route: the parent's spend is refused, so its record is settled as
				// conflicting, and then the child's, refused by a conflicting parent.
				_, err := store.Spend(ctx, parent, height, utxostore.IgnoreFlags{IgnoreLocked: true})
				require.Error(t, err)

				requireSettles(t, client, store, parent, height)
				requireSpender(t, store, root, 0, other, 0)

				_, err = store.Spend(ctx, child, height, utxostore.IgnoreFlags{IgnoreLocked: true})
				require.Error(t, err)

				requireSettles(t, client, store, child, height)
				requireUnspent(t, store, parent, 0)

				return
			}

			// The block's repeat, as one list of what is still missing.
			results, err := store.SpendAndCreateMulti(ctx, []*bt.Tx{parent, child}, height, utxostore.WithIgnoreLocked(true))
			require.NoError(t, err)

			if !tc.finished {
				// The repeat finds both records and finishes them.
				for i, r := range results {
					require.Equal(t, utxostore.MultiTxExisted, r.Status, "tx %d: %v", i, r.Err)
				}

				require.False(t, readRaw(t, client, store, parent.TxIDChainHash()).Creating)
				require.False(t, readRaw(t, client, store, child.TxIDChainHash()).Creating)

				requireSpender(t, store, root, 0, parent, 0)

				return
			}

			// The refusal holds, so the repeat leaves both records, and its fallback settles them.
			require.NotEqual(t, utxostore.MultiTxExisted, results[0].Status)
			require.True(t, readRaw(t, client, store, parent.TxIDChainHash()).Creating)
			require.True(t, readRaw(t, client, store, child.TxIDChainHash()).Creating)

			requireSettles(t, client, store, parent, height)
			requireSettles(t, client, store, child, height)
			requireSpender(t, store, root, 0, other, 0)
			requireUnspent(t, store, parent, 0)
		})
	}
}

func TestNettedListWriteRaces(t *testing.T) {
	t.Run("a settle before the list writes a claim leaves the claim with the conflicting record", func(t *testing.T) {
		_, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1695

		w := deepWorkload(t, 0x57, 3, 1)
		w.StoreRoots(t, store, height-1)
		parent, child := w.Txs[1], w.Txs[2]

		// Another block's validator settles the child before this list writes the child's claim on
		// its parent. The finish refuses the child, but the claim stays: an open race (PR body, Limits).
		rec := newNettedRecorder(store)
		rec.before = map[string]func(){callClaims: func() {
			settled, err := utxostore.SettleRefusedUnfinished(ctx, store, child, height)
			require.NoError(t, err)
			require.True(t, settled)
		}}

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(8), w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)
		require.Equal(t, utxostore.MultiTxCreated, results[1].Status, "%v", results[1].Err)
		require.Equal(t, utxostore.MultiTxFailed, results[2].Status)
		require.True(t, errors.Is(results[2].Err, errors.ErrTxConflicting), "%v", results[2].Err)
		requireSpender(t, store, parent, 0, child, 0)
	})

	t.Run("a root refused by a conflicting parent leaves its descendants unfinished, and the fallback settles them", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1690

		w := deepWorkload(t, 0x56, 3, 1)
		w.StoreRoots(t, store, height-1)

		_, _, err := store.SetConflicting(ctx, []chainhash.Hash{*w.Roots[0].TxIDChainHash()}, true)
		require.NoError(t, err)

		results, err := store.SpendAndCreateMulti(ctx, w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)

		// The root has no record, and the validator creates it conflicting. Its descendants' unfinished
		// records are refused by a conflicting parent, so the validator settles them.
		require.Equal(t, utxostore.MultiTxFailed, results[0].Status)
		require.False(t, readRaw(t, client, store, w.Txs[0].TxIDChainHash()).Exists)
		requireUnspent(t, store, w.Roots[0], 0)

		_, err = store.Create(ctx, w.Txs[0], height, utxostore.WithConflicting(true))
		require.NoError(t, err)

		for i, tx := range w.Txs[1:] {
			require.Equal(t, utxostore.MultiTxParentFailed, results[i+1].Status, "tx %d", i+1)
			requireSettles(t, client, store, tx, height)
		}
	})

	t.Run("a conflicting parent, or a locked one unless the list ignores locks, refuses a later child claim", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()
		const height = 1750

		w := deepWorkload(t, 0x35, 3, 1)
		w.StoreRoots(t, store, height-1)
		root, parent, child := w.Txs[0], w.Txs[1], w.Txs[2]

		_, _, err := store.SpendAndCreate(ctx, root, height)
		require.NoError(t, err)
		_, err = store.CreateUnfinished(ctx, parent, height)
		require.NoError(t, err)
		_, err = store.CreateUnfinished(ctx, child, height)
		require.NoError(t, err)

		claim := [][]utxostore.PrefilledSpend{{
			{Vout: 0, SpendingData: spend.NewSpendingData(child.TxIDChainHash(), 0), SpenderLanePosition: lane.None},
		}}

		// A spend refuses a locked parent unless it ignores locks, and so does a claim.
		require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, true))

		errs := store.WriteClaims(ctx, []*bt.Tx{parent}, claim, height, false)
		require.True(t, errors.Is(errs[0], errors.ErrTxExists), "got %v", errs[0])
		require.Zero(t, readRaw(t, client, store, parent.TxIDChainHash()).SpentUtxos)

		_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, true)
		require.NoError(t, err)

		errs = store.WriteClaims(ctx, []*bt.Tx{parent}, claim, height, true)
		require.True(t, errors.Is(errs[0], errors.ErrTxExists), "got %v", errs[0])
		require.Zero(t, readRaw(t, client, store, parent.TxIDChainHash()).SpentUtxos)
	})

	t.Run("a claim written before the conflict mark is found by SetConflicting", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()
		const height = 1760

		w := deepWorkload(t, 0x3e, 3, 1)
		w.StoreRoots(t, store, height-1)
		root, parent, child := w.Txs[0], w.Txs[1], w.Txs[2]

		_, _, err := store.SpendAndCreate(ctx, root, height)
		require.NoError(t, err)
		_, err = store.CreateUnfinished(ctx, parent, height)
		require.NoError(t, err)
		_, err = store.CreateUnfinished(ctx, child, height)
		require.NoError(t, err)

		// A list that ignores locks claims a locked parent, as its spend would.
		require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, true))

		errs := store.WriteClaims(ctx, []*bt.Tx{parent}, [][]utxostore.PrefilledSpend{{
			{Vout: 0, SpendingData: spend.NewSpendingData(child.TxIDChainHash(), 0), SpenderLanePosition: lane.None},
		}}, height, true)
		require.NoError(t, errs[0])
		require.Equal(t, 1, readRaw(t, client, store, parent.TxIDChainHash()).SpentUtxos)
		require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, false))

		resp, err := store.GetSpend(ctx, &utxostore.Spend{TxID: parent.TxIDChainHash(), Vout: 0})
		require.NoError(t, err)
		require.Equal(t, int(utxostore.Status_SPENT), resp.Status)
		require.Equal(t, *child.TxIDChainHash(), *resp.SpendingData.TxID)

		_, spenders, err := store.SetConflicting(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, true)
		require.NoError(t, err)
		require.Contains(t, spenders, *child.TxIDChainHash())
	})

	for _, tc := range []struct {
		name         string
		seed         byte
		ignoreLocked bool
	}{
		{"a list that ignores locks claims a parent locked before its claims", 0x4a, true},
		{"a list that does not ignore locks leaves a parent locked before its claims unclaimed", 0x4b, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()
			const height = 1770

			w := deepWorkload(t, tc.seed, 3, 1)
			w.StoreRoots(t, store, height-1)
			parent, child := w.Txs[1], w.Txs[2]

			rec := newNettedRecorder(store)
			rec.onCall = func(kind string) {
				if kind == callClaims {
					require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, true))
				}
			}

			opts := []utxostore.CreateOption{}
			if tc.ignoreLocked {
				opts = append(opts, utxostore.WithIgnoreLocked(true))
			}

			results, _ := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(8), w.Txs, height, opts...)
			require.Equal(t, 1, rec.count(callClaims))

			raw := readRaw(t, client, store, parent.TxIDChainHash())
			if tc.ignoreLocked {
				require.Equal(t, utxostore.MultiTxCreated, results[2].Status, "%v", results[2].Err)
				require.Equal(t, 1, raw.SpentUtxos)
				require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, false))
				requireSpender(t, store, parent, 0, child, 0)

				return
			}

			require.NotEqual(t, utxostore.MultiTxCreated, results[2].Status)
			require.Zero(t, raw.SpentUtxos)
		})
	}

	t.Run("an input without its previous script is refused before any claim", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1695

		w := deepWorkload(t, 0x53, 3, 1)
		w.StoreRoots(t, store, height-1)
		parent, child := w.Txs[1], w.Txs[2]
		child.Inputs[0].PreviousTxScript = nil

		results, _ := utxostore.DefaultSpendAndCreateMulti(ctx, store, utxostore.UniformSpendAndCreateMultiWidths(8), w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NotEqual(t, utxostore.MultiTxCreated, results[2].Status)
		require.Zero(t, readRaw(t, client, store, parent.TxIDChainHash()).SpentUtxos, "the output was claimed")
	})

	t.Run("a utxo hash mismatch leaves the records for a writer with the right previous outputs", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1696

		w := deepWorkload(t, 0x54, 3, 1)
		w.StoreRoots(t, store, height-1)
		root, parent := w.Txs[0], w.Txs[1]

		// This writer carries wrong satoshis for the parent's input, which the txid does not cover.
		right := parent.Inputs[0].PreviousTxSatoshis
		parent.Inputs[0].PreviousTxSatoshis++

		rec := newNettedRecorder(store)
		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(8), w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)
		require.NotEqual(t, utxostore.MultiTxCreated, results[1].Status)
		require.True(t, readRaw(t, client, store, parent.TxIDChainHash()).Creating)
		require.Zero(t, readRaw(t, client, store, root.TxIDChainHash()).SpentUtxos)

		// A writer with the right ones finishes the same record.
		parent.Inputs[0].PreviousTxSatoshis = right

		_, _, err = store.SpendAndCreate(ctx, parent, height, utxostore.WithIgnoreLocked(true))
		if err != nil {
			require.ErrorIs(t, err, errors.ErrTxExists)
		}

		require.False(t, readRaw(t, client, store, parent.TxIDChainHash()).Creating)
		requireSpender(t, store, root, 0, parent, 0)
	})

	// Without outpoint-only spends the give-back's hash mismatches, and the stored hash gives the spend back.
	for _, mode := range []struct {
		seed         byte
		outpointOnly bool
	}{{seed: 0x55, outpointOnly: true}, {seed: 0x58}} {
		t.Run("a settle gives back a spend an earlier writer made with other previous outputs, outpoint-only "+strconv.FormatBool(mode.outpointOnly), func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			store.SetOutpointOnlyForTest(mode.outpointOnly)

			const height = 1697

			w := deepWorkload(t, mode.seed, 1, 1)
			w.StoreRoots(t, store, height-1)
			root := w.Txs[0]
			_, _, err := store.SpendAndCreate(ctx, root, height)
			require.NoError(t, err)

			both := bt.NewTx()
			for vout := uint32(0); vout < 2; vout++ {
				require.NoError(t, both.FromUTXOs(&bt.UTXO{TxIDHash: root.TxIDChainHash(), Vout: vout, LockingScript: root.Outputs[vout].LockingScript, Satoshis: root.Outputs[vout].Satoshis}))
				both.Inputs[vout].UnlockingScript = tests.Tx.Inputs[0].UnlockingScript
			}
			require.NoError(t, both.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000_000_000))

			// The first writer spends input 0 with the right previous output; a finished transaction takes output 1.
			_, err = store.CreateUnfinished(ctx, both, height)
			require.NoError(t, err)
			_, err = store.SpendInputs(ctx, both, height, lane.None, []bool{true, false}, utxostore.IgnoreFlags{IgnoreLocked: true})
			require.NoError(t, err)
			winner := nettedSpendOutput(t, root, 1)
			_, _, err = store.SpendAndCreate(ctx, winner, height, utxostore.WithIgnoreLocked(true))
			require.NoError(t, err)

			// The validator's route carries other satoshis for input 0, and is refused on input 1.
			both.Inputs[0].PreviousTxSatoshis++

			settled, err := utxostore.SettleRefusedUnfinished(ctx, store, both, height)
			require.NoError(t, err)
			require.True(t, settled)
			require.False(t, readRaw(t, client, store, both.TxIDChainHash()).Creating)
			require.Equal(t, 1, readRaw(t, client, store, root.TxIDChainHash()).SpentUtxos, "only the winner's spend is left")
			requireSpender(t, store, root, 1, winner, 0)
		})
	}

	t.Run("a settle gives back only the record's own spends, and leaves another kind of create alone", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()
		const height = 1780

		// A parent whose child was finished in a finish wave cut short, and the parent was not.
		w := deepWorkload(t, 0x4e, 3, 1)
		w.StoreRoots(t, store, height-1)
		root, parent, child := w.Txs[0], w.Txs[1], w.Txs[2]

		_, _, err := store.SpendAndCreate(ctx, root, height)
		require.NoError(t, err)
		_, err = store.CreateUnfinished(ctx, parent, height)
		require.NoError(t, err)
		_, err = store.SpendInputs(ctx, parent, height, lane.None, []bool{true}, utxostore.IgnoreFlags{IgnoreLocked: true})
		require.NoError(t, err)
		_, err = store.CreateUnfinished(ctx, child, height)
		require.NoError(t, err)

		errs := store.WriteClaims(ctx, []*bt.Tx{parent}, [][]utxostore.PrefilledSpend{{
			{Vout: 0, SpendingData: spend.NewSpendingData(child.TxIDChainHash(), 0), SpenderLanePosition: lane.None},
		}}, height, true)
		require.NoError(t, errs[0])
		require.NoError(t, store.FinishUnfinished(ctx, []chainhash.Hash{*child.TxIDChainHash()})[0])

		// The parent gives back its own input; the claim its finished child holds stays with the child.
		requireSettles(t, client, store, parent, height)
		requireUnspent(t, store, root, 0)
		requireSpender(t, store, parent, 0, child, 0)

		// A record holding the creating bin as an external create does is not one this write left.
		other := deepWorkload(t, 0x4f, 2, 1)
		other.StoreRoots(t, store, height-1)

		_, _, err = store.SpendAndCreate(ctx, other.Txs[0], height)
		require.NoError(t, err)
		_, _, err = store.SpendAndCreate(ctx, other.Txs[1], height)
		require.NoError(t, err)

		key, aErr := aerospike.NewKey(store.GetNamespace(), store.GetName(), other.Txs[1].TxIDChainHash()[:])
		require.NoError(t, aErr)
		require.NoError(t, client.PutBins(nil, key, aerospike.NewBin(fields.Creating.String(), true), aerospike.NewBin(fields.External.String(), true)))

		settled, err := utxostore.SettleRefusedUnfinished(ctx, store, other.Txs[1], height)
		require.True(t, errors.Is(err, errors.ErrTxCreating), "%v", err)
		require.False(t, settled)
		require.True(t, readRaw(t, client, store, other.Txs[1].TxIDChainHash()).Creating)
		requireSpender(t, store, other.Txs[0], 0, other.Txs[1], 0)

		md, err := store.Get(ctx, other.Txs[1].TxIDChainHash(), fields.Conflicting)
		require.NoError(t, err)
		require.False(t, md.Conflicting, "another kind of create was marked conflicting")

		released, err := utxostore.ReleaseRefusedUnfinished(ctx, store, other.Txs[1], height)
		require.True(t, errors.Is(err, errors.ErrTxCreating), "%v", err)
		require.False(t, released)

		// A duplicate's combined write answers that it exists, as on main, and leaves that create's bin.
		require.NoError(t, store.FinishFoundUnfinished(ctx, other.Txs[1], *other.Txs[1].TxIDChainHash()))

		// Marked when the finish ran and no longer marked at its read, the record is still that create's.
		require.NoError(t, client.PutBins(nil, key, aerospike.NewBin(fields.Conflicting.String(), true)))
		store.SetFoundFinishBeforeReadForTest(func() {
			store.SetFoundFinishBeforeReadForTest(nil)
			require.NoError(t, client.PutBins(nil, key, aerospike.NewBin(fields.Conflicting.String(), false)))
		})
		require.NoError(t, store.FinishFoundUnfinished(ctx, other.Txs[1], *other.Txs[1].TxIDChainHash()))

		// A duplicate's combined write reads the record first (the create-first roll-forward), and an
		// external record with no file cannot be read, so the write does not report it stored.
		_, _, err = store.SpendAndCreate(ctx, other.Txs[1], height)
		require.True(t, errors.Is(err, errors.ErrStorageError), "%v", err)
		require.False(t, errors.Is(err, errors.ErrTxExists), "%v", err)
		require.True(t, readRaw(t, client, store, other.Txs[1].TxIDChainHash()).Creating)

		// A spend lookup answers that record's unspent output as it is, not as not found.
		resp, err := store.GetSpend(ctx, &utxostore.Spend{TxID: other.Txs[1].TxIDChainHash(), Vout: 0})
		require.NoError(t, err)
		require.Equal(t, int(utxostore.Status_OK), resp.Status)

		// Nor is one such create already marks conflicting: its creating bin is its own completion marker.
		require.NoError(t, client.PutBins(nil, key, aerospike.NewBin(fields.Conflicting.String(), true)))

		settled, err = utxostore.SettleRefusedUnfinished(ctx, store, other.Txs[1], height)
		require.True(t, errors.Is(err, errors.ErrTxCreating), "%v", err)
		require.False(t, settled)
		require.True(t, readRaw(t, client, store, other.Txs[1].TxIDChainHash()).Creating)
		requireSpender(t, store, other.Txs[0], 0, other.Txs[1], 0)

	})

	t.Run("a parent another writer finished first refuses the claims, and the children spend it instead", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1800

		w := deepWorkload(t, 0x31, 3, 1)
		w.StoreRoots(t, store, height-1)

		parent, child := w.Txs[1], w.Txs[2]
		sibling := nettedSpendOutput(t, parent, 1)

		rec := newNettedRecorder(store)
		rec.onCall = func(kind string) {
			if kind == callClaims {
				require.Nil(t, store.FinishUnfinished(ctx, []chainhash.Hash{*parent.TxIDChainHash()})[0])
			}
		}

		list := append(append([]*bt.Tx{}, w.Txs...), sibling)

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(8), list, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)

		for i, r := range results {
			require.Equal(t, utxostore.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)
		}

		require.False(t, readRaw(t, client, store, parent.TxIDChainHash()).Creating)
		require.False(t, readRaw(t, client, store, child.TxIDChainHash()).Creating)
		requireSpender(t, store, parent, 0, child, 0)
		requireSpender(t, store, parent, 1, sibling, 0)
	})

	t.Run("a late spend another validator made first moves the slot to the child's record position", func(t *testing.T) {
		client, store := newNettedStore(t, func(s *settings.Settings) { s.UtxoStore.LaneMigration = settings.LaneMigrationShadow })
		ctx := context.Background()

		const height = 1850

		w := deepWorkload(t, 0x3c, 3, 1)
		w.StoreRoots(t, store, height-1)

		parent, child := w.Txs[1], w.Txs[2]
		pod9 := lane.Pack(13, 0x3c)

		store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(202, 0x3c0), lane.Pack(202, 0x3c1), lane.Pack(202, 0x3c2)))
		t.Cleanup(func() { store.SetLanePositionSource(nil) })

		// Another writer finishes the parent, and another validator spends the child's input at its
		// own position, before the claims: the claim is refused and the child's spend is a repeat.
		rec := newNettedRecorder(store)
		rec.onCall = func(kind string) {
			if kind == callClaims {
				require.Nil(t, store.FinishUnfinished(ctx, []chainhash.Hash{*parent.TxIDChainHash()})[0])

				_, err := store.SpendInputsWithLanePosition(ctx, child, height, pod9, 0)
				require.NoError(t, err)
			}
		}

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(8), w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)

		for i, r := range results {
			require.Equal(t, utxostore.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)
		}

		own := results[2].Meta.LanePosition
		require.NotEqual(t, pod9, own)

		v, ok := recordBin(t, client, store, parent, 0, fields.SpendingLanePositions)
		require.True(t, ok)
		require.Equal(t, own, slotLanes(t, v)[0], "the raced slot follows the child's record position")
	})

	t.Run("a transaction too big for one record is written after the waves", func(t *testing.T) {
		client, store := newNettedStore(t, func(s *settings.Settings) { s.UtxoStore.UtxoBatchSize = 2 })
		ctx := context.Background()

		const height = 1900

		w := deepWorkload(t, 0x32, 1, 1)
		w.StoreRoots(t, store, height-1)

		root := w.Txs[0]
		big := bt.NewTx()
		require.NoError(t, big.FromUTXOs(&bt.UTXO{TxIDHash: root.TxIDChainHash(), Vout: 0, LockingScript: root.Outputs[0].LockingScript, Satoshis: root.Outputs[0].Satoshis}))
		big.Inputs[0].UnlockingScript = tests.Tx.Inputs[0].UnlockingScript

		for o := 0; o < 3; o++ {
			require.NoError(t, big.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000))
		}

		small := nettedSpendOutput(t, root, 1)
		afterBig := nettedSpendOutput(t, big, 2)

		list := append(append([]*bt.Tx{}, w.Txs...), big, small, afterBig)

		rec := newNettedRecorder(store)

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(8), list, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)

		for i, r := range results {
			require.Equal(t, utxostore.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)
		}

		require.Equal(t, 1, rec.count(callCreate), "only the one-record child is created unfinished")
		require.Equal(t, 3, rec.count(callCombined), "the root, the big transaction and its child spend and create in one call each")

		for _, tx := range list {
			require.False(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating)
		}

		requireSpender(t, store, root, 0, big, 0)
		requireSpender(t, store, root, 1, small, 0)
		requireSpender(t, store, big, 2, afterBig, 0)
	})

	t.Run("a transaction stored externally is never created unfinished", func(t *testing.T) {
		client, store := newNettedStore(t, func(s *settings.Settings) { s.UtxoStore.ExternalizeAllTransactions = true })
		ctx := context.Background()

		const height = 1950

		w := deepWorkload(t, 0x34, 3, 1)
		w.StoreRoots(t, store, height-1)

		rec := newNettedRecorder(store)

		results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(8), w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)

		for i, r := range results {
			require.Equal(t, utxostore.MultiTxCreated, r.Status, "tx %d: %v", i, r.Err)
		}

		require.Equal(t, 0, rec.count(callCreate))

		_, err = store.CreateUnfinished(ctx, nettedSpendOutput(t, w.Txs[2], 0), height)
		require.Error(t, err)

		for _, tx := range w.Txs {
			require.False(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating)
		}
	})

	t.Run("a cancel between waves leaves the records unfinished, and a repeat finishes them", func(t *testing.T) {
		var cfg *settings.Settings

		client, store := newNettedStore(t, func(s *settings.Settings) { cfg = s })
		ctx := context.Background()

		const height = 2000

		w := deepWorkload(t, 0x33, 4, 3)
		w.StoreRoots(t, store, height-1)

		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		rec := newNettedRecorder(store)
		rec.onCall = func(kind string) {
			if kind == callSpend || kind == callClaims {
				cancel()
			}
		}

		_, err := utxostore.DefaultSpendAndCreateMulti(runCtx, rec, utxostore.UniformSpendAndCreateMultiWidths(1), w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.Error(t, err)

		left := 0

		for _, tx := range w.Txs[3:] {
			if readRaw(t, client, store, tx.TxIDChainHash()).Creating {
				left++
			}
		}

		require.Positive(t, left, "the cancel left no record unfinished")
		requireEveryClaimBacked(t, client, store, w)

		// The repeat runs with settings under which no record is created unfinished: the records left
		// are finished from what they hold, not from the settings.
		cfg.UtxoStore.ExternalizeAllTransactions = true

		results, err := store.SpendAndCreateMulti(ctx, w.Txs, height, utxostore.WithIgnoreLocked(true))
		require.NoError(t, err)

		for i, r := range results {
			require.Contains(t, []utxostore.SpendAndCreateMultiStatus{utxostore.MultiTxCreated, utxostore.MultiTxExisted}, r.Status, "tx %d: %v", i, r.Err)
		}

		for i := 0; i+3 < len(w.Txs); i++ {
			requireSpender(t, store, w.Txs[i], 0, w.Txs[i+3], 0)
		}
	})
}

// TestNettedListWriteKillPoints simulates a crash at each listed point by failing that call and every
// later wave's, then repeats the list as one list and level by level (the fallback): the store ends
// exactly as a clean run leaves it.
func TestNettedListWriteKillPoints(t *testing.T) {
	const (
		height = 1700
		levels = 4
		width  = 5
	)

	kills := []struct {
		name       string
		kill       map[string]int
		finishOnly func(w *tests.MultiWorkload) func(chainhash.Hash) bool
		failSpend  int
	}{
		{name: "first wave, half the creates", kill: map[string]int{callCreate: (levels - 1) * width / 2}, failSpend: -1},
		{name: "second wave, claims written and no outside spend", kill: map[string]int{callSpend: 0}, failSpend: -1},
		{name: "second wave, outside spends made and no claim", kill: map[string]int{callClaims: 0}, failSpend: -1},
		{name: "second wave, half the outside spends", kill: map[string]int{callSpend: width / 2}, failSpend: -1},
		{name: "before the third wave", kill: map[string]int{callFinish: 0}, failSpend: -1},
		{name: "third wave, children finished and parents not", finishOnly: func(w *tests.MultiWorkload) func(chainhash.Hash) bool {
			last := map[chainhash.Hash]bool{}
			for _, tx := range w.Txs[(levels-1)*width:] {
				last[*tx.TxIDChainHash()] = true
			}

			return func(id chainhash.Hash) bool { return last[id] }
		}, failSpend: -1},
	}

	for k, kill := range kills {
		for _, repeat := range []string{"as one list", "level by level"} {
			t.Run(kill.name+", repeated "+repeat, func(t *testing.T) {
				client, store := newNettedStore(t)
				ctx := context.Background()

				// 0x12 to 0x1f, and 0x22 to 0x2f for the references: no other workload on the
				// shared server uses them.
				seed := byte(0x12 + 2*k)
				if repeat == "level by level" {
					seed++
				}

				reference := tests.BuildMultiWorkload(t, seed+0x10, levels, width)
				reference.StoreRoots(t, store, height-1)

				for _, tx := range reference.Txs {
					_, _, err := store.SpendAndCreate(ctx, tx, height, utxostore.WithIgnoreLocked(true))
					require.NoError(t, err)
				}

				w := tests.BuildMultiWorkload(t, seed, levels, width)
				w.StoreRoots(t, store, height-1)

				rec := newNettedRecorder(store)
				rec.kill = kill.kill

				if kill.finishOnly != nil {
					rec.finishOnly = kill.finishOnly(w)
				}

				if kill.failSpend >= 0 {
					rec.failSpend = w.Txs[kill.failSpend].TxIDChainHash()
				}

				_, _ = utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(64), w.Txs, height, utxostore.WithIgnoreLocked(true))

				requireEveryClaimBacked(t, client, store, w)

				if kill.finishOnly != nil {
					// A finished child of an unfinished parent: the parent's output stays spent by it.
					child := w.Txs[(levels-1)*width]
					parent := w.Txs[(levels-2)*width]
					require.False(t, readRaw(t, client, store, child.TxIDChainHash()).Creating)
					require.True(t, readRaw(t, client, store, parent.TxIDChainHash()).Creating)
					requireSpender(t, store, parent, 0, child, 0)
				}

				// The caller's pre-check: an unfinished record is missing.
				var remaining []*bt.Tx

				for _, tx := range w.Txs {
					md, err := store.Get(ctx, tx.TxIDChainHash(), fields.Creating)
					if errors.Is(err, errors.ErrTxNotFound) || (err == nil && md.Creating) {
						remaining = append(remaining, tx)
						continue
					}

					require.NoError(t, err)
				}

				if repeat == "as one list" {
					results, err := store.SpendAndCreateMulti(ctx, remaining, height, utxostore.WithIgnoreLocked(true))
					require.NoError(t, err)

					for i, r := range results {
						require.Contains(t, []utxostore.SpendAndCreateMultiStatus{utxostore.MultiTxCreated, utxostore.MultiTxExisted}, r.Status,
							"tx %d of the repeat: %v", i, r.Err)
					}
				} else {
					for i, tx := range remaining {
						_, _, err := store.SpendAndCreate(ctx, tx, height, utxostore.WithIgnoreLocked(true))
						if err != nil {
							require.True(t, errors.Is(err, errors.ErrTxExists), "tx %d of the repeat: %v", i, err)
						}
					}
				}

				require.Equal(t, reference.Records(t, store), w.Records(t, store))
				require.Equal(t, reference.RootSpends(t, store), w.RootSpends(t, store))
				require.Equal(t, rawRecords(t, client, store, reference.Txs), rawRecords(t, client, store, w.Txs))
			})
		}
	}
}

// requireEveryClaimBacked checks that every output of the list spent by a transaction of the list is
// spent by one that has a record, finished or unfinished, and that every finished record's inputs
// are all spent by it.
func requireEveryClaimBacked(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, w *tests.MultiWorkload) {
	t.Helper()

	for _, tx := range w.Txs {
		raw := readRaw(t, client, store, tx.TxIDChainHash())
		if !raw.Exists {
			continue
		}

		for vout, out := range tx.Outputs {
			utxoHash, err := util.UTXOHashFromOutput(tx.TxIDChainHash(), out, uint32(vout)) //nolint:gosec // test data
			require.NoError(t, err)

			if spender := rawSpender(t, client, store, tx.TxIDChainHash(), vout, utxoHash); spender != nil {
				require.True(t, readRaw(t, client, store, spender.TxID).Exists,
					"%s:%d is claimed by %s, which has no record", tx.TxIDChainHash(), vout, spender.TxID)
			}
		}

		if raw.Creating {
			continue
		}

		for vin, in := range tx.Inputs {
			parent := &bt.Tx{Outputs: []*bt.Output{{Satoshis: in.PreviousTxSatoshis, LockingScript: in.PreviousTxScript}}}
			utxoHash, err := util.UTXOHashFromOutput(in.PreviousTxIDChainHash(), parent.Outputs[0], in.PreviousTxOutIndex)
			require.NoError(t, err)

			spender := rawSpender(t, client, store, in.PreviousTxIDChainHash(), int(in.PreviousTxOutIndex), utxoHash)
			require.NotNil(t, spender, "finished %s input %d is not spent", tx.TxIDChainHash(), vin)
			require.Equal(t, *tx.TxIDChainHash(), *spender.TxID, "finished %s input %d", tx.TxIDChainHash(), vin)
		}
	}
}

// rawSpender reads the spender of txid:vout straight from its stored utxos entry, nil when it is
// unspent, whether or not the record is finished.
func rawSpender(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, txid *chainhash.Hash, vout int, utxoHash *chainhash.Hash) *spend.SpendingData {
	t.Helper()

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), txid[:])
	require.NoError(t, err)

	rec, aErr := client.Get(nil, key, fields.Utxos.String())
	require.Nil(t, aErr, "reading %s", txid)

	utxos, _ := rec.Bins[fields.Utxos.String()].([]interface{})
	require.Greater(t, len(utxos), vout, "%s has no output %d", txid, vout)

	entry, _ := utxos[vout].([]byte)
	require.GreaterOrEqual(t, len(entry), chainhash.HashSize, "%s:%d", txid, vout)
	require.Equal(t, utxoHash[:], entry[:chainhash.HashSize], "%s:%d utxo hash", txid, vout)

	if len(entry) == chainhash.HashSize {
		return nil
	}

	sd, sdErr := spend.NewSpendingDataFromBytes(entry[chainhash.HashSize:])
	require.NoError(t, sdErr)

	return sd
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

// unminedSkips reports whether block assembly's reload yields hash as left out. The unmined index
// is built asynchronously, so it reads again until hash is yielded.
func unminedSkips(t *testing.T, ctx context.Context, store *teranode_aerospike.Store, hash *chainhash.Hash) bool {
	t.Helper()

	deadline := time.Now().Add(30 * time.Second)

	for {
		if skipped, seen := unminedScan(t, ctx, store, hash); seen {
			return skipped
		}

		require.True(t, time.Now().Before(deadline), "%s was not yielded at all", hash)
		time.Sleep(100 * time.Millisecond)
	}
}

func unminedScan(t *testing.T, ctx context.Context, store *teranode_aerospike.Store, hash *chainhash.Hash) (skipped, seen bool) {
	t.Helper()

	it, err := store.GetUnminedTxIteratorSkippingMissingExternal()
	require.NoError(t, err)

	defer func() { require.NoError(t, it.Close()) }()

	for {
		batch, err := it.Next(ctx)
		require.NoError(t, err)

		if len(batch) == 0 {
			return skipped, seen
		}

		for _, tx := range batch {
			if tx != nil && tx.Node != nil && tx.Hash == *hash {
				seen = true
				skipped = tx.Skip
			}
		}
	}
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

	t.Run("a give-back's unspend policy has no retry and timeouts cut to the deadline", func(t *testing.T) {
		configuredWrite := aerospike.NewWritePolicy(0, 0)
		configuredWrite.MaxRetries = 5
		configuredWrite.TotalTimeout = 30 * time.Second
		configuredWrite.SocketTimeout = 30 * time.Second

		got := teranode_aerospike.GiveBackWritePolicy(shortCtx, configuredWrite)
		require.Equal(t, 5, configuredWrite.MaxRetries, "the configured policy is not changed")
		require.Zero(t, got.MaxRetries)
		require.LessOrEqual(t, got.TotalTimeout, 2*time.Second)
		require.Greater(t, got.TotalTimeout, time.Second)
		require.LessOrEqual(t, got.SocketTimeout, 2*time.Second)
		require.Greater(t, got.SocketTimeout, time.Second)
	})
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

// ctxEndsWhen is a context that reports ended once ended returns true, so a test can stop a call at
// the point where the store's state shows it has got to.
type ctxEndsWhen struct {
	context.Context
	ended func() bool
}

func (c ctxEndsWhen) Err() error {
	if c.ended() {
		return context.Canceled
	}

	return c.Context.Err()
}

// TestNettedListWriteDeadlines pins where an unfinished write stops when its context ends: a settle
// gives back no spend and clears no bin after the deadline, leaving the rest to a repeat, and a chunk
// still queued is reported as not run.
func TestNettedListWriteDeadlines(t *testing.T) {
	cases := []struct {
		name string
		seed byte
		stop func(t *testing.T, store *teranode_aerospike.Store, client *uaerospike.Client, parent *bt.Tx) (context.Context, func())
		// afterStamp ends the context once the settled record holds its delete height, in place of stop.
		afterStamp      bool
		wantErr         string
		wantParentSpent bool
	}{
		{
			name: "a deadline after the mark gives back no spend",
			seed: 0x41,
			stop: func(_ *testing.T, store *teranode_aerospike.Store, client *uaerospike.Client, _ *bt.Tx) (context.Context, func()) {
				ctx, cancel := context.WithCancel(context.Background())
				store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
					aErr := client.BatchOperate(policy, records)
					cancel()

					return aErr
				})

				return ctx, func() { store.SetBatchOperateFn(nil); cancel() }
			},
			wantErr:         "giving back",
			wantParentSpent: true,
		},
		{
			name: "a deadline after the give-back leaves the creating bin",
			seed: 0x42,
			stop: func(t *testing.T, store *teranode_aerospike.Store, _ *uaerospike.Client, parent *bt.Tx) (context.Context, func()) {
				utxoHash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[0], 0)
				require.NoError(t, err)

				reversed := func() bool {
					resp, err := store.GetSpend(context.Background(), &utxostore.Spend{TxID: parent.TxIDChainHash(), Vout: 0, UTXOHash: utxoHash})

					return err == nil && resp.SpendingData == nil
				}

				return ctxEndsWhen{Context: context.Background(), ended: reversed}, func() {}
			},
			wantErr:         "writing the conflicting flag",
			wantParentSpent: false,
		},
		{
			name:            "a deadline after the stamp leaves the creating bin",
			seed:            0x43,
			afterStamp:      true,
			wantErr:         "clearing",
			wantParentSpent: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			const height = 2100

			// The root's child is written with a combined spend; the grandchild is created unfinished
			// with its claim on the child, and the crashed finish leaves it so.
			w := tests.BuildMultiWorkload(t, tc.seed, 2, 1)
			w.StoreRoots(t, store, height-1)

			parent, child := w.Txs[0], w.Txs[1]

			rec := newNettedRecorder(store)
			rec.kill = map[string]int{callFinish: 0}

			_, _ = utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(1), w.Txs, height, utxostore.WithIgnoreLocked(true))

			require.True(t, readRaw(t, client, store, child.TxIDChainHash()).Creating)
			requireSpender(t, store, parent, 0, child, 0)

			var (
				stopCtx context.Context
				done    = func() {}
			)

			if tc.afterStamp {
				key, keyErr := aerospike.NewKey(store.GetNamespace(), store.GetName(), child.TxIDChainHash()[:])
				require.NoError(t, keyErr)

				stopCtx = ctxEndsWhen{Context: context.Background(), ended: func() bool {
					rec, getErr := client.Get(nil, key, fields.DeleteAtHeight.String())
					return getErr == nil && rec.Bins[fields.DeleteAtHeight.String()] != nil
				}}
			} else {
				stopCtx, done = tc.stop(t, store, client, parent)
			}

			_, err := store.SettleUnfinished(stopCtx, child, *child.TxIDChainHash(), height)
			done()

			require.ErrorContains(t, err, tc.wantErr)
			require.True(t, readRaw(t, client, store, child.TxIDChainHash()).Creating, "the record is kept for a repeat")

			if tc.wantParentSpent {
				requireSpender(t, store, parent, 0, child, 0)
			} else {
				requireUnspent(t, store, parent, 0)
			}

			// A repeat finds the record marked and unfinished, and completes the settle.
			requireSettles(t, client, store, child, height)
			requireUnspent(t, store, parent, 0)
		})
	}

	t.Run("a filtered record met after the deadline starts no read", func(t *testing.T) {
		client, store := newNettedStore(t)

		finished := nettedOutside(t, 0x7c000700)
		_, _, err := store.SpendAndCreate(context.Background(), finished, 1900, utxostore.WithCreateOnly())
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
			batchErr := client.BatchOperate(policy, records)
			cancel()

			return batchErr
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })

		errs := store.FinishUnfinished(ctx, []chainhash.Hash{*finished.TxIDChainHash()})
		require.ErrorContains(t, errs[0], "no time left to read")
	})

	t.Run("a chunk still queued at the deadline is reported as not run", func(t *testing.T) {
		_, store := newNettedStore(t)

		// One chunk more than run at once, so the last waits for a slot until after the cancel.
		n := teranode_aerospike.UnfinishedBatchSize * (teranode_aerospike.UnfinishedWidth + 1)
		txids := make([]chainhash.Hash, n)

		for k := range txids {
			txids[k][0] = 0x43
			binary.LittleEndian.PutUint32(txids[k][1:], uint32(k))
		}

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var calls atomic.Int32

		store.SetBatchOperateFn(func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error {
			calls.Add(1)
			cancel()

			return nil
		})
		t.Cleanup(func() { store.SetBatchOperateFn(nil) })

		errs := store.FinishUnfinished(ctx, txids)

		require.LessOrEqual(t, int(calls.Load()), teranode_aerospike.UnfinishedWidth)

		for k := n - teranode_aerospike.UnfinishedBatchSize; k < n; k++ {
			require.ErrorIs(t, errs[k], context.Canceled, "txid %d", k)
		}
	})
}

// A block that stopped part way leaves W's record unfinished, holding the outside coin X:0. A later
// block's chained transaction T that spends X:0 is a double spend of W, as on main. T's own unfinished
// record settles as conflicting, and the mined block's conflict processing gives x:0 to T.
func TestNettedListWriteRefusedByAnAbandonedRecord(t *testing.T) {
	const height = 1800

	kills := []struct {
		name string
		kill map[string]int
	}{
		{name: "stopped after the outside spends, before the claims", kill: map[string]int{callClaims: 0}},
		{name: "stopped before the finish", kill: map[string]int{callFinish: 0}},
	}

	for k, kill := range kills {
		t.Run(kill.name, func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			// 0x7a0000k0 to 0x7a0000k7: no other workload on the shared server uses them.
			lock := uint32(0x7a000000) + uint32(k)<<4 //nolint:gosec // test data
			s := abandonedRecordScenario(t, client, store, height, lock, kill.kill)

			settled, err := utxostore.SettleRefusedUnfinished(ctx, store, s.t, height)
			require.NoError(t, err)
			require.True(t, settled, "T settles as conflicting instead of waiting on W")
			requireSettled(t, client, store, s)

			// Block M is mined: conflict processing moves x:0 to T and marks W conflicting.
			losers, _, err := utxostore.ProcessConflicting(ctx, store, height+2, chainhash.Hash{byte(lock), 0x7a}, []chainhash.Hash{*s.t.TxIDChainHash()}, nil, utxostore.NoAncestryGuard)
			require.NoError(t, err, "conflict processing on an unfinished W with an unfinished parent")
			require.True(t, losers.Exists(*s.w.TxIDChainHash()), "W loses")
			requireSpender(t, store, s.x, 0, s.t, 1)
			requireSpender(t, store, s.q, 0, s.t, 0)
			requireUnspent(t, store, s.p, 0)

			wmd, err := store.Get(ctx, s.w.TxIDChainHash(), fields.Conflicting)
			require.NoError(t, err)
			require.True(t, wmd.Conflicting)

			wKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), s.w.TxIDChainHash()[:])
			require.NoError(t, err)
			wRec, aErr := client.Get(nil, wKey, fields.DeleteAtHeight.String())
			require.NoError(t, aErr)
			require.NotNil(t, wRec.Bins[fields.DeleteAtHeight.String()], "a conflicting W gets a delete height, so the pruner removes it")

			// W was settled when it lost, so on block F's retry the pre-check finds W and R stored and
			// drops them; the list writes P alone and finishes it.
			require.False(t, readRaw(t, client, store, s.w.TxIDChainHash()).Creating, "W is settled when it loses")

			retry, err := store.SpendAndCreateMulti(ctx, []*bt.Tx{s.p}, height, utxostore.WithIgnoreLocked(true))
			require.NoError(t, err)
			require.NoError(t, retry[0].Err)
			require.False(t, readRaw(t, client, store, s.p.TxIDChainHash()).Creating, "P is finished")
			requireSettles(t, client, store, s.w, height)
			requireSpender(t, store, s.x, 0, s.t, 1)
			requireUnspent(t, store, s.p, 0)
		})
	}
}

// A settle that stops after any of its writes is carried on by the next one, and a finish never
// lands on a record marked conflicting. A record another writer finished first is not settled.
func TestSettleUnfinishedKillPoints(t *testing.T) {
	const height = 1820

	for k, stop := range []int{1, 2, 3} {
		t.Run("stopped after step "+strconv.Itoa(stop), func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			lock := uint32(0x7b000000) + uint32(k)<<4 //nolint:gosec // test data
			s := abandonedRecordScenario(t, client, store, height, lock, map[string]int{callFinish: 0})

			store.SetSettleAfterStepForTest(func(step int) bool { return step == stop })
			_, err := utxostore.SettleRefusedUnfinished(ctx, store, s.t, height)
			require.Error(t, err)
			store.SetSettleAfterStepForTest(nil)

			raw := readRaw(t, client, store, s.t.TxIDChainHash())
			require.True(t, raw.Creating, "the creating bin is cleared last")

			md, err := store.Get(ctx, s.t.TxIDChainHash(), fields.Conflicting)
			require.NoError(t, err)
			require.True(t, md.Conflicting, "the mark is the first write")

			tKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), s.t.TxIDChainHash()[:])
			require.NoError(t, err)
			tRec, aErr := client.Get(nil, tKey, fields.DeleteAtHeight.String())
			require.NoError(t, aErr)

			if stop == 1 {
				requireSpender(t, store, s.q, 0, s.t, 0)
				require.Nil(t, tRec.Bins[fields.DeleteAtHeight.String()], "a delete height stamped while T owns a spend")

				qKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), s.q.TxIDChainHash()[:])
				require.NoError(t, err)
				qRec, aErr := client.Get(nil, qKey, fields.ConflictingChildren.String())
				require.NoError(t, aErr)
				require.Nil(t, qRec.Bins[fields.ConflictingChildren.String()], "the parents are updated after the mark")
			} else {
				requireUnspent(t, store, s.q, 0)

				if stop == 2 {
					require.Nil(t, tRec.Bins[fields.DeleteAtHeight.String()], "the delete height is stamped after the give-back")
				} else {
					require.NotNil(t, tRec.Bins[fields.DeleteAtHeight.String()], "the delete height is stamped once T owns nothing")
				}
			}

			errs := store.FinishUnfinished(ctx, []chainhash.Hash{*s.t.TxIDChainHash()})
			require.True(t, errors.Is(errs[0], errors.ErrTxConflicting), "a finish refuses a marked record: %v", errs[0])
			require.True(t, readRaw(t, client, store, s.t.TxIDChainHash()).Creating)

			claim := [][]utxostore.PrefilledSpend{{
				{Vout: 0, SpendingData: spend.NewSpendingData(s.x.TxIDChainHash(), 0), SpenderLanePosition: lane.None},
			}}
			errs = store.WriteClaims(ctx, []*bt.Tx{s.t}, claim, height, true)
			require.True(t, errors.Is(errs[0], errors.ErrTxExists), "a claim refuses a marked record: %v", errs[0])
			require.Zero(t, readRaw(t, client, store, s.t.TxIDChainHash()).SpentUtxos)

			settled, err := utxostore.SettleRefusedUnfinished(ctx, store, s.t, height)
			require.NoError(t, err)
			require.True(t, settled)
			requireSettled(t, client, store, s)
		})
	}

	t.Run("finished by another writer before the mark", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		s := abandonedRecordScenario(t, client, store, height, 0x7b000040, map[string]int{callFinish: 0})

		errs := store.FinishUnfinished(ctx, []chainhash.Hash{*s.t.TxIDChainHash()})
		require.NoError(t, errs[0])

		settled, err := utxostore.SettleRefusedUnfinished(ctx, store, s.t, height)
		require.NoError(t, err)
		require.False(t, settled, "a finished record is left for the retry")

		md, err := store.Get(ctx, s.t.TxIDChainHash(), fields.Conflicting)
		require.NoError(t, err)
		require.False(t, md.Conflicting)
		requireSpender(t, store, s.q, 0, s.t, 0)

		qKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), s.q.TxIDChainHash()[:])
		require.NoError(t, err)
		qRec, aErr := client.Get(nil, qKey, fields.ConflictingChildren.String())
		require.NoError(t, aErr)
		require.Nil(t, qRec.Bins[fields.ConflictingChildren.String()], "a parent of a finished T lists no conflicting child")
	})
}

// abandoned is the case abandonedRecordScenario builds: W of a block that stopped part way holds
// x:0, and T of a later block, refused at x:0, has its own record unfinished.
type abandoned struct {
	x, r, p, w, q, t *bt.Tx
}

// abandonedRecordScenario writes block F's list R, P, W (W spends P:0 and x:0) through a write that
// stops at kill and is never repeated, then block M's list Q, T (T spends Q:0 and x:0), then the
// validator's fallback spend of T, which is refused at x:0.
func abandonedRecordScenario(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, height, lock uint32, kill map[string]int) abandoned {
	t.Helper()

	ctx := context.Background()

	a, b, x := nettedOutside(t, lock), nettedOutside(t, lock+1), nettedOutside(t, lock+2)
	for _, tx := range []*bt.Tx{a, b, x} {
		_, _, err := store.SpendAndCreate(ctx, tx, height-1, utxostore.WithCreateOnly())
		require.NoError(t, err)
	}

	r := nettedSpendOutput(t, a, 0)
	r.LockTime = lock + 3
	p := nettedSpendOutput(t, r, 0)
	p.LockTime = lock + 7
	w := nettedSpendOutput(t, p, 0)
	w.LockTime = lock + 4
	nettedAddInput(t, w, x, 0)

	rec := newNettedRecorder(store)
	rec.kill = kill
	_, _ = utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(64), []*bt.Tx{r, p, w}, height, utxostore.WithIgnoreLocked(true))

	require.True(t, readRaw(t, client, store, p.TxIDChainHash()).Creating, "P is left unfinished")
	require.True(t, readRaw(t, client, store, w.TxIDChainHash()).Creating, "W is left unfinished")
	requireSpender(t, store, x, 0, w, 1)

	q := nettedSpendOutput(t, b, 0)
	q.LockTime = lock + 5
	tx := nettedSpendOutput(t, q, 0)
	tx.LockTime = lock + 6
	nettedAddInput(t, tx, x, 0)

	results, err := store.SpendAndCreateMulti(ctx, []*bt.Tx{q, tx}, height+1, utxostore.WithIgnoreLocked(true))
	require.NoError(t, err)
	require.Equal(t, utxostore.MultiTxFailed, results[1].Status, "T is refused: %v", results[1].Err)
	require.True(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating, "T's own record is left unfinished")

	_, spends, err := store.SpendAndCreate(ctx, tx, height+1, utxostore.WithIgnoreLocked(true))
	require.Error(t, err)
	require.Len(t, spends, 2)
	require.True(t, errors.Is(spends[1].Err, errors.ErrSpent), "x:0 is refused as spent by W: %v", spends[1].Err)
	requireSpender(t, store, q, 0, tx, 0)

	return abandoned{x: x, r: r, p: p, w: w, q: q, t: tx}
}

// refusedList is block B's list P, T, C: T spends P:0, coin Y and an input its refusal names, and C
// spends T:0 and coin W. The refusal stops T, and C with it, after Y and W are spent.
type refusedList struct {
	p, t, c, y, w, z *bt.Tx
}

// refusedListScenario writes refusedList at height through the netted write and the per-transaction
// retry of T, both refused, and leaves T and C unfinished holding Y and W.
func refusedListScenario(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, height, lock uint32, refusal string) refusedList {
	t.Helper()

	ctx := context.Background()

	a, y, w := nettedOutside(t, lock), nettedOutside(t, lock+1), nettedOutside(t, lock+2)
	for _, tx := range []*bt.Tx{a, y, w} {
		_, _, err := store.SpendAndCreate(ctx, tx, height-1, utxostore.WithCreateOnly())
		require.NoError(t, err)
	}

	p := nettedSpendOutput(t, a, 0)
	p.LockTime = lock + 3
	tx := nettedSpendOutput(t, p, 0)
	tx.LockTime = lock + 4
	nettedAddInput(t, tx, y, 0)

	var (
		z    *bt.Tx
		want error
	)

	switch refusal {
	case "immature":
		z = laneCoinbase(t)
		_, _, err := store.SpendAndCreate(ctx, z, height, utxostore.WithSetCoinbase(true), utxostore.WithCreateOnly())
		require.NoError(t, err)
		nettedAddInput(t, tx, z, 0)

		want = errors.ErrTxCoinbaseImmature
	case "frozen":
		z = nettedOutside(t, lock+5)
		_, _, err := store.SpendAndCreate(ctx, z, height-1, utxostore.WithCreateOnly())
		require.NoError(t, err)
		nettedAddInput(t, tx, z, 0)

		hash, err := util.UTXOHashFromOutput(z.TxIDChainHash(), z.Outputs[0], 0)
		require.NoError(t, err)
		require.NoError(t, store.FreezeUTXOs(ctx, []*utxostore.Spend{{TxID: z.TxIDChainHash(), Vout: 0, UTXOHash: hash}}, test.CreateBaseTestSettings(t)))

		want = errors.ErrFrozen
	case "hash mismatch":
		z = nettedOutside(t, lock+5)
		_, _, err := store.SpendAndCreate(ctx, z, height-1, utxostore.WithCreateOnly())
		require.NoError(t, err)
		nettedAddInput(t, tx, z, 0)
		tx.Inputs[len(tx.Inputs)-1].PreviousTxSatoshis++

		want = errors.ErrUtxoHashMismatch
	}

	c := nettedSpendOutput(t, tx, 0)
	c.LockTime = lock + 6
	nettedAddInput(t, c, w, 0)

	results, err := store.SpendAndCreateMulti(ctx, []*bt.Tx{p, tx, c}, height, utxostore.WithIgnoreLocked(true))
	require.NoError(t, err)
	require.Equal(t, utxostore.MultiTxCreated, results[0].Status, "%v", results[0].Err)
	require.Equal(t, utxostore.MultiTxFailed, results[1].Status, "%v", results[1].Err)
	require.Equal(t, utxostore.MultiTxParentFailed, results[2].Status, "%v", results[2].Err)

	_, spends, err := store.SpendAndCreate(ctx, tx, height, utxostore.WithIgnoreLocked(true))
	require.Error(t, err)
	require.True(t, errors.Is(spends[2].Err, want), "the retry is refused at Z: %v", spends[2].Err)

	require.True(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating)
	require.True(t, readRaw(t, client, store, c.TxIDChainHash()).Creating)
	requireSpender(t, store, y, 0, tx, 1)
	requireSpender(t, store, w, 0, c, 1)

	return refusedList{p: p, t: tx, c: c, y: y, w: w, z: z}
}

// requireReleased checks T and C have no record, every output they spent is unspent again, and no
// parent lists them as a conflicting child.
func requireReleased(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, s refusedList) {
	t.Helper()

	require.False(t, readRaw(t, client, store, s.t.TxIDChainHash()).Exists, "T's record is deleted")
	require.False(t, readRaw(t, client, store, s.c.TxIDChainHash()).Exists, "C's record is deleted")
	requireUnspent(t, store, s.p, 0)
	requireUnspent(t, store, s.y, 0)
	requireUnspent(t, store, s.w, 0)

	for _, parent := range []*bt.Tx{s.p, s.y, s.w} {
		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), parent.TxIDChainHash()[:])
		require.NoError(t, err)
		rec, aErr := client.Get(nil, key, fields.ConflictingChildren.String())
		require.NoError(t, aErr)

		if children, ok := rec.Bins[fields.ConflictingChildren.String()].([]interface{}); ok {
			require.Empty(t, children, "%s lists a released child", parent.TxIDChainHash())
		}
	}
}

// TestReleaseUnfinished pins that a list transaction refused at an immature, frozen or hash-mismatched
// input ends as on main: no record and no spends, for it and the list children that spend it.
func TestReleaseUnfinished(t *testing.T) {
	const height = 2400

	// The last row runs as against a server without the outpoint-only skip: every give-back sends the
	// input's hash, and the mismatched input answers a mismatch.
	for k, refusal := range []string{"immature", "frozen", "hash mismatch", "hash mismatch, hash-checked give-back"} {
		t.Run(refusal, func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			if refusal == "hash mismatch, hash-checked give-back" {
				store.SetOutpointOnlyForTest(false)
				refusal = "hash mismatch"
			}

			s := refusedListScenario(t, client, store, height, 0x7c000000+uint32(k)<<4, refusal) //nolint:gosec // test data

			released, err := utxostore.ReleaseRefusedUnfinished(ctx, store, s.t, height)
			require.NoError(t, err)
			require.True(t, released)
			requireReleased(t, client, store, s)

			released, err = utxostore.ReleaseRefusedUnfinished(ctx, store, s.t, height)
			require.NoError(t, err)
			require.True(t, released, "a second release finds nothing to do")

			if refusal != "immature" {
				return
			}

			// Block B2, 400 blocks later, carries T and C once the coinbase has matured.
			for _, tx := range []*bt.Tx{s.t, s.c} {
				_, _, err := store.SpendAndCreate(ctx, tx, height+400, utxostore.WithIgnoreLocked(true))
				require.NoError(t, err)
			}

			requireSpender(t, store, s.y, 0, s.t, 1)
			requireSpender(t, store, s.z, 0, s.t, 2)
			requireSpender(t, store, s.w, 0, s.c, 1)
		})
	}

	// T's writes are steps 1 to 4 around C's, so the calls run T1, C1, C2, C3, C4, T2, T3, T4.
	for stop := 1; stop <= 8; stop++ {
		t.Run("stopped at write "+strconv.Itoa(stop), func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			s := refusedListScenario(t, client, store, height, 0x7c000100+uint32(stop)<<4, "immature") //nolint:gosec // test data

			calls := 0
			store.SetSettleAfterStepForTest(func(int) bool { calls++; return calls == stop })
			_, err := utxostore.ReleaseRefusedUnfinished(ctx, store, s.t, height)
			require.Error(t, err)
			store.SetSettleAfterStepForTest(nil)

			errs := store.FinishUnfinished(ctx, []chainhash.Hash{*s.t.TxIDChainHash()})
			require.True(t, errors.Is(errs[0], errors.ErrTxConflicting), "a finish refuses a record being released: %v", errs[0])

			released, err := utxostore.ReleaseRefusedUnfinished(ctx, store, s.t, height)
			require.NoError(t, err)
			require.True(t, released)
			requireReleased(t, client, store, s)
		})
	}

	t.Run("a finish of T racing each write is refused once the mark lands", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		s := refusedListScenario(t, client, store, height, 0x7c000200, "immature")

		var raced []error

		store.SetSettleAfterStepForTest(func(int) bool {
			raced = append(raced, store.FinishUnfinished(ctx, []chainhash.Hash{*s.t.TxIDChainHash()})[0])
			return false
		})
		t.Cleanup(func() { store.SetSettleAfterStepForTest(nil) })

		released, err := utxostore.ReleaseRefusedUnfinished(ctx, store, s.t, height)
		require.NoError(t, err)
		require.True(t, released)
		require.Len(t, raced, 8)

		for i, err := range raced {
			require.True(t, errors.Is(err, errors.ErrTxConflicting), "write %d: %v", i+1, err)
		}

		requireReleased(t, client, store, s)
	})

	// T's writes are steps 1 to 4 around C's, so the sixth call is T's second: the children are
	// released and T's give-back is next.
	t.Run("a release paused before its give-back leaves the spends of a record written since", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		s := refusedListScenario(t, client, store, height, 0x7c000900, "immature")

		calls, replaced := 0, false

		store.SetSettleAfterStepForTest(func(int) bool {
			if calls++; calls != 6 {
				return false
			}

			store.SetSettleAfterStepForTest(nil)

			// Another release finishes first, and T is written valid once its coinbase has matured.
			released, err := utxostore.ReleaseRefusedUnfinished(ctx, store, s.t, height)
			require.NoError(t, err)
			require.True(t, released)

			_, _, err = store.SpendAndCreate(ctx, s.t, height+400, utxostore.WithIgnoreLocked(true))
			require.NoError(t, err)

			replaced = true

			return false
		})
		t.Cleanup(func() { store.SetSettleAfterStepForTest(nil) })

		_, err := utxostore.ReleaseRefusedUnfinished(ctx, store, s.t, height)
		require.Error(t, err, "the paused release finds T written again")
		require.True(t, replaced)

		require.False(t, readRaw(t, client, store, s.t.TxIDChainHash()).Creating)
		requireSpender(t, store, s.p, 0, s.t, 0)
		requireSpender(t, store, s.y, 0, s.t, 1)
		requireSpender(t, store, s.z, 0, s.t, 2)
	})

	t.Run("a mismatched input another writer of T spent with the right previous outputs is given back", func(t *testing.T) {
		_, store := newNettedStore(t)
		ctx := context.Background()

		store.SetOutpointOnlyForTest(false)

		x, y := nettedOutside(t, 0x7c000a00), nettedOutside(t, 0x7c000a01)
		for _, outside := range []*bt.Tx{x, y} {
			_, _, err := store.SpendAndCreate(ctx, outside, height-1, utxostore.WithCreateOnly())
			require.NoError(t, err)
		}

		tx := nettedSpendOutput(t, x, 0)
		tx.LockTime = 0x7c000a02
		nettedAddInput(t, tx, y, 0)

		_, err := store.CreateUnfinished(ctx, tx, height)
		require.NoError(t, err)
		_, err = store.SpendInputs(ctx, tx, height, lane.None, []bool{true, true}, utxostore.IgnoreFlags{})
		require.NoError(t, err)

		// The same transaction with a wrong previous output on y's input: the same txid, another hash.
		wrong := tx.Clone()
		wrong.Inputs[1].PreviousTxSatoshis++
		require.Equal(t, *tx.TxIDChainHash(), *wrong.TxIDChainHash())

		// Every other unspend send is refused for a connection permit, three in all: x's, y's first,
		// and y's retry with the stored hash. Each is sent again.
		var unspends, refused atomic.Int64

		store.SetPermitRefusedForTest(func(call string) bool {
			if call != "unspend" || unspends.Add(1)%2 == 0 || refused.Load() >= 3 {
				return false
			}

			refused.Add(1)

			return true
		})
		t.Cleanup(func() { store.SetPermitRefusedForTest(nil) })

		releaseCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		released, err := store.ReleaseUnfinished(releaseCtx, wrong, *tx.TxIDChainHash(), height)
		require.Equal(t, int64(3), refused.Load())
		require.NoError(t, err)
		require.True(t, released)
		requireUnspent(t, store, x, 0)
		requireUnspent(t, store, y, 0)
	})

	t.Run("a mismatched input's retry stops once T is written again", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		store.SetOutpointOnlyForTest(false)

		x, y := nettedOutside(t, 0x7c000b00), nettedOutside(t, 0x7c000b01)
		for _, outside := range []*bt.Tx{x, y} {
			_, _, err := store.SpendAndCreate(ctx, outside, height-1, utxostore.WithCreateOnly())
			require.NoError(t, err)
		}

		tx := nettedSpendOutput(t, x, 0)
		tx.LockTime = 0x7c000b02
		nettedAddInput(t, tx, y, 0)

		_, err := store.CreateUnfinished(ctx, tx, height)
		require.NoError(t, err)
		_, err = store.SpendInputs(ctx, tx, height, lane.None, []bool{true, true}, utxostore.IgnoreFlags{})
		require.NoError(t, err)

		wrong := tx.Clone()
		wrong.Inputs[1].PreviousTxSatoshis++

		// Between the refused unspend of y:0 and its retry, another release deletes T and T is written valid.
		store.SetGiveBackBeforeRetryForTest(func() {
			store.SetGiveBackBeforeRetryForTest(nil)

			released, releaseErr := store.ReleaseUnfinished(ctx, tx, *tx.TxIDChainHash(), height)
			require.NoError(t, releaseErr)
			require.True(t, released)

			_, _, createErr := store.SpendAndCreate(ctx, tx, height, utxostore.WithIgnoreLocked(true))
			require.NoError(t, createErr)
		})
		t.Cleanup(func() { store.SetGiveBackBeforeRetryForTest(nil) })

		_, err = store.ReleaseUnfinished(ctx, wrong, *tx.TxIDChainHash(), height)
		require.Error(t, err, "the release finds T written again")

		require.False(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating)
		requireSpender(t, store, x, 0, tx, 0)
		requireSpender(t, store, y, 0, tx, 1)
	})

	t.Run("a release whose context ends after its mark stops at its next read and is carried on", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		s := refusedListScenario(t, client, store, height, 0x7c000800, "immature")

		releaseCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		store.SetSettleAfterStepForTest(func(int) bool { cancel(); return false })
		_, err := utxostore.ReleaseRefusedUnfinished(releaseCtx, store, s.t, height)
		store.SetSettleAfterStepForTest(nil)
		require.True(t, errors.Is(err, context.Canceled), "%v", err)
		require.True(t, readRaw(t, client, store, s.c.TxIDChainHash()).Creating, "C was released after the context ended")

		released, err := utxostore.ReleaseRefusedUnfinished(ctx, store, s.t, height)
		require.NoError(t, err)
		require.True(t, released)
		requireReleased(t, client, store, s)
	})

	t.Run("a settle stopped after the parents list T is carried on as a release", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		s := refusedListScenario(t, client, store, height, 0x7c000400, "immature")

		store.SetSettleAfterStepForTest(func(step int) bool { return step == 2 })
		_, err := utxostore.SettleRefusedUnfinished(ctx, store, s.t, height)
		require.Error(t, err)
		store.SetSettleAfterStepForTest(nil)

		children, err := store.GetConflictingChildren(ctx, *s.y.TxIDChainHash())
		require.NoError(t, err)
		require.Contains(t, children, *s.t.TxIDChainHash(), "the stopped settle listed T")

		released, err := utxostore.ReleaseRefusedUnfinished(ctx, store, s.t, height)
		require.NoError(t, err)
		require.True(t, released)
		requireReleased(t, client, store, s)
	})

	// The age is judged against the earlier of the record's height and the release's: each attempt
	// spends at its own height, and an attempt below the record's height made y's spend at that height.
	for k, tc := range []struct {
		name               string
		spentAt, releaseAt uint32
	}{
		{name: "a spend recorded long before the record is left, one made for it given back however late the release", spentAt: height - 1, releaseAt: height + 1000},
		{name: "a spend an attempt 1,000 blocks below the record's height made is given back", spentAt: height - 1000, releaseAt: height - 1000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, store := newNettedStore(t)
			ctx := context.Background()

			lock := 0x7c000600 + uint32(k)<<4 //nolint:gosec // two rows

			x, y := nettedOutside(t, lock), nettedOutside(t, lock+1)
			for _, outside := range []*bt.Tx{x, y} {
				_, _, err := store.SpendAndCreate(ctx, outside, 50, utxostore.WithCreateOnly())
				require.NoError(t, err)
			}

			tx := nettedSpendOutput(t, x, 0)
			tx.LockTime = lock + 2
			nettedAddInput(t, tx, y, 0)

			// x:0 was spent by tx long ago (a pruned tx replayed); y:0 by this attempt.
			_, err := store.SpendInputs(ctx, tx, 100, lane.None, []bool{true, false}, utxostore.IgnoreFlags{})
			require.NoError(t, err)
			_, err = store.SpendInputs(ctx, tx, tc.spentAt, lane.None, []bool{false, true}, utxostore.IgnoreFlags{})
			require.NoError(t, err)

			_, err = store.CreateUnfinished(ctx, tx, height)
			require.NoError(t, err)

			released, err := store.ReleaseUnfinished(ctx, tx, *tx.TxIDChainHash(), tc.releaseAt)
			require.NoError(t, err)
			require.True(t, released)
			requireUnspent(t, store, y, 0)

			resp, err := store.GetSpend(ctx, &utxostore.Spend{TxID: x.TxIDChainHash(), Vout: 0})
			require.NoError(t, err)
			require.NotNil(t, resp.SpendingData, "the confirmed spend of x:0 was handed back")
			require.True(t, resp.SpendingData.TxID.IsEqual(tx.TxIDChainHash()))
		})
	}

	t.Run("a record another writer finished before the mark is kept", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		s := refusedListScenario(t, client, store, height, 0x7c000300, "immature")
		require.NoError(t, store.FinishUnfinished(ctx, []chainhash.Hash{*s.t.TxIDChainHash()})[0])

		released, err := utxostore.ReleaseRefusedUnfinished(ctx, store, s.t, height)
		require.NoError(t, err)
		require.False(t, released)
		require.True(t, readRaw(t, client, store, s.t.TxIDChainHash()).Exists)
		requireSpender(t, store, s.y, 0, s.t, 1)
	})
}

// Q's release deletes its child T after T's claim on Q:0 lands and before its claim on P:0 does. The
// claim on P:0 then names no record, until the list probes T, finds it gone and gives the claim back.
func TestNettedListWriteGivesBackAReleasedTransaction(t *testing.T) {
	for k, tc := range []struct {
		name      string
		stop      bool // the list stops between its probe for T and its give-back, then is repeated
		cancel    bool // the caller cancels during the claims, so the list returns stopped
		outOfTime bool // the first probe uses up the call's bound, so the next one never starts
		prestored bool // R and P are stored first, so the list runs level by level and nothing releases Q early
		passing   bool // with prestored: Q's write fails for a reason another writer may not meet
		immature  bool // with prestored: Q is refused at an immature coinbase, not at the frozen F
		// grandchild: T has a child C spending T:0 and outside W; C's claim on T:0 lands after the
		// release deleted T, so the release never finds C.
		grandchild bool
		// releaseFails: the list's release of T (prestored) or of C (grandchild) fails, and is reported.
		releaseFails bool
	}{
		{name: "the list gives back the claim that landed after the release"},
		{name: "a list its caller cancels still gives back the claim that landed after the release", cancel: true},
		{name: "stopped between the probe and the give-back, a level-path repeat clears it", stop: true},
		{name: "a give-back out of time fails the transaction, and a level-path repeat clears it", outOfTime: true},
		{name: "on the level path a child whose parent failed is released, not left", prestored: true},
		{name: "on the level path a child whose parent failed for a passing reason is left for the fallback", prestored: true, passing: true},
		{name: "on the level path a child whose parent was refused at an immature coinbase is released", prestored: true, immature: true},
		{name: "a child whose claim on the released transaction never landed is released, its outside spend given back", grandchild: true},
		{name: "on the level path a child whose release fails is reported, its record left", prestored: true, releaseFails: true},
		{name: "a child whose release fails is reported, its record left", grandchild: true, releaseFails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			const height = 1700

			lock := uint32(0x7d000600) + uint32(k)*0x10 //nolint:gosec // ten rows

			a, f, g := nettedOutside(t, lock), nettedOutside(t, lock+1), nettedOutside(t, lock+6)
			for _, outside := range []*bt.Tx{a, f, g} {
				_, _, err := store.SpendAndCreate(ctx, outside, height-1, utxostore.WithCreateOnly())
				require.NoError(t, err)
			}

			hash, err := util.UTXOHashFromOutput(f.TxIDChainHash(), f.Outputs[0], 0)
			require.NoError(t, err)
			require.NoError(t, store.FreezeUTXOs(ctx, []*utxostore.Spend{{TxID: f.TxIDChainHash(), Vout: 0, UTXOHash: hash}}, test.CreateBaseTestSettings(t)))

			r := nettedSpendOutput(t, a, 0)
			r.LockTime = lock + 2
			r.Outputs[0].Satoshis /= 2
			r.AddOutput(&bt.Output{Satoshis: r.Outputs[0].Satoshis, LockingScript: r.Outputs[0].LockingScript})

			q := nettedSpendOutput(t, r, 0)
			q.LockTime = lock + 3

			if tc.immature {
				z := laneCoinbase(t)
				_, _, err = store.SpendAndCreate(ctx, z, height, utxostore.WithSetCoinbase(true), utxostore.WithCreateOnly())
				require.NoError(t, err)
				nettedAddInput(t, q, z, 0)
			} else {
				nettedAddInput(t, q, f, 0)
			}

			p := nettedSpendOutput(t, r, 1)
			p.LockTime = lock + 4

			if tc.cancel {
				// A second outside spender, so with one spend at a time one is still queued at the cancel.
				nettedAddInput(t, p, g, 0)
			}

			tx := nettedSpendOutput(t, q, 0)
			tx.LockTime = lock + 5
			nettedAddInput(t, tx, p, 0)

			list := []*bt.Tx{r, q, p, tx}

			var c, w *bt.Tx

			if tc.grandchild {
				w = nettedOutside(t, lock+7)
				_, _, err = store.SpendAndCreate(ctx, w, height-1, utxostore.WithCreateOnly())
				require.NoError(t, err)

				c = nettedSpendOutput(t, tx, 0)
				c.LockTime = lock + 8
				nettedAddInput(t, c, w, 0)

				list = append(list, c)
			}

			if tc.prestored {
				for _, stored := range []*bt.Tx{r, p} {
					_, _, err = store.SpendAndCreate(ctx, stored, height)
					require.NoError(t, err)
				}

				var writer utxostore.SpendAndCreateMultiStore = store

				if tc.passing {
					rec := newNettedRecorder(store)
					rec.combinedErr = func(combined *bt.Tx) error {
						if combined.TxIDChainHash().IsEqual(q.TxIDChainHash()) {
							return errors.NewProcessingError("injected failure another writer may not meet")
						}

						return nil
					}
					writer = rec
				}

				failing := newNettedRecorder(store)
				if tc.releaseFails {
					failing.releaseErr = failRelease(tx)
					writer = failing
				}

				results, multiErr := utxostore.DefaultSpendAndCreateMulti(ctx, writer, utxostore.UniformSpendAndCreateMultiWidths(64), list, height, utxostore.WithIgnoreLocked(true))
				require.NoError(t, multiErr)
				require.Equal(t, utxostore.MultiTxParentFailed, results[3].Status, "%v", results[3].Err)

				if tc.releaseFails {
					require.ErrorContains(t, results[3].Err, "whose parent failed, failed")
					require.Equal(t, []chainhash.Hash{*tx.TxIDChainHash()}, failing.unchecked)
					require.True(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating, "T's record is left when its release fails")

					return
				}

				if tc.passing {
					require.True(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating, "T's record was released though another writer may finish it")

					return
				}

				_, err = store.Get(ctx, tx.TxIDChainHash(), fields.Fee)
				require.True(t, errors.Is(err, errors.ErrTxNotFound), "T's record was left: %v", err)
			} else {
				var (
					claimErr, releaseErr error
					released             bool
				)

				listCtx, cancelList := context.WithCancel(ctx)
				defer cancelList()

				widths := utxostore.UniformSpendAndCreateMultiWidths(64)
				released0 := make(chan struct{})

				rec := newNettedRecorder(store)
				if tc.cancel {
					widths.Spend = 1
					rec.before = map[string]func(){callSpend: func() { <-released0 }}
				}

				indeterminate := teranode_aerospike.IndeterminateRollbacksForTest()

				if tc.releaseFails {
					rec.releaseErr = failRelease(c)
				}

				if tc.outOfTime {
					var first sync.Once

					widths.CallBound = 2 * time.Second
					rec.beforeReverse = func(ctx context.Context, _ chainhash.Hash) { first.Do(func() { <-ctx.Done() }) }
				}

				rec.beforeClaims = func(ctx context.Context, parents []*bt.Tx, claims [][]utxostore.PrefilledSpend, h uint32, ignoreLocked bool) {
					for n, parent := range parents {
						if parent.TxIDChainHash().IsEqual(q.TxIDChainHash()) {
							claimErr = store.WriteClaims(ctx, []*bt.Tx{parent}, [][]utxostore.PrefilledSpend{claims[n]}, h, ignoreLocked)[0]
						}
					}

					released, releaseErr = utxostore.ReleaseRefusedUnfinished(ctx, store, q, height)

					if tc.cancel {
						cancelList()
					}

					close(released0)
				}

				if tc.stop {
					store.SetReverseAfterProbeForTest(func(txid chainhash.Hash) bool { return txid.IsEqual(tx.TxIDChainHash()) })
				}

				results, multiErr := utxostore.DefaultSpendAndCreateMulti(listCtx, rec, widths, list, height, utxostore.WithIgnoreLocked(true))
				require.NoError(t, claimErr)
				require.NoError(t, releaseErr)
				require.True(t, released)

				if tc.cancel {
					require.Error(t, multiErr, "the list was not stopped by the cancel")
				} else {
					require.NoError(t, multiErr)
					require.Equal(t, utxostore.MultiTxFailed, results[3].Status, "%v", results[3].Err)
				}

				if tc.outOfTime {
					require.ErrorContains(t, results[3].Err, "no time left to check")
					// Q's probe runs out of time part way and T's never starts: both are reported and counted.
					require.ElementsMatch(t, []chainhash.Hash{*q.TxIDChainHash(), *tx.TxIDChainHash()}, rec.unchecked)
					require.InDelta(t, 2, teranode_aerospike.IndeterminateRollbacksForTest()-indeterminate, 0)
				} else if tc.stop {
					// The give-back stopped after its probe is a give-back that did not complete.
					require.Equal(t, []chainhash.Hash{*tx.TxIDChainHash()}, rec.unchecked)
					require.InDelta(t, 1, teranode_aerospike.IndeterminateRollbacksForTest()-indeterminate, 0)
				} else if tc.releaseFails {
					require.ErrorContains(t, results[4].Err, "whose parent a release deleted, failed")
					require.Equal(t, []chainhash.Hash{*c.TxIDChainHash()}, rec.unchecked)
					require.InDelta(t, 1, teranode_aerospike.IndeterminateRollbacksForTest()-indeterminate, 0)
					require.True(t, readRaw(t, client, store, c.TxIDChainHash()).Creating, "C's record is left when its release fails")

					return
				} else {
					require.Empty(t, rec.unchecked)
					require.InDelta(t, 0, teranode_aerospike.IndeterminateRollbacksForTest()-indeterminate, 0)
				}

				if tc.stop || tc.outOfTime {
					resp, spendErr := store.GetSpend(ctx, &utxostore.Spend{TxID: p.TxIDChainHash(), Vout: 0})
					require.NoError(t, spendErr)
					require.NotNil(t, resp.SpendingData, "the claim on P:0 did not land after the release")
					require.True(t, resp.SpendingData.TxID.IsEqual(tx.TxIDChainHash()))

					store.SetReverseAfterProbeForTest(nil)

					repeat, repeatErr := store.SpendAndCreateMulti(ctx, list, height, utxostore.WithIgnoreLocked(true))
					require.NoError(t, repeatErr)
					require.Equal(t, utxostore.MultiTxParentFailed, repeat[3].Status, "%v", repeat[3].Err)
				}
			}

			// The fallback refuses Q at its frozen or immature input and releases it.
			_, err = utxostore.ReleaseRefusedUnfinished(ctx, store, q, height)
			if err != nil {
				require.True(t, errors.Is(err, errors.ErrTxNotFound), "%v", err)
			}

			for _, gone := range []*bt.Tx{q, tx} {
				_, err = store.Get(ctx, gone.TxIDChainHash(), fields.Fee)
				require.True(t, errors.Is(err, errors.ErrTxNotFound), "%s: %v", gone.TxIDChainHash(), err)
			}

			for _, outpoint := range []*utxostore.Spend{{TxID: r.TxIDChainHash(), Vout: 0}, {TxID: p.TxIDChainHash(), Vout: 0}} {
				resp, spendErr := store.GetSpend(ctx, outpoint)
				require.NoError(t, spendErr)
				require.Nil(t, resp.SpendingData, "%s:%d still names %v", outpoint.TxID, outpoint.Vout, resp.SpendingData)
			}

			if tc.grandchild {
				require.False(t, readRaw(t, client, store, c.TxIDChainHash()).Exists, "C's record was left")
				requireUnspent(t, store, w, 0)
			}
		})
	}
}

// failRelease fails the list's release of tx.
func failRelease(tx *bt.Tx) func(chainhash.Hash) error {
	return func(txid chainhash.Hash) error {
		if txid.IsEqual(tx.TxIDChainHash()) {
			return errors.NewStorageError("injected release failure")
		}

		return nil
	}
}

// A list that finds T's record marked by a release still running carries the release on and writes T
// again, on each path that writes a found record, so the release's delete cannot leave T's inputs spent
// by no record.
func TestNettedListWriteCarriesOnAReleaseItFinds(t *testing.T) {
	for k, path := range []string{"root", "level", "tail", "plain level"} {
		t.Run(path, func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			const height = 1800

			lock := uint32(0x7d100600) + uint32(k)*0x10 //nolint:gosec // four rows

			a, b := nettedOutside(t, lock), nettedOutside(t, lock+1)
			for _, outside := range []*bt.Tx{a, b} {
				_, _, err := store.SpendAndCreate(ctx, outside, height-1, utxostore.WithCreateOnly())
				require.NoError(t, err)
			}

			// T spends A:0, and on every path but the root also P:0, P being in the list.
			p := nettedSpendOutput(t, b, 0)
			p.LockTime = lock + 2

			tx := nettedSpendOutput(t, a, 0)
			tx.LockTime = lock + 3

			list := []*bt.Tx{tx}
			if path != "root" {
				nettedAddInput(t, tx, p, 0)
				list = []*bt.Tx{p, tx}
			}

			_, err := store.CreateUnfinished(ctx, tx, height)
			require.NoError(t, err)

			// Release R of T pauses after its give-back, so the list's spends of T's inputs land after it.
			var paused atomic.Bool

			pausedAt, proceed, released := make(chan struct{}), make(chan struct{}), make(chan struct{})

			store.SetSettleAfterStepForTest(func(step int) bool {
				if step == 3 && paused.CompareAndSwap(false, true) {
					close(pausedAt)
					<-proceed
				}

				return false
			})
			t.Cleanup(func() { store.SetSettleAfterStepForTest(nil) })

			go func() {
				defer close(released)

				_, _ = utxostore.ReleaseRefusedUnfinished(ctx, store, tx, height)
			}()

			<-pausedAt
			require.ErrorIs(t, store.FinishFoundUnfinished(ctx, tx, *tx.TxIDChainHash()), errors.ErrTxConflicting)

			rec := newNettedRecorder(store)
			opts := []utxostore.CreateOption{utxostore.WithIgnoreLocked(true)}

			switch path {
			case "tail":
				rec.unfitting = tx.TxIDChainHash()
			case "plain level":
				opts = append(opts, utxostore.WithMinedBlockInfo(utxostore.MinedBlockInfo{BlockID: 7, BlockHeight: height, OnLongestChain: true}))
			}

			results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(64), list, height, opts...)
			require.NoError(t, err)

			last := results[len(results)-1]
			require.Equal(t, utxostore.MultiTxCreated, last.Status, "%v", last.Err)

			// R carries on to its delete, which finds T finished and leaves it.
			close(proceed)
			<-released

			data := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, tx.TxIDChainHash(), data), "T has no record")
			require.False(t, data.Conflicting)
			require.False(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating)
			requireSpender(t, store, a, 0, tx, 0)

			if path != "root" {
				requireSpender(t, store, p, 0, tx, 1)
			}
		})
	}

	// Another list creates T again after the list's release, and another release marks it, before the
	// list's next write: marks is how many of the list's writes find T marked.
	for _, tc := range []struct {
		name  string
		marks int
		// deleteBeforeLastRelease: another release deletes T after the last write's spends landed, so the
		// list's last release finds no record and gives nothing back.
		deleteBeforeLastRelease bool
	}{
		{name: "a record marked again before the rewrite is carried on again", marks: 2},
		{name: "a record marked before every write fails the transaction, naming nothing", marks: utxostore.MaxMarkedWrites},
		{name: "a record another release deletes before the last release has the last spends given back", marks: utxostore.MaxMarkedWrites, deleteBeforeLastRelease: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			const height = 1800

			lock := uint32(0x7d100800) + uint32(tc.marks)*0x10 //nolint:gosec // three rows
			if tc.deleteBeforeLastRelease {
				lock++
			}

			a := nettedOutside(t, lock)
			_, _, err := store.SpendAndCreate(ctx, a, height-1, utxostore.WithCreateOnly())
			require.NoError(t, err)

			tx := nettedSpendOutput(t, a, 0)

			key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), tx.TxIDChainHash()[:])
			require.NoError(t, err)

			var (
				writes  int
				markErr error
			)

			rec := newNettedRecorder(store)
			rec.beforeCombined = func(*bt.Tx) {
				if writes++; writes > tc.marks {
					return
				}

				if _, createErr := store.CreateUnfinished(ctx, tx, height); createErr != nil && !errors.Is(createErr, errors.ErrTxExists) {
					markErr = createErr
				}

				if putErr := client.Put(nil, key, aerospike.BinMap{fields.Conflicting.String(): true}); putErr != nil {
					markErr = putErr
				}
			}

			releases := 0
			rec.releaseErr = func(chainhash.Hash) error {
				if releases++; tc.deleteBeforeLastRelease && releases == utxostore.MaxMarkedWrites {
					if _, delErr := client.Delete(nil, key); delErr != nil {
						return delErr
					}
				}

				return nil
			}

			results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(64), []*bt.Tx{tx}, height, utxostore.WithIgnoreLocked(true))
			require.NoError(t, err)
			require.NoError(t, markErr)

			if tc.marks == utxostore.MaxMarkedWrites {
				require.Equal(t, utxostore.MultiTxFailed, results[0].Status)
				require.ErrorContains(t, results[0].Err, "on each of 3 writes")
				require.False(t, readRaw(t, client, store, tx.TxIDChainHash()).Exists, "T keeps a record")
				requireUnspent(t, store, a, 0)

				return
			}

			require.Equal(t, utxostore.MultiTxCreated, results[0].Status, "%v", results[0].Err)
			require.Equal(t, tc.marks+1, writes)
			require.False(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating)
			requireSpender(t, store, a, 0, tx, 0)
		})
	}

	t.Run("a finished conflicting record is left as it is", func(t *testing.T) {
		_, store := newNettedStore(t)
		ctx := context.Background()

		tx := nettedSpendOutput(t, nettedOutside(t, 0x7d100700), 0)

		_, err := store.CreateUnfinished(ctx, tx, 1800)
		require.NoError(t, err)

		settled, err := utxostore.SettleRefusedUnfinished(ctx, store, tx, 1800)
		require.NoError(t, err)
		require.True(t, settled)
		require.NoError(t, store.FinishFoundUnfinished(ctx, tx, *tx.TxIDChainHash()))
	})

	// A release deletes the marked record the finish found, and another list creates T again unfinished,
	// before the finish reads it: the replacement is not finished and T is not answered as existing.
	t.Run("a record created again between the finish and its read is not finished", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1800

		a := nettedOutside(t, 0x7d100710)
		_, _, err := store.SpendAndCreate(ctx, a, height-1, utxostore.WithCreateOnly())
		require.NoError(t, err)

		tx := nettedSpendOutput(t, a, 0)

		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), tx.TxIDChainHash()[:])
		require.NoError(t, err)

		_, err = store.CreateUnfinished(ctx, tx, height)
		require.NoError(t, err)
		require.NoError(t, client.Put(nil, key, aerospike.BinMap{fields.Conflicting.String(): true}))

		var recreateErr error

		store.SetFoundFinishBeforeReadForTest(func() {
			store.SetFoundFinishBeforeReadForTest(nil)

			if _, delErr := client.Delete(nil, key); delErr != nil {
				recreateErr = delErr

				return
			}

			_, recreateErr = store.CreateUnfinished(ctx, tx, height)
		})

		_, _, err = store.SpendAndCreate(ctx, tx, height)
		require.NoError(t, recreateErr)
		require.Error(t, err)
		require.False(t, errors.Is(err, errors.ErrTxExists), "answered as existing: %v", err)
		require.ErrorContains(t, err, "created again")

		raw := readRaw(t, client, store, tx.TxIDChainHash())
		require.True(t, raw.Creating, "the replacement was finished")
		requireSpender(t, store, a, 0, tx, 0)
	})

	// The same, between the finish the filter refused and the finish's own read of the record.
	t.Run("a record created again between a refused finish and its first read is not finished", func(t *testing.T) {
		client, store := newNettedStore(t)
		ctx := context.Background()

		const height = 1800

		a := nettedOutside(t, 0x7d100711)
		_, _, err := store.SpendAndCreate(ctx, a, height-1, utxostore.WithCreateOnly())
		require.NoError(t, err)

		tx := nettedSpendOutput(t, a, 0)

		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), tx.TxIDChainHash()[:])
		require.NoError(t, err)

		_, err = store.CreateUnfinished(ctx, tx, height)
		require.NoError(t, err)
		require.NoError(t, client.Put(nil, key, aerospike.BinMap{fields.Conflicting.String(): true}))

		var recreateErr error

		store.SetFinishFilteredBeforeReadForTest(func() {
			store.SetFinishFilteredBeforeReadForTest(nil)

			if _, delErr := client.Delete(nil, key); delErr != nil {
				recreateErr = delErr

				return
			}

			_, recreateErr = store.CreateUnfinished(ctx, tx, height)
		})

		_, _, err = store.SpendAndCreate(ctx, tx, height)
		require.NoError(t, recreateErr)
		require.Error(t, err)
		require.False(t, errors.Is(err, errors.ErrTxExists), "answered as existing: %v", err)
		require.ErrorContains(t, err, "created again")
		require.True(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating, "the replacement was finished")
	})
}

// A record SetConflicting read finished, which is deleted and created again unfinished with its spend
// landed before the mark, is settled, giving its spend back, rather than marked while it holds it.
func TestSetConflictingSettlesARecordCreatedAgainBeforeItsMark(t *testing.T) {
	client, store := newNettedStore(t)
	ctx := context.Background()

	const height = 1800

	a := nettedOutside(t, 0x7d100720)
	_, _, err := store.SpendAndCreate(ctx, a, height-1, utxostore.WithCreateOnly())
	require.NoError(t, err)

	tx := nettedSpendOutput(t, a, 0)
	_, _, err = store.SpendAndCreate(ctx, tx, height)
	require.NoError(t, err)

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), tx.TxIDChainHash()[:])
	require.NoError(t, err)

	var recreateErr error

	store.SetConflictingBeforeMarkForTest(func() {
		store.SetConflictingBeforeMarkForTest(nil)

		if _, delErr := client.Delete(nil, key); delErr != nil {
			recreateErr = delErr

			return
		}

		if _, recreateErr = store.CreateUnfinished(ctx, tx, height); recreateErr != nil {
			return
		}

		_, recreateErr = store.SpendInputs(ctx, tx, height, lane.None, []bool{true}, utxostore.IgnoreFlags{IgnoreLocked: true})
	})

	_, _, err = store.SetConflicting(ctx, []chainhash.Hash{*tx.TxIDChainHash()}, true)
	require.NoError(t, err)
	require.NoError(t, recreateErr)

	require.False(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating, "the record was marked without its settle")
	requireUnspent(t, store, a, 0)
}

// On the level path a record the first wave found, and a release deleted before its level, is written
// again at its level with the list's lane position, so that position is held and not counted burned.
func TestNettedLevelPathHoldsTheLanePositionOfARecreatedRecord(t *testing.T) {
	_, store := newNettedStore(t, func(s *settings.Settings) { s.UtxoStore.LaneMigration = settings.LaneMigrationShadow })
	ctx := context.Background()

	const height = 1700

	a := nettedOutside(t, 0x7d000900)
	_, _, err := store.SpendAndCreate(ctx, a, height-1, utxostore.WithCreateOnly())
	require.NoError(t, err)

	p := nettedSpendOutput(t, a, 0)
	p.LockTime = 0x7d000901
	tx := nettedSpendOutput(t, p, 0)
	tx.LockTime = 0x7d000902

	// Another list's unfinished record of T, which this list's first wave finds.
	_, err = store.CreateUnfinished(ctx, tx, height)
	require.NoError(t, err)

	var (
		once       sync.Once
		released   bool
		releaseErr error
	)

	rec := newNettedRecorder(store)
	rec.beforeCombined = func(combined *bt.Tx) {
		if combined.TxIDChainHash().IsEqual(tx.TxIDChainHash()) {
			once.Do(func() { released, releaseErr = store.ReleaseUnfinished(ctx, tx, *tx.TxIDChainHash(), height) })
		}
	}

	store.SetLanePositionSource(tests.NewScriptedLanePositions(lane.Pack(203, 0x900), lane.Pack(203, 0x901)))
	t.Cleanup(func() { store.SetLanePositionSource(nil) })

	results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(64), []*bt.Tx{p, tx}, height, utxostore.WithIgnoreLocked(true))
	require.NoError(t, err)
	require.NoError(t, releaseErr)
	require.True(t, released, "the release did not run before T's level")
	require.Equal(t, utxostore.MultiTxCreated, results[1].Status, "%v", results[1].Err)
	require.Equal(t, lane.Pack(203, 0x901), results[1].Meta.LanePosition, "T was not written with the list's position")
	require.Empty(t, rec.burned, "a position a record holds was counted burned")
}

// requireSettles settles tx's record as conflicting and checks it is finished, conflicting and owns no
// input.
func requireSettles(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, tx *bt.Tx, height uint32) {
	t.Helper()

	ctx := context.Background()

	settled, err := utxostore.SettleRefusedUnfinished(ctx, store, tx, height)
	require.NoError(t, err)
	require.True(t, settled)
	require.False(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating)

	md, err := store.Get(ctx, tx.TxIDChainHash(), fields.Conflicting)
	require.NoError(t, err)
	require.True(t, md.Conflicting)

	spends, err := utxostore.GetSpends(tx)
	require.NoError(t, err)

	for _, sp := range spends {
		resp, err := store.GetSpend(ctx, sp)
		require.NoError(t, err)

		if resp.SpendingData != nil {
			require.NotEqual(t, *tx.TxIDChainHash(), *resp.SpendingData.TxID, "the settled record still owns %s:%d", sp.TxID, sp.Vout)
		}
	}
}

// requireSettled checks that T is conflicting, finished, and owns no output, and that W still holds x:0.
func requireSettled(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, s abandoned) {
	t.Helper()

	require.False(t, readRaw(t, client, store, s.t.TxIDChainHash()).Creating, "the settle clears T's creating bin")

	md, err := store.Get(context.Background(), s.t.TxIDChainHash(), fields.Conflicting)
	require.NoError(t, err)
	require.True(t, md.Conflicting)
	requireUnspent(t, store, s.q, 0)
	requireSpender(t, store, s.x, 0, s.w, 1)

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), s.t.TxIDChainHash()[:])
	require.NoError(t, err)
	rec, aErr := client.Get(nil, key, fields.DeleteAtHeight.String(), fields.ConflictingChildren.String())
	require.NoError(t, aErr)
	require.NotNil(t, rec.Bins[fields.DeleteAtHeight.String()], "a settled T gets a delete height, so the pruner removes it if M is never mined")

	qKey, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), s.q.TxIDChainHash()[:])
	require.NoError(t, err)
	qRec, aErr := client.Get(nil, qKey, fields.ConflictingChildren.String())
	require.NoError(t, aErr)
	require.Contains(t, qRec.Bins[fields.ConflictingChildren.String()], s.t.TxIDChainHash().CloneBytes(), "the parent lists T as a conflicting child")
}

// nettedOutside is an outside parent with one output, made distinct by lock.
func nettedOutside(t *testing.T, lock uint32) *bt.Tx {
	t.Helper()

	tx := nettedSpendOutput(t, tests.Tx, 0)
	tx.LockTime = lock

	return tx
}

// nettedAddInput adds an input of tx spending parent's output vout.
func nettedAddInput(t *testing.T, tx, parent *bt.Tx, vout uint32) {
	t.Helper()

	require.NoError(t, tx.FromUTXOs(&bt.UTXO{
		TxIDHash:      parent.TxIDChainHash(),
		Vout:          vout,
		LockingScript: parent.Outputs[vout].LockingScript,
		Satoshis:      parent.Outputs[vout].Satoshis,
	}))
	tx.Inputs[len(tx.Inputs)-1].UnlockingScript = tests.Tx.Inputs[0].UnlockingScript
}

// A finish that landed for a descendant and not its parent (a crash) leaves the parent releasable by
// no one: a release takes its marks off and answers not released, and a later write finishes it.
func TestReleaseLeavesARecordWhoseSpenderIsFinished(t *testing.T) {
	for _, row := range []struct {
		name         string
		seed         byte
		levels       int
		finished     int  // index in the list of the one record the stopped finish wrote
		markedRepeat bool // the parent was left marked, and the list is repeated instead of a release
		// givenBack: a settle marked the parent and gave back one of its spends. stamped: a settle marked
		// it and stamped its delete height. Either way the release leaves the settle's mark in place.
		givenBack, stamped bool
	}{
		{name: "a finished child", seed: 0xe4, levels: 3, finished: 2},
		{name: "a finished grandchild under an unfinished child", seed: 0xe5, levels: 4, finished: 3},
		{name: "a parent left marked, met by the list repeated", seed: 0xe6, levels: 3, finished: 2, markedRepeat: true},
		{name: "a parent a settle marked and gave a spend back keeps its mark", seed: 0xe7, levels: 3, finished: 2, givenBack: true},
		{name: "a parent a settle marked and stamped keeps its mark", seed: 0xe8, levels: 3, finished: 2, stamped: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			client, store := newNettedStore(t)
			ctx := context.Background()

			const height = 2400

			w := deepWorkload(t, row.seed, row.levels, 1)
			w.StoreRoots(t, store, height-1)

			parent, finished := w.Txs[1], w.Txs[row.finished]

			rec := newNettedRecorder(store)
			rec.finishOnly = func(txid chainhash.Hash) bool { return txid == *finished.TxIDChainHash() }

			_, _ = utxostore.DefaultSpendAndCreateMulti(ctx, rec, utxostore.UniformSpendAndCreateMultiWidths(8), w.Txs, height, utxostore.WithIgnoreLocked(true))

			require.False(t, readRaw(t, client, store, finished.TxIDChainHash()).Creating, "the stopped finish wrote the descendant")
			require.True(t, readRaw(t, client, store, parent.TxIDChainHash()).Creating, "the stopped finish left the parent")

			unfinished := w.Txs[1:row.finished]

			if row.givenBack || row.stamped {
				key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), parent.TxIDChainHash()[:])
				require.NoError(t, err)

				bins := aerospike.BinMap{fields.Conflicting.String(): true}
				if row.stamped {
					bins[fields.DeleteAtHeight.String()] = height + 288
				}

				require.NoError(t, client.Put(nil, key, bins))

				if row.givenBack {
					spends, spendsErr := utxostore.GetSpends(parent)
					require.NoError(t, spendsErr)
					require.NoError(t, store.Unspend(ctx, spends[:1]))
				}

				released, releaseErr := utxostore.ReleaseRefusedUnfinished(ctx, store, parent, height)
				require.NoError(t, releaseErr)
				require.False(t, released)
				require.True(t, readRaw(t, client, store, parent.TxIDChainHash()).Creating)
				require.True(t, conflictingBin(t, client, store, parent), "the settle's mark was taken off")

				return
			}

			if row.markedRepeat {
				key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), parent.TxIDChainHash()[:])
				require.NoError(t, err)
				require.NoError(t, client.Put(nil, key, aerospike.BinMap{fields.Conflicting.String(): true}))

				results, listErr := utxostore.DefaultSpendAndCreateMulti(ctx, store, utxostore.UniformSpendAndCreateMultiWidths(8), w.Txs, height, utxostore.WithIgnoreLocked(true))
				require.NoError(t, listErr)

				for i, r := range results {
					require.NotEqual(t, utxostore.MultiTxFailed, r.Status, "tx %d: %v", i, r.Err)
				}
			} else {
				released, err := utxostore.ReleaseRefusedUnfinished(ctx, store, parent, height)
				require.NoError(t, err)
				require.False(t, released)

				for _, tx := range unfinished {
					require.True(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating)
					require.False(t, conflictingBin(t, client, store, tx), "%s keeps the release's mark", tx.TxIDChainHash())
				}

				for _, tx := range unfinished {
					_, _, err := store.SpendAndCreate(ctx, tx, height, utxostore.WithIgnoreLocked(true))
					require.True(t, err == nil || errors.Is(err, errors.ErrTxExists), "%v", err)
				}
			}

			for _, tx := range unfinished {
				require.False(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating, "%s is finished by the later write", tx.TxIDChainHash())
				require.False(t, conflictingBin(t, client, store, tx))
			}

			requireSpender(t, store, parent, 0, w.Txs[2], 0)
		})
	}
}

// The release's spend check counts an input whose parent has no record as held, as a give-back skips
// it, and stops at its deadline: an ended context starts no read, so no mark is cleared.
func TestReleaseSpendCheck(t *testing.T) {
	_, store := newNettedStore(t)
	ctx := context.Background()

	a := nettedOutside(t, 0x7d100740)
	_, _, err := store.SpendAndCreate(ctx, a, 1599, utxostore.WithCreateOnly())
	require.NoError(t, err)

	tx := nettedSpendOutput(t, a, 0)
	_, _, err = store.SpendAndCreate(ctx, tx, 1600)
	require.NoError(t, err)

	held, err := store.HoldsSpendsForTest(ctx, tx, *tx.TxIDChainHash())
	require.NoError(t, err)
	require.True(t, held)

	ended, cancel := context.WithCancel(ctx)
	cancel()

	held, err = store.HoldsSpendsForTest(ended, tx, *tx.TxIDChainHash())
	require.Error(t, err)
	require.False(t, held)

	// The flag write behind a mark, a stamp and a release's clear starts nothing past the deadline.
	unfinished := nettedSpendOutput(t, nettedOutside(t, 0x7d100742), 0)
	_, err = store.CreateUnfinished(ctx, unfinished, 1600)
	require.NoError(t, err)

	marked, err := store.MarkUnfinishedConflictingForTest(ended, *unfinished.TxIDChainHash())
	require.Error(t, err)
	require.False(t, marked)

	md, err := store.Get(ctx, unfinished.TxIDChainHash(), fields.Conflicting)
	require.NoError(t, err)
	require.False(t, md.Conflicting, "the mark was written past the deadline")

	orphan := nettedSpendOutput(t, nettedOutside(t, 0x7d100741), 0)

	held, err = store.HoldsSpendsForTest(ctx, orphan, *orphan.TxIDChainHash())
	require.NoError(t, err)
	require.True(t, held, "an input whose parent has no record counts as held")
}

// conflictingBin reads tx's record's conflicting flag.
func conflictingBin(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, tx *bt.Tx) bool {
	t.Helper()

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), tx.TxIDChainHash()[:])
	require.NoError(t, err)

	rec, getErr := client.Get(nil, key, fields.Conflicting.String())
	require.NoError(t, getErr)

	conflicting, _ := rec.Bins[fields.Conflicting.String()].(bool)

	return conflicting
}

// refuseFirstPermits makes the store's recovery calls meet n connection-permit refusals, as in a
// permit storm, from when arm runs; n < 0 refuses every attempt.
func refuseFirstPermits(store *teranode_aerospike.Store, n int64) (arm func(), refused *atomic.Int64) {
	var armed atomic.Bool

	refused = &atomic.Int64{}

	store.SetPermitRefusedForTest(func(string) bool {
		if !armed.Load() || (n >= 0 && refused.Load() >= n) {
			return false
		}

		refused.Add(1)

		return true
	})

	return func() { armed.Store(true) }, refused
}

// TestNettedListWritePermitRefusals pins that a recovery call the client refused for a connection
// permit, which sent nothing, is sent again within its bound: the relay's finish of a found record and
// a list's probe for a release end as they would with no refusal, and fail as before past the bound.
func TestNettedListWritePermitRefusals(t *testing.T) {
	t.Run("relay", func(t *testing.T) {
		cases := []struct {
			name     string
			refusals int64
			wantErr  string
		}{
			{name: "a finish refused for a permit a few times finishes the found record", refusals: 3},
			// The read that tells a list's record from a create-first one runs first, under the same budget.
			{name: "a found record's read refused past the budget fails within it", refusals: -1, wantErr: "whether a list wrote it could not be read"},
		}

		for n, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				client, store := newNettedStore(t)
				ctx := context.Background()

				const height = 1500

				x := nettedOutside(t, 0x7e100100+uint32(n)*0x10)
				_, _, err := store.SpendAndCreate(ctx, x, height-1, utxostore.WithCreateOnly())
				require.NoError(t, err)

				tx := nettedSpendOutput(t, x, 0)
				tx.LockTime = 0x7e100101 + uint32(n)*0x10

				_, err = store.CreateUnfinished(ctx, tx, height)
				require.NoError(t, err)

				// Far below the 120 s rollback bound the finish runs under, so the test shows the
				// relay stops at the budget and not at that bound.
				store.SetPermitRetryBudgetForTest(300 * time.Millisecond)

				arm, refused := refuseFirstPermits(store, tc.refusals)
				arm()

				start := time.Now()
				_, spends, err := store.SpendAndCreate(ctx, tx, height, utxostore.WithIgnoreLocked(true))
				elapsed := time.Since(start)

				require.Positive(t, refused.Load())
				require.NotEmpty(t, spends, "the relay's spends stay with the record")
				requireSpender(t, store, x, 0, tx, 0)

				if tc.wantErr == "" {
					require.True(t, errors.Is(err, errors.ErrTxExists), "main's answer for a transaction it already has: %v", err)
					require.False(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating, "the record is finished")

					return
				}

				require.ErrorContains(t, err, tc.wantErr)
				require.True(t, readRaw(t, client, store, tx.TxIDChainHash()).Creating, "the record is left for its next write")
				require.Less(t, elapsed, 10*time.Second, "the relay waits for permits only within its budget")
			})
		}
	})

	t.Run("list", func(t *testing.T) {
		cases := []struct {
			name          string
			seed          byte
			refusals      int64
			wantUnchecked bool
		}{
			{name: "a probe refused for a permit a few times checks the transaction", seed: 0x4c, refusals: 3},
			{name: "a probe refused past the call's bound reports it unchecked as before", seed: 0x4d, refusals: -1, wantUnchecked: true},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				client, store := newNettedStore(t)
				ctx := context.Background()

				const height = 1600

				w := tests.BuildMultiWorkload(t, tc.seed, 4, 3)
				w.StoreRoots(t, store, height-1)

				arm, refused := refuseFirstPermits(store, tc.refusals)

				rec := newNettedRecorder(store)
				rec.failSpend = w.Txs[3].TxIDChainHash()
				rec.beforeReverse = func(context.Context, chainhash.Hash) { arm() }

				widths := utxostore.UniformSpendAndCreateMultiWidths(64)
				widths.CallBound = 2 * time.Second

				results, err := utxostore.DefaultSpendAndCreateMulti(ctx, rec, widths, w.Txs, height, utxostore.WithIgnoreLocked(true))
				require.NoError(t, err)
				require.Positive(t, refused.Load(), "the probe met the refusals")
				require.Equal(t, utxostore.MultiTxFailed, results[3].Status)
				require.True(t, readRaw(t, client, store, w.Txs[3].TxIDChainHash()).Creating)

				if tc.wantUnchecked {
					require.Contains(t, rec.unchecked, *w.Txs[3].TxIDChainHash())

					return
				}

				require.Empty(t, rec.unchecked, "every probe ran")
			})
		}
	})
}
