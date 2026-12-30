package pruner

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	aeroTest "github.com/bsv-blockchain/testcontainers-aerospike-go"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// fakeSweepStore scripts the store methods the creating-sweep uses; everything
// else falls through to the null store's no-ops.
// sweepToken is the attempt token of the creating records in these tests. A creating record with
// no token was not written by a create-first attempt, and the sweep only clears it.
var sweepToken = []byte{0x5e}

type fakeSweepStore struct {
	*nullstore.NullStore

	stale           []chainhash.Hash
	queryErr        error
	queryBefore     []uint32
	getResp         map[chainhash.Hash]*meta.Data
	getErrs         map[chainhash.Hash]error
	getReads        []chainhash.Hash
	spendErr        error
	spendIncomplete bool
	spendSpends     []*utxo.Spend
	finalizeErr     error
	beginDeclined   bool
	// beginErr is what BeginCreateFirstRollback fails with, and spendWait what SpendWaitTimeout
	// answers, which is how long a rollback keeps trying a claim that a live lease refuses.
	beginErr  error
	spendWait time.Duration

	takeDeclined bool
	clearResult  bool
	clearErr     error

	spendOpts []utxo.CreateOption
	events    []string
	began     []chainhash.Hash
	unspent   [][]*utxo.Spend
	// unspendGuards holds, per Unspend call, the reversal guard its context carried.
	unspendGuards []utxo.ReversalGuard
	unspendFn     func(spends []*utxo.Spend) error
	ended         []chainhash.Hash
	taken         [][]byte
	cleared       []chainhash.Hash

	spends         []chainhash.Hash
	finalized      []chainhash.Hash
	setConflicting []chainhash.Hash
	// setConflictingErr is the error SetConflicting returns after it recorded the hashes.
	setConflictingErr error
	unlocked          []chainhash.Hash
	lastLimit         int
	onUnlock          func()
	// unlockErrs is popped once per SetLocked(false) call; a nil entry or an empty list succeeds.
	unlockErrs   []error
	unlockCalls  int
	onGet        func()
	txUnreadable map[chainhash.Hash]bool
	endErr       error
	releaseErr   error

	// leaseDeclined makes TakeSpendLease refuse a record it would otherwise grant, and leaseErr
	// makes it fail. Without them the fake grants a lease as the store does: only for a record that
	// is creating and not rolling back.
	leaseDeclined bool
	leaseErr      error
	// leasesLive is popped once per SpendLeasesLive call; false when exhausted. leasesLiveErr fails
	// every call.
	leasesLive    []bool
	leasesLiveErr error

	leaseTokens  [][]byte
	leasesTaken  [][]byte
	leasesFreed  [][]byte
	liveReads    int
	releaseCalls int
	// trace records every call of the roll-forward and rollback protocol in order, the spend and
	// the finalize included. events keeps the calls that write the rollback state.
	trace []string
	// spendResp and spendReadErr are what GetSpend answers for every output.
	spendResp    *utxo.SpendResponse
	spendReadErr error
	// spendScript, when set, is popped once per SpendAndCreate call in place of spendErr and spendSpends.
	spendScript []scriptedSpend
	// onSpend runs as each SpendAndCreate call starts.
	onSpend func()
	// parentReads and parentReadErrs answer BatchDecorate by hash, a hash in neither not found, and
	// decorateErr fails the whole call. With all three unset BatchDecorate is the null store's.
	parentReads    map[chainhash.Hash]*meta.Data
	parentReadErrs map[chainhash.Hash]error
	decorateErr    error
	// largestDecorate is the most items one BatchDecorate call was given.
	largestDecorate int
}

// scriptedSpend is one SpendAndCreate answer of fakeSweepStore.spendScript.
type scriptedSpend struct {
	err    error
	spends []*utxo.Spend
}

func (f *fakeSweepStore) GetSpend(context.Context, *utxo.Spend) (*utxo.SpendResponse, error) {
	return f.spendResp, f.spendReadErr
}

// fakeLease is the lease the fake grants.
var fakeLease = []byte{0xaa, 0xbb}

func (f *fakeSweepStore) record(event string) {
	f.events = append(f.events, event)
	f.trace = append(f.trace, event)
}

func (f *fakeSweepStore) TakeSpendLease(_ context.Context, hash *chainhash.Hash, attempt []byte) ([]byte, bool, error) {
	f.trace = append(f.trace, "lease")
	f.leaseTokens = append(f.leaseTokens, attempt)

	if f.leaseErr != nil {
		return nil, false, f.leaseErr
	}

	md, ok := f.getResp[*hash]
	if !ok || !md.Creating || md.RollingBack || f.leaseDeclined {
		return nil, false, nil
	}

	f.leasesTaken = append(f.leasesTaken, fakeLease)

	return fakeLease, true, nil
}

func (f *fakeSweepStore) ReleaseSpendLease(_ context.Context, _ *chainhash.Hash, _, lease []byte) error {
	f.trace = append(f.trace, "unlease")
	f.leasesFreed = append(f.leasesFreed, lease)

	return nil
}

func (f *fakeSweepStore) SpendLeasesLive(_ context.Context, _ *chainhash.Hash, _ []byte) (bool, error) {
	f.trace = append(f.trace, "leases")
	f.liveReads++

	if f.leasesLiveErr != nil {
		return false, f.leasesLiveErr
	}

	if len(f.leasesLive) > 0 {
		live := f.leasesLive[0]
		f.leasesLive = f.leasesLive[1:]

		return live, nil
	}

	return false, nil
}

func (f *fakeSweepStore) SetLocked(_ context.Context, txHashes []chainhash.Hash, value bool) error {
	if !value {
		f.unlockCalls++

		if len(f.unlockErrs) > 0 {
			err := f.unlockErrs[0]
			f.unlockErrs = f.unlockErrs[1:]

			if err != nil {
				return err
			}
		}

		if f.onUnlock != nil {
			f.onUnlock()
		}

		f.unlocked = append(f.unlocked, txHashes...)
	}

	return nil
}

func (f *fakeSweepStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, requested ...fields.FieldName) error {
	if f.parentReads == nil && f.parentReadErrs == nil && f.decorateErr == nil {
		return f.NullStore.BatchDecorate(ctx, items, requested...)
	}

	f.largestDecorate = max(f.largestDecorate, len(items))

	if f.decorateErr != nil {
		return f.decorateErr
	}

	for _, item := range items {
		if err, ok := f.parentReadErrs[item.Hash]; ok {
			item.Err = err
		} else if md, ok := f.parentReads[item.Hash]; ok {
			if md != nil {
				snapshot := *md
				item.Data = &snapshot
			}
		} else {
			item.Err = errors.NewTxNotFoundError("not found")
		}
	}

	return nil
}

func (f *fakeSweepStore) QueryStaleCreatingTxs(_ context.Context, before uint32, limit int) ([]chainhash.Hash, error) {
	f.lastLimit = limit
	f.queryBefore = append(f.queryBefore, before)

	return f.stale, f.queryErr
}

// QueryCreatingTxsInRange is what a pass at lanes reads: the same stale records.
func (f *fakeSweepStore) QueryCreatingTxsInRange(context.Context, uint32, uint32) ([]utxo.CreatingTx, error) {
	found := make([]utxo.CreatingTx, 0, len(f.stale))
	for _, hash := range f.stale {
		found = append(found, utxo.CreatingTx{Hash: hash})
	}

	return found, f.queryErr
}

func (f *fakeSweepStore) Get(_ context.Context, hash *chainhash.Hash, requested ...fields.FieldName) (*meta.Data, error) {
	f.getReads = append(f.getReads, *hash)

	if err, ok := f.getErrs[*hash]; ok {
		return nil, err
	}

	if f.txUnreadable[*hash] && slices.Contains(requested, fields.Tx) {
		return nil, errors.NewStorageError("the external transaction blob of %s is gone", hash.String())
	}

	if md, ok := f.getResp[*hash]; ok {
		snapshot := *md
		// Only a read that asks for the lock gets it, so a sweep read that omits fields.Locked shows.
		snapshot.Locked = md.Locked && slices.Contains(requested, fields.Locked)

		if f.onGet != nil {
			f.onGet()
		}

		return &snapshot, nil
	}

	return nil, errors.NewTxNotFoundError("not found")
}

// SpendAndCreate is how the sweeper re-spends (WithSpendOnly) after #1326 removed
// Store.Spend; record the call and return the injected spend error. On success it
// returns one no-error spend per input so the sweep's completeness guard is satisfied.
func (f *fakeSweepStore) SpendAndCreate(_ context.Context, tx *bt.Tx, _ uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	f.spends = append(f.spends, *tx.TxIDChainHash())
	f.spendOpts = opts
	f.trace = append(f.trace, "spend")

	if f.onSpend != nil {
		f.onSpend()
	}

	if len(f.spendScript) > 0 {
		next := f.spendScript[0]
		f.spendScript = f.spendScript[1:]

		if next.err != nil {
			return nil, next.spends, next.err
		}
	} else if f.spendErr != nil {
		return nil, f.spendSpends, f.spendErr
	}

	if f.spendIncomplete {
		// A nil top-level error but no per-input spends — models a swallowed per-input
		// error (e.g. the "already blessed" fallback) that must NOT be treated as success.
		return nil, nil, nil
	}

	spent := make([]*utxo.Spend, len(tx.Inputs))
	for i := range spent {
		spent[i] = &utxo.Spend{}
	}

	return nil, spent, nil
}

func (f *fakeSweepStore) FinalizeTransaction(_ context.Context, tx *bt.Tx, _, _ []byte) error {
	f.finalized = append(f.finalized, *tx.TxIDChainHash())
	f.trace = append(f.trace, "finalize")

	return f.finalizeErr
}

func (f *fakeSweepStore) GetMeta(_ context.Context, hash *chainhash.Hash, data *meta.Data) error {
	md, ok := f.getResp[*hash]
	if !ok {
		return errors.NewTxNotFoundError("not found")
	}

	*data = *md

	return nil
}

func (f *fakeSweepStore) BeginCreateFirstRollback(_ context.Context, hash *chainhash.Hash, _ []byte) (bool, error) {
	f.record("begin")
	f.began = append(f.began, *hash)

	if f.beginErr != nil {
		return false, f.beginErr
	}

	return !f.beginDeclined, nil
}

func (f *fakeSweepStore) SpendWaitTimeout() time.Duration { return f.spendWait }

func (f *fakeSweepStore) Unspend(ctx context.Context, spends []*utxo.Spend, _ ...bool) error {
	f.record("unspend")

	guard, _ := utxo.ReversalGuardFrom(ctx)
	f.unspendGuards = append(f.unspendGuards, guard)
	f.unspent = append(f.unspent, spends)

	if f.unspendFn != nil {
		return f.unspendFn(spends)
	}

	return nil
}

func (f *fakeSweepStore) EndCreateFirstRollback(_ context.Context, hash *chainhash.Hash, _ []byte) error {
	f.record("end")
	f.ended = append(f.ended, *hash)

	return f.endErr
}

func (f *fakeSweepStore) TakeRollbackHold(_ context.Context, _ *chainhash.Hash, attempt []byte) (bool, error) {
	f.record("take")
	f.taken = append(f.taken, attempt)

	return !f.takeDeclined, nil
}

func (f *fakeSweepStore) ReleaseRollbackHold(_ context.Context, _ *chainhash.Hash, _ []byte) error {
	f.record("release")
	f.releaseCalls++

	return f.releaseErr
}

func (f *fakeSweepStore) ClearCreateFirstHold(_ context.Context, hash *chainhash.Hash, adopt bool) (bool, error) {
	f.record("clear")
	f.cleared = append(f.cleared, *hash)

	if adopt {
		return false, errors.NewProcessingError("the sweep never adopts a hold")
	}

	return f.clearResult, f.clearErr
}

func (f *fakeSweepStore) SetConflicting(_ context.Context, txHashes []chainhash.Hash, _ bool) ([]*utxo.Spend, []chainhash.Hash, error) {
	f.setConflicting = append(f.setConflicting, txHashes...)
	return nil, nil, f.setConflictingErr
}

func newSweepServer(t *testing.T, store utxo.Store) *Server {
	t.Helper()

	initPrometheusMetrics()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.Pruner.CreatingTxSweepMinAgeBlocks = 2

	return &Server{
		logger:       ulogger.NewErrorTestLogger(t),
		settings:     tSettings,
		utxoStore:    store,
		handOffDelay: time.Millisecond,
	}
}

// oneOutputTx returns a minimal tx (distinct txid via the vout index) usable as md.Tx.
func oneOutputTx(vout uint32) *bt.Tx {
	tx := bt.NewTx()
	in := &bt.Input{PreviousTxOutIndex: vout, PreviousTxSatoshis: 1000, PreviousTxScript: bscript.NewFromBytes([]byte{0x51}), UnlockingScript: bscript.NewFromBytes([]byte{})}
	_ = in.PreviousTxIDAdd(&chainhash.Hash{})
	tx.Inputs = append(tx.Inputs, in)
	tx.Outputs = append(tx.Outputs, &bt.Output{Satoshis: 1000, LockingScript: bscript.NewFromBytes([]byte{0x51})})

	return tx
}

func TestSweepCreatingTxsRollsForward(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
	}

	ba := blockassembly.NewMock()
	ba.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

	s := newSweepServer(t, store)
	s.blockAssemblyClient = ba
	s.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.spends, "must attempt to spend the stale creating tx")
	require.Equal(t, []string{"lease", "spend", "finalize"}, store.trace, "the lease comes before the spend, and a finalized record needs no release")
	require.Empty(t, store.leasesFreed)
	require.Equal(t, []chainhash.Hash{hashA}, store.finalized, "a successful re-spend must be finalized")
	require.Equal(t, []chainhash.Hash{hashA}, store.unlocked, "a rolled-forward record must be unlocked so its outputs are spendable")
	require.Empty(t, store.setConflicting, "no double-spend, so nothing marked conflicting")
}

// TestSweepCreatingTxsOnlyCompletesARecordThatBelongsToABlock covers a creating record whose
// transaction is in a block: it carries block IDs, or the stamp that the pre-flight of a
// longest-chain mark leaves on a creating record. The sweep would roll back any other record whose
// inputs can never be spent, and would announce any other record it completes to block assembly. A
// rollback unspends by txid, so for this record it would free outputs that a mined transaction
// spent, and an announce would offer a mined transaction for the next template. The sweep does
// neither: it completes the record, and at lanes, where no mined write unlocks it, it unlocks it.
func TestSweepCreatingTxsOnlyCompletesARecordThatBelongsToABlock(t *testing.T) {
	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	records := map[string]meta.Data{
		"owed the longest-chain mark": {Creating: true, Attempt: sweepToken, Tx: txA, MarkOwed: true},
		"carrying block IDs":          {Creating: true, Attempt: sweepToken, Tx: txA, BlockIDs: []uint32{7}},
	}

	steps := []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationShadow, settings.LaneMigrationLanes}

	for name, record := range records {
		t.Run("a record "+name+" whose inputs can never be spent is not rolled back", func(t *testing.T) {
			ns, err := nullstore.NewNullStore()
			require.NoError(t, err)

			md := record

			store := &fakeSweepStore{
				NullStore:   ns,
				stale:       []chainhash.Hash{hashA},
				getResp:     map[chainhash.Hash]*meta.Data{hashA: &md},
				spendErr:    errors.ErrSpent,
				spendSpends: []*utxo.Spend{{Vout: 1, Err: errors.ErrSpent}},
			}

			newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

			require.Equal(t, []chainhash.Hash{hashA}, store.spends, "the roll-forward is still tried")
			require.Empty(t, store.events, "no rollback is claimed, nothing is unspent and no rollback is ended")
			require.Empty(t, store.began)
			require.Empty(t, store.unspent)

			opts, err := utxo.ParseCreateOptions(store.spendOpts...)
			require.NoError(t, err)
			require.True(t, opts.IgnoreFlags.IgnoreLocked, "the re-spend of a transaction in a block ignores locks, as the pre-flight of the mark does")
		})

		for _, step := range steps {
			t.Run("a record "+name+" that is completed is not announced to block assembly, at "+string(step), func(t *testing.T) {
				ns, err := nullstore.NewNullStore()
				require.NoError(t, err)

				md := record

				store := &fakeSweepStore{
					NullStore: ns,
					stale:     []chainhash.Hash{hashA},
					getResp:   map[chainhash.Hash]*meta.Data{hashA: &md},
				}

				ba := blockassembly.NewMock()

				s := newSweepServer(t, store)
				s.settings.UtxoStore.LaneMigration = step
				s.blockAssemblyClient = ba
				s.sweepCreatingTxs(context.Background(), 100)

				require.Equal(t, []chainhash.Hash{hashA}, store.finalized, "the record is completed")
				ba.AssertNotCalled(t, "Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)

				if step == settings.LaneMigrationLanes {
					require.Equal(t, []chainhash.Hash{hashA}, store.unlocked, "at lanes no mined write unlocks it, so the sweep does")
				} else {
					require.Empty(t, store.unlocked, "the write that marks it mined unlocks it, not the sweep")
				}

				require.Empty(t, s.handOffs, "nothing is owed to block assembly for it")
			})
		}
	}

	// The record has no lane position, so at lanes too no row can have taken it.
	for _, step := range steps {
		t.Run("the same record with neither is rolled back, as before, at "+string(step), func(t *testing.T) {
			ns, err := nullstore.NewNullStore()
			require.NoError(t, err)

			store := &fakeSweepStore{
				NullStore:   ns,
				stale:       []chainhash.Hash{hashA},
				getResp:     map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
				spendErr:    errors.ErrSpent,
				spendSpends: []*utxo.Spend{{Vout: 1, Err: errors.ErrSpent}},
			}

			server := newSweepServer(t, store)
			server.settings.UtxoStore.LaneMigration = step
			server.sweepCreatingTxs(context.Background(), 100)

			require.Equal(t, []chainhash.Hash{hashA}, store.began, "an ordinary tentative record that cannot be completed is rolled back")
		})
	}
}

// TestSweepCreatingTxsDoesNotFinalizeIncompleteSpend is the ChiR1 sweep-side guard:
// a nil top-level spend error is not proof every input was spent (a per-input error
// could have been swallowed, e.g. by the "already blessed" fallback). The sweep must
// NOT finalize — finalizing would make the outputs spendable off an unspent input.
func TestSweepCreatingTxsDoesNotFinalizeIncompleteSpend(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:       ns,
		stale:           []chainhash.Hash{hashA},
		getResp:         map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		spendIncomplete: true, // nil error, but zero per-input spends returned
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.spends, "the sweep must attempt the spend")
	require.Empty(t, store.finalized, "an incomplete spend (nil error, missing per-input spends) must not be finalized")
	require.Empty(t, store.setConflicting, "an incomplete spend is not a double-spend")
}

// TestSweepCreatingTxsPassesLimit is the ChiR9 bound: the sweep must ask the store for
// a bounded page, not an unbounded result set.
func TestSweepCreatingTxsPassesLimit(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	store := &fakeSweepStore{NullStore: ns} // no stale txs; we only care about the limit passed

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, defaultCreatingSweepMaxPerPass, store.lastLimit, "a zero setting must fall back to the default per-pass cap")
}

func TestSweepCreatingTxsHonorsConfiguredLimit(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	store := &fakeSweepStore{NullStore: ns}

	s := newSweepServer(t, store)
	s.settings.Pruner.CreatingTxSweepMaxPerPass = 25

	s.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, 25, store.lastLimit, "the sweep must bound the query to the configured per-pass cap")
}

func TestSweepCreatingTxsRunsWithCreateFirstDisabled(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
	}

	ba := blockassembly.NewMock()
	ba.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

	s := newSweepServer(t, store)
	s.settings.UtxoStore.UseCreateFirstOrder = false
	s.blockAssemblyClient = ba
	s.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.finalized, "the sweep must heal stranded records whatever the feature flag says")
}

func TestSweepCreatingTxsAnnouncesBeforeUnlock(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()
	inpoints := subtree.TxInpoints{}

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA, Fee: 7, SizeInBytes: 99, TxInpoints: inpoints}},
	}

	var events []string

	store.onUnlock = func() { events = append(events, "unlock") }

	ba := blockassembly.NewMock()
	ba.On("Store", mock.Anything, mock.Anything, uint64(7), uint64(99), inpoints, mock.Anything).
		Run(func(mock.Arguments) { events = append(events, "store") }).
		Return(true, nil)

	s := newSweepServer(t, store)
	s.blockAssemblyClient = ba
	s.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"store", "unlock"}, events, "block assembly must be told before the record is unlocked")
	ba.AssertNumberOfCalls(t, "Store", 1)
}

func TestSweepCreatingTxsStoreFailureLeavesLocked(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
	}

	ba := blockassembly.NewMock()
	ba.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(false, errors.NewServiceError("ba down"))

	s := newSweepServer(t, store)
	s.blockAssemblyClient = ba
	s.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.finalized, "the record is finalized before the announce")
	require.Empty(t, store.unlocked, "a failed announce must leave the record locked")
}

func TestSweepCreatingTxsNoBlockAssemblyLeavesLocked(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.finalized)
	require.Empty(t, store.unlocked, "without a block assembly client the tx cannot be announced, so it stays locked")
}

// TestSweepCreatingTxsHonorsCancellation is the ChiR9 cancellation guard: a cancelled
// context must abort the roll-forward loop before doing per-tx work.
func TestSweepCreatingTxsHonorsCancellation(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	newSweepServer(t, store).sweepCreatingTxs(ctx, 100)

	require.Empty(t, store.spends, "a cancelled context must abort before any roll-forward re-spend")
	require.Empty(t, store.finalized)
}

func TestSweepCreatingTxsDoubleSpendRollsBack(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()
	failed := &utxo.Spend{Vout: 8, Err: errors.ErrSpent}

	store := &fakeSweepStore{
		NullStore:   ns,
		stale:       []chainhash.Hash{hashA},
		getResp:     map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		spendErr:    errors.ErrSpent,
		spendSpends: []*utxo.Spend{failed},
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"begin", "unspend", "release", "end"}, store.events, "a loser is marked rolling back, unspent, then its rollback ends")
	require.Equal(t, []string{"lease", "spend", "unlease", "leases", "begin", "unspend", "release", "end"}, store.trace,
		"the pass releases its own lease and reads the leases before it claims the rollback; the store decides inside the claim, so the rollback reads none")
	require.Equal(t, [][]byte{fakeLease}, store.leasesFreed, "the lease the pass took is the one it releases")
	require.Equal(t, []chainhash.Hash{hashA}, store.began)
	require.Len(t, store.unspent, 1)
	require.Len(t, store.unspent[0], len(txA.Inputs), "every input of the tx is unspent, not only the ones this pass took")
	require.Equal(t, txA.Inputs[0].PreviousTxOutIndex, store.unspent[0][0].Vout)
	require.Equal(t, hashA.String(), store.unspent[0][0].SpendingData.TxID.String())
	require.Equal(t, []chainhash.Hash{hashA}, store.ended)
	require.Empty(t, store.setConflicting, "a loser is deleted, not marked conflicting")
	require.Empty(t, store.finalized, "a loser must never be finalized")
}

// A rollback that did not begin, because the record is final, gone or owned by another caller,
// reversed nothing. The pass must not count it as progress, or a page that cannot converge reads
// as one that did.
func TestSweepCreatingTxsRollbackThatDidNotBeginIsNoProgress(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:     ns,
		stale:         []chainhash.Hash{hashA},
		getResp:       map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		spendErr:      errors.ErrSpent,
		spendSpends:   []*utxo.Spend{{Vout: 8, Err: errors.ErrSpent}},
		beginDeclined: true,
	}

	logger := newCapturingLogger()
	srv := newSweepServer(t, store)
	srv.logger = logger

	srv.sweepCreatingTxs(context.Background(), 100)

	require.Empty(t, store.unspent, "a rollback that did not begin reverses nothing")

	var stuck bool

	for _, line := range logger.captured() {
		if strings.Contains(line, "rolled forward 0 of 1 stale creating txs") {
			stuck = true
		}
	}

	require.True(t, stuck, "a pass whose only record was not rolled back made no progress and says so")
}

func TestSweepCreatingTxsEveryUnwinnableErrorRollsBack(t *testing.T) {
	for _, spendErr := range []error{errors.ErrSpent, errors.ErrTxConflicting, errors.ErrFrozen, errors.ErrUtxoHashMismatch, errors.ErrTxNotFound, errors.ErrUtxoSpendingTxPruned} {
		ns, err := nullstore.NewNullStore()
		require.NoError(t, err)

		txA := oneOutputTx(1)
		hashA := *txA.TxIDChainHash()

		store := &fakeSweepStore{
			NullStore: ns,
			stale:     []chainhash.Hash{hashA},
			getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
			spendErr:  spendErr,
		}

		newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

		require.Equal(t, []chainhash.Hash{hashA}, store.ended, "%v must roll the record back", spendErr)
		require.Empty(t, store.finalized)
	}
}

func TestSweepCreatingTxsRollsBackCreatingRecordWithMissingVout(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	missingVout := &bt.Input{PreviousTxOutIndex: 9, PreviousTxSatoshis: 1, PreviousTxScript: bscript.NewFromBytes([]byte{0x51}), UnlockingScript: bscript.NewFromBytes([]byte{})}
	require.NoError(t, missingVout.PreviousTxIDAdd(&chainhash.Hash{1}))
	txA.Inputs = append(txA.Inputs, missingVout)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		spendErr:  errors.NewTxNotFoundError("[SPEND_BATCH_LUA][%s] UTXO not found for vout 9", hashA.String()),
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.ended, "a record whose input names a missing vout must be rolled back and deleted")
	require.Empty(t, store.finalized)
	require.Equal(t, []string{"begin", "unspend", "release", "end"}, store.events)
}

func TestSweepCreatingTxsLockedParentRetriesNextBlock(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		spendErr:  errors.ErrTxLocked,
		// A per-input result makes the outcome of the spend known, so its lease is released.
		spendSpends: []*utxo.Spend{{Err: errors.ErrTxLocked}},
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.spends, "the spend is attempted")
	require.Empty(t, store.finalized, "a locked parent must not finalize")
	require.Empty(t, store.events, "a locked parent is transient: no rollback")
	require.Equal(t, []string{"lease", "spend", "unlease"}, store.trace, "the lease is taken before the spend and released once the spend has failed")
	require.Equal(t, [][]byte{fakeLease}, store.leasesFreed)
	require.Empty(t, store.unlocked)
}

// txWithParents returns a tx that spends one output of each given parent. The vout of the first
// input makes the txid distinct.
func txWithParents(vout uint32, parents ...chainhash.Hash) *bt.Tx {
	tx := oneOutputTx(vout)
	tx.Inputs = nil

	for i := range parents {
		in := &bt.Input{PreviousTxOutIndex: vout + uint32(i), PreviousTxSatoshis: 1000, PreviousTxScript: bscript.NewFromBytes([]byte{0x51}), UnlockingScript: bscript.NewFromBytes([]byte{})} //nolint:gosec // small test index
		_ = in.PreviousTxIDAdd(&parents[i])
		tx.Inputs = append(tx.Inputs, in)
	}

	return tx
}

// blockedParent is one parent that fails the re-spend of a creating record. state is what the
// store holds for the parent, and a nil state is a parent that is not in the store. spendErr is
// the error of its input (a locked parent when nil), and noTxID leaves the parent out of the
// result of the spend.
type blockedParent struct {
	state    *meta.Data
	readErr  error
	spendErr error
	noTxID   bool
	// notBlocking makes the spend of this parent's input succeed in the pass.
	notBlocking bool
}

// blockedPass is one pass of the sweep in the table below: the height it runs at, and what each
// parent of the record is in that pass.
type blockedPass struct {
	height  uint32
	parents []blockedParent
}

// A record that only a parent blocks is retried on every pass that takes it. With pruner_creatingTxSweepBlockedAgeBlocks
// above 0 it is rolled back when it is older than that age and the sweep has seen every parent that
// blocks it locked for at least that age. The age of a parent is what the sweep itself saw: the
// first pass that sees a parent locked only notes it. The height at which the parent was stored
// does not count, because no field says when its lock was taken.
func TestSweepCreatingTxsRollsBackARecordOnlyWhenItsParentsHaveBlockedItForLong(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	const (
		height = uint32(100)
		age    = uint32(20)
	)

	parentA := chainhash.HashH([]byte("parent a"))
	parentB := chainhash.HashH([]byte("parent b"))

	// A stored height that is long ago, to show that it does not count.
	locked := func() blockedParent { return blockedParent{state: &meta.Data{Locked: true, UnminedSince: 10}} }
	creating := func() blockedParent {
		return blockedParent{state: &meta.Data{Creating: true, UnminedSince: 10}, spendErr: errors.ErrTxCreating}
	}
	unlocked := func() blockedParent { return blockedParent{state: &meta.Data{UnminedSince: 10}} }
	spendable := func() blockedParent { return blockedParent{state: &meta.Data{UnminedSince: 10}, notBlocking: true} }

	pass := func(at uint32, parents ...blockedParent) blockedPass {
		return blockedPass{height: at, parents: parents}
	}

	cases := []struct {
		name         string
		setting      uint32
		childSince   uint32
		passes       []blockedPass
		restart      bool // a new process runs the last pass: it has no notes
		limit        int
		wantRollback bool
		noParentRead bool
		// spendResp and spendReadErr are what a read of the record's own outputs answers.
		spendResp    *utxo.SpendResponse
		spendReadErr error
	}{
		{name: "the rule is off", setting: 0, childSince: 10, passes: []blockedPass{pass(80, locked()), pass(height, locked())}, noParentRead: true},
		{name: "the sweep has seen the parent locked for exactly the age", setting: age, childSince: 10, passes: []blockedPass{pass(height-age, locked()), pass(height, locked())}, wantRollback: true},
		{name: "an output of the record is read as spent, so the age rule leaves the record alone", setting: age, childSince: 10, passes: []blockedPass{pass(height-age, locked()), pass(height, locked())}, spendResp: &utxo.SpendResponse{SpendingData: spend.NewSpendingData(&parentA, 0)}},
		{name: "the record's outputs cannot be read, so it is not rolled back for its age", setting: age, childSince: 10, passes: []blockedPass{pass(height-age, locked()), pass(height, locked())}, spendReadErr: errors.NewStorageError("read boom")},
		{name: "the sweep has seen the parent locked for one block less than the age", setting: age, childSince: 10, passes: []blockedPass{pass(height-age+1, locked()), pass(height, locked())}},
		{name: "the sweep sees the parent locked for the first time, although it was stored long ago", setting: age, childSince: 10, passes: []blockedPass{pass(height, locked())}},
		{name: "a restart loses what the sweep saw, so the parent is seen for the first time again", setting: age, childSince: 10, passes: []blockedPass{pass(height-age, locked()), pass(height, locked())}, restart: true},
		{name: "a creating parent is a record the sweep heals and does not count as blocked", setting: age, childSince: 10, passes: []blockedPass{pass(60, creating()), pass(height, creating())}},
		{name: "a parent that is locked and creating does not count as blocked", setting: age, childSince: 10, passes: []blockedPass{pass(60, blockedParent{state: &meta.Data{Locked: true, Creating: true}}), pass(height, blockedParent{state: &meta.Data{Locked: true, Creating: true}})}},
		{name: "a pass in between saw the parent unlocked, so it starts again", setting: age, childSince: 10, passes: []blockedPass{pass(60, locked()), pass(85, unlocked()), pass(90, locked()), pass(height, locked())}},
		{name: "a pass in between could not read the parent, which says nothing", setting: age, childSince: 10, passes: []blockedPass{pass(height-age, locked()), pass(90, blockedParent{readErr: errors.NewStorageError("read boom")}), pass(height, locked())}, wantRollback: true},
		{name: "no pass looked at the parent for longer than the horizon, so it starts again", setting: age, childSince: 10, passes: []blockedPass{pass(100, locked()), pass(100+101, locked())}},
		{name: "the setting is at the minimum age of the sweep, so it is raised above it", setting: 2, childSince: 10, passes: []blockedPass{pass(height-2, locked()), pass(height, locked())}},
		{name: "the setting is below the minimum age of the sweep, so it is raised above it", setting: 1, childSince: 10, passes: []blockedPass{pass(height-2, locked()), pass(height, locked())}},
		{name: "the setting is one above the minimum age and the parent was seen that long ago", setting: 3, childSince: 10, passes: []blockedPass{pass(height-3, locked()), pass(height, locked())}, wantRollback: true},
		{name: "the record is one block older than the age, and its parent was watched while it was young", setting: age, childSince: height - age - 1, passes: []blockedPass{pass(height-age, locked()), pass(height, locked())}, wantRollback: true},
		{name: "the record is exactly the age", setting: age, childSince: height - age, passes: []blockedPass{pass(height-age, locked()), pass(height, locked())}},
		{name: "the record is younger than the age", setting: age, childSince: 85, passes: []blockedPass{pass(60, locked()), pass(height, locked())}},
		{name: "the record has no age", setting: age, childSince: 0, passes: []blockedPass{pass(60, locked()), pass(height, locked())}},
		{name: "the parent is not in the store", setting: age, childSince: 10, passes: []blockedPass{pass(60, blockedParent{}), pass(height, blockedParent{})}},
		{name: "the parent cannot be read in the pass that decides", setting: age, childSince: 10, passes: []blockedPass{pass(60, locked()), pass(height, blockedParent{readErr: errors.NewStorageError("read boom")})}},
		{name: "the parent no longer blocks", setting: age, childSince: 10, passes: []blockedPass{pass(60, locked()), pass(height, unlocked())}},
		{name: "the spend does not name the parent", setting: age, childSince: 10, passes: []blockedPass{pass(60, locked()), pass(height, blockedParent{state: &meta.Data{Locked: true}, noTxID: true})}},
		{name: "the sweep has seen two parents locked for long", setting: age, childSince: 10, passes: []blockedPass{pass(60, locked(), locked()), pass(height, locked(), locked())}, wantRollback: true},
		{name: "one of two parents is creating", setting: age, childSince: 10, passes: []blockedPass{pass(60, locked(), creating()), pass(height, locked(), creating())}},
		{name: "one of two parents began to block recently", setting: age, childSince: 10, passes: []blockedPass{pass(60, locked(), spendable()), pass(95, locked(), locked()), pass(height, locked(), locked())}},
		{name: "a parent that answers no does not keep the other from being seen", setting: age, childSince: 10, passes: []blockedPass{pass(70, creating(), locked()), pass(height-5, locked(), locked()), pass(height+age-5, locked(), locked())}, wantRollback: true},
		{name: "one of two parents cannot be read", setting: age, childSince: 10, passes: []blockedPass{pass(60, locked(), locked()), pass(height, locked(), blockedParent{})}},
		{name: "another input failed for a reason that is not a parent in flight", setting: age, childSince: 10, passes: []blockedPass{pass(60, locked(), locked()), pass(height, locked(), blockedParent{state: &meta.Data{Locked: true}, spendErr: errors.NewStorageError("write timed out")})}},
		{name: "the sweep remembers no more parents than its limit, and one it cannot note never counts", setting: age, childSince: 10, limit: 1, passes: []blockedPass{pass(60, locked(), locked()), pass(height, locked(), locked())}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			count := len(tc.passes[0].parents)
			hashes := []chainhash.Hash{parentA, parentB}[:count]

			txA := txWithParents(1, hashes...)
			hashA := *txA.TxIDChainHash()

			store := &fakeSweepStore{
				NullStore:    ns,
				stale:        []chainhash.Hash{hashA},
				spendErr:     errors.ErrTxLocked,
				spendResp:    tc.spendResp,
				spendReadErr: tc.spendReadErr,
			}

			newServer := func() *Server {
				s := newSweepServer(t, store)
				s.settings.Pruner.CreatingTxSweepBlockedAgeBlocks = tc.setting
				s.blockedParentLimit = tc.limit

				return s
			}

			s := newServer()

			for i, p := range tc.passes {
				last := i == len(tc.passes)-1

				if last && tc.restart {
					s = newServer()
				}

				store.getResp = map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA, UnminedSince: tc.childSince}}
				store.getErrs = map[chainhash.Hash]error{}

				store.spendSpends = make([]*utxo.Spend, len(p.parents))

				for j, parent := range p.parents {
					if parent.state != nil {
						store.getResp[hashes[j]] = parent.state
					}

					if parent.readErr != nil {
						store.getErrs[hashes[j]] = parent.readErr
					}

					spendErr := parent.spendErr
					if spendErr == nil && !parent.notBlocking {
						spendErr = errors.ErrTxLocked
					}

					store.spendSpends[j] = &utxo.Spend{Err: spendErr}
					if !parent.noTxID {
						store.spendSpends[j].TxID = &hashes[j]
					}
				}

				s.sweepCreatingTxs(context.Background(), p.height)

				if !last {
					require.Empty(t, store.began, "pass %d at height %d rolls nothing back", i, p.height)
				}
			}

			if tc.wantRollback {
				require.Equal(t, []chainhash.Hash{hashA}, store.began, "the record is rolled back")
			} else {
				require.Empty(t, store.began, "the record is left creating for a later pass")
				require.Empty(t, store.events)
			}

			if tc.noParentRead {
				for _, parent := range hashes {
					require.NotContains(t, store.getReads, parent, "the rule is off, so no parent is read")
				}
			}

			require.Len(t, store.queryBefore, len(tc.passes), "the child's age comes from its own record, not from a second query")
		})
	}
}

// The notes of the sweep are bounded twice: by a limit on their number, and by a horizon after which
// a note that no pass renewed is dropped.
func TestSweepCreatingTxsForgetsTheBlockedParentsItNoLongerWatches(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	parent := chainhash.HashH([]byte("parent"))
	txA := txWithParents(1, parent)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:   ns,
		stale:       []chainhash.Hash{hashA},
		getResp:     map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA, UnminedSince: 10}, parent: {Locked: true}},
		spendErr:    errors.ErrTxLocked,
		spendSpends: []*utxo.Spend{{TxID: &parent, Err: errors.ErrTxLocked}},
	}

	s := newSweepServer(t, store)
	s.settings.Pruner.CreatingTxSweepBlockedAgeBlocks = 20

	s.sweepCreatingTxs(context.Background(), 100)
	require.Contains(t, s.blockedParents, parent, "the first pass notes the parent")

	// The record is gone from the page, so no pass looks at the parent again.
	store.stale = nil

	s.sweepCreatingTxs(context.Background(), 200)
	require.Contains(t, s.blockedParents, parent, "the note holds for the horizon of 100 blocks")

	s.sweepCreatingTxs(context.Background(), 201)
	require.NotContains(t, s.blockedParents, parent, "past the horizon the note is dropped")

	off := newSweepServer(t, store)
	off.blockedParents = map[chainhash.Hash]blockedSince{parent: {first: 1, last: 1}}
	off.sweepCreatingTxs(context.Background(), 100)
	require.Empty(t, off.blockedParents, "with the rule off nothing is remembered")
}

// A record that lost a double-spend is rolled back whatever the setting is, and without reading any parent.
func TestSweepCreatingTxsRollsBackAnUnwinnableRecordWithTheBlockedAgeOff(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	parent := chainhash.HashH([]byte("parent"))
	txA := txWithParents(1, parent)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:   ns,
		stale:       []chainhash.Hash{hashA},
		getResp:     map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA, UnminedSince: 99}},
		spendErr:    errors.ErrSpent,
		spendSpends: []*utxo.Spend{{TxID: &parent, Err: errors.ErrSpent}},
	}

	s := newSweepServer(t, store)
	require.Equal(t, uint32(0), s.settings.Pruner.CreatingTxSweepBlockedAgeBlocks, "the rule is off unless it is set")
	s.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.began)
	require.NotContains(t, store.getReads, parent)
}

func TestSweepCreatingTxsRollForwardDoesNotIgnoreLocks(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	var o utxo.CreateOptions

	for _, opt := range store.spendOpts {
		opt(&o)
	}

	require.True(t, o.SpendOnly)
	require.False(t, o.IgnoreFlags.IgnoreLocked, "the sweep must not bypass the locked-parent hand-off barrier")
}

func TestSweepCreatingTxsFinishesAbandonedRollback(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	txA.Inputs[0].PreviousTxScript = bscript.NewFromBytes([]byte{0x51})
	txA.Inputs[0].PreviousTxSatoshis = 2000
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, RollingBack: true, Tx: txA}},
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"take", "unspend", "release", "end"}, store.events, "an abandoned rollback is finished by taking the hold, unspending, releasing it and ending the rollback")
	require.Equal(t, []string{"take", "leases", "unspend", "release", "end"}, store.trace, "the leases are read under the hold and before any unspend")
	require.Len(t, store.unspent, 1)
	require.Len(t, store.unspent[0], len(txA.Inputs), "every input is unspent")
	require.Equal(t, []chainhash.Hash{hashA}, store.ended)
	require.Empty(t, store.spends, "a rolling-back record must never be re-spent")
	require.Empty(t, store.finalized)
}

// A rollback the sweep runs reverses the spends of a record the pruner does not own. The store
// keeps the historical spends that predate the record, and counts history from the larger of its
// own height and the height of the call. The sweep names both: the record it rolls back, and the
// pruner height it runs at. A store that is not told keeps no spend, or counts history from a
// tip that lags behind the pruner.
func TestSweepCreatingTxsReversesUnderTheRecordAndThePrunerHeight(t *testing.T) {
	const prunerHeight = uint32(137)

	for name, tc := range map[string]struct {
		meta      func(tx *bt.Tx) *meta.Data
		configure func(*fakeSweepStore)
	}{
		"a loser rolled back": {
			meta: func(tx *bt.Tx) *meta.Data { return &meta.Data{Creating: true, Attempt: sweepToken, Tx: tx} },
			configure: func(f *fakeSweepStore) {
				f.spendErr = errors.ErrSpent
				f.spendSpends = []*utxo.Spend{{Vout: 8, Err: errors.ErrSpent}}
			},
		},
		"an abandoned rollback finished": {
			meta: func(tx *bt.Tx) *meta.Data {
				return &meta.Data{Creating: true, Attempt: sweepToken, RollingBack: true, Tx: tx}
			},
			configure: func(*fakeSweepStore) {},
		},
	} {
		t.Run(name, func(t *testing.T) {
			ns, err := nullstore.NewNullStore()
			require.NoError(t, err)

			tx := oneOutputTx(1)
			tx.Inputs[0].PreviousTxScript = bscript.NewFromBytes([]byte{0x51})
			tx.Inputs[0].PreviousTxSatoshis = 2000
			hash := *tx.TxIDChainHash()

			store := &fakeSweepStore{
				NullStore: ns,
				stale:     []chainhash.Hash{hash},
				getResp:   map[chainhash.Hash]*meta.Data{hash: tc.meta(tx)},
			}
			tc.configure(store)

			newSweepServer(t, store).sweepCreatingTxs(context.Background(), prunerHeight)

			require.Len(t, store.unspendGuards, 1, "the rollback reversed the spends once")
			require.NotNil(t, store.unspendGuards[0].Record, "the reversal names the record whose spends it undoes")
			require.Equal(t, hash, *store.unspendGuards[0].Record)
			require.Equal(t, prunerHeight, store.unspendGuards[0].CallHeight, "the reversal counts history from the pruner height")
		})
	}
}

func TestSweepCreatingTxsFinishesRollbackPastUnspendableInput(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	badInput := &bt.Input{PreviousTxOutIndex: 9, PreviousTxSatoshis: 1, PreviousTxScript: bscript.NewFromBytes([]byte{0x51}), UnlockingScript: bscript.NewFromBytes([]byte{})}
	require.NoError(t, badInput.PreviousTxIDAdd(&chainhash.Hash{1}))
	txA.Inputs = append(txA.Inputs, badInput)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, RollingBack: true, Tx: txA}},
		unspendFn: func(spends []*utxo.Spend) error {
			for _, sp := range spends {
				if sp.Vout == 9 {
					return errors.NewUtxoHashMismatchError("mismatch")
				}
			}

			return nil
		},
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.ended, "a mismatched input must not keep the record rolling back")
	require.Len(t, store.unspent, 3, "one batch call, then one call per input")
	require.Len(t, store.unspent[1], 1)
	require.Equal(t, uint32(1), store.unspent[1][0].Vout, "the valid input is unspent on its own")
}

func TestSweepCreatingTxsSkipsAlreadyFinalized(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: false, Tx: txA}}, // finalized between query and get
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Empty(t, store.spends, "a finalized record must not be re-spent")
	require.Empty(t, store.finalized)
}

// A creating record with no attempt token is the record of a create whose clear of the creating
// bin failed. Its inputs were spent before it was written, or it never had any to spend. The sweep
// clears the bin: it spends nothing, rolls nothing back and announces nothing.
func TestSweepCreatingTxsClearsARecordWithNoAttemptToken(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	for name, finalizeErr := range map[string]error{
		"cleared":       nil,
		"already clear": utxo.MarkAlreadyFinal(errors.NewTxExistsError("already final")),
		// A spend error would send a record with a token to the rollback. This one must not go.
		"clear fails": errors.NewStorageError("clear boom"),
	} {
		store := &fakeSweepStore{
			NullStore:   ns,
			stale:       []chainhash.Hash{hashA},
			getResp:     map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Tx: txA}},
			finalizeErr: finalizeErr,
			spendErr:    errors.ErrTxNotFound,
		}

		newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

		require.Equal(t, []chainhash.Hash{hashA}, store.finalized, name)
		require.Empty(t, store.spends, "%s: there is no spend to repeat", name)
		require.Empty(t, store.began, "%s: a record that no create-first attempt wrote is never rolled back", name)
		require.Empty(t, store.unspent, name)
	}
}

func TestSweepCreatingTxsLeavesUnrecoverable(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		spendErr:  errors.ErrTxNotFound, // e.g. a parent was evicted
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Empty(t, store.finalized, "an unrecoverable spend must not finalize the record")
	require.Empty(t, store.setConflicting, "an unrecoverable spend is not a double-spend")
}

func TestSweepCreatingTxsDisabledWhenAgeZero(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	store := &fakeSweepStore{NullStore: ns, stale: []chainhash.Hash{chainhash.HashH([]byte("x"))}}

	s := newSweepServer(t, store)
	s.settings.Pruner.CreatingTxSweepMinAgeBlocks = 0

	s.sweepCreatingTxs(context.Background(), 100)

	require.Empty(t, store.spends, "the sweep must be a no-op when disabled (age 0)")
}

func TestSweepCreatingTxsQueryError(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	store := &fakeSweepStore{NullStore: ns, queryErr: errors.NewStorageError("query boom")}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Empty(t, store.spends, "a query error must abort the sweep")
	require.Empty(t, store.finalized)
}

func TestSweepCreatingTxsGetError(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	// Stale hash present, but Get has no entry for it → returns NOT_FOUND.
	store := &fakeSweepStore{NullStore: ns, stale: []chainhash.Hash{chainhash.HashH([]byte("gone"))}, getResp: map[chainhash.Hash]*meta.Data{}}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Empty(t, store.spends, "a get error must skip that tx")
	require.Empty(t, store.finalized)
}

func TestSweepCreatingTxsSkippedBelowMinAge(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	store := &fakeSweepStore{NullStore: ns, stale: []chainhash.Hash{chainhash.HashH([]byte("x"))}}

	// blockHeight (2) <= minAge (2) → the sweep is skipped before querying.
	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 2)

	require.Empty(t, store.spends, "the sweep must not run when blockHeight <= minAge")
}

// TestSweepCreatingTxsFinalizeOfGoneRecordReleasesItsLeaseAndReversesNothing pins that a
// roll-forward whose finalize is refused, because a rollback began after its lease was granted,
// releases the lease and unspends nothing itself: the owner of that rollback waits for the lease
// and then reverses every input. The pass does not claim a rollback another caller owns.
func TestSweepCreatingTxsFinalizeOfGoneRecordReleasesItsLeaseAndReversesNothing(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:   ns,
		stale:       []chainhash.Hash{hashA},
		getResp:     map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		finalizeErr: errors.NewTxNotFoundError("tx is rolling back"),

		beginDeclined: true,
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.finalized)
	require.Equal(t, []string{"lease", "spend", "finalize", "unlease", "leases", "begin"}, store.trace,
		"the lease is released after the refused finalize, and the declined claim ends the pass for this record")
	require.Equal(t, [][]byte{fakeLease}, store.leasesFreed)
	require.Empty(t, store.unspent, "the roll-forward reverses nothing: the owner of the rollback does")
	require.Empty(t, store.taken, "the roll-forward never takes the rollback hold")
	require.Empty(t, store.ended)
	require.Empty(t, store.unlocked, "a record that was not finalized is never unlocked")
}

func TestSweepCreatingTxsDoesNotSpendForRecordThatBeganRollingBack(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
	}

	srv := newSweepServer(t, store)
	gets := 0
	store.onGet = func() {
		gets++

		if gets == 2 {
			store.getResp[hashA] = &meta.Data{Creating: true, Attempt: sweepToken, RollingBack: true, Tx: txA}
		}
	}

	srv.sweepCreatingTxs(context.Background(), 100)

	require.Empty(t, store.spends, "the roll-forward must not spend the parents of a record whose rollback began after the sweep read it")
	require.Equal(t, []string{"lease"}, store.trace, "the refused lease is the only call the roll-forward makes")
	require.Empty(t, store.leasesTaken)
	require.Empty(t, store.leasesFreed, "a lease that was not granted is not released")
	require.Empty(t, store.finalized)
	require.Empty(t, store.unspent)
}

// TestSweepCreatingTxsSecondSweepOfMarkedRecordDoesNothing pins the exclusive ownership of an
// abandoned rollback: one sweep takes the hold of the attempt and finishes the rollback, and a
// second sweep that read the same marked record fails the take and reverses nothing, so its
// delayed unspend cannot clear the spends of an attempt that re-created the txid.
func TestSweepCreatingTxsSecondSweepOfMarkedRecordDoesNothing(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()
	token := []byte{9, 9, 9}

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, RollingBack: true, Attempt: token, Tx: txA}},
	}

	srv := newSweepServer(t, store)

	srv.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"take", "unspend", "release", "end"}, store.events, "the first sweep takes the hold, unspends, releases and ends the rollback")
	require.Equal(t, [][]byte{token}, store.taken, "the take names the attempt the sweep read from the record")

	store.events = nil
	store.takeDeclined = true

	srv.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"take"}, store.events, "a sweep that cannot take the hold must reverse nothing and end nothing")
	require.Len(t, store.unspent, 1, "only the first sweep unspent")
	require.Len(t, store.ended, 1, "only the first sweep ended the rollback")
}

// TestSweepCreatingTxsEndsReversedRollbackWithoutTheTransaction pins that a rollback whose spends
// are all reversed is finished from the markers alone: its external blob may be gone, so reading
// the transaction fails, and the sweep must neither read it, take the hold nor unspend again.
func TestSweepCreatingTxsEndsReversedRollbackWithoutTheTransaction(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()
	token := []byte{4, 2}

	store := &fakeSweepStore{
		NullStore:    ns,
		stale:        []chainhash.Hash{hashA},
		getResp:      map[chainhash.Hash]*meta.Data{hashA: {Creating: true, RollingBack: true, Reversed: true, Attempt: token, Tx: txA}},
		txUnreadable: map[chainhash.Hash]bool{hashA: true},
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"end"}, store.events, "a reversed rollback is ended without a take, an unspend or a read of the transaction")
	require.Equal(t, []chainhash.Hash{hashA}, store.ended)
	require.Empty(t, store.unspent)
}

// TestSweepCreatingTxsLeavesReversedRollbackWhoseEndFails pins that a failed
// end leaves the record for the next pass, which again reads only the markers.
func TestSweepCreatingTxsLeavesReversedRollbackWhoseEndFails(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:    ns,
		stale:        []chainhash.Hash{hashA},
		getResp:      map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, RollingBack: true, Reversed: true, Tx: txA}},
		txUnreadable: map[chainhash.Hash]bool{hashA: true},
		endErr:       errors.NewStorageError("end boom"),
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"end"}, store.events)
	require.Empty(t, store.unspent)
}

// TestSweepCreatingTxsDoesNotEndARollbackWhoseHoldWasNotReleased pins that a release that fails after
// the reversal leaves the record rolling back: ending it would mark the spends reversed over a busy
// marker the conversion refuses, and nothing would then take the marker over.
func TestSweepCreatingTxsDoesNotEndARollbackWhoseHoldWasNotReleased(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:  ns,
		stale:      []chainhash.Hash{hashA},
		getResp:    map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, RollingBack: true, Tx: txA}},
		releaseErr: errors.NewStorageError("release boom"),
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"take", "unspend", "release"}, store.events)
	require.Empty(t, store.ended)
}

// TestSweepCreatingTxsDeletesExpiredHold pins that the sweep reaches a hold, which carries no
// transaction bytes, asks the store to clear it without adopting, and reverses nothing.
func TestSweepCreatingTxsDeletesExpiredHold(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	hash := chainhash.HashH([]byte("held"))

	store := &fakeSweepStore{
		NullStore:   ns,
		stale:       []chainhash.Hash{hash},
		getResp:     map[chainhash.Hash]*meta.Data{hash: {Creating: true, Attempt: sweepToken, RollingBack: true, Hold: true}},
		clearResult: true,
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"clear"}, store.events, "a hold is cleared and nothing else is done to it")
	require.Equal(t, []chainhash.Hash{hash}, store.cleared)
	require.Empty(t, store.spends)
	require.Empty(t, store.unspent)
}

// TestSweepCreatingTxsLeavesLiveHold pins that a hold the store does not clear, because it has
// not expired or its holder is busy, is left alone and is not counted as a failure.
func TestSweepCreatingTxsLeavesLiveHold(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	hash := chainhash.HashH([]byte("live hold"))

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hash},
		getResp:   map[chainhash.Hash]*meta.Data{hash: {Creating: true, Attempt: sweepToken, RollingBack: true, Hold: true}},
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"clear"}, store.events)
	require.Empty(t, store.unspent)
	require.Empty(t, store.finalized)
}

// sweepFailures reads the sweep's failure counter.
func sweepFailures() float64 {
	return testutil.ToFloat64(prunerCreatingSweepFailures)
}

// TestSweepCreatingTxsLeavesUnwinnableRecordWhoseLeaseIsLive pins that the sweep does not claim the
// rollback of a record while a spender of its attempt may still be spending: the rollback would
// have to wait for that spender, so the record is left creating and counted as a failure.
func TestSweepCreatingTxsLeavesUnwinnableRecordWhoseLeaseIsLive(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:   ns,
		stale:       []chainhash.Hash{hashA},
		getResp:     map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		spendErr:    errors.ErrSpent,
		spendSpends: []*utxo.Spend{{Err: errors.ErrSpent}},
		leasesLive:  []bool{true},
	}

	srv := newSweepServer(t, store)
	before := sweepFailures()

	srv.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"lease", "spend", "unlease", "leases"}, store.trace)
	require.Empty(t, store.began, "the rollback must not be claimed while a lease is live")
	require.Empty(t, store.unspent)
	require.Empty(t, store.ended)
	require.Empty(t, store.finalized)
	require.Equal(t, before+1, sweepFailures(), "the record is counted as not healed in this pass")
}

// TestSweepCreatingTxsLeavesUnwinnableRecordWhoseLeasesCannotBeRead pins that a failed read of the
// leases is treated as a live lease: nothing is rolled back.
func TestSweepCreatingTxsLeavesUnwinnableRecordWhoseLeasesCannotBeRead(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:     ns,
		stale:         []chainhash.Hash{hashA},
		getResp:       map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		spendErr:      errors.ErrSpent,
		leasesLiveErr: errors.NewStorageError("lease read boom"),
	}

	srv := newSweepServer(t, store)
	before := sweepFailures()

	srv.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, 1, store.liveReads)
	require.Empty(t, store.events, "no rollback call is made when the leases cannot be read")
	require.Empty(t, store.unspent)
	require.Equal(t, before+1, sweepFailures())
}

// TestSweepCreatingTxsKeepsLeaseOfSpendWithUnknownOutcome pins that a re-spend that may still
// commit keeps its lease, so that a rollback of the record waits until the store can no longer
// apply it.
func TestSweepCreatingTxsKeepsLeaseOfSpendWithUnknownOutcome(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		spendErr:  errors.NewServiceUnavailableError("spend batch did not complete"),
		// Per-input results do not make a spend known when the store stopped waiting for its batch.
		spendSpends: []*utxo.Spend{{}},
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"lease", "spend"}, store.trace, "the lease of a spend that may still commit is not released")
	require.Empty(t, store.leasesFreed)
	require.Empty(t, store.events)
}

// TestSweepCreatingTxsFinishRollbackWaitsForALiveLease pins that the sweep reverses nothing for an
// abandoned rollback while a spender of the attempt may still be spending: it takes the hold,
// finds the lease live, releases the hold and leaves the record rolling back for a later pass.
func TestSweepCreatingTxsFinishRollbackWaitsForALiveLease(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:  ns,
		stale:      []chainhash.Hash{hashA},
		getResp:    map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, RollingBack: true, Tx: txA}},
		leasesLive: []bool{true},
	}

	srv := newSweepServer(t, store)

	srv.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"take", "leases", "release"}, store.trace, "the hold is taken, the lease is found live and the hold is released")
	require.Empty(t, store.unspent, "no spend is reversed while a spend of the attempt may still land")
	require.Empty(t, store.ended, "the rollback is not ended")

	store.trace = nil

	srv.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"take", "leases", "unspend", "release", "end"}, store.trace, "a later pass, with the lease stale, finishes the rollback")
	require.Equal(t, []chainhash.Hash{hashA}, store.ended)
}

// TestSweepCreatingTxsFinishRollbackReleasesTheHoldWhenLeasesCannotBeRead pins that a failed read
// of the leases under the hold releases the hold, reverses nothing and is a sweep failure.
func TestSweepCreatingTxsFinishRollbackReleasesTheHoldWhenLeasesCannotBeRead(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:     ns,
		stale:         []chainhash.Hash{hashA},
		getResp:       map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, RollingBack: true, Tx: txA}},
		leasesLiveErr: errors.NewStorageError("lease read boom"),
	}

	srv := newSweepServer(t, store)
	before := sweepFailures()

	srv.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"take", "leases", "release"}, store.trace)
	require.Equal(t, 1, store.releaseCalls)
	require.Empty(t, store.unspent)
	require.Empty(t, store.ended)
	require.Equal(t, before+1, sweepFailures(), "the read error surfaces as a failure of the pass")
}

// TestSweepCreatingTxsRollForwardNamesTheAttemptOnItsLease pins that the lease is asked for the
// attempt the sweep read from the record, so the store can refuse it for a later attempt.
func TestSweepCreatingTxsRollForwardNamesTheAttemptOnItsLease(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()
	token := []byte{7, 7}

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: token, Tx: txA}},
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, [][]byte{token}, store.leaseTokens)
	require.Equal(t, []chainhash.Hash{hashA}, store.finalized)
}

// TestSweepCreatingTxsLeaseErrorSpendsNothing pins that a store fault on the lease stops the
// roll-forward before any input is spent.
func TestSweepCreatingTxsLeaseErrorSpendsNothing(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		leaseErr:  errors.NewStorageError("lease boom"),
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"lease"}, store.trace)
	require.Empty(t, store.spends)
	require.Empty(t, store.finalized)
}

// TestSweepCreatingTxsKeepsLeaseOfSpendWithNoPerInputResult pins the other unknown outcome: a spend
// that failed without a result per input may still commit, so its lease is kept.
func TestSweepCreatingTxsKeepsLeaseOfSpendWithNoPerInputResult(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		spendErr:  errors.ErrTxLocked,
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"lease", "spend"}, store.trace)
	require.Empty(t, store.leasesFreed)
}

// sweepLogRecorder records the info and warning lines of a sweep pass.
type sweepLogRecorder struct {
	ulogger.TestLogger

	lines []string
}

func (l *sweepLogRecorder) Infof(format string, args ...interface{}) {
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *sweepLogRecorder) Warnf(format string, args ...interface{}) {
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *sweepLogRecorder) contains(part string) bool {
	for _, line := range l.lines {
		if strings.Contains(line, part) {
			return true
		}
	}

	return false
}

// TestSweepCreatingTxsCountsARollbackAsFinishedOnlyWhenItEnded pins that a pass which could not
// finish a marked rollback, because a spend lease is live or the hold is not the sweep's to take,
// does not report it as finished and does not hide a page that made no progress.
func TestSweepCreatingTxsCountsARollbackAsFinishedOnlyWhenItEnded(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:  ns,
		stale:      []chainhash.Hash{hashA},
		getResp:    map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, RollingBack: true, Tx: txA}},
		leasesLive: []bool{true},
	}

	srv := newSweepServer(t, store)
	recorder := &sweepLogRecorder{}
	srv.logger = recorder
	before := sweepFailures()

	srv.sweepCreatingTxs(context.Background(), 100)

	require.Empty(t, store.ended, "precondition: the live lease stopped the finish")
	require.False(t, recorder.contains("finished abandoned rollback"), "a rollback that was not ended is not reported as finished")
	require.True(t, recorder.contains("rolled forward 0 of 1"), "a page with no progress is reported")
	require.Equal(t, before, sweepFailures(), "a live lease is a wait, not a failure of the pass")

	recorder.lines = nil

	srv.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.ended, "precondition: the second pass ended the rollback")
	require.True(t, recorder.contains("finished abandoned rollback"))
	require.False(t, recorder.contains("rolled forward 0 of 1"))
}

// TestSweepCreatingTxsLeavesTheHandOffToTheActorThatFinalized pins that the sweep hands a record to
// block assembly, and unlocks it, only when its own finalize cleared the creating state. A finalize
// that finds the record already final lost to another actor's finalize of the same attempt. That
// actor owns the hand-off and any unwind of it, so a second hand-off here could leave block assembly
// holding a transaction that actor then deletes.
func TestSweepCreatingTxsLeavesTheHandOffToTheActorThatFinalized(t *testing.T) {
	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	for _, tc := range []struct {
		name     string
		step     settings.LaneMigration // empty keeps the settings' own
		position uint64
	}{
		{name: "a record to hand off"},
		{name: "at lanes, a record a row took", step: settings.LaneMigrationLanes, position: lanetest.RowPos},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns, err := nullstore.NewNullStore()
			require.NoError(t, err)

			store := &fakeSweepStore{
				NullStore:   ns,
				stale:       []chainhash.Hash{hashA},
				getResp:     map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA, Fee: 7, SizeInBytes: 99, LanePosition: tc.position}},
				finalizeErr: utxo.MarkAlreadyFinal(errors.NewTxExistsError("already final")),
			}

			ba := blockassembly.NewMock()

			srv := newSweepServer(t, store)
			srv.blockAssemblyClient = ba

			if tc.step != "" {
				srv.settings.UtxoStore.LaneMigration = tc.step
				lanetest.Install(t, lanetest.Options{})
			}

			before := sweepFailures()

			srv.sweepCreatingTxs(context.Background(), 100)

			require.Equal(t, []string{"lease", "spend", "finalize", "unlease"}, store.trace, "a finalize removes only the lease of its caller, so the sweep releases its own, and nothing is rolled back")
			ba.AssertNotCalled(t, "Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			require.Empty(t, store.unlocked, "the lock belongs to the actor that hands the transaction off")
			require.Empty(t, srv.handOffs, "nothing is owed")
			require.Empty(t, store.began)
			require.Equal(t, before, sweepFailures(), "a record another actor completed is healed, not a failure")
		})
	}
}

// TestSweepCreatingTxsRollbackRefusedForALiveLeaseLeavesTheRecordCreating pins what the sweep does
// when a spender takes a lease between the sweep's read of the leases and its claim of the rollback:
// the store refuses the claim, the sweep reverses nothing and the record stays creating.
func TestSweepCreatingTxsRollbackRefusedForALiveLeaseLeavesTheRecordCreating(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:   ns,
		stale:       []chainhash.Hash{hashA},
		getResp:     map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		spendErr:    errors.ErrSpent,
		spendSpends: []*utxo.Spend{{Err: errors.ErrSpent}},
		beginErr:    utxo.MarkSpendLeaseLive(errors.NewStorageError("a spender of the attempt holds a live lease")),
		spendWait:   30 * time.Millisecond,
	}

	srv := newSweepServer(t, store)
	before := sweepFailures()

	srv.sweepCreatingTxs(context.Background(), 100)

	require.NotEmpty(t, store.began, "the claim was tried")
	require.Empty(t, store.unspent, "a spend of the attempt may still land, so nothing is reversed")
	require.Empty(t, store.ended)
	require.Zero(t, store.releaseCalls, "no claim was made, so there is no hold to release")
	require.Equal(t, before+1, sweepFailures())

	for _, event := range store.events {
		require.Equal(t, "begin", event)
	}
}

// TestSweepCreatingTxsKeepsLeaseOfSpendWithAnInputInDoubt pins that a re-spend whose per-input error
// is not a verdict of the store keeps its lease: the write of that input may still land.
func TestSweepCreatingTxsKeepsLeaseOfSpendWithAnInputInDoubt(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore:   ns,
		stale:       []chainhash.Hash{hashA},
		getResp:     map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA}},
		spendErr:    errors.NewUtxoError("spend failed"),
		spendSpends: []*utxo.Spend{{Err: errors.NewStorageError("write timed out")}},
	}

	newSweepServer(t, store).sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []string{"lease", "spend"}, store.trace, "the lease stays live and no rollback is claimed")
	require.Empty(t, store.leasesFreed)
	require.Empty(t, store.began)
}

// heightRecordingBlockAssembly records the height each Store call names as the one the transaction
// was validated at, and the lane position it carries.
type heightRecordingBlockAssembly struct {
	*blockassembly.Mock

	heights       []uint32
	lanePositions []uint64
}

func (h *heightRecordingBlockAssembly) Store(ctx context.Context, hash *chainhash.Hash, fee, size uint64, txInpoints subtree.TxInpoints, validatedHeight uint32, lanePosition uint64, unminedParentLanePositions []uint64) (bool, error) {
	h.heights = append(h.heights, validatedHeight)
	h.lanePositions = append(h.lanePositions, lanePosition)

	return h.Mock.Store(ctx, hash, fee, size, txInpoints, validatedHeight, lanePosition, unminedParentLanePositions)
}

// The sweep tells block assembly the height the transaction was validated at, by the rule that block
// assembly applies to an unmined transaction on reload.
func TestSweepCreatingTxsAnnouncesTheHeightTheTransactionWasValidatedAt(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	const (
		sweepHeight = uint32(500)
		retention   = uint32(144)
	)

	cases := map[string]struct {
		unminedSince uint32
		want         uint32
	}{
		"inside the retention":      {unminedSince: 490, want: 490},
		"the oldest inside":         {unminedSince: sweepHeight - retention + 1, want: sweepHeight - retention + 1},
		"backdated":                 {unminedSince: utxo.BackdatedUnminedSince(sweepHeight, retention), want: 0},
		"outside the retention":     {unminedSince: 100, want: 0},
		"the floor of a backdating": {unminedSince: 1, want: 0},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			txA := oneOutputTx(1)
			hashA := *txA.TxIDChainHash()

			store := &fakeSweepStore{
				NullStore: ns,
				stale:     []chainhash.Hash{hashA},
				getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA, UnminedSince: tc.unminedSince}},
			}

			ba := &heightRecordingBlockAssembly{Mock: blockassembly.NewMock()}
			ba.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

			s := newSweepServer(t, store)
			s.settings.UtxoStore.UnminedTxRetention = retention
			s.blockAssemblyClient = ba
			s.sweepCreatingTxs(context.Background(), sweepHeight)

			require.Equal(t, []uint32{tc.want}, ba.heights)
		})
	}
}

// The sweep tells block assembly the lane position the record carries, as the validator does for a
// record it creates, and a retry of the announce carries the same value. A record with none says 0.
func TestSweepCreatingTxsAnnouncesTheLanePositionOfTheRecord(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	for name, position := range map[string]uint64{
		"a record that carries a position": lane.Pack(210, 3),
		"a record that carries none":       0,
	} {
		t.Run(name, func(t *testing.T) {
			txA := oneOutputTx(1)
			hashA := *txA.TxIDChainHash()

			store := &fakeSweepStore{
				NullStore: ns,
				stale:     []chainhash.Hash{hashA},
				getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA, UnminedSince: 490, LanePosition: position}},
			}

			ba := &flakyBlockAssembly{Mock: blockassembly.NewMock(), failures: 1}

			s := newSweepServer(t, store)
			s.blockAssemblyClient = ba
			s.sweepCreatingTxs(context.Background(), 500)

			require.NotEmpty(t, ba.lanes, "the sweep announced the record")

			for _, got := range ba.lanes {
				require.Equal(t, position, got, "every attempt, the retry too, carries the record's position")
			}
		})
	}
}

// installSweepLaneIndex makes the process's lane index one block that took position 1 of every lane,
// so each lane is known to it, and the positions mined.
func installSweepLaneIndex(t *testing.T, mined ...uint64) {
	t.Helper()

	taken := map[uint8]*roaring64.Bitmap{}
	for laneNum := range int(lane.MaxLane) + 1 {
		taken[uint8(laneNum)] = roaring64.BitmapOf(1) //nolint:gosec // laneNum is at most lane.MaxLane
	}

	for _, pos := range mined {
		laneNum, position := lane.Unpack(pos)
		taken[laneNum].Add(position)
	}

	var rows []lane.MapRow

	for laneNum, positions := range taken {
		laneRows, err := lane.BuildMapRows(laneNum, positions)
		require.NoError(t, err)

		rows = append(rows, laneRows...)
	}

	idx := lane.NewIndex(lanetest.Depth)
	require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: 1, Height: 0, Hash: chainhash.Hash{0x1d}}, rows))
	require.NoError(t, idx.SetTip(chainhash.Hash{0x1d}))

	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, &settings.Settings{}, nil) })
}

// Under strict lane input the announce gives block assembly, for its running cap, the lane position of each
// parent marked unmined below lanes, and of each parent with a record at lanes, mined or not, but a coinbase
// outside its lane. It stays owed for an unreadable or unpositioned parent, or a record the index cannot judge.
func TestSweepCreatingTxsAnnouncesTheLanePositionsOfItsUnminedParents(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	p1, p2, p3, p4 := chainhash.Hash{0xa1}, chainhash.Hash{0xa2}, chainhash.Hash{0xa3}, chainhash.Hash{0xa4}
	posA, posB, posC := lane.Pack(3, 11), lane.Pack(3, 12), lane.Pack(5, 13)

	unmined := map[chainhash.Hash]*meta.Data{
		p1: {UnminedSince: 90, LanePosition: posA},
		p2: {LanePosition: posB}, // mined: no unmined mark
		p3: {UnminedSince: 95, LanePosition: posC},
		// p4 is gone, so mined
	}

	// at lanes the unmined mark does not say what is mined (a mined record may still carry an older one),
	// so every record is named: p2 too, though the index calls it mined
	atLanes := map[chainhash.Hash]*meta.Data{
		p1: {LanePosition: posA},
		p2: {LanePosition: posB, UnminedSince: 90},
		p3: {LanePosition: posC},
	}

	cases := map[string]struct {
		migration   settings.LaneMigration
		reads       map[chainhash.Hash]*meta.Data
		readErrs    map[chainhash.Hash]error
		decorateErr error
		noIndex     bool
		want        []uint64
		announced   bool
	}{
		"at lanes":                             {migration: settings.LaneMigrationLanes, reads: atLanes, want: []uint64{posA, posB, posC, 0}, announced: true},
		"at rows":                              {migration: settings.LaneMigrationRows, reads: unmined, want: []uint64{posA, 0, posC, 0}, announced: true},
		"a mined parent alone at lanes":        {migration: settings.LaneMigrationLanes, reads: map[chainhash.Hash]*meta.Data{p2: {LanePosition: posB}}, want: []uint64{0, posB, 0, 0}, announced: true},
		"a coinbase outside the coinbase lane": {migration: settings.LaneMigrationLanes, reads: map[chainhash.Hash]*meta.Data{p1: {IsCoinbase: true, LanePosition: posA}}, announced: true},
		"lane input not strict":                {migration: settings.LaneMigrationShadow, reads: unmined, announced: true},
		"a parent cannot be read":              {migration: settings.LaneMigrationLanes, reads: atLanes, readErrs: map[chainhash.Hash]error{p3: errors.NewStorageError("read timed out")}},
		"the parents cannot be read":           {migration: settings.LaneMigrationLanes, decorateErr: errors.NewStorageError("batch failed")},
		"at lanes with no lane index":          {migration: settings.LaneMigrationLanes, reads: atLanes, noIndex: true},
		"a parent has no lane position":        {migration: settings.LaneMigrationLanes, reads: map[chainhash.Hash]*meta.Data{p1: {}}},
		"a parent read returns no record":      {migration: settings.LaneMigrationLanes, reads: map[chainhash.Hash]*meta.Data{p1: nil}},
	}

	// The record itself is mined by no block, so at lanes its announce is owed.
	lanetest.Install(t, lanetest.Options{})

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			if tc.noIndex {
				lanereader.Start(context.Background(), nil, &settings.Settings{}, nil)
			} else {
				installSweepLaneIndex(t, posB)
			}

			store := &fakeSweepStore{NullStore: ns, parentReads: tc.reads, parentReadErrs: tc.readErrs, decorateErr: tc.decorateErr}
			ba := &flakyBlockAssembly{Mock: blockassembly.NewMock(), failures: 1}

			s := newSweepServer(t, store)
			s.settings.UtxoStore.LaneMigration = tc.migration
			s.blockAssemblyClient = ba

			entry := handOff{hash: chainhash.Hash{0xc1}, stage: stageAnnounce, lanePosition: lanetest.UnminedPos, inpoints: subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{p1, p2, p3, p4}}}
			done := s.completeHandOff(context.Background(), 500, &entry, &handOffPass{sleepLeft: time.Second})

			if !tc.announced {
				require.False(t, done)
				require.Zero(t, ba.calls, "the record is not announced")
				require.Equal(t, stageAnnounce, entry.stage, "and its announce is still owed")
				require.Empty(t, store.unlocked, "and it stays locked")

				return
			}

			require.True(t, done)
			require.Len(t, ba.parents, 2, "the announce and its retry")

			for _, got := range ba.parents {
				require.Equal(t, tc.want, got)
			}
		})
	}

	// the whole pass, through the creating window: the index calls p2 mined and it is sent all the same
	t.Run("a sweep pass at lanes sends a parent already mined", func(t *testing.T) {
		installSweepLaneIndex(t, posB)

		child := oneOutputTx(7)
		hash := *child.TxIDChainHash()

		w := newWindowStore(t)
		w.filed[hash] = 495
		w.getResp[hash] = &meta.Data{Tx: child, Creating: true, Attempt: sweepToken, UnminedSince: 495, LanePosition: lanetest.UnminedPos, TxInpoints: subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{p2}}}
		w.getResp[p2] = &meta.Data{LanePosition: posB}

		ba := &flakyBlockAssembly{Mock: blockassembly.NewMock()}

		s := newWindowServer(t, w)
		s.blockAssemblyClient = ba
		s.sweepCreatingTxs(context.Background(), 500)

		require.Equal(t, [][]uint64{{posB}}, ba.parents)
	})

	t.Run("more parents than one batch read takes", func(t *testing.T) {
		installSweepLaneIndex(t)

		parents := make([]chainhash.Hash, 2*creatingListReadBatch+5)
		for i := range parents {
			parents[i] = chainhash.Hash{0xb0, byte(i), byte(i >> 8)}
		}

		first, last := parents[0], parents[len(parents)-1]
		store := &fakeSweepStore{NullStore: ns, parentReads: map[chainhash.Hash]*meta.Data{
			first: {UnminedSince: 90, LanePosition: posA},
			last:  {UnminedSince: 90, LanePosition: posC},
		}}
		ba := &flakyBlockAssembly{Mock: blockassembly.NewMock()}

		s := newSweepServer(t, store)
		s.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		s.blockAssemblyClient = ba

		entry := handOff{hash: chainhash.Hash{0xc2}, stage: stageAnnounce, lanePosition: lanetest.UnminedPos, inpoints: subtree.TxInpoints{ParentTxHashes: parents}}
		require.True(t, s.completeHandOff(context.Background(), 500, &entry, &handOffPass{sleepLeft: time.Second}))

		require.LessOrEqual(t, store.largestDecorate, creatingListReadBatch, "the parents are read in bounded batches")
		require.LessOrEqual(t, creatingListReadBatch, 5000, "one batch stays within Aerospike's default 5,000 keys a server")

		want := make([]uint64, len(parents))
		want[0], want[len(want)-1] = posA, posC
		require.Equal(t, [][]uint64{want}, ba.parents, "each parent keeps its place across the batches")

		cancelled, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := s.unminedParentLanePositions(cancelled, entry.inpoints)
		require.ErrorIs(t, err, context.Canceled, "a cancelled sweep stops between batches")
	})
}

// The parent read serves only the announce, so it comes after the roll-forward: a refused read still
// lets an unwinnable record roll back, and a finalized record keeps its announce owed on the retry
// list, as a failed announce does.
func TestSweepCreatingTxsRefusedParentReadOnlyHoldsTheAnnounce(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	parent := chainhash.Hash{0xd1}

	for name, unwinnable := range map[string]bool{"a winnable record": false, "an unwinnable record": true} {
		t.Run(name, func(t *testing.T) {
			txA := oneOutputTx(1)
			hashA := *txA.TxIDChainHash()

			store := &fakeSweepStore{
				NullStore:   ns,
				stale:       []chainhash.Hash{hashA},
				getResp:     map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Attempt: sweepToken, Tx: txA, UnminedSince: 490, TxInpoints: subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{parent}}}},
				parentReads: map[chainhash.Hash]*meta.Data{parent: {UnminedSince: 90}}, // unmined, no lane position
			}
			if unwinnable {
				store.spendErr, store.spendSpends = errors.ErrSpent, []*utxo.Spend{{Vout: 8, Err: errors.ErrSpent}}
			}

			ba := &flakyBlockAssembly{Mock: blockassembly.NewMock()}

			s := newSweepServer(t, store)
			s.settings.UtxoStore.LaneMigration = settings.LaneMigrationRows
			s.blockAssemblyClient = ba
			s.sweepCreatingTxs(context.Background(), 500)

			require.Zero(t, ba.calls, "the record is not announced")

			if unwinnable {
				require.Equal(t, []string{"begin", "unspend", "release", "end"}, store.events, "the refused read does not hold back the rollback, which runs to its end")
				require.Equal(t, []chainhash.Hash{hashA}, store.ended)
				require.Empty(t, store.finalized)

				return
			}

			require.Equal(t, []chainhash.Hash{hashA}, store.finalized)
			require.Empty(t, store.unlocked, "it stays locked")

			s.handOffMu.Lock()
			defer s.handOffMu.Unlock()

			require.Len(t, s.handOffs, 1, "its announce is owed on the retry list")
			require.Equal(t, stageAnnounce, s.handOffs[0].stage)
		})
	}
}

// flakyBlockAssembly fails the first failures Store calls, or all of them when failures is negative,
// and records each call with the validated height it named.
type flakyBlockAssembly struct {
	*blockassembly.Mock

	failures int
	calls    int
	heights  []uint32
	lanes    []uint64
	parents  [][]uint64
	fees     []uint64
	sizes    []uint64
	inpoints []subtree.TxInpoints
	onStore  func()
}

func (f *flakyBlockAssembly) Store(_ context.Context, _ *chainhash.Hash, fee, size uint64, inpoints subtree.TxInpoints, validatedHeight uint32, lanePosition uint64, unminedParents []uint64) (bool, error) {
	f.calls++
	f.fees = append(f.fees, fee)
	f.sizes = append(f.sizes, size)
	f.inpoints = append(f.inpoints, inpoints)
	f.heights = append(f.heights, validatedHeight)
	f.lanes = append(f.lanes, lanePosition)
	f.parents = append(f.parents, unminedParents)

	if f.onStore != nil {
		f.onStore()
	}

	if f.failures != 0 {
		if f.failures > 0 {
			f.failures--
		}

		return false, errors.NewServiceError("ba down")
	}

	return true, nil
}

// handOffSweep returns a server and store with one creating record that rolls forward, and the
// block assembly client it announces to.
func handOffSweep(t *testing.T, failures int) (*Server, *fakeSweepStore, *flakyBlockAssembly, chainhash.Hash) {
	t.Helper()

	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{hashA},
		getResp:   map[chainhash.Hash]*meta.Data{hashA: {Creating: true, Locked: true, Attempt: sweepToken, Tx: txA, UnminedSince: 99, Fee: 7, SizeInBytes: 99}},
	}

	ba := &flakyBlockAssembly{Mock: blockassembly.NewMock(), failures: failures}

	s := newSweepServer(t, store)
	s.blockAssemblyClient = ba

	return s, store, ba, hashA
}

// afterRollForward is what the store holds for the record once the sweep has finalized it: final and
// still locked, so it no longer comes back from the query for creating records.
func afterRollForward(store *fakeSweepStore, hash chainhash.Hash, md *meta.Data) {
	store.stale = nil
	store.getResp[hash] = md
}

func TestSweepCreatingTxsRetriesAFailedAnnounceInThePass(t *testing.T) {
	s, store, ba, hashA := handOffSweep(t, 1)

	s.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, 2, ba.calls, "the announce that failed is tried again")
	require.Equal(t, []chainhash.Hash{hashA}, store.unlocked)
	require.Empty(t, s.handOffs, "nothing is owed")
}

func TestSweepCreatingTxsKeepsAFailingAnnounceOnTheRetryListAndFinishesItNextPass(t *testing.T) {
	s, store, ba, hashA := handOffSweep(t, -1)

	s.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, 3, ba.calls, "a bounded number of attempts in the pass")
	require.Empty(t, store.unlocked, "a record that is not announced stays locked")
	require.Len(t, s.handOffs, 1)
	require.Equal(t, hashA, s.handOffs[0].hash)
	require.Equal(t, stageAnnounce, s.handOffs[0].stage)
	require.Equal(t, []chainhash.Hash{hashA}, store.spends)

	ba.failures = 0
	ba.calls = 0
	ba.heights = nil

	afterRollForward(store, hashA, &meta.Data{Locked: true})
	store.queryErr = errors.NewStorageError("query boom")

	// 300 is far past the retention of the validated height, so a value worked out again would be 0.
	s.sweepCreatingTxs(context.Background(), 300)

	require.Equal(t, 1, ba.calls)
	require.Equal(t, []uint32{99}, ba.heights, "the retry names the height of the first attempt")
	require.Equal(t, []chainhash.Hash{hashA}, store.unlocked, "the list is drained before the query, which failed")
	require.Empty(t, s.handOffs)
	require.Equal(t, []chainhash.Hash{hashA}, store.spends, "the record is not rolled forward a second time")
	require.Equal(t, []chainhash.Hash{hashA}, store.finalized)
}

func TestSweepCreatingTxsRetriesAFailedUnlockWithoutAnnouncingAgain(t *testing.T) {
	t.Run("in the pass", func(t *testing.T) {
		s, store, ba, hashA := handOffSweep(t, 0)
		store.unlockErrs = []error{errors.NewStorageError("unlock boom")}

		s.sweepCreatingTxs(context.Background(), 100)

		require.Equal(t, 1, ba.calls)
		require.Equal(t, 2, store.unlockCalls)
		require.Equal(t, []chainhash.Hash{hashA}, store.unlocked)
		require.Empty(t, s.handOffs)
	})

	t.Run("on the next pass", func(t *testing.T) {
		s, store, ba, hashA := handOffSweep(t, 0)
		boom := errors.NewStorageError("unlock boom")
		store.unlockErrs = []error{boom, boom, boom}

		s.sweepCreatingTxs(context.Background(), 100)

		require.Equal(t, 1, ba.calls)
		require.Equal(t, 3, store.unlockCalls, "a bounded number of attempts in the pass")
		require.Empty(t, store.unlocked)
		require.Len(t, s.handOffs, 1)
		require.Equal(t, stageUnlock, s.handOffs[0].stage)

		afterRollForward(store, hashA, &meta.Data{Locked: true})
		s.sweepCreatingTxs(context.Background(), 101)

		require.Equal(t, 1, ba.calls, "the announce already succeeded and is not repeated")
		require.Equal(t, []chainhash.Hash{hashA}, store.unlocked)
		require.Empty(t, s.handOffs)
	})

	// At lanes a record the rows say is mined is owed only its unlock, with or without the markOwed stamp.
	for _, tc := range []struct {
		name     string
		markOwed bool
		noClient bool
	}{
		{name: "after a row's mined verdict"},
		{name: "of a markOwed record, with no block assembly client", markOwed: true, noClient: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, store, ba, hashA := handOffSweep(t, 0)
			server.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			store.getResp[hashA].MarkOwed = tc.markOwed
			store.getResp[hashA].LanePosition = lanetest.RowPos
			lanetest.Install(t, lanetest.Options{})

			if tc.noClient {
				server.blockAssemblyClient = nil
			}

			boom := errors.NewStorageError("unlock boom")
			store.unlockErrs = []error{boom, boom, boom}

			// A record with no stamp comes to its verdict on the retry list, as an earlier pass left it.
			if !tc.markOwed {
				store.stale = nil
				store.getResp[hashA] = &meta.Data{Locked: true}
				server.handOffs = []handOff{{hash: hashA, stage: stageAnnounce, lanePosition: lanetest.RowPos}}
			}

			server.sweepCreatingTxs(context.Background(), 100)

			require.Zero(t, ba.calls, "a mined record is not announced")
			require.Empty(t, store.unlocked)
			require.Len(t, server.handOffs, 1)
			require.Equal(t, stageAnnounce, server.handOffs[0].stage, "a mined verdict is not kept as an announce made")

			afterRollForward(store, hashA, &meta.Data{Locked: true})
			server.sweepCreatingTxs(context.Background(), 101)

			require.Zero(t, ba.calls)
			require.Equal(t, []chainhash.Hash{hashA}, store.unlocked)
			require.Empty(t, server.handOffs)
		})
	}
}

// A hand-off the lane index could not judge is finished by a later pass: a mined record is only
// unlocked, another announced first. A never-locked record is still owed it, one unlocked since is not.
func TestSweepCreatingTxsAtLanesFinishesAHeldHandOffOnceTheIndexCanJudgeIt(t *testing.T) {
	for _, tc := range []struct {
		name          string
		position      uint64
		neverLocked   bool // as a netted list write leaves its records
		unlockedSince bool // another component unlocked the record between the passes
		wantAnnounces int
		wantDropped   bool
	}{
		{name: "mined", position: lanetest.RowPos, wantAnnounces: 0},
		{name: "not mined", position: lanetest.UnminedPos, wantAnnounces: 1},
		{name: "never locked, mined", position: lanetest.RowPos, neverLocked: true, wantAnnounces: 0},
		{name: "never locked, not mined", position: lanetest.UnminedPos, neverLocked: true, wantAnnounces: 1},
		{name: "unlocked by another between the passes", position: lanetest.UnminedPos, unlockedSince: true, wantDropped: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, store, ba, hashA := handOffSweep(t, 0)
			server.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			store.getResp[hashA].LanePosition = tc.position
			store.getResp[hashA].Locked = !tc.neverLocked

			server.sweepCreatingTxs(context.Background(), 100)

			require.Equal(t, []chainhash.Hash{hashA}, store.finalized, "the first pass completed the record")
			require.Zero(t, ba.calls, "with no lane index it is not announced")
			require.Empty(t, store.unlocked, "and stays locked")
			require.Len(t, server.handOffs, 1)
			require.Equal(t, stageAnnounce, server.handOffs[0].stage)

			afterRollForward(store, hashA, &meta.Data{Locked: !tc.neverLocked && !tc.unlockedSince})
			lanetest.Install(t, lanetest.Options{})

			store.onUnlock = func() {
				require.Equal(t, tc.wantAnnounces, ba.calls, "the announce comes before the unlock")
			}

			server.sweepCreatingTxs(context.Background(), 101)

			require.Equal(t, tc.wantAnnounces, ba.calls)
			require.Empty(t, server.handOffs)

			if tc.wantDropped {
				require.Empty(t, store.unlocked, "another component finished it")
			} else {
				require.Equal(t, []chainhash.Hash{hashA}, store.unlocked)
			}
		})
	}
}

// A mined verdict is asked again on every pass until the unlock succeeds: a record whose block is
// orphaned first is announced and then unlocked, one still mined is only unlocked.
func TestSweepCreatingTxsAtLanesAsksTheRowsAgainForAHandOffItCouldNotUnlock(t *testing.T) {
	// Two positions of one lane: the first keeps the lane judged while no block takes the second.
	earlier, position := lane.Pack(7, 1), lane.Pack(7, 2)
	inpoints := subtree.TxInpoints{ParentTxHashes: []chainhash.Hash{{0x01}}}

	for _, tc := range []struct {
		name string
		// blockOwned has the block in before the pass; otherwise it comes during the roll-forward.
		blockOwned, orphaned, noClient bool
		wantAnnounces                  int
	}{
		{name: "mined during the roll-forward, then orphaned", orphaned: true, wantAnnounces: 1},
		{name: "completed as a block's record, then orphaned", blockOwned: true, orphaned: true, wantAnnounces: 1},
		{name: "mined during the roll-forward, still mined"},
		{name: "completed as a block's record, still mined, with no block assembly client", blockOwned: true, noClient: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, store, ba, hashA := handOffSweep(t, 0)
			server.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			store.getResp[hashA].LanePosition = position
			store.getResp[hashA].TxInpoints = inpoints
			store.parentReads = map[chainhash.Hash]*meta.Data{}

			mine := func() { installSweepRows(t, earlier, position) }

			if tc.blockOwned {
				mine()
			} else {
				installSweepRows(t, earlier)
				store.onSpend = mine
			}

			boom := errors.NewStorageError("unlock boom")
			store.unlockErrs = []error{boom, boom, boom}

			server.sweepCreatingTxs(context.Background(), 100)

			require.Equal(t, []chainhash.Hash{hashA}, store.finalized)
			require.Zero(t, ba.calls, "a mined record is not announced")
			require.Equal(t, 3, store.unlockCalls)
			require.Empty(t, store.unlocked)
			require.Len(t, server.handOffs, 1)

			afterRollForward(store, hashA, &meta.Data{Locked: true})

			if tc.orphaned {
				installSweepRows(t, earlier)

				placed := lanereader.Current().PlaceOnMain(position)
				require.False(t, placed.Mined || placed.Rowless || placed.Unjudged != "", "precondition: judged not mined")
			}

			if tc.noClient {
				server.blockAssemblyClient = nil
			}

			store.onUnlock = func() {
				require.Equal(t, tc.wantAnnounces, ba.calls, "the announce comes before the unlock")
			}

			server.sweepCreatingTxs(context.Background(), 101)

			require.Equal(t, tc.wantAnnounces, ba.calls)
			require.Equal(t, []chainhash.Hash{hashA}, store.unlocked)
			require.Empty(t, server.handOffs)

			if tc.wantAnnounces > 0 {
				require.Equal(t, []uint64{7}, ba.fees)
				require.Equal(t, []uint64{99}, ba.sizes)
				require.Equal(t, []subtree.TxInpoints{inpoints}, ba.inpoints)
				require.Equal(t, []uint32{99}, ba.heights)
				require.Equal(t, []uint64{position}, ba.lanes)
			}
		})
	}
}

// SetLocked writes the master first and the pagination records after it. An unlock that failed on
// the pages leaves the master unlocked, and the read of the drain sees the master only. An entry at
// the unlock stage must run its unlock again, and keep its place until that succeeds.
func TestSweepCreatingTxsDrainRetriesAnUnlockOwedToThePagesOfAnUnlockedMaster(t *testing.T) {
	t.Run("an entry at the unlock stage unlocks again and is then dropped", func(t *testing.T) {
		s, store, ba, hashA := handOffSweep(t, 0)

		store.stale = nil
		store.getResp[hashA] = &meta.Data{Locked: false}
		s.handOffs = []handOff{{hash: hashA, stage: stageUnlock, validatedHeight: 99}}

		s.sweepCreatingTxs(context.Background(), 100)

		require.Zero(t, ba.calls, "the announce was made by an earlier pass")
		require.Equal(t, []chainhash.Hash{hashA}, store.unlocked, "the pages are unlocked again")
		require.Empty(t, s.handOffs)
	})

	t.Run("an entry whose unlock fails again keeps its place", func(t *testing.T) {
		s, store, _, hashA := handOffSweep(t, 0)

		boom := errors.NewStorageError("unlock boom")
		store.unlockErrs = []error{boom, boom, boom}
		store.stale = nil
		store.getResp[hashA] = &meta.Data{Locked: false}
		s.handOffs = []handOff{{hash: hashA, stage: stageUnlock, validatedHeight: 99}}

		s.sweepCreatingTxs(context.Background(), 100)

		require.Empty(t, store.unlocked)
		require.Len(t, s.handOffs, 1, "an unlock that is not confirmed is not recorded as finished")
		require.Equal(t, stageUnlock, s.handOffs[0].stage)
	})

	t.Run("at lanes a mined record whose unlock failed on the pages is unlocked again", func(t *testing.T) {
		server, store, ba, hashA := handOffSweep(t, 0)
		server.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		lanetest.Install(t, lanetest.Options{})

		boom := errors.NewStorageError("unlock boom")
		store.unlockErrs = []error{boom, boom, boom}
		store.stale = nil
		store.getResp[hashA] = &meta.Data{Locked: true}
		server.handOffs = []handOff{{hash: hashA, stage: stageAnnounce, lanePosition: lanetest.RowPos}}

		server.sweepCreatingTxs(context.Background(), 100)

		require.Empty(t, store.unlocked)
		require.Len(t, server.handOffs, 1)

		// The master was unlocked and a page was not.
		store.getResp[hashA] = &meta.Data{Locked: false}

		server.sweepCreatingTxs(context.Background(), 101)

		require.Zero(t, ba.calls, "a mined record is not announced")
		require.Equal(t, []chainhash.Hash{hashA}, store.unlocked, "the pages are unlocked again")
		require.Empty(t, server.handOffs)
	})

	t.Run("a mined record is dropped without an unlock", func(t *testing.T) {
		s, store, _, hashA := handOffSweep(t, 0)

		store.stale = nil
		store.getResp[hashA] = &meta.Data{Locked: false, BlockIDs: []uint32{3}}
		s.handOffs = []handOff{{hash: hashA, stage: stageUnlock, validatedHeight: 99}}

		s.sweepCreatingTxs(context.Background(), 100)

		require.Empty(t, store.unlocked, "setMined clears the locks of every page")
		require.Empty(t, s.handOffs)
	})
}

// An entry is read first: gone, unlocked since (never-locked ones: below lanes only) or mined below
// lanes, it is dropped. At lanes the lane index says whether it was mined; kept while unknown.
func TestSweepCreatingTxsDrainReadsTheRecordFirst(t *testing.T) {
	const (
		off    = settings.LaneMigrationOff
		shadow = settings.LaneMigrationShadow
		lanes  = settings.LaneMigrationLanes
	)

	locked := &meta.Data{Locked: true}
	mined := &meta.Data{Locked: true, BlockIDs: []uint32{3}}
	index := &lanetest.Options{}

	cases := []struct {
		name          string
		step          settings.LaneMigration // empty keeps the settings' own
		index         *lanetest.Options      // nil installs no lane index
		position      uint64
		stage         handOffStage
		noClient      bool
		neverLocked   bool
		state         *meta.Data
		readErr       error
		wantKept      bool
		wantAnnounces int
		wantUnlocked  bool
	}{
		{name: "the record is gone"},
		{name: "at off, the record is mined", step: off, state: mined},
		{name: "at shadow, the record is mined", step: shadow, state: mined},
		{name: "at shadow, a row is not read", step: shadow, index: index, position: lanetest.RowPos, state: locked, wantAnnounces: 1, wantUnlocked: true},
		{name: "at lanes, a row took it", step: lanes, index: index, position: lanetest.RowPos, state: locked, wantUnlocked: true},
		{name: "at lanes, it is below a floor", step: lanes, index: index, position: lanetest.FloorPos, state: locked, wantUnlocked: true},
		{name: "at lanes, no block took it", step: lanes, index: index, position: lanetest.UnminedPos, state: locked, wantAnnounces: 1, wantUnlocked: true},
		{name: "at lanes, no lane index", step: lanes, position: lanetest.RowPos, state: locked, wantKept: true},
		{name: "at lanes, a position the index cannot judge", step: lanes, index: index, position: lanetest.UnloadedPos, state: locked, wantKept: true},
		{name: "at lanes, a main-chain block has no rows yet", step: lanes, index: &lanetest.Options{RowlessTip: true}, position: lanetest.UnminedPos, state: locked, wantKept: true},
		{name: "at lanes, block IDs and a row", step: lanes, index: index, position: lanetest.RowPos, state: mined, wantUnlocked: true},
		{name: "an owed unlock needs no block assembly client", stage: stageUnlock, noClient: true, state: locked, wantUnlocked: true},
		{name: "the record is no longer locked", state: &meta.Data{}},
		{name: "at shadow, a never-locked record is dropped", step: shadow, neverLocked: true, state: &meta.Data{}},
		{name: "at lanes, a never-locked record is still owed", step: lanes, index: index, position: lanetest.UnminedPos, neverLocked: true, state: &meta.Data{}, wantAnnounces: 1, wantUnlocked: true},
		{name: "at lanes, a locked record unlocked since is dropped", step: lanes, index: index, position: lanetest.UnminedPos, state: &meta.Data{}},
		{name: "the record is creating again", state: &meta.Data{Locked: true, Creating: true}, wantKept: true},
		{name: "the record is conflicting", state: &meta.Data{Locked: true, Conflicting: true}, wantKept: true},
		{name: "the record cannot be read", readErr: errors.NewStorageError("read boom"), wantKept: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, store, ba, hashA := handOffSweep(t, 0)

			store.stale = nil
			delete(store.getResp, hashA)

			if tc.state != nil {
				store.getResp[hashA] = tc.state
			}

			if tc.readErr != nil {
				store.getErrs = map[chainhash.Hash]error{hashA: tc.readErr}
			}

			s.handOffs = []handOff{{hash: hashA, stage: tc.stage, validatedHeight: 99, lanePosition: tc.position, neverLocked: tc.neverLocked}}

			if tc.step != "" {
				s.settings.UtxoStore.LaneMigration = tc.step
			}

			if tc.index != nil {
				lanetest.Install(t, *tc.index)
			}

			if tc.noClient {
				s.blockAssemblyClient = nil
			}

			recorder := &sweepLogRecorder{}
			s.logger = recorder

			s.sweepCreatingTxs(context.Background(), 100)

			require.Equal(t, tc.wantAnnounces, ba.calls, "announces to block assembly")

			if tc.wantUnlocked {
				require.Equal(t, []chainhash.Hash{hashA}, store.unlocked)
			} else {
				require.Empty(t, store.unlocked)
			}

			if tc.wantKept {
				require.Len(t, s.handOffs, 1)
				require.True(t, recorder.contains(hashA.String()), "the unexpected state is logged")
			} else {
				require.Empty(t, s.handOffs)
			}
		})
	}
}

func TestSweepCreatingTxsRetryListIsBounded(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	txs := []*bt.Tx{oneOutputTx(1), oneOutputTx(2), oneOutputTx(3)}
	store := &fakeSweepStore{NullStore: ns, getResp: map[chainhash.Hash]*meta.Data{}}

	for _, tx := range txs {
		hash := *tx.TxIDChainHash()
		store.stale = append(store.stale, hash)
		store.getResp[hash] = &meta.Data{Creating: true, Attempt: sweepToken, Tx: tx}
	}

	ba := &flakyBlockAssembly{Mock: blockassembly.NewMock(), failures: -1}

	s := newSweepServer(t, store)
	s.blockAssemblyClient = ba
	s.handOffLimit = 2

	recorder := &sweepLogRecorder{}
	s.logger = recorder
	before := testutil.ToFloat64(prunerCreatingSweepHandOffDropped)

	s.sweepCreatingTxs(context.Background(), 100)

	require.Len(t, s.handOffs, 2)
	require.Equal(t, store.stale[1], s.handOffs[0].hash, "the oldest entry is the one that goes")
	require.Equal(t, store.stale[2], s.handOffs[1].hash)
	require.Equal(t, before+1, testutil.ToFloat64(prunerCreatingSweepHandOffDropped))
	require.True(t, recorder.contains(store.stale[0].String()), "the dropped record is logged")
	require.Equal(t, 3, ba.calls, "once the announce has failed for good the rest of the pass does not try it again")
	require.Equal(t, float64(2), testutil.ToFloat64(prunerCreatingSweepHandOffPending))
}

// With no block assembly client nothing is announced. Below lanes a rolled-forward record stays
// locked and is not listed; at lanes it is listed, and unlocked once a block mines it.
func TestSweepCreatingTxsWithNoBlockAssemblyClient(t *testing.T) {
	s, store, _, hashA := handOffSweep(t, 0)
	s.blockAssemblyClient = nil

	s.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.finalized)
	require.Empty(t, s.handOffs)
	require.Empty(t, store.unlocked)

	// Positions of one lane: earlier keeps the lane judged, and another is no record's.
	earlier, later, second, another := lane.Pack(7, 1), lane.Pack(7, 2), lane.Pack(7, 3), lane.Pack(7, 4)

	for _, tc := range []struct {
		name        string
		minedInPass bool // a block mines the record while the first pass rolls it forward
		markOwed    bool // the record goes through completeBlockOwned
		twoRecords  bool
	}{
		{name: "at lanes a record mined while it is rolled forward is unlocked", minedInPass: true},
		{name: "at lanes a record no block took waits for one"},
		{name: "at lanes two waiting records count one failure", twoRecords: true},
		{name: "at lanes a markOwed record no block took waits for one", markOwed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, store, _, hashA := handOffSweep(t, 0)
			server.blockAssemblyClient = nil
			server.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			store.getResp[hashA].LanePosition = later
			store.getResp[hashA].MarkOwed = tc.markOwed

			hashes, positions := []chainhash.Hash{hashA}, []uint64{later}

			if tc.twoRecords {
				tx := oneOutputTx(2)
				hashB := *tx.TxIDChainHash()
				store.stale = append(store.stale, hashB)
				store.getResp[hashB] = &meta.Data{Creating: true, Locked: true, Attempt: sweepToken, Tx: tx, LanePosition: second}
				hashes, positions = append(hashes, hashB), append(positions, second)
			}

			if tc.minedInPass {
				installSweepRows(t, earlier)
				store.onSpend = func() { installSweepRows(t, earlier, later) }
			} else {
				installSweepRows(t, earlier, another)

				for _, position := range positions {
					placed := lanereader.Current().PlaceOnMain(position)
					require.False(t, placed.Mined || placed.Rowless || placed.Unjudged != "", "precondition: judged not mined")
				}
			}

			failures := sweepFailures()

			server.sweepCreatingTxs(context.Background(), 100)

			require.Equal(t, hashes, store.finalized)

			if tc.minedInPass {
				require.Equal(t, hashes, store.unlocked, "no block assembly client is needed to unlock it")
				require.Empty(t, server.handOffs)

				return
			}

			require.Empty(t, store.unlocked, "a record that is not announced stays locked")
			require.Len(t, server.handOffs, len(hashes))

			for index, hash := range hashes {
				require.Equal(t, hash, server.handOffs[index].hash)
				require.Equal(t, stageAnnounce, server.handOffs[index].stage)
			}

			require.Equal(t, failures+1, sweepFailures(), "the pass counts the missing client once")

			for _, hash := range hashes {
				afterRollForward(store, hash, &meta.Data{Locked: true})
			}

			installSweepRows(t, append([]uint64{earlier}, positions...)...)

			server.sweepCreatingTxs(context.Background(), 101)

			require.Equal(t, hashes, store.unlocked)
			require.Empty(t, server.handOffs)
		})
	}
}

func TestSweepCreatingTxsRetryHonoursTheContext(t *testing.T) {
	s, store, ba, hashA := handOffSweep(t, -1)
	s.handOffDelay = time.Hour

	ctx, cancel := context.WithCancel(context.Background())
	ba.onStore = cancel

	done := make(chan struct{})

	go func() {
		s.sweepCreatingTxs(ctx, 100)
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		require.FailNow(t, "the retry slept through a cancelled context")
	}

	require.Equal(t, 1, ba.calls)
	require.Empty(t, store.unlocked)
	require.Len(t, s.handOffs, 1)
	require.Equal(t, hashA, s.handOffs[0].hash)
}

// newSweepAerospikeStore starts an Aerospike container and returns a store on it that keeps four
// outputs to a record, at height 1000, each configure applied to its settings.
func newSweepAerospikeStore(t *testing.T, configure ...func(*settings.Settings)) *teranode_aerospike.Store {
	t.Helper()

	ctx := t.Context()

	container, err := aeroTest.RunContainer(ctx, aeroTest.WithImage(test.AerospikeImage), aeroTest.WithTTLSupport("test"))
	test.SkipIfContainerUnavailable(t, err)

	t.Cleanup(func() {
		require.NoError(t, container.Terminate(context.Background()))
	})

	host, err := container.Host(ctx)
	require.NoError(t, err)

	port, err := container.ServicePort(ctx)
	require.NoError(t, err)

	aeroURL, err := url.Parse(fmt.Sprintf("aerospike://%s:%d/test?set=test&expiration=1m&externalStore=file://./data/externalStore", host, port))
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UtxoBatchSize = 4

	for _, c := range configure {
		c(tSettings)
	}

	store, err := teranode_aerospike.New(ctx, ulogger.NewErrorTestLogger(t), tSettings, aeroURL)
	require.NoError(t, err)

	store.SetExternalStore(memory.New())
	require.NoError(t, store.SetBlockHeight(1000))

	// From shadow on every create takes a lane position.
	if tSettings.UtxoStore.LaneMigration.Stamps() {
		store.SetLanePositionSource(&sweepLanePositions{})
	}

	return store
}

// sweepLanePositions hands out the positions of one lane in order, without end.
type sweepLanePositions struct {
	next atomic.Uint64
}

func (p *sweepLanePositions) Next(context.Context) (uint64, error) {
	return lane.Pack(7, p.next.Add(1)), nil
}

// leaveFinalizingRecord stores a parent with one output for each input, and the tentative record of
// a transaction that spends them all and has ten outputs: a master and two pagination children. The
// attempt spent its inputs, the master write of its finalize failed and its creator released its
// lease, so the record is left creating and finalizing with nobody to complete it.
func leaveFinalizingRecord(t *testing.T, store *teranode_aerospike.Store, seed, inputs int) (parent, paginated *bt.Tx, md *meta.Data) {
	t.Helper()

	ctx := t.Context()

	parent = bt.NewTx()
	require.NoError(t, parent.From(fmt.Sprintf("%064x", seed), 0, "51", 5_000_000))

	for i := 0; i < inputs; i++ {
		require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000_000))
	}

	_, err := store.Create(ctx, parent, 100)
	require.NoError(t, err)

	paginated = bt.NewTx()

	for i := 0; i < inputs; i++ {
		require.NoError(t, paginated.From(parent.TxID(), uint32(i), parent.Outputs[i].LockingScript.String(), parent.Outputs[i].Satoshis)) //nolint:gosec // a small test index
		paginated.Inputs[i].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})
	}

	for i := 0; i < 10; i++ {
		require.NoError(t, paginated.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", uint64(100+i))) //nolint:gosec // a small test amount
	}

	hash := paginated.TxIDChainHash()

	md, err = store.Create(ctx, paginated, 900, utxo.WithCreating(true), utxo.WithLocked(true))
	require.NoError(t, err)

	_, err = store.Spend(ctx, paginated, 900)
	require.NoError(t, err, "precondition: the attempt spent its inputs")

	master, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), hash[:])
	require.NoError(t, err)

	store.SetBatchOperateFn(func(policy *aerospike.BatchPolicy, records []aerospike.BatchRecordIfc) aerospike.Error {
		for _, record := range records {
			if write, ok := record.(*aerospike.BatchWrite); ok && write.Policy != nil && write.Policy.RecordExistsAction == aerospike.UPDATE_ONLY && write.Key.Equals(master) {
				return aerospike.ErrNetwork
			}
		}

		return store.GetClient().BatchOperate(policy, records)
	})

	require.Error(t, store.FinalizeTransaction(ctx, paginated, md.Attempt, md.Attempt), "the master write of the finalize failed")

	store.SetBatchOperateFn(nil)

	require.NoError(t, store.ReleaseSpendLease(ctx, hash, md.Attempt, md.Attempt), "the creator releases its lease and is gone")

	left := &meta.Data{}
	require.NoError(t, store.GetMeta(ctx, hash, left))
	require.True(t, left.Creating && left.Finalizing, "precondition: the record is creating and finalizing")

	return parent, paginated, md
}

// TestSweepCreatingTxsCompletesARecordWhoseFinalizeBeganAndDidNotEnd answers, on a real Aerospike,
// what repeats the finalize of a paginated record that is left creating and finalizing when its
// caller is gone. The mark takes the rollback away, so the record must not depend on anything else
// either. Here its finalize failed at the master write, its creator released its lease, and its
// parent is locked, so a repeat of its spend is refused. The sweep selects the record by its
// creating bin like any other, sets the refused re-spend aside because the finalize had begun, and
// completes the record, announces it to block assembly and unlocks it.
func TestSweepCreatingTxsCompletesARecordWhoseFinalizeBeganAndDidNotEnd(t *testing.T) {
	ctx := t.Context()
	store := newSweepAerospikeStore(t)
	parent, paginated, md := leaveFinalizingRecord(t, store, 9001, 1)
	hash := paginated.TxIDChainHash()

	began, err := store.BeginCreateFirstRollback(ctx, hash, md.Attempt)
	require.NoError(t, err)
	require.False(t, began, "precondition: no rollback can claim it")

	require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, true))

	_, err = store.Spend(ctx, paginated, 1000)
	require.ErrorIs(t, err, errors.ErrTxLocked, "precondition: a repeat of its spend is refused")

	stale, err := store.QueryStaleCreatingTxs(ctx, 998, 0)
	require.NoError(t, err)
	require.Contains(t, stale, *hash, "precondition: the sweep's query selects the record")

	ba := blockassembly.NewMock()
	ba.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

	s := newSweepServer(t, store)
	s.blockAssemblyClient = ba
	s.sweepCreatingTxs(ctx, 1000)

	done := &meta.Data{}
	require.NoError(t, store.GetMeta(ctx, hash, done))
	require.False(t, done.Creating, "the sweep completed the record")
	require.False(t, done.Finalizing, "the mark went with the creating bin")
	require.False(t, done.Locked, "and it unlocked it after the hand-off")

	ba.AssertCalled(t, "Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)

	stale, err = store.QueryStaleCreatingTxs(ctx, 998, 0)
	require.NoError(t, err)
	require.NotContains(t, stale, *hash, "nothing is left for the next pass")
}

// TestSweepCreatingTxsEndsAFinalizingRecordThatLostAnInputAsConflicting covers a record whose
// finalize began and did not end, and one of whose inputs another transaction then took, as the
// conflict processing of a block does for the loser of a double spend. Nothing can roll the record
// back, so the sweep completes it, but as conflicting: it is not announced to block assembly and it
// is not unlocked.
func TestSweepCreatingTxsEndsAFinalizingRecordThatLostAnInputAsConflicting(t *testing.T) {
	ctx := t.Context()
	store := newSweepAerospikeStore(t)

	for _, tc := range []struct {
		name   string
		seed   int
		marked bool
	}{
		{"conflict processing marked the record", 9002, true},
		{"nothing marked the record", 9003, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent, paginated, _ := leaveFinalizingRecord(t, store, tc.seed, 2)
			hash := paginated.TxIDChainHash()

			if tc.marked {
				_, _, err := store.SetConflicting(ctx, []chainhash.Hash{*hash}, true)
				require.NoError(t, err)
			}

			own, err := utxo.GetSpends(paginated)
			require.NoError(t, err)
			require.NoError(t, store.Unspend(ctx, own[:1]), "the spend of the input the winner needs is taken back")

			rival := bt.NewTx()
			require.NoError(t, rival.From(parent.TxID(), 0, parent.Outputs[0].LockingScript.String(), parent.Outputs[0].Satoshis))
			rival.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})
			require.NoError(t, rival.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 999))

			_, err = store.Spend(ctx, rival, 1000)
			require.NoError(t, err, "the winner spends the input")

			_, err = store.Spend(ctx, paginated, 1000)
			require.ErrorIs(t, err, errors.ErrSpent, "precondition: the input belongs to another transaction")

			stale, err := store.QueryStaleCreatingTxs(ctx, 998, 0)
			require.NoError(t, err)
			require.Contains(t, stale, *hash, "precondition: the sweep's query selects the record")

			ba := blockassembly.NewMock()
			ba.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

			s := newSweepServer(t, store)
			s.blockAssemblyClient = ba
			s.sweepCreatingTxs(ctx, 1000)

			done := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, hash, done))
			require.False(t, done.Creating, "the sweep completed the record, which nothing can roll back")
			require.False(t, done.Finalizing)
			require.True(t, done.Conflicting, "as conflicting")
			require.True(t, done.Locked, "and it did not unlock it")

			ba.AssertNotCalled(t, "Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			require.Empty(t, s.handOffs, "no hand-off is owed for it")

			taken, err := store.GetSpend(ctx, own[0])
			require.NoError(t, err)
			require.NotNil(t, taken.SpendingData)
			require.Equal(t, rival.TxIDChainHash().String(), taken.SpendingData.TxID.String(), "the input the winner took is still the winner's")

			kept, err := store.GetSpend(ctx, own[1])
			require.NoError(t, err)
			require.NotNil(t, kept.SpendingData, "the sweep reverses nothing")
			require.Equal(t, hash.String(), kept.SpendingData.TxID.String())

			stale, err = store.QueryStaleCreatingTxs(ctx, 998, 0)
			require.NoError(t, err)
			require.NotContains(t, stale, *hash, "nothing is left for the next pass")
		})
	}
}

// TestSweepCreatingTxsTakesARecordEndedAsConflictingAsSettled covers what the sweep does with the
// answer of a roll-forward that completed its record as conflicting: the finalize of the record had
// begun, and another transaction holds one of its inputs. The record is final, so the sweep asks for
// no rollback, reads no lease, counts no failure, announces nothing and unlocks nothing. The store
// of this test would grant a rollback, so a sweep that asked for one would unspend.
func TestSweepCreatingTxsTakesARecordEndedAsConflictingAsSettled(t *testing.T) {
	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	for _, tc := range []struct {
		name     string
		step     settings.LaneMigration // empty keeps the settings' own
		position uint64
	}{
		{name: "with no lane position"},
		{name: "at lanes, no block took it", step: settings.LaneMigrationLanes, position: lanetest.UnminedPos},
	} {
		t.Run(tc.name, func(t *testing.T) {
			md := meta.Data{Creating: true, Finalizing: true, Attempt: sweepToken, Tx: txA, LanePosition: tc.position}

			ns, err := nullstore.NewNullStore()
			require.NoError(t, err)

			store := &fakeSweepStore{
				NullStore:   ns,
				stale:       []chainhash.Hash{hashA},
				getResp:     map[chainhash.Hash]*meta.Data{hashA: &md},
				spendErr:    errors.ErrSpent,
				spendSpends: []*utxo.Spend{{Vout: 1, Err: errors.ErrSpent}},
			}

			ba := blockassembly.NewMock()

			s := newSweepServer(t, store)
			s.blockAssemblyClient = ba

			if tc.step != "" {
				s.settings.UtxoStore.LaneMigration = tc.step
				lanetest.Install(t, lanetest.Options{})
			}

			failures := testutil.ToFloat64(prunerCreatingSweepFailures)

			s.sweepCreatingTxs(context.Background(), 100)

			require.Equal(t, []chainhash.Hash{hashA}, store.setConflicting, "the roll-forward marks the record conflicting")
			require.Equal(t, []chainhash.Hash{hashA}, store.finalized, "and completes it")
			require.Empty(t, store.began, "the sweep asks for no rollback of a record that is complete")
			require.Empty(t, store.unspent)
			require.Zero(t, store.liveReads, "and reads no lease for it")
			require.Equal(t, failures, testutil.ToFloat64(prunerCreatingSweepFailures), "a record that is settled is not a failure of the pass")
			ba.AssertNotCalled(t, "Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
			require.Empty(t, store.unlocked)
			require.Empty(t, s.handOffs)
		})
	}
}

// TestSweepCreatingTxsCountsARecordWhoseConflictingMarkFailed covers a record whose finalize had
// begun, that lost an input, and whose conflicting mark stopped at a spender with no record. The
// error of that walk is ErrTxNotFound, which on a spend sends the sweep to its rollback. No
// rollback can claim a record whose finalize has begun, so the sweep would do nothing and count
// nothing. The record is a failure of the pass, and the next pass repeats the mark. The store of
// this test would grant a rollback, so a sweep that asked for one would unspend.
func TestSweepCreatingTxsCountsARecordWhoseConflictingMarkFailed(t *testing.T) {
	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	md := meta.Data{Creating: true, Finalizing: true, Attempt: sweepToken, Tx: txA}

	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	store := &fakeSweepStore{
		NullStore:         ns,
		stale:             []chainhash.Hash{hashA},
		getResp:           map[chainhash.Hash]*meta.Data{hashA: &md},
		spendErr:          errors.ErrSpent,
		spendSpends:       []*utxo.Spend{{Vout: 1, Err: errors.ErrSpent}},
		setConflictingErr: errors.NewTxNotFoundError("spender record is gone"),
	}

	ba := blockassembly.NewMock()

	s := newSweepServer(t, store)
	s.blockAssemblyClient = ba

	failures := testutil.ToFloat64(prunerCreatingSweepFailures)

	s.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{hashA}, store.setConflicting, "the roll-forward tried the mark")
	require.Empty(t, store.finalized, "a record that is not marked is not completed")
	require.Empty(t, store.began, "the sweep asks for no rollback of a record that no rollback can claim")
	require.Empty(t, store.unspent)
	require.Equal(t, failures+1, testutil.ToFloat64(prunerCreatingSweepFailures), "the pass counts the record that it could not complete")
	ba.AssertNotCalled(t, "Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	require.Empty(t, store.unlocked)
	require.Empty(t, s.handOffs)
}

// TestSweepCreatingTxsNeverEndsARecordOfABlockAsConflicting covers a record that belongs to a block,
// or at lanes may (the lane index says mined, or cannot say), whose finalize had begun and whose re-spend
// says that it can no longer take an input. It is left creating: nothing is marked, finalized or rolled back.
func TestSweepCreatingTxsNeverEndsARecordOfABlockAsConflicting(t *testing.T) {
	txA := oneOutputTx(1)
	hashA := *txA.TxIDChainHash()

	// Two positions of one lane: the first keeps the lane judged while no block takes the second.
	earlier, later := lane.Pack(7, 1), lane.Pack(7, 2)

	installed := func(t *testing.T, _ *fakeSweepStore) { lanetest.Install(t, lanetest.Options{}) }
	rollForwardFailed := fmt.Sprintf("roll-forward of %s failed, will retry next block", hashA)

	for name, tc := range map[string]struct {
		record meta.Data
		// index installs the lane index of a record at lanes; nil keeps the settings' own step.
		index   func(t *testing.T, store *fakeSweepStore)
		wantLog string
	}{
		"owed the longest-chain mark": {record: meta.Data{MarkOwed: true}},
		"carries a block ID":          {record: meta.Data{BlockIDs: []uint32{7}}},
		"at lanes, mined by a row":    {record: meta.Data{LanePosition: lanetest.RowPos}, index: installed},
		"at lanes, the index cannot judge it": {
			record:  meta.Data{LanePosition: lanetest.UnloadedPos},
			index:   installed,
			wantLog: rollForwardFailed,
		},
		"at lanes, mined only once the re-spend runs": {
			record: meta.Data{LanePosition: later},
			index: func(t *testing.T, store *fakeSweepStore) {
				installSweepRows(t, earlier)

				placed := lanereader.Current().PlaceOnMain(later)
				require.False(t, placed.Mined || placed.Rowless || placed.Unjudged != "", "precondition: judged not mined")

				store.onSpend = func() { installSweepRows(t, earlier, later) }
			},
			wantLog: rollForwardFailed,
		},
	} {
		for refusal, spendErr := range map[string]error{
			"another transaction spent an input": errors.ErrSpent,
			"a parent is conflicting":            errors.ErrTxConflicting,
		} {
			t.Run(name+", "+refusal, func(t *testing.T) {
				ns, err := nullstore.NewNullStore()
				require.NoError(t, err)

				md := tc.record
				md.Creating, md.Finalizing, md.Attempt, md.Tx = true, true, sweepToken, txA

				store := &fakeSweepStore{
					NullStore:   ns,
					stale:       []chainhash.Hash{hashA},
					getResp:     map[chainhash.Hash]*meta.Data{hashA: &md},
					spendErr:    spendErr,
					spendSpends: []*utxo.Spend{{Vout: 1, Err: spendErr}},
				}

				ba := blockassembly.NewMock()
				recorder := &sweepLogRecorder{}

				s := newSweepServer(t, store)
				s.blockAssemblyClient = ba
				s.logger = recorder

				if tc.index != nil {
					s.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
					tc.index(t, store)
				}

				failures := testutil.ToFloat64(prunerCreatingSweepFailures)

				s.sweepCreatingTxs(context.Background(), 100)

				require.Empty(t, store.setConflicting, "a transaction that is in a block is not marked conflicting")
				require.Empty(t, store.finalized, "and its record is not completed")
				require.Empty(t, store.began, "and never rolled back")
				require.Empty(t, store.unspent)
				require.Equal(t, failures+1, testutil.ToFloat64(prunerCreatingSweepFailures), "the pass counts the record that it could not complete")
				ba.AssertNotCalled(t, "Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
				require.Empty(t, store.unlocked)
				require.Empty(t, s.handOffs)

				if tc.wantLog != "" {
					require.True(t, recorder.contains(tc.wantLog))
				}
			})
		}
	}
}

// finalizeFailingStore is a store whose finalize fails for only, or for every transaction when only
// is nil, so a netted list stops after its spends.
type finalizeFailingStore struct {
	*teranode_aerospike.Store
	only *chainhash.Hash
}

func (f *finalizeFailingStore) FinalizeTransaction(ctx context.Context, tx *bt.Tx, attempt, lease []byte) error {
	if f.only != nil && !tx.TxIDChainHash().IsEqual(f.only) {
		return f.Store.FinalizeTransaction(ctx, tx, attempt, lease)
	}

	return errors.NewStorageError("injected finalize failure")
}

// pagedStore answers the sweep's query with a page in the given order, and counts the spends.
type pagedStore struct {
	*teranode_aerospike.Store
	page   []chainhash.Hash
	spends int
}

func (p *pagedStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, h uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	p.spends++

	return p.Store.SpendAndCreate(ctx, tx, h, opts...)
}

func (p *pagedStore) QueryStaleCreatingTxs(context.Context, uint32, int) ([]chainhash.Hash, error) {
	return p.page, nil
}

// chainSpending returns a transaction with one output that spends output 0 of parent.
func chainSpending(t *testing.T, parent *bt.Tx) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	require.NoError(t, tx.From(parent.TxID(), 0, parent.Outputs[0].LockingScript.String(), parent.Outputs[0].Satoshis))
	tx.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})
	require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", parent.Outputs[0].Satoshis-100))

	return tx
}

// leaveTentativeChild stores at 900 a parent funded from the seed txid, with parentOpts, and at 990
// the locked creating record of a child that spends it, whose creator released its lease and is gone.
func leaveTentativeChild(t *testing.T, store *teranode_aerospike.Store, seed int, parentOpts ...utxo.CreateOption) (parent *bt.Tx, hash *chainhash.Hash, parentCreated *meta.Data) {
	t.Helper()

	ctx := t.Context()

	parent = bt.NewTx()
	require.NoError(t, parent.From(fmt.Sprintf("%064x", seed), 0, "51", 5_000_000))
	require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000_000))

	parentCreated, err := store.Create(ctx, parent, 900, parentOpts...)
	require.NoError(t, err)

	child := chainSpending(t, parent)
	hash = child.TxIDChainHash()

	created, err := store.Create(ctx, child, 990, utxo.WithCreating(true), utxo.WithLocked(true))
	require.NoError(t, err)
	require.NotEmpty(t, created.Attempt)
	require.NoError(t, store.ReleaseSpendLease(ctx, hash, created.Attempt, created.Attempt), "the creator releases its lease and is gone")

	return parent, hash, parentCreated
}

// A netted list stopped after its spends leaves a chain of four tentative records, each spending the
// one before. The sweep heals the chain in one pass even when its page lists children first; at lanes,
// where no record of a netted list carries its block, it finds them through its window.
func TestSweepCreatingTxsHealsAStalledListInOnePass(t *testing.T) {
	for _, tc := range []struct {
		name string
		step settings.LaneMigration
		// noIndex gives the first pass no lane index, so a second pass owes every announce.
		noIndex bool
	}{
		{name: "off", step: settings.LaneMigrationOff},
		{name: "lanes", step: settings.LaneMigrationLanes},
		{name: "lanes, announced by a later pass", step: settings.LaneMigrationLanes, noIndex: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			step := tc.step
			ctx := t.Context()
			store := newSweepAerospikeStore(t, func(s *settings.Settings) {
				s.UtxoStore.NettedListWrite = true
				s.UtxoStore.LaneMigration = step
			})

			grand := bt.NewTx()
			require.NoError(t, grand.From(fmt.Sprintf("%064x", 9101), 0, "51", 5_000_000))
			require.NoError(t, grand.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 4_000_000))

			_, err := store.Create(ctx, grand, 100)
			require.NoError(t, err)

			list := []*bt.Tx{chainSpending(t, grand)}
			for len(list) < 5 {
				list = append(list, chainSpending(t, list[len(list)-1]))
			}

			results, err := utxo.DefaultSpendAndCreateMulti(ctx, &finalizeFailingStore{Store: store}, utxo.UniformSpendAndCreateMultiWidths(8), list, 990)
			require.NoError(t, err)
			require.Equal(t, utxo.MultiTxCreated, results[0].Status, "%v", results[0].Err)

			tentative := list[1:]
			page := make([]chainhash.Hash, 0, len(tentative))

			for i := len(tentative) - 1; i >= 0; i-- {
				require.Equal(t, utxo.MultiTxFailed, results[i+1].Status, "a list never answers created for a record it left creating")

				md, err := store.Get(ctx, tentative[i].TxIDChainHash(), fields.Creating, fields.BlockIDs, fields.LanePosition)
				require.NoError(t, err)
				require.True(t, md.Creating, "precondition: tx %d is tentative", i+1)
				require.Empty(t, md.BlockIDs, "precondition: tx %d carries no block", i+1)
				require.Equal(t, step.Stamps(), md.LanePosition != lane.None, "precondition: tx %d carries a lane position at lanes only", i+1)

				page = append(page, *tentative[i].TxIDChainHash())
			}

			stale, err := store.QueryStaleCreatingTxs(ctx, 998, 0)
			require.NoError(t, err)
			require.ElementsMatch(t, page, stale, "precondition: the sweep's query selects the four records")

			ba := blockassembly.NewMock()
			ba.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

			if step == settings.LaneMigrationLanes && !tc.noIndex {
				installSweepRowTaking(t, store, grand)
			}

			paged := &pagedStore{Store: store, page: page}
			s := newSweepServer(t, paged)
			s.settings.UtxoStore.LaneMigration = step
			s.blockAssemblyClient = ba
			s.sweepCreatingTxs(ctx, 1000)
			require.Equal(t, step == settings.LaneMigrationLanes, s.creatingWin.started, "at lanes the pass read the window")

			if step == settings.LaneMigrationOff {
				// The page order is the test's only at off; at lanes the window reads the store.
				require.Equal(t, 2*len(tentative)-1, paged.spends, "a record is retried only when the parent that refused it heals")
			}

			for i, tx := range tentative {
				md := &meta.Data{}
				require.NoError(t, store.GetMeta(ctx, tx.TxIDChainHash(), md))
				require.False(t, md.Creating, "tx %d is final after one pass", i+1)
				require.False(t, md.Locked, "tx %d is spendable once block assembly has it", i+1)
			}

			if tc.noIndex {
				ba.AssertNumberOfCalls(t, "Store", 0)
				require.Len(t, s.handOffs, len(tentative))

				installSweepRowTaking(t, store, grand)
				s.sweepCreatingTxs(ctx, 1001)

				require.Empty(t, s.handOffs)
			}

			ba.AssertNumberOfCalls(t, "Store", len(tentative))
		})
	}
}

// A netted list finalizes its records together, so a child can be final while its parent's finalize
// failed. The age rule never rolls back a parent whose output is spent, whatever the child's state,
// so a final child, or a final descendant of a tentative one, never loses its input.
func TestSweepCreatingTxsAgeRuleAndARecordAChildSpent(t *testing.T) {
	for _, tc := range []struct {
		name       string
		childFinal bool
	}{
		{name: "the child is final", childFinal: true},
		{name: "the child is still creating"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store := newSweepAerospikeStore(t, func(s *settings.Settings) {
				s.UtxoStore.NettedListWrite = true
				s.UtxoStore.SpendRollbackTimeout = time.Second
			})

			grand := bt.NewTx()
			require.NoError(t, grand.From(fmt.Sprintf("%064x", 9102), 0, "51", 5_000_000))
			require.NoError(t, grand.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 4_000_000))

			_, err := store.Create(ctx, grand, 100)
			require.NoError(t, err)

			root := chainSpending(t, grand)
			parent := chainSpending(t, root)
			child := chainSpending(t, parent)

			failing := &finalizeFailingStore{Store: store}
			if tc.childFinal {
				failing.only = parent.TxIDChainHash()
			}

			results, err := utxo.DefaultSpendAndCreateMulti(ctx, failing, utxo.UniformSpendAndCreateMultiWidths(8), []*bt.Tx{root, parent, child}, 990)
			require.NoError(t, err)
			require.Equal(t, utxo.MultiTxCreated, results[0].Status, "%v", results[0].Err)
			require.Equal(t, utxo.MultiTxFailed, results[1].Status)

			md := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, child.TxIDChainHash(), md))
			require.Equal(t, !tc.childFinal, md.Creating, "precondition: the child's state")
			require.NoError(t, store.GetMeta(ctx, parent.TxIDChainHash(), md))
			require.True(t, md.Creating, "precondition: the parent is tentative")

			require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*root.TxIDChainHash()}, true))

			// A failed finalize keeps the list's leases until they go stale.
			time.Sleep(3 * time.Second)

			ba := blockassembly.NewMock()
			ba.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

			s := newSweepServer(t, store)
			s.settings.Pruner.CreatingTxSweepBlockedAgeBlocks = 3
			s.blockAssemblyClient = ba

			for height := uint32(1000); height <= 1012; height += 4 {
				s.sweepCreatingTxs(ctx, height)
			}

			require.NoError(t, store.GetMeta(ctx, parent.TxIDChainHash(), md))

			require.True(t, md.Creating && !md.Hold && !md.RollingBack, "the parent is not rolled back")

			utxoHash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[0], 0)
			require.NoError(t, err)

			spent, err := store.GetSpend(ctx, &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: 0, UTXOHash: utxoHash})
			require.NoError(t, err)
			require.NotNil(t, spent.SpendingData)
			require.Equal(t, *child.TxIDChainHash(), *spent.SpendingData.TxID, "the child's spend stays")

			require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*root.TxIDChainHash()}, false))
			s.sweepCreatingTxs(ctx, 1016)

			require.NoError(t, store.GetMeta(ctx, parent.TxIDChainHash(), md))
			require.False(t, md.Creating, "the parent is completed once its parent is unlocked")
		})
	}
}

// A netted list whose chained transaction lost an input to a double spend leaves it and its child
// tentative. The sweep rolls the transaction back, waits while its hold is live, since the child's
// spend of it is refused as creating, and rolls the child back once the hold is gone. At lanes too.
func TestSweepCreatingTxsRollsBackAListThatLostAnInput(t *testing.T) {
	for _, step := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationLanes} {
		t.Run(string(step), func(t *testing.T) {
			ctx := t.Context()
			store := newSweepAerospikeStore(t, func(s *settings.Settings) {
				s.UtxoStore.NettedListWrite = true
				s.UtxoStore.SpendRollbackTimeout = time.Second
				s.UtxoStore.LaneMigration = step
			})

			grand := bt.NewTx()
			require.NoError(t, grand.From(fmt.Sprintf("%064x", 9103), 0, "51", 5_000_000))

			for range 2 {
				require.NoError(t, grand.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 2_000_000))
			}

			_, err := store.Create(ctx, grand, 100)
			require.NoError(t, err)

			winner := bt.NewTx()
			require.NoError(t, winner.From(grand.TxID(), 1, grand.Outputs[1].LockingScript.String(), grand.Outputs[1].Satoshis))
			winner.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})
			require.NoError(t, winner.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1_000_000))

			_, err = store.Spend(ctx, winner, 100)
			require.NoError(t, err)

			root := chainSpending(t, grand)
			parent := chainSpending(t, root)
			require.NoError(t, parent.From(grand.TxID(), 1, grand.Outputs[1].LockingScript.String(), grand.Outputs[1].Satoshis))
			parent.Inputs[1].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})
			child := chainSpending(t, parent)

			results, err := utxo.DefaultSpendAndCreateMulti(ctx, store, utxo.UniformSpendAndCreateMultiWidths(8), []*bt.Tx{root, parent, child}, 990)
			require.NoError(t, err)
			require.Equal(t, utxo.MultiTxCreated, results[0].Status, "%v", results[0].Err)
			require.ErrorIs(t, results[1].Err, errors.ErrSpent)
			require.Equal(t, utxo.MultiTxParentFailed, results[2].Status)

			ba := blockassembly.NewMock()
			s := newSweepServer(t, store)
			s.settings.UtxoStore.LaneMigration = step
			s.blockAssemblyClient = ba

			if step == settings.LaneMigrationLanes {
				installSweepRowTaking(t, store, grand)
			}

			s.sweepCreatingTxs(ctx, 1000)

			md := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, parent.TxIDChainHash(), md))
			require.True(t, md.Hold, "the transaction that lost an input is rolled back")
			require.NoError(t, store.GetMeta(ctx, child.TxIDChainHash(), md))
			require.True(t, md.Creating && !md.RollingBack, "the child waits while its parent's hold is live")

			rootHash, err := util.UTXOHashFromOutput(root.TxIDChainHash(), root.Outputs[0], 0)
			require.NoError(t, err)

			rootSpend, err := store.GetSpend(ctx, &utxo.Spend{TxID: root.TxIDChainHash(), Vout: 0, UTXOHash: rootHash})
			require.NoError(t, err)
			require.Nil(t, rootSpend.SpendingData, "the rollback gave the root's output back")

			require.Eventually(t, func() bool {
				s.sweepCreatingTxs(ctx, 1001)

				got := &meta.Data{}
				if err := store.GetMeta(ctx, child.TxIDChainHash(), got); err != nil {
					return errors.Is(err, errors.ErrTxNotFound)
				}

				return got.Hold || !got.Creating
			}, 30*time.Second, 500*time.Millisecond, "the child is ended once its parent's hold is gone")

			require.NoError(t, store.GetMeta(ctx, child.TxIDChainHash(), md))
			require.True(t, md.Creating, "the child is rolled back, never finalized")
			ba.AssertNotCalled(t, "Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

// A record refused for a parent still creating is tried again in the same pass once the sweep has
// tried that parent, here found already finalized by another actor.
func TestSweepCreatingTxsRetriesAChildOnceItsParentIsFoundFinal(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	parent := oneOutputTx(7)
	parentHash := *parent.TxIDChainHash()
	child := txWithParents(1, parentHash)
	childHash := *child.TxIDChainHash()

	store := &fakeSweepStore{
		NullStore: ns,
		stale:     []chainhash.Hash{childHash, parentHash},
		getResp: map[chainhash.Hash]*meta.Data{
			childHash:  {Creating: true, Attempt: sweepToken, Tx: child},
			parentHash: {Tx: parent},
		},
		spendScript: []scriptedSpend{{err: errors.ErrTxCreating, spends: []*utxo.Spend{{TxID: &parentHash, Err: errors.ErrTxCreating}}}},
	}

	ba := blockassembly.NewMock()
	ba.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil)

	s := newSweepServer(t, store)
	s.blockAssemblyClient = ba
	s.sweepCreatingTxs(context.Background(), 100)

	require.Equal(t, []chainhash.Hash{childHash, childHash}, store.spends, "the child is tried again after its parent")
	require.Equal(t, []chainhash.Hash{childHash}, store.finalized)
}

// A record refused by two parents waits in the queue at most once, so each retry follows a try of a
// parent that refused it.
func TestSweepCreatingTxsQueuesAChildOnce(t *testing.T) {
	grand := oneOutputTx(10)
	grandHash := *grand.TxIDChainHash()
	parentA := oneOutputTx(8)
	hashA := *parentA.TxIDChainHash()
	parentB := txWithParents(2, grandHash)
	hashB := *parentB.TxIDChainHash()
	child := txWithParents(1, hashA, hashB)
	childHash := *child.TxIDChainHash()

	refused := func(by ...chainhash.Hash) scriptedSpend {
		s := scriptedSpend{err: errors.ErrTxCreating}
		for i := range by {
			s.spends = append(s.spends, &utxo.Spend{TxID: &by[i], Err: errors.ErrTxCreating})
		}

		return s
	}

	for _, tc := range []struct {
		name          string
		stale         []chainhash.Hash
		parentA       *meta.Data
		script        []scriptedSpend
		wantSpends    []chainhash.Hash
		wantFinalized []chainhash.Hash
	}{
		{
			// A is found final; the child is retried while B still refuses it, and once more after B.
			name:          "a parent tried again after the child's retry",
			stale:         []chainhash.Hash{childHash, hashB, hashA, grandHash},
			parentA:       &meta.Data{Tx: parentA},
			script:        []scriptedSpend{refused(hashA, hashB), refused(grandHash), refused(hashB)},
			wantSpends:    []chainhash.Hash{childHash, hashB, childHash, hashB, childHash},
			wantFinalized: []chainhash.Hash{hashB, childHash},
		},
		{
			// A and B each fail for a reason of their own before the queue is drained.
			name:       "two parents tried before the child's retry",
			stale:      []chainhash.Hash{childHash, hashA, hashB},
			parentA:    &meta.Data{Creating: true, Attempt: sweepToken, Tx: parentA},
			script:     []scriptedSpend{refused(hashA, hashB), {err: errors.NewStorageError("a fails")}, {err: errors.NewStorageError("b fails")}, refused(hashA, hashB)},
			wantSpends: []chainhash.Hash{childHash, hashA, hashB, childHash},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ns, err := nullstore.NewNullStore()
			require.NoError(t, err)

			store := &fakeSweepStore{
				NullStore: ns,
				stale:     tc.stale,
				getResp: map[chainhash.Hash]*meta.Data{
					childHash: {Creating: true, Attempt: sweepToken, Tx: child},
					hashB:     {Creating: true, Attempt: sweepToken, Tx: parentB},
					hashA:     tc.parentA,
					grandHash: {Tx: grand},
				},
				spendScript: tc.script,
			}

			ba := blockassembly.NewMock()
			ba.On("Store", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(true, nil).Maybe()

			s := newSweepServer(t, store)
			s.blockAssemblyClient = ba
			s.sweepCreatingTxs(context.Background(), 100)

			require.Equal(t, tc.wantSpends, store.spends)
			require.Equal(t, tc.wantFinalized, store.finalized)
		})
	}
}

// The age-rule guard keeps a record whose output is spent or cannot be read, and counts a failed read.
func TestSweepOutputSpent(t *testing.T) {
	ns, err := nullstore.NewNullStore()
	require.NoError(t, err)

	tx := oneOutputTx(11)
	spender := chainhash.HashH([]byte("spender"))

	for _, tc := range []struct {
		name         string
		resp         *utxo.SpendResponse
		readErr      error
		wantSpent    bool
		wantFailures float64
	}{
		{name: "an unspent output", resp: &utxo.SpendResponse{}},
		{name: "a spent output", resp: &utxo.SpendResponse{SpendingData: spend.NewSpendingData(&spender, 0)}, wantSpent: true},
		{name: "an output that cannot be read", readErr: errors.NewStorageError("read boom"), wantSpent: true, wantFailures: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newSweepServer(t, &fakeSweepStore{NullStore: ns, spendResp: tc.resp, spendReadErr: tc.readErr})
			failures := sweepFailures()

			require.Equal(t, tc.wantSpent, s.outputSpent(context.Background(), 100, tx))
			require.Equal(t, failures+tc.wantFailures, sweepFailures())
		})
	}
}

// At lanes a block writes nothing to the records it mines, so only the lane index says that a record
// still owing its announce was mined between two passes. The sweep must unlock it, not announce it.
func TestSweepCreatingTxsAtLanesDoesNotAnnounceATxABlockMinedBetweenPasses(t *testing.T) {
	atLanes := func(tSettings *settings.Settings) {
		tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	}

	store := newSweepAerospikeStore(t, atLanes)

	for _, testCase := range []struct {
		name          string
		seed          int
		mined         bool
		wantAnnounces int
	}{
		{name: "mined by a row on the main chain", seed: 9101, mined: true, wantAnnounces: 0},
		{name: "control, no row takes its position", seed: 9102, mined: false, wantAnnounces: 1},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()

			parent, hash, _ := leaveTentativeChild(t, store, testCase.seed)

			childData, err := store.Get(ctx, hash, fields.LanePosition)
			require.NoError(t, err)

			parentData, err := store.Get(ctx, parent.TxIDChainHash(), fields.LanePosition)
			require.NoError(t, err)

			position, parentPosition := childData.LanePosition, parentData.LanePosition
			require.True(t, lane.Valid(position))
			require.True(t, lane.Valid(parentPosition))

			window, err := store.QueryCreatingTxsInRange(ctx, 962, 998)
			require.NoError(t, err)
			require.True(t, slices.ContainsFunc(window, func(found utxo.CreatingTx) bool { return found.Hash == *hash }), "precondition: the first window selects the record")

			blockAssembly := &flakyBlockAssembly{Mock: blockassembly.NewMock(), failures: -1}

			server := newSweepServer(t, store)
			atLanes(server.settings)
			// This test covers a creating record left behind before the switch. A node at lanes refuses
			// to start with create-first on.
			require.False(t, server.settings.UtxoStore.UseCreateFirstOrder)
			server.blockAssemblyClient = blockAssembly

			positionLane, inLane := lane.Unpack(position)
			parentLane, parentInLane := lane.Unpack(parentPosition)
			require.Equal(t, positionLane, parentLane)

			// The block at 1000 mined the parent, so the index can say that no block took the record.
			installSweepRows(t, parentPosition)
			server.sweepCreatingTxs(ctx, 1000)

			left, err := store.Get(ctx, hash, fields.Creating, fields.Locked)
			require.NoError(t, err)
			require.False(t, left.Creating, "the first pass completed the record")
			require.True(t, left.Locked, "a record that is not announced stays locked")
			require.Len(t, server.handOffs, 1)
			require.Equal(t, *hash, server.handOffs[0].hash)
			require.Equal(t, stageAnnounce, server.handOffs[0].stage)
			require.Positive(t, blockAssembly.calls, "the announce was tried and failed")

			t.Logf("first pass announce: calls %d, lane positions %v, validated heights %v, unmined parents %v (child position %d, parent position %d)",
				blockAssembly.calls, blockAssembly.lanes, blockAssembly.heights, blockAssembly.parents, position, parentPosition)

			// Between the passes a block at height 1001 comes in. It writes to no record.
			taken := inLane
			if !testCase.mined {
				taken = inLane + 1000 // another transaction's position
			}

			installSweepRows(t, lane.Pack(parentLane, parentInLane), lane.Pack(positionLane, taken))

			before, err := store.Get(ctx, hash, fields.BlockIDs, fields.Locked, fields.UnminedSince)
			require.NoError(t, err)
			require.Empty(t, before.BlockIDs, "precondition: the block wrote no block ID on the record")
			require.True(t, before.Locked, "precondition: the block did not unlock the record")
			require.Zero(t, before.UnminedSince, "precondition: the write that completed the record removed the unmined mark")

			placed := lanereader.Current().PlaceOnMain(position)
			require.Equal(t, testCase.mined, placed.Mined, "precondition: what the lane index says of the record")
			require.Empty(t, placed.Unjudged, "precondition: the index can judge the position")
			require.False(t, placed.Rowless, "precondition: no main-chain block is without rows")

			t.Logf("before the second pass: block IDs %v, locked %t, unminedSince %d, placement %+v", before.BlockIDs, before.Locked, before.UnminedSince, placed)

			blockAssembly.failures = 0
			blockAssembly.calls = 0
			blockAssembly.lanes, blockAssembly.heights, blockAssembly.parents = nil, nil, nil

			server.sweepCreatingTxs(ctx, 1001)

			after, err := store.Get(ctx, hash, fields.Creating, fields.Locked)
			require.NoError(t, err)

			t.Logf("second pass: announced %d times (lane positions %v, validated heights %v, unmined parents %v), record locked %t, hand-offs left %d",
				blockAssembly.calls, blockAssembly.lanes, blockAssembly.heights, blockAssembly.parents, after.Locked, len(server.handOffs))

			require.False(t, after.Locked, "the record is unlocked")
			require.Empty(t, server.handOffs, "nothing is owed")
			require.Equal(t, testCase.wantAnnounces, blockAssembly.calls, "announces to block assembly in the second pass")
		})
	}
}

// installSweepRows installs, as the process's lane index, a main chain from height 1000 whose blocks
// each take the next position of taken. The index judges no position below the lowest of them.
func installSweepRows(t *testing.T, taken ...uint64) {
	t.Helper()

	blockHash := func(height uint32) chainhash.Hash { return chainhash.Hash{0xb1, byte(height % 251)} }
	index := lane.NewIndex(100)
	height := uint32(999)

	for _, position := range taken {
		height++

		laneNum, inLane := lane.Unpack(position)
		rows, err := lane.BuildMapRows(laneNum, roaring64.BitmapOf(inLane))
		require.NoError(t, err)

		coinbase, err := lane.BuildMapRows(lane.CoinbaseLane, roaring64.BitmapOf(uint64(height)))
		require.NoError(t, err)

		require.NoError(t, index.AddBlock(lane.IndexBlock{
			ID: height, Height: height, Hash: blockHash(height), Parent: blockHash(height - 1),
		}, append(rows, coinbase...)))
	}

	require.NoError(t, index.SetTip(blockHash(height)))

	lanereader.InstallIndex(ulogger.TestLogger{}, index)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, &settings.Settings{}, nil) })
}

// installSweepRowTaking installs a lane index whose one block mined tx, the oldest record of the
// test, so the index judges every later position as not mined.
func installSweepRowTaking(t *testing.T, store *teranode_aerospike.Store, tx *bt.Tx) {
	t.Helper()

	md, err := store.Get(t.Context(), tx.TxIDChainHash(), fields.LanePosition)
	require.NoError(t, err)

	installSweepRows(t, md.LanePosition)
}

// oneRecordStore shows a pass at lanes one creating record, and runs beforeSpend ahead of each spend,
// as a block that arrives during a roll-forward.
type oneRecordStore struct {
	*teranode_aerospike.Store
	hash        chainhash.Hash
	beforeSpend func()
}

func (one *oneRecordStore) QueryCreatingTxsInRange(context.Context, uint32, uint32) ([]utxo.CreatingTx, error) {
	return []utxo.CreatingTx{{Hash: one.hash}}, nil
}

func (one *oneRecordStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	if one.beforeSpend != nil {
		one.beforeSpend()
	}

	return one.Store.SpendAndCreate(ctx, tx, blockHeight, opts...)
}

// At lanes a record a row took is completed, unlocked and not announced, with or without the markOwed
// stamp. It is rolled back for a lost input only when the lane index says that no block took it.
func TestSweepCreatingTxsAtLanesJudgesACreatingRecordByTheRows(t *testing.T) {
	atLanes := func(tSettings *settings.Settings) {
		tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	}

	store := newSweepAerospikeStore(t, atLanes)

	const (
		completed = iota
		waits
		rolledBack
	)

	for _, testCase := range []struct {
		name         string
		seed         int
		stamped      bool // the store's mark stamps the record before the sweep
		lockedParent bool // only a roll-forward that ignores locks completes the record
		lostInput    bool
		noIndex      bool
		takes        bool // a row takes the record's position
		late         bool // the row comes while the sweep rolls the record forward
		want         int
	}{
		{name: "stamped by the mark and taken by a row", seed: 9201, stamped: true, takes: true, want: completed},
		{name: "taken by a row, with no stamp", seed: 9202, takes: true, want: completed},
		{name: "taken by a row, its parent locked", seed: 9207, takes: true, lockedParent: true, want: completed},
		{name: "taken by a row, an input lost", seed: 9203, takes: true, lostInput: true, want: waits},
		{name: "taken by a row during the roll-forward, an input lost", seed: 9204, takes: true, late: true, lostInput: true, want: waits},
		{name: "not judged, an input lost", seed: 9205, noIndex: true, lostInput: true, want: waits},
		{name: "not mined, an input lost", seed: 9206, lostInput: true, want: rolledBack},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			ctx := t.Context()

			// A parent still creating is what the mark's own roll-forward of the child cannot get past.
			var parentOpts []utxo.CreateOption
			if testCase.stamped {
				parentOpts = []utxo.CreateOption{utxo.WithCreating(true)}
			}

			parent, hash, parentCreated := leaveTentativeChild(t, store, testCase.seed, parentOpts...)

			if testCase.stamped {
				err := store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*hash}, true)
				require.ErrorIs(t, err, errors.ErrTxCreating, "precondition: the mark could not complete the record")
				require.NoError(t, store.FinalizeTransaction(ctx, parent, parentCreated.Attempt, parentCreated.Attempt))

				stamped, err := store.Get(ctx, hash, fields.Creating, fields.Locked, fields.MarkOwed, fields.BlockIDs)
				require.NoError(t, err)
				require.True(t, stamped.Creating, "precondition: still creating")
				require.True(t, stamped.MarkOwed, "precondition: the mark stamped it")
				require.True(t, stamped.Locked, "precondition: still locked")
				require.Empty(t, stamped.BlockIDs, "precondition: no block ID")
			}

			if testCase.lockedParent {
				require.NoError(t, store.SetLocked(ctx, []chainhash.Hash{*parent.TxIDChainHash()}, true))
			}

			if testCase.lostInput {
				rival := bt.NewTx()
				require.NoError(t, rival.From(parent.TxID(), 0, parent.Outputs[0].LockingScript.String(), parent.Outputs[0].Satoshis))
				rival.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{bscript.OpTRUE})
				require.NoError(t, rival.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 500_000))

				_, err := store.Spend(ctx, rival, 1000)
				require.NoError(t, err)
			}

			parentData, err := store.Get(ctx, parent.TxIDChainHash(), fields.LanePosition)
			require.NoError(t, err)

			childData, err := store.Get(ctx, hash, fields.LanePosition)
			require.NoError(t, err)
			require.True(t, lane.Valid(childData.LanePosition))

			taken := []uint64{parentData.LanePosition}
			if testCase.takes {
				taken = append(taken, childData.LanePosition)
			}

			swept := &oneRecordStore{Store: store, hash: *hash}

			switch {
			case testCase.late:
				installSweepRows(t, parentData.LanePosition)
				swept.beforeSpend = func() { installSweepRows(t, taken...) }
			case !testCase.noIndex:
				installSweepRows(t, taken...)
			}

			blockAssembly := &flakyBlockAssembly{Mock: blockassembly.NewMock()}

			server := newSweepServer(t, swept)
			atLanes(server.settings)
			server.blockAssemblyClient = blockAssembly

			failures := sweepFailures()
			server.sweepCreatingTxs(ctx, 1000)

			after := &meta.Data{}
			require.NoError(t, store.GetMeta(ctx, hash, after))

			if testCase.want == rolledBack {
				require.True(t, after.Hold, "the record is rolled back")

				return
			}

			require.False(t, after.Hold || after.RollingBack, "the record is not rolled back")
			require.Equal(t, testCase.want == waits, after.Creating, "creating")
			require.Zero(t, blockAssembly.calls, "it is not announced")
			require.Empty(t, server.handOffs, "nothing is owed")

			left, err := store.Get(ctx, hash, fields.Locked)
			require.NoError(t, err)
			require.Equal(t, testCase.want == waits, left.Locked, "locked")

			if testCase.want == waits {
				require.Greater(t, sweepFailures(), failures, "the pass counts the record it left")
			}
		})
	}
}
