package blockassembly

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/testutil/blobfault"
	"github.com/bsv-blockchain/teranode/util/testutil/deletesafety"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// The typed store result (issue 2269, PR 2a): ErrChan says the first attempt at both writes ended and
// is answered with nil whatever happened; StoreResult says how the store ended.

// storePipeline runs the listener, its workers and the retry processor of a server, the way Init
// wires them, with a blockchain client that records the announcements.
type storePipeline struct {
	in        chan subtreeprocessor.NewSubtreeRequest
	announced chan chainhash.Hash
}

func startStorePipeline(t *testing.T, server *BlockAssembly) *storePipeline {
	t.Helper()

	p := &storePipeline{
		in:        make(chan subtreeprocessor.NewSubtreeRequest, 64),
		announced: make(chan chainhash.Hash, 64),
	}

	client := &blockchain.Mock{}
	client.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(true, nil)
	client.On("SendNotification", mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) {
			n, _ := args.Get(1).(*blockchain.Notification)
			p.announced <- chainhash.Hash(n.Hash)
		}).
		Return(nil)
	server.blockchainClient = client
	setForTest(t, &subtreeRetryBackoffUnit, time.Millisecond)
	setForTest(t, &metaBuildBackoff, time.Millisecond)

	ctx, cancel := context.WithCancel(context.Background())
	retryChan := make(chan *subtreeRetrySend, 100)

	var wg sync.WaitGroup

	wg.Add(2)

	go func() {
		defer wg.Done()
		server.runSubtreeRetryProcessor(ctx, retryChan)
	}()
	go func() {
		defer wg.Done()
		server.runNewSubtreeListener(ctx, p.in, retryChan)
	}()

	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	return p
}

// store sends a request and returns its result channel.
func (p *storePipeline) store(subtree *subtreepkg.Subtree, txMap subtreeprocessor.TxInpointsMap, skip bool) <-chan subtreeprocessor.StoreResult {
	result := make(chan subtreeprocessor.StoreResult, 1)

	p.in <- subtreeprocessor.NewSubtreeRequest{
		Subtree:          subtree,
		ParentTxMap:      txMap,
		SkipNotification: skip,
		ErrChan:          make(chan error, 1),
		Result:           result,
	}

	return result
}

func awaitResult(t *testing.T, result <-chan subtreeprocessor.StoreResult) subtreeprocessor.StoreResult {
	t.Helper()

	return func() subtreeprocessor.StoreResult {
		select {
		case r := <-result:
			return r
		case <-time.After(10 * time.Second):
			t.Fatal("the store never settled")

			return subtreeprocessor.StoreResult{}
		}
	}()
}

// requireAnnounced requires exactly one announcement of hash.
func (p *storePipeline) requireAnnounced(t *testing.T, hash *chainhash.Hash) {
	t.Helper()

	select {
	case got := <-p.announced:
		require.Equal(t, *hash, got)
	case <-time.After(5 * time.Second):
		t.Fatal("the subtree was never announced")
	}

	p.requireNoAnnouncement(t)
}

func (p *storePipeline) requireNoAnnouncement(t *testing.T) {
	t.Helper()

	select {
	case got := <-p.announced:
		t.Fatalf("unexpected announcement of %s", got)
	case <-time.After(300 * time.Millisecond):
	}
}

// makeSubtree is a 16-leaf subtree whose transactions depend on seed, with the inpoints of each in
// the returned map, so several distinct subtrees can be stored.
func makeSubtree(t *testing.T, seed int) (*subtreepkg.Subtree, subtreeprocessor.TxInpointsMap) {
	t.Helper()

	subtree, err := subtreepkg.NewTreeByLeafCount(16)
	require.NoError(t, err)

	txMap := subtreeprocessor.NewSplitTxInpointsMap(256)
	previousHash := chainhash.HashH([]byte(fmt.Sprintf("previousHash%d", seed)))

	for i := uint64(0); i < 16; i++ {
		txHash := chainhash.HashH([]byte(fmt.Sprintf("seed%d-tx%d", seed, i)))
		require.NoError(t, subtree.AddNode(txHash, i, i))

		in := &bt.Input{PreviousTxOutIndex: 0}
		require.NoError(t, in.PreviousTxIDAdd(&previousHash))

		ti, err := subtreepkg.NewTxInpointsFromInputs([]*bt.Input{in})
		require.NoError(t, err)

		txMap.Set(txHash, &ti)
		previousHash = txHash
	}

	return subtree, txMap
}

func exists(t *testing.T, store interface {
	Exists(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (bool, error)
}, subtree *subtreepkg.Subtree, fileType fileformat.FileType) bool {
	t.Helper()

	ok, err := store.Exists(t.Context(), subtree.RootHash()[:], fileType)
	require.NoError(t, err)

	return ok
}

// One failed Set then a retry stores the subtree and its meta once; the late announcement follows SkipNotification.
func TestSubtreeStoreResult_SetFailsOnceThenSucceeds_StoredOnceAndAnnouncementFollowsSkipNotification(t *testing.T) {
	tests := []struct {
		name             string
		skipNotification bool
		wantAnnounced    bool
	}{
		{name: "announced_through_the_sender", skipNotification: false, wantAnnounced: true},
		{name: "skip_notification_suppresses_the_announcement", skipNotification: true, wantAnnounced: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server, store, _, _ := setup(t)
			subtree, txMap := makeSubtree(t, 1)

			fault := blobfault.New(store)
			fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtree, blobfault.Rule{FailTimes: 1})
			server.subtreeStore = fault

			p := startStorePipeline(t, server)
			result := awaitResult(t, p.store(subtree, txMap, tc.skipNotification))

			require.NoError(t, result.Err)
			require.True(t, result.OK(), "%+v", result)
			require.True(t, result.SubtreeStored)
			require.True(t, result.MetaStored)
			require.False(t, result.ExistedAlready)
			require.Equal(t, 2, fault.SetCalls(subtree.RootHash()[:], fileformat.FileTypeSubtree), "one failed Set and the retry")

			if tc.wantAnnounced {
				p.requireAnnounced(t, subtree.RootHash())
			} else {
				p.requireNoAnnouncement(t)
			}
		})
	}
}

func TestSubtreeStoreResult_BothWritesFailOnce_OneResultAndOneAnnouncement(t *testing.T) {
	server, store, _, _ := setup(t)
	subtree, txMap := makeSubtree(t, 3)

	fault := blobfault.New(store)
	fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtree, blobfault.Rule{FailTimes: 1})
	fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, blobfault.Rule{FailTimes: 1})
	server.subtreeStore = fault

	p := startStorePipeline(t, server)
	results := p.store(subtree, txMap, false)
	result := awaitResult(t, results)

	require.True(t, result.OK(), "%+v", result)
	require.True(t, exists(t, store, subtree, fileformat.FileTypeSubtree))
	require.True(t, exists(t, store, subtree, fileformat.FileTypeSubtreeMeta))
	require.Empty(t, results, "the result is posted once")

	p.requireAnnounced(t, subtree.RootHash())
}

// A write that fails until the retries run out fails the store, counted once whichever parts failed.
func TestSubtreeStoreResult_SetAlwaysFails_FailedAfterExhaustionAndCounted(t *testing.T) {
	tests := []struct {
		name        string
		failSubtree bool
		failMeta    bool
		wantSubtree bool
		wantMeta    bool
	}{
		{name: "subtree write", failSubtree: true, wantMeta: true},
		{name: "meta write", failMeta: true, wantSubtree: true},
		{name: "both writes, counted once", failSubtree: true, failMeta: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server, store, _, _ := setup(t)
			subtree, txMap := makeSubtree(t, 4)

			fault := blobfault.New(store)

			if tc.failSubtree {
				fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtree, blobfault.Rule{FailTimes: blobfault.Always})
			}

			if tc.failMeta {
				fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, blobfault.Rule{FailTimes: blobfault.Always})
			}

			server.subtreeStore = fault
			setForTest(t, &subtreeRetryLimit, 2)

			initPrometheusMetrics()

			before := testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed)

			p := startStorePipeline(t, server)
			result := awaitResult(t, p.store(subtree, txMap, false))

			require.Error(t, result.Err)
			require.False(t, result.OK())
			require.Equal(t, tc.wantSubtree, result.SubtreeStored)
			require.Equal(t, tc.wantMeta, result.MetaStored)
			require.False(t, result.Cancelled)

			if tc.failSubtree {
				require.Equal(t, subtreeRetryLimit+3, fault.SetCalls(subtree.RootHash()[:], fileformat.FileTypeSubtree), "the first try and every retry")
			}

			if tc.failMeta {
				require.Equal(t, subtreeRetryLimit+3, fault.SetCalls(subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta), "the first try and every retry")
			}

			require.Equal(t, before+1, testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed))

			if tc.wantSubtree {
				p.requireAnnounced(t, subtree.RootHash())
			} else {
				p.requireNoAnnouncement(t)
			}
		})
	}
}

// A refused lane bitmaps write holds the subtree file back, as a failed subtree write does: the
// retry settles the result stored and announces it, or failed once the retries are exhausted.
func TestSubtreeStoreResult_LaneBitmapsWriteFails_SettlesLikeAFailedSubtreeWrite(t *testing.T) {
	tests := []struct {
		name       string
		failTimes  int
		wantStored bool
	}{
		{name: "once, then stored", failTimes: 1, wantStored: true},
		{name: "always, then failed", failTimes: blobfault.Always, wantStored: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var fault *blobfault.Store

			server, _, st, txMap := laneStorageFailureServer(t, "outcome-"+tt.name, func(m *memory.Memory) blob.Store {
				fault = blobfault.New(m)

				return fault
			})
			fault.OnSet(st.RootHash()[:], fileformat.FileTypeSubtreeLaneBitmaps, blobfault.Rule{FailTimes: tt.failTimes})
			setForTest(t, &subtreeRetryLimit, 2)

			p := startStorePipeline(t, server)
			result := awaitResult(t, p.store(st, txMap, false))

			require.Equal(t, tt.wantStored, result.OK(), "%+v", result)
			require.Equal(t, tt.wantStored, result.SubtreeStored)
			require.False(t, result.Cancelled)

			if tt.wantStored {
				require.NoError(t, result.Err)
				p.requireAnnounced(t, st.RootHash())

				return
			}

			require.Error(t, result.Err)
			p.requireNoAnnouncement(t)
		})
	}
}

func TestSubtreeStoreResult_SubtreeExistsMetaDoesNot_ExistedAlreadyMetaNotStoredAndNotRebuilt(t *testing.T) {
	server, store, _, _ := setup(t)
	subtree, txMap := makeSubtree(t, 5)

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, store.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	fault := blobfault.New(store)
	server.subtreeStore = fault

	p := startStorePipeline(t, server)

	errChan := make(chan error, 1)
	resultChan := make(chan subtreeprocessor.StoreResult, 1)
	p.in <- subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap, ErrChan: errChan, Result: resultChan}

	require.NoError(t, <-errChan, "ErrChan is answered with nil, as it is today")

	result := awaitResult(t, resultChan)

	require.NoError(t, result.Err)
	require.True(t, result.ExistedAlready)
	require.True(t, result.SubtreeStored)
	require.False(t, result.MetaStored)
	require.False(t, result.MetaNotApplicable)
	require.False(t, result.OK(), "the meta is not there")
	require.Zero(t, fault.SetCalls(subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta), "the meta is not rebuilt")
	p.requireAnnounced(t, subtree.RootHash())
}

// existsFaultStore fails Exists for one file type, so a store that cannot be read is told from one
// that has no such file.
type existsFaultStore struct {
	blob.Store
	failType fileformat.FileType
	err      error
}

func (s *existsFaultStore) Exists(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (bool, error) {
	if fileType == s.failType {
		return false, s.err
	}

	return s.Store.Exists(ctx, key, fileType, opts...)
}

func TestSubtreeStoreResult_ExistingSubtreeMetaExistsErrors_FailedNotMissing(t *testing.T) {
	server, store, _, _ := setup(t)
	subtree, txMap := makeSubtree(t, 6)

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, store.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))
	require.NoError(t, store.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, []byte("meta")))

	server.subtreeStore = &existsFaultStore{Store: store, failType: fileformat.FileTypeSubtreeMeta, err: errors.NewStorageError("head object failed")}
	before := testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed)

	p := startStorePipeline(t, server)
	result := awaitResult(t, p.store(subtree, txMap, false))

	require.Error(t, result.Err, "a failed Exists is a failure, not a missing meta")
	require.ErrorIs(t, result.Err, errors.ErrStorageError)
	require.False(t, result.OK())
	require.True(t, result.ExistedAlready)
	require.True(t, result.SubtreeStored)
	require.False(t, result.MetaStored)
	require.Equal(t, before+1, testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed))
}

func TestSubtreeStoreResult_ExistingSubtreeWithItsMeta_MetaStoredWithoutAWrite(t *testing.T) {
	server, store, _, _ := setup(t)
	subtree, txMap := makeSubtree(t, 7)

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, store.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))
	require.NoError(t, store.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, []byte("meta")))

	fault := blobfault.New(store)
	server.subtreeStore = fault

	p := startStorePipeline(t, server)
	result := awaitResult(t, p.store(subtree, txMap, false))

	require.True(t, result.OK(), "%+v", result)
	require.True(t, result.ExistedAlready)
	require.True(t, result.MetaStored)
	require.Zero(t, fault.SetCalls(subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta), "an existing meta file is not written again")
}

func TestSubtreeStoreResult_MetaSettingOff_MetaNotApplicable(t *testing.T) {
	server, store, _, _ := setup(t)
	server.settings.BlockAssembly.StoreTxInpointsForSubtreeMeta = false

	subtree, txMap := makeSubtree(t, 8)

	p := startStorePipeline(t, server)
	result := awaitResult(t, p.store(subtree, txMap, false))

	require.True(t, result.OK(), "%+v", result)
	require.True(t, result.SubtreeStored)
	require.True(t, result.MetaNotApplicable)
	require.False(t, result.MetaStored)
	require.False(t, exists(t, store, subtree, fileformat.FileTypeSubtreeMeta))
}

// flakyReads is a ParentTxMap whose first reads fail with an error, as a disk tx map that cannot be
// read for a moment. It hides the serialized-inpoints fast path, so the build goes through GetWithErr.
type flakyReads struct {
	subtreeprocessor.TxInpointsMap

	mu    sync.Mutex
	fails int
	reads int
}

func (m *flakyReads) GetWithErr(hash chainhash.Hash) (*subtreepkg.TxInpoints, bool, error) {
	if m.fail() {
		return nil, false, errors.NewStorageError("disk tx map read failed")
	}

	inpoints, found := m.TxInpointsMap.Get(hash)

	return inpoints, found, nil
}

// fail counts a read and reports whether it is one of those that fail.
func (m *flakyReads) fail() bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.reads++

	if m.fails == 0 {
		return false
	}

	m.fails--

	return true
}

// flakySerializedReads is flakyReads for a map that keeps inpoints serialized.
type flakySerializedReads struct {
	*subtreeprocessor.SplitTxInpointsMap

	flaky *flakyReads
}

func (m *flakySerializedReads) AppendSerialized(dst []byte, hash chainhash.Hash, parents *[]uint64) ([]byte, uint64, bool, error) {
	if m.flaky.fail() {
		return dst, 0, false, errors.NewStorageError("disk tx map read failed")
	}

	return m.SplitTxInpointsMap.AppendSerialized(dst, hash, parents)
}

func (m *flakySerializedReads) AppendMetaInpoints(dst []byte, hash chainhash.Hash, parents *[]uint64) ([]byte, uint64, bool, error) {
	if m.flaky.fail() {
		return dst, 0, false, errors.NewStorageError("disk tx map read failed")
	}

	return m.SplitTxInpointsMap.AppendMetaInpoints(dst, hash, parents)
}

// noParents is a ParentTxMap that finds no parent, and counts the reads.
type noParents struct {
	subtreeprocessor.TxInpointsMap

	reads atomic.Int32
}

func (m *noParents) Get(chainhash.Hash) (*subtreepkg.TxInpoints, bool) {
	m.reads.Add(1)

	return nil, false
}

func TestSubtreeStoreResult_MetaReadFailures(t *testing.T) {
	tests := []struct {
		name       string
		fails      int
		serialized bool
		wantStored bool
	}{
		{name: "fails then succeeds: meta stored", fails: 1, wantStored: true},
		{name: "always fails: failed after the retries", fails: 1 << 30},
		{name: "serialized map fails then succeeds: meta stored", fails: 1, serialized: true, wantStored: true},
		{name: "serialized map always fails: failed after the retries", fails: 1 << 30, serialized: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server, store, _, _ := setup(t)
			subtree, txMap := makeSubtree(t, 9)

			initPrometheusMetrics()

			before := testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed)
			reads := &flakyReads{TxInpointsMap: txMap, fails: tt.fails}

			var parents subtreeprocessor.TxInpointsMap = reads

			if tt.serialized {
				split, ok := txMap.(*subtreeprocessor.SplitTxInpointsMap)
				require.True(t, ok)

				parents = &flakySerializedReads{SplitTxInpointsMap: split, flaky: reads}
			}

			p := startStorePipeline(t, server)
			result := awaitResult(t, p.store(subtree, parents, false))

			if tt.wantStored {
				require.True(t, result.OK(), "%+v", result)
				require.True(t, result.MetaStored)
				require.True(t, exists(t, store, subtree, fileformat.FileTypeSubtreeMeta))
				p.requireAnnounced(t, subtree.RootHash())

				return
			}

			require.Error(t, result.Err, "a missing meta is a failure when the meta setting is on")
			require.True(t, result.SubtreeStored, "the subtree itself was written")
			require.False(t, result.OK())
			require.False(t, exists(t, store, subtree, fileformat.FileTypeSubtreeMeta))
			require.Equal(t, before+1, testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed))

			reads.mu.Lock()
			defer reads.mu.Unlock()
			require.Equal(t, metaBuildRetries+1, reads.reads, "each build stops at its first failed read: the first try and every retry")
		})
	}
}

// cancelOnRead is a ParentTxMap whose read fails and cancels the context, as a shutdown during
// the meta build does.
type cancelOnRead struct {
	subtreeprocessor.TxInpointsMap

	cancel context.CancelFunc
}

func (m *cancelOnRead) GetWithErr(chainhash.Hash) (*subtreepkg.TxInpoints, bool, error) {
	m.cancel()

	return nil, false, errors.NewStorageError("disk tx map read failed")
}

func TestSubtreeStoreResult_ShutdownDuringMetaBuildBackoff_Cancelled(t *testing.T) {
	server, _, _, _ := setup(t)
	subtree, txMap := makeSubtree(t, 11)
	setForTest(t, &metaBuildBackoff, time.Hour)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	resultChan := make(chan subtreeprocessor.StoreResult, 1)
	request := subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: &cancelOnRead{TxInpointsMap: txMap, cancel: cancel}, Result: resultChan}
	outcome := newSubtreeStoreOutcome(request, true, nil)
	outcome.subtreeStored(false)

	server.storeSubtreeMeta(ctx, request, 1, outcome, make(chan *subtreeRetrySend, 1))

	result := awaitResult(t, resultChan)

	require.True(t, result.Cancelled, "%+v", result)
	require.Error(t, result.Err)
	require.False(t, result.OK())
}

// A late announcement the notification sender does not take within the wait is given up, and the
// drop is counted: nothing else records the lost announcement.
func TestSubtreeStoreOutcome_LateAnnouncementSenderStalled_DropCounted(t *testing.T) {
	setForTest(t, &lateAnnounceGiveUp, 10*time.Millisecond)
	initPrometheusMetrics()

	before := testutil.ToFloat64(prometheusBlockAssemblyLateAnnouncementDropped)

	late := make(chan chainhash.Hash) // nothing reads it: the sender is stalled
	outcome := &subtreeStoreOutcome{
		pending: 1,
		skip:    true,
		late:    late,
		settled: func(subtreeprocessor.StoreResult) bool { return true },
		logger:  ulogger.TestLogger{},
	}

	outcome.subtreeStored(false)

	require.Eventually(t, func() bool {
		return testutil.ToFloat64(prometheusBlockAssemblyLateAnnouncementDropped) == before+1
	}, 5*time.Second, time.Millisecond)
}

// alreadyPublished answers every subtree Set as the file store does when another writer published
// the name between the existence check and the write.
type alreadyPublished struct {
	*blobfault.Store
}

func (s alreadyPublished) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	if fileType == fileformat.FileTypeSubtree {
		return errors.NewBlobAlreadyExistsError("published by another writer")
	}

	return s.Store.Set(ctx, key, fileType, value, opts...)
}

// setForTest sets a package-level knob for the test.
func setForTest[T any](t *testing.T, knob *T, value T) {
	t.Helper()

	previous := *knob
	*knob = value

	t.Cleanup(func() { *knob = previous })
}

func TestSubtreeStoreResult_AnotherWriterPublishedTheSubtreeFirst_ExistedAlreadyNoError(t *testing.T) {
	server, store, _, _ := setup(t)
	subtree, txMap := makeSubtree(t, 13)

	server.subtreeStore = alreadyPublished{blobfault.New(store)}

	p := startStorePipeline(t, server)

	errChan := make(chan error, 1)
	resultChan := make(chan subtreeprocessor.StoreResult, 1)
	p.in <- subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap, ErrChan: errChan, Result: resultChan}

	require.NoError(t, <-errChan)

	result := awaitResult(t, resultChan)

	require.True(t, result.OK(), "%+v", result)
	require.True(t, result.ExistedAlready)
	p.requireAnnounced(t, subtree.RootHash())
}

// setDAHFails answers every SetDAH with an error, as a store that cannot update a delete-at-height.
type setDAHFails struct {
	*blobfault.Store
}

func (setDAHFails) SetDAH(context.Context, []byte, fileformat.FileType, uint32, ...options.FileOption) error {
	return errors.NewStorageError("set DAH failed")
}

func TestSubtreeStoreResult_ExistingSubtreeWhoseDAHCannotBeUpdated_FailsInsteadOfHanging(t *testing.T) {
	server, store, _, _ := setup(t)
	subtree, txMap := makeSubtree(t, 14)

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, store.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	server.subtreeStore = setDAHFails{blobfault.New(store)}

	p := startStorePipeline(t, server)
	result := awaitResult(t, p.store(subtree, txMap, false))

	require.False(t, result.Cancelled)
	require.Error(t, result.Err)
	require.False(t, result.OK())
}

// metaDAHFault fails the first failTimes SetDAH calls on a meta file (blobfault.Always for every one)
// with err (a storage error when nil), and counts the ones that reached the inner store. landsMeta
// writes the meta first, as a concurrent request's Set does while the DAH update finds no file. hold,
// when not nil, parks the calls that would reach the inner store, after signalling entered.
type metaDAHFault struct {
	*blobfault.Store

	failTimes int
	err       error
	landsMeta bool
	hold      <-chan struct{}
	entered   chan<- struct{}
	mu        sync.Mutex
	applied   int
}

func (s *metaDAHFault) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error {
	if fileType == fileformat.FileTypeSubtreeMeta {
		s.mu.Lock()
		if s.failTimes == blobfault.Always || s.failTimes > 0 {
			if s.failTimes > 0 {
				s.failTimes--
			}

			s.mu.Unlock()

			if s.landsMeta {
				_ = s.Store.Store.Set(ctx, key, fileType, []byte("meta"), options.WithDeleteAt(dah))
			}

			if s.err != nil {
				return s.err
			}

			return errors.NewStorageError("set meta DAH failed")
		}
		s.mu.Unlock()

		if s.hold != nil {
			select {
			case s.entered <- struct{}{}:
			default:
			}

			<-s.hold
		}

		s.mu.Lock()
		s.applied++
		s.mu.Unlock()
	}

	return s.Store.SetDAH(ctx, key, fileType, dah, opts...)
}

func (s *metaDAHFault) appliedCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.applied
}

// A failed SetDAH of an existing meta is retried or reported, never vouched for as stored (a guard for stores
// whose Set does not refresh the DAH on already-exists). A meta that is absent is reported absent, not failed.
func TestSubtreeStoreResult_ExistingMetaWhoseDAHFails_RetriedOrReportedNotStored(t *testing.T) {
	tests := []struct {
		name string
		// subtreeExists puts the subtree file in the store, which takes the existing-subtree path
		subtreeExists bool
		// noMeta leaves the meta out of the store before the request
		noMeta bool
		// firstSetFails fails the first-try meta Set once, so the retry meets the pre-existing meta
		firstSetFails bool
		dahFailTimes  int
		dahErr        error
		landsMeta     bool
		wantStored    bool
		wantAbsent    bool
	}{
		{name: "first try, DAH lands at once", wantStored: true},
		{name: "first try, DAH fails once then lands", dahFailTimes: 1, wantStored: true},
		{name: "first try, DAH always fails", dahFailTimes: blobfault.Always},
		{name: "retry, DAH fails once then lands", firstSetFails: true, dahFailTimes: 1, wantStored: true},
		{name: "retry, DAH always fails", firstSetFails: true, dahFailTimes: blobfault.Always},
		{name: "existing subtree, DAH fails once then lands", subtreeExists: true, dahFailTimes: 1, wantStored: true},
		{name: "existing subtree, DAH always fails", subtreeExists: true, dahFailTimes: blobfault.Always},
		{name: "existing subtree, a concurrent Set lands the meta while the DAH finds none", subtreeExists: true, noMeta: true, dahFailTimes: 1, dahErr: errors.ErrNotFound, landsMeta: true, wantStored: true},
		{name: "existing subtree, the meta is absent and its DAH finds none", subtreeExists: true, noMeta: true, dahFailTimes: blobfault.Always, dahErr: errors.ErrNotFound, wantAbsent: true},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server, store, _, _ := setup(t)
			subtree, txMap := makeSubtree(t, 200+i)
			setForTest(t, &subtreeRetryLimit, 2)

			if tc.subtreeExists {
				subtreeBytes, err := subtree.Serialize()
				require.NoError(t, err)
				require.NoError(t, store.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))
			}

			if !tc.noMeta {
				require.NoError(t, store.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, []byte("meta")))
			}

			inner := blobfault.New(store)
			if tc.firstSetFails {
				inner.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, blobfault.Rule{FailTimes: 1})
			}

			fault := &metaDAHFault{Store: inner, failTimes: tc.dahFailTimes, err: tc.dahErr, landsMeta: tc.landsMeta}
			server.subtreeStore = fault

			p := startStorePipeline(t, server)
			result := awaitResult(t, p.store(subtree, txMap, false))

			require.Equal(t, tc.wantStored, result.MetaStored, "%+v", result)
			require.Equal(t, tc.wantStored, result.OK(), "%+v", result)

			switch {
			case tc.wantStored:
				require.Positive(t, fault.appliedCount(), "the meta's delete-at height was updated")
			case tc.wantAbsent:
				require.NoError(t, result.Err, "an absent meta is not a failure")
				require.False(t, result.MetaStored)
			default:
				require.Zero(t, fault.appliedCount())
				require.Error(t, result.Err)
			}
		})
	}
}

// While a meta's DAH update waits in the retry processor the stored set counts the root as retrying,
// so the processor's stall rule leaves it alone.
func TestStoredSet_AMetaDAHRetryIsCountedWhileItIsHeld(t *testing.T) {
	server, set := storedSetServer(t)
	subtree, txMap := makeSubtree(t, 300)
	root := *subtree.RootHash()

	require.NoError(t, server.subtreeStore.Set(t.Context(), root[:], fileformat.FileTypeSubtreeMeta, []byte("meta")))

	release, entered := make(chan struct{}), make(chan struct{}, 1)

	server.subtreeStore = &metaDAHFault{Store: blobfault.New(server.subtreeStore), failTimes: 1, hold: release, entered: entered}

	p := startStorePipeline(t, server)

	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock) // runs before the pipeline's stop: a failed assertion must not leave the update held
	result := p.store(subtree, txMap, true)

	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the DAH retry never reached the store")
	}

	require.True(t, set.Retrying(root), "the meta's DAH update is in the retry processor")

	unblock()

	require.True(t, awaitResult(t, result).OK())
	require.False(t, set.Retrying(root), "the retry settled")
}

func TestSubtreeStoreResult_ParentNotFound_FailsAtOnceWithoutARetry(t *testing.T) {
	server, store, _, _ := setup(t)
	subtree, txMap := makeSubtree(t, 15)
	parents := &noParents{TxInpointsMap: txMap}

	p := startStorePipeline(t, server)
	result := awaitResult(t, p.store(subtree, parents, false))

	require.Error(t, result.Err)
	require.True(t, result.SubtreeStored)
	require.Equal(t, int32(1), parents.reads.Load(), "a parent that is not found is deterministic: no second build")
	require.False(t, exists(t, store, subtree, fileformat.FileTypeSubtreeMeta))
}

// landsThenFails writes a file and reports the first write of failType as failed, as a write that
// completed after its caller was told it failed.
type landsThenFails struct {
	*blobfault.Store

	failType fileformat.FileType
	once     sync.Once
}

func (s *landsThenFails) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	if fileType != s.failType {
		return s.Store.Set(ctx, key, fileType, value, opts...)
	}

	first := false

	s.once.Do(func() { first = true })

	err := s.Store.Set(ctx, key, fileType, value, opts...)
	if first && err == nil {
		return errors.NewStorageError("reported failed after the write landed")
	}

	return err
}

// A retry that finds its file already stored settles it as stored: a subtree reports ExistedAlready and
// stays silent, a meta is stored.
func TestSubtreeStoreResult_RetryFindsTheFileAlreadyStored_SettlesItAsStored(t *testing.T) {
	tests := []struct {
		name          string
		failType      fileformat.FileType
		wantExisted   bool
		wantAnnounced bool
	}{
		{name: "subtree reports existed and stays silent", failType: fileformat.FileTypeSubtree, wantExisted: true},
		{name: "meta is stored", failType: fileformat.FileTypeSubtreeMeta, wantAnnounced: true},
	}

	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server, store, _, _ := setup(t)
			subtree, txMap := makeSubtree(t, 16+100*i)

			server.subtreeStore = &landsThenFails{Store: blobfault.New(store), failType: tc.failType}

			p := startStorePipeline(t, server)
			result := awaitResult(t, p.store(subtree, txMap, false))

			require.True(t, result.OK(), "%+v", result)
			require.Equal(t, tc.wantExisted, result.ExistedAlready)

			if tc.wantAnnounced {
				p.requireAnnounced(t, subtree.RootHash())
			} else {
				p.requireNoAnnouncement(t)
			}
		})
	}
}

// outcomeWithResult is an outcome of a request with a subtree part and a meta part, and its result channel.
func outcomeWithResult() (*subtreeStoreOutcome, chan subtreeprocessor.StoreResult) {
	result := make(chan subtreeprocessor.StoreResult, 4)

	return newSubtreeStoreOutcome(subtreeprocessor.NewSubtreeRequest{Result: result}, true, nil), result
}

// A Result channel without capacity would lose the outcome to the non-blocking post, so it is refused.
func TestSubtreeStoreOutcome_UnbufferedResultChannel_Refused(t *testing.T) {
	require.Panics(t, func() {
		newSubtreeStoreOutcome(subtreeprocessor.NewSubtreeRequest{Result: make(chan subtreeprocessor.StoreResult)}, true, nil)
	})
	require.NotPanics(t, func() {
		newSubtreeStoreOutcome(subtreeprocessor.NewSubtreeRequest{Result: make(chan subtreeprocessor.StoreResult, 1)}, true, nil)
		newSubtreeStoreOutcome(subtreeprocessor.NewSubtreeRequest{}, true, nil)
	})
}

// A request is counted failed once however many parts fail, and a part settled after the result was
// posted changes nothing.
func TestSubtreeStoreOutcome_FailureCountedOncePerRequestAndNothingSettlesAfterTheResult(t *testing.T) {
	initPrometheusMetrics()

	first, second := errors.NewStorageError("first"), errors.NewStorageError("second")

	tests := []struct {
		name    string
		settle  func(o *subtreeStoreOutcome)
		wantErr error
		wantNew float64
	}{
		{name: "two failed parts", settle: func(o *subtreeStoreOutcome) { o.fail(first); o.fail(second) }, wantErr: first, wantNew: 1},
		{name: "abort fails every open part", settle: func(o *subtreeStoreOutcome) { o.abort(first) }, wantErr: first, wantNew: 1},
		{name: "a failure after both parts settled", settle: func(o *subtreeStoreOutcome) { o.subtreeStored(false); o.metaStored(); o.fail(first) }, wantNew: 0},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			outcome, result := outcomeWithResult()
			before := testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed)

			tc.settle(outcome)

			require.Len(t, result, 1, "the result is posted once")

			r := <-result

			require.False(t, r.CompletedAt.IsZero(), "the result records when the store settled")
			require.Equal(t, tc.wantErr == nil, r.OK(), "%+v", r)
			require.Equal(t, tc.wantErr, r.Err)
			require.Equal(t, before+tc.wantNew, testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed))
		})
	}
}

// Shutdown during a retry's backoff settles each part the entry holds as cancelled instead of
// leaving the result open.
func TestSubtreeStoreResult_ShutdownDuringRetryBackoff_Cancelled(t *testing.T) {
	for _, tc := range []struct {
		name          string
		entry         subtreeRetrySend
		subtreeStored bool
	}{
		{name: "meta only", entry: subtreeRetrySend{subtreeMetaBytes: []byte{1}}, subtreeStored: true},
		{name: "positions and meta", entry: subtreeRetrySend{subtreePositionsBytes: []byte{1}, subtreeMetaBytes: []byte{1}}, subtreeStored: true},
		{name: "subtree, positions and meta", entry: subtreeRetrySend{subtreeBytes: []byte{1}, subtreePositionsBytes: []byte{1}, subtreeMetaBytes: []byte{1}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, _, _, _ := setup(t)
			setForTest(t, &subtreeRetryBackoffUnit, time.Hour)

			outcome, resultChan := outcomeWithResult()
			if tc.subtreeStored {
				outcome.subtreeStored(false)
			}

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			retryChan := make(chan *subtreeRetrySend, 1)
			entry := tc.entry
			entry.outcome, entry.lastErr = outcome, errors.NewStorageError("write failed")

			server.handleRetryLogic(ctx, &entry, retryChan, "subtree meta")
			cancel()

			result := awaitResult(t, resultChan)

			require.True(t, result.Cancelled, "%+v", result)
			require.Error(t, result.Err)
			require.Empty(t, retryChan, "a cancelled entry is not queued again")
		})
	}
}

// reorgFileStore records when each Set starts and whether it stored, and the delete-at height each
// file was last given. It can refuse delete-at updates of a file type.
type reorgFileStore struct {
	blob.Store

	mu        sync.Mutex
	events    []string
	dahs      map[fileformat.FileType]uint32
	refuseDAH map[fileformat.FileType]int
}

func (s *reorgFileStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	s.mu.Lock()
	s.events = append(s.events, "begin "+fileType.String())
	s.mu.Unlock()

	err := s.Store.Set(ctx, key, fileType, value, opts...)

	s.mu.Lock()
	defer s.mu.Unlock()

	if err == nil {
		s.events = append(s.events, "stored "+fileType.String())
		s.dahs[fileType] = options.NewFileOptions(opts...).DAH
	}

	return err
}

func (s *reorgFileStore) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error {
	s.mu.Lock()
	refuse := s.refuseDAH[fileType] > 0
	if refuse {
		s.refuseDAH[fileType]--
	}
	s.mu.Unlock()

	if refuse {
		return errors.NewStorageError("delete-at update refused for the test")
	}

	err := s.Store.SetDAH(ctx, key, fileType, dah, opts...)
	if err == nil {
		s.mu.Lock()
		defer s.mu.Unlock()

		// an extend-only update leaves a permanent file or a later height as it is
		current, known := s.dahs[fileType]
		if !options.MergeOptions(nil, opts).ExtendOnly || !known || (current != 0 && dah > current) {
			s.dahs[fileType] = dah
		}
	}

	return err
}

func (s *reorgFileStore) dah(fileType fileformat.FileType) uint32 {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.dahs[fileType]
}

func (s *reorgFileStore) recorded() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	return slices.Clone(s.events)
}

// requireReorgFilesFirst requires that the positions and meta files were stored before the first
// write of the subtree file started.
func (s *reorgFileStore) requireReorgFilesFirst(t *testing.T) {
	t.Helper()

	events := s.recorded()
	subtree := slices.Index(events, "begin "+fileformat.FileTypeSubtree.String())
	require.Positive(t, subtree, "%v", events)
	require.Contains(t, events[:subtree], "stored "+fileformat.FileTypeSubtreeLanePositions.String(), "%v", events)
	require.Contains(t, events[:subtree], "stored "+fileformat.FileTypeSubtreeMeta.String(), "%v", events)
}

// reorgFileServer is a server at migration with the subtree meta setting off, over a subtree store
// that can be told to refuse writes and records the ones it takes.
func reorgFileServer(t *testing.T, migration settings.LaneMigration) (*BlockAssembly, *blobfault.Store, *reorgFileStore) {
	t.Helper()

	server, memoryStore := setupServerWithSettings(t, func(s *settings.Settings) {
		s.UtxoStore.LaneMigration = migration
		s.BlockAssembly.StoreTxInpointsForSubtreeMeta = false
	})

	faults := blobfault.New(memoryStore)
	store := &reorgFileStore{Store: faults, dahs: map[fileformat.FileType]uint32{}, refuseDAH: map[fileformat.FileType]int{}}
	server.subtreeStore = store

	return server, faults, store
}

// positionedParent is the lane position of the parent of the positionedSubtree tx at own.
func positionedParent(own uint64) uint64 { return own + 1<<20 }

// positionedSubtree is a block's first subtree, the coinbase placeholder and 7 txs that depend on
// seed, with the inpoints and lane positions of each tx in the map, and the own positions in node
// order. Each tx has one parent, at positionedParent of its own position.
func positionedSubtree(t *testing.T, seed int) (*subtreepkg.Subtree, *subtreeprocessor.SplitTxInpointsMap, []uint64) {
	t.Helper()

	subtree, err := subtreepkg.NewTreeByLeafCount(8)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	txMap := subtreeprocessor.NewSplitTxInpointsMap(16)
	positions := []uint64{lane.None}

	for i := 1; i < 8; i++ {
		txHash := chainhash.HashH([]byte(fmt.Sprintf("positioned%d-tx%d", seed, i)))
		require.NoError(t, subtree.AddNode(txHash, 1, 1))

		inpoints := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{chainhash.HashH(txHash[:])}, []uint32{1, 0})
		position := lane.Pack(2, uint64(seed*100+i)) //nolint:gosec // small test values

		txMap.SetAt(txHash, &inpoints, lane.TxPositions{Own: position, Parents: []uint64{positionedParent(position)}})
		positions = append(positions, position)
	}

	return subtree, txMap, positions
}

// reorgFileFailures reads teranode_lane_reorg_file_failures_total.
func reorgFileFailures(t *testing.T, fileLabel, reason string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != "teranode_lane_reorg_file_failures_total" {
			continue
		}

		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["file"] == fileLabel && labels["reason"] == reason {
				return m.GetCounter().GetValue()
			}
		}
	}

	return 0
}

// At lanes the positions and meta files are stored before the subtree file with the meta setting
// off, a tx removed from the pool meanwhile included; at shadow neither is written.
func TestStoreSubtreeData_ReorgFiles(t *testing.T) {
	for _, tc := range []struct {
		name      string
		migration settings.LaneMigration
		disk      bool
		class     subtreeprocessor.StoreClass
		oneSlot   bool // one meta slot and one writer slot
		want      bool
	}{
		{name: "lanes", migration: settings.LaneMigrationLanes, want: true},
		{name: "lanes, snapshot", migration: settings.LaneMigrationLanes, class: subtreeprocessor.StoreClassSnapshot, want: true},
		{name: "lanes, one slot of each stage", migration: settings.LaneMigrationLanes, oneSlot: true, want: true},
		{name: "lanes, disk tx map", migration: settings.LaneMigrationLanes, disk: true, want: true},
		{name: "shadow", migration: settings.LaneMigrationShadow},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, _, store := reorgFileServer(t, tc.migration)
			subtree, held, positions := positionedSubtree(t, 1)

			if tc.oneSlot {
				server.metaSem, server.writeSem = make(chan struct{}, 1), make(chan struct{}, 1)
			}

			var txMap subtreeprocessor.TxInpointsMap = held

			if tc.disk {
				disk, err := subtreeprocessor.NewDiskTxMap(subtreeprocessor.DiskTxMapOptions{BasePaths: []string{t.TempDir()}})
				require.NoError(t, err)
				t.Cleanup(func() { require.NoError(t, disk.Close()) })

				for i, node := range subtree.Nodes[1:] {
					inpoints, ok := held.Get(node.Hash)
					require.True(t, ok)
					disk.SetAt(node.Hash, inpoints, lane.TxPositions{Own: positions[i+1], Parents: []uint64{positionedParent(positions[i+1])}})
				}

				txMap = disk
			}

			// a tx removed from the pool while its subtree was being stored
			removed := subtree.Nodes[3].Hash
			removedInpoints, ok := txMap.Get(removed)
			require.True(t, ok)

			deleted := txmap.NewSyncedMap[chainhash.Hash, subtreeprocessor.DeletedTx]()
			deleted.Set(removed, subtreeprocessor.DeletedTx{Inpoints: *removedInpoints, Positions: lane.TxPositions{Own: positions[3], Parents: []uint64{positionedParent(positions[3])}}})
			txMap.Delete(removed)

			p := startStorePipeline(t, server)
			resultChan := make(chan subtreeprocessor.StoreResult, 1)
			p.in <- subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap, DeletedTxs: deleted, ErrChan: make(chan error, 1), Result: resultChan, Class: tc.class}

			result := awaitResult(t, resultChan)
			require.True(t, result.OK(), "%+v", result)
			require.Equal(t, tc.want, result.MetaStored)
			require.Equal(t, !tc.want, result.MetaNotApplicable)
			p.requireAnnounced(t, subtree.RootHash())

			require.Equal(t, tc.want, exists(t, store, subtree, fileformat.FileTypeSubtreeLanePositions))
			require.Equal(t, tc.want, exists(t, store, subtree, fileformat.FileTypeSubtreeMeta))

			if !tc.want {
				return
			}

			data, err := store.Get(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtreeLanePositions)
			require.NoError(t, err)

			got, err := lane.SubtreeOwnPositionsFor(data, subtree)
			require.NoError(t, err)
			require.Equal(t, positions, got)

			metaData, err := store.Get(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta)
			require.NoError(t, err)

			meta, err := subtreepkg.NewSubtreeMetaFromBytes(subtree, metaData)
			require.NoError(t, err)
			require.Equal(t, removedInpoints.ParentTxHashes, meta.TxInpoints[3].ParentTxHashes)

			parents, err := lane.ReadSubtreeParentPositions(bytes.NewReader(data), subtree, func(node int) int { return len(meta.TxInpoints[node].ParentTxHashes) })
			require.NoError(t, err)
			require.Empty(t, parents.Of(0), "the coinbase placeholder has no parents")

			for i := 1; i < len(subtree.Nodes); i++ {
				require.Equal(t, []uint64{positionedParent(positions[i])}, parents.Of(i), "node %d", i)
			}

			store.requireReorgFilesFirst(t)
			require.Equal(t, store.dah(fileformat.FileTypeSubtree), store.dah(fileformat.FileTypeSubtreeLanePositions))
		})
	}
}

// A positions or meta write the store does not take holds back the subtree file and its
// announcement until a retry lands it, and fails the store when the retries run out.
func TestSubtreeStoreResult_ARefusedReorgFileHoldsTheSubtree(t *testing.T) {
	const positionsType, metaType = fileformat.FileTypeSubtreeLanePositions, fileformat.FileTypeSubtreeMeta

	for _, tc := range []struct {
		name      string
		fileType  fileformat.FileType
		file      string
		refusals  int
		refuseDAH bool // the file is already there and its delete-at update is what is refused
	}{
		{name: "positions once", fileType: positionsType, file: lane.ReorgFilePositions, refusals: 1},
		{name: "positions for ever", fileType: positionsType, file: lane.ReorgFilePositions, refusals: blobfault.Always},
		{name: "meta once", fileType: metaType, file: lane.ReorgFileMeta, refusals: 1},
		{name: "meta for ever", fileType: metaType, file: lane.ReorgFileMeta, refusals: blobfault.Always},
		{name: "the delete-at update of a meta already there, once", fileType: metaType, file: lane.ReorgFileMeta, refusals: 1, refuseDAH: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, faults, store := reorgFileServer(t, settings.LaneMigrationLanes)
			subtree, txMap, _ := positionedSubtree(t, 2)

			if tc.refuseDAH {
				require.NoError(t, faults.Set(t.Context(), subtree.RootHash()[:], tc.fileType, []byte{1}))
				store.refuseDAH[tc.fileType] = tc.refusals
			} else {
				faults.OnSetAny(tc.fileType, blobfault.Rule{FailTimes: tc.refusals})
			}

			p := startStorePipeline(t, server)
			setForTest(t, &subtreeRetryLimit, 2)

			before := reorgFileFailures(t, tc.file, lane.ReorgFileWriteFailed)
			result := awaitResult(t, p.store(subtree, txMap, false))

			if tc.refusals == blobfault.Always {
				require.Error(t, result.Err, "%+v", result)
				require.False(t, result.SubtreeStored)
				require.False(t, result.MetaStored)
				require.NotContains(t, store.recorded(), "begin "+fileformat.FileTypeSubtree.String())
				require.Greater(t, reorgFileFailures(t, tc.file, lane.ReorgFileWriteFailed), before)
				p.requireNoAnnouncement(t)

				return
			}

			require.True(t, result.OK(), "%+v", result)
			require.True(t, result.MetaStored)
			require.Equal(t, before+1, reorgFileFailures(t, tc.file, lane.ReorgFileWriteFailed))
			p.requireAnnounced(t, subtree.RootHash())
			require.True(t, exists(t, store, subtree, positionsType))
			require.True(t, exists(t, store, subtree, metaType))

			if !tc.refuseDAH {
				store.requireReorgFilesFirst(t)
			}
		})
	}
}

// Files that cannot be built do not stop the subtree: it is stored and announced without either,
// counted under both, and the request reports failed.
func TestSubtreeStoreResult_ReorgFilesThatCannotBeBuilt(t *testing.T) {
	for _, tc := range []struct {
		name  string
		spoil func(txMap *subtreeprocessor.SplitTxInpointsMap, hash chainhash.Hash)
	}{
		{name: "a tx in neither map", spoil: func(txMap *subtreeprocessor.SplitTxInpointsMap, hash chainhash.Hash) {
			txMap.Delete(hash)
		}},
		{name: "a tx without a lane position", spoil: func(txMap *subtreeprocessor.SplitTxInpointsMap, hash chainhash.Hash) {
			inpoints, _ := txMap.Get(hash)
			txMap.Delete(hash)
			txMap.Set(hash, inpoints)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, _, store := reorgFileServer(t, settings.LaneMigrationLanes)
			subtree, txMap, _ := positionedSubtree(t, 3)
			tc.spoil(txMap, subtree.Nodes[4].Hash)

			p := startStorePipeline(t, server)

			positionsBefore := reorgFileFailures(t, lane.ReorgFilePositions, lane.ReorgFileBuildFailed)
			metaBefore := reorgFileFailures(t, lane.ReorgFileMeta, lane.ReorgFileBuildFailed)

			result := awaitResult(t, p.store(subtree, txMap, false))

			require.Error(t, result.Err, "%+v", result)
			require.False(t, result.Cancelled)
			require.True(t, result.SubtreeStored)
			require.False(t, result.MetaStored)
			p.requireAnnounced(t, subtree.RootHash())
			require.False(t, exists(t, store, subtree, fileformat.FileTypeSubtreeLanePositions))
			require.False(t, exists(t, store, subtree, fileformat.FileTypeSubtreeMeta))
			require.Equal(t, positionsBefore+1, reorgFileFailures(t, lane.ReorgFilePositions, lane.ReorgFileBuildFailed))
			require.Equal(t, metaBefore+1, reorgFileFailures(t, lane.ReorgFileMeta, lane.ReorgFileBuildFailed))
		})
	}
}

// At lanes a subtree found already stored gets both files written when either is missing, and
// their delete-at heights extended with its own, never shortened, with or without a waiter.
func TestSubtreeStoreResult_ReorgFilesOfAStoredSubtree(t *testing.T) {
	const positionsType, metaType = fileformat.FileTypeSubtreeLanePositions, fileformat.FileTypeSubtreeMeta

	// later is a delete-at height past any the server gives
	const later = uint32(1_000_000)

	for _, tc := range []struct {
		name      string
		there     []fileformat.FileType
		later     bool // the files already there have a later delete-at height
		newBlock  bool // the subtree file itself is not there
		refuse    fileformat.FileType
		refuseDAH fileformat.FileType
		noResult  bool
	}{
		{name: "both there with a later height", there: []fileformat.FileType{positionsType, metaType}, later: true},
		{name: "both there with a later height, the positions update refused once", there: []fileformat.FileType{positionsType, metaType}, later: true, refuseDAH: positionsType},
		{name: "only the positions there with a later height", there: []fileformat.FileType{positionsType}, later: true},
		{name: "only the meta there with a later height", there: []fileformat.FileType{metaType}, later: true},
		{name: "positions there with a later height, the meta refused once", there: []fileformat.FileType{positionsType}, later: true, refuse: metaType},
		{name: "meta there with a later height, the positions refused once", there: []fileformat.FileType{metaType}, later: true, refuse: positionsType},
		{name: "a new subtree, both there with a later height", there: []fileformat.FileType{positionsType, metaType}, later: true, newBlock: true},
		{name: "neither file there"},
		{name: "neither file there, no result wanted", noResult: true},
		{name: "only the meta there", there: []fileformat.FileType{metaType}},
		{name: "only the positions there", there: []fileformat.FileType{positionsType}},
		{name: "both there", there: []fileformat.FileType{positionsType, metaType}},
		{name: "the positions refused once", refuse: positionsType},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, faults, store := reorgFileServer(t, settings.LaneMigrationLanes)
			subtree, txMap, _ := positionedSubtree(t, 4)

			if !tc.newBlock {
				require.NoError(t, faults.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtree, []byte{1}, options.WithDeleteAt(1)))
			}

			seeded := uint32(1)
			if tc.later {
				seeded = later
			}

			for _, fileType := range tc.there {
				require.NoError(t, store.Set(t.Context(), subtree.RootHash()[:], fileType, []byte{1}, options.WithDeleteAt(seeded)))
			}

			if tc.refuse != "" {
				faults.OnSetAny(tc.refuse, blobfault.Rule{FailTimes: 1})
			}

			if tc.refuseDAH != "" {
				store.refuseDAH[tc.refuseDAH] = 1
			}

			p := startStorePipeline(t, server)

			if tc.noResult {
				errChan := make(chan error, 1)
				p.in <- subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap, ErrChan: errChan}

				select {
				case err := <-errChan:
					require.NoError(t, err)
				case <-time.After(10 * time.Second):
					t.Fatal("the request was never answered")
				}
			} else {
				result := awaitResult(t, p.store(subtree, txMap, false))
				require.True(t, result.OK(), "%+v", result)
				require.Equal(t, !tc.newBlock, result.ExistedAlready)
				require.True(t, result.MetaStored)
			}

			// the worker announces a subtree found stored; a retry of its files does not
			p.requireAnnounced(t, subtree.RootHash())

			dah := server.blockAssembler.utxoStore.GetBlockHeight() + server.settings.GlobalBlockHeightRetention

			for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtree, positionsType, metaType} {
				require.True(t, exists(t, store, subtree, fileType), fileType.String())

				want := dah
				if tc.later && slices.Contains(tc.there, fileType) {
					want = later
				}

				require.Equal(t, want, store.dah(fileType), fileType.String())
			}
		})
	}
}

// At lanes a stored subtree whose positions or meta file cannot be checked, or whose delete-at
// update is refused twice, is a failed result: neither file is reported stored.
func TestSubtreeStoreResult_ReorgFilesOfAStoredSubtreeThatCannotBeKept(t *testing.T) {
	const positionsType, metaType = fileformat.FileTypeSubtreeLanePositions, fileformat.FileTypeSubtreeMeta

	for _, tc := range []struct {
		name      string
		fileType  fileformat.FileType
		file      string
		existsErr bool // Exists errors; otherwise the delete-at update and its retry are refused
	}{
		{name: "the positions cannot be checked", fileType: positionsType, file: lane.ReorgFilePositions, existsErr: true},
		{name: "the meta cannot be checked", fileType: metaType, file: lane.ReorgFileMeta, existsErr: true},
		{name: "the positions delete-at update refused for good", fileType: positionsType, file: lane.ReorgFilePositions},
		{name: "the meta delete-at update refused for good", fileType: metaType, file: lane.ReorgFileMeta},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, faults, store := reorgFileServer(t, settings.LaneMigrationLanes)
			subtree, txMap, _ := positionedSubtree(t, 5)

			for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtree, positionsType, metaType} {
				require.NoError(t, faults.Set(t.Context(), subtree.RootHash()[:], fileType, []byte{1}))
			}

			if tc.existsErr {
				server.subtreeStore = &existsFaultStore{Store: store, failType: tc.fileType, err: errors.NewStorageError("head object failed")}
			} else {
				store.refuseDAH[tc.fileType] = 1 << 30
			}

			p := startStorePipeline(t, server)
			before := reorgFileFailures(t, tc.file, lane.ReorgFileWriteFailed)
			result := awaitResult(t, p.store(subtree, txMap, false))

			require.ErrorIs(t, result.Err, errors.ErrStorageError, "%+v", result)
			require.False(t, result.OK())
			require.False(t, result.MetaStored)
			require.True(t, result.ExistedAlready)

			if !tc.existsErr {
				require.Greater(t, reorgFileFailures(t, tc.file, lane.ReorgFileWriteFailed), before)
			}
		})
	}
}

// A reset clears the tx map that the store requests of the state it retires were built from. A meta
// build of such a request that finds no parent is the reset's own side effect: it is cancelled, not
// failed (issue 2269, PR 4a).

// supersedeHarness is a real subtree processor whose subtree requests the test takes off the channel
// and feeds to a store pipeline itself.
type supersedeHarness struct {
	stp      *subtreeprocessor.SubtreeProcessor
	requests chan subtreeprocessor.NewSubtreeRequest
	seq      int
}

func newSupersedeHarness(t *testing.T, opts ...func(*settings.Settings)) *supersedeHarness {
	t.Helper()

	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t, opts...)
	items.blockAssembler.subtreeProcessor.Stop(t.Context())

	stp, err := subtreeprocessor.NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, items.blockAssembler.settings, items.blobStore, items.blockchainClient, items.utxoStore, items.newSubtreeChan)
	require.NoError(t, err)

	stp.Start(t.Context())

	return &supersedeHarness{stp: stp, requests: items.newSubtreeChan}
}

// complete queues the transactions of one complete subtree, so the processor goroutine places them, and returns its request.
func (h *supersedeHarness) complete(t *testing.T) subtreeprocessor.NewSubtreeRequest {
	t.Helper()

	parent := chainhash.HashH([]byte("parent"))
	nodes := make([]subtreepkg.Node, 0, 4)
	inpoints := make([]*subtreepkg.TxInpoints, 0, 4)

	for range 4 {
		h.seq++

		nodes = append(nodes, subtreepkg.Node{Hash: chainhash.HashH([]byte(fmt.Sprintf("superseded-tx-%d", h.seq))), Fee: 1, SizeInBytes: 100})
		inpoints = append(inpoints, &subtreepkg.TxInpoints{ParentTxHashes: []chainhash.Hash{parent}})
	}

	positions := make([]lane.TxPositions, len(nodes))
	for i := range positions {
		positions[i] = lane.TxPositions{Own: lane.Pack(1, uint64(h.seq+i)), Parents: []uint64{lane.Pack(1, 1<<20)}} //nolint:gosec // small test values
	}

	h.stp.AddPositionedBatchBounded(nodes, inpoints, false, nil, positions)

	select {
	case req := <-h.requests:
		return req
	case <-time.After(10 * time.Second):
		t.Fatal("the processor sent no subtree")

		return subtreeprocessor.NewSubtreeRequest{}
	}
}

func (h *supersedeHarness) reset(t *testing.T) {
	t.Helper()

	require.NoError(t, h.tryReset())
}

// tryReset runs a no-op reset and returns its error, for a caller off the test goroutine.
func (h *supersedeHarness) tryReset() error {
	return h.stp.Reset(&model.BlockHeader{
		Version:        1,
		HashPrevBlock:  &chainhash.Hash{},
		HashMerkleRoot: &chainhash.Hash{},
		Nonce:          2269,
	}, nil, nil, false, func() error { return nil }).Err
}

// pausedParents is a ParentTxMap whose first read signals that the build is under way and then waits.
type pausedParents struct {
	subtreeprocessor.TxInpointsMap

	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (m *pausedParents) Get(hash chainhash.Hash) (*subtreepkg.TxInpoints, bool) {
	m.once.Do(func() { close(m.entered) })
	<-m.release

	return m.TxInpointsMap.Get(hash)
}

func TestSubtreeStoreSuperseded_ResetWhileTheMetaBuildIsPaused_ResetDoesNotWaitAndTheBuildIsCancelled(t *testing.T) {
	for _, tc := range []struct {
		name      string
		migration settings.LaneMigration
	}{
		{name: "lanes off", migration: settings.LaneMigrationOff},
		{name: "lanes", migration: settings.LaneMigrationLanes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var server *BlockAssembly

			if tc.migration == settings.LaneMigrationLanes {
				server, _, _ = reorgFileServer(t, tc.migration)
			} else {
				server, _, _, _ = setup(t)
			}

			requireSupersededBuildIsCancelled(t, server, newSupersedeHarness(t, withLaneMigration(tc.migration)))
		})
	}
}

// requireSupersededBuildIsCancelled resets the processor while server builds the meta of one of its
// subtrees, and requires the request cancelled and nothing counted as failed.
func requireSupersededBuildIsCancelled(t *testing.T, server *BlockAssembly, h *supersedeHarness) {
	t.Helper()

	p := startStorePipeline(t, server)

	req := h.complete(t)
	paused := &pausedParents{TxInpointsMap: req.ParentTxMap, entered: make(chan struct{}), release: make(chan struct{})}
	result := make(chan subtreeprocessor.StoreResult, 1)
	req.ParentTxMap = paused
	req.Result = result
	p.in <- req

	select {
	case <-paused.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the meta build never started")
	}

	failedBefore := testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed)
	positionsBefore := reorgFileFailures(t, lane.ReorgFilePositions, lane.ReorgFileBuildFailed)
	metaBefore := reorgFileFailures(t, lane.ReorgFileMeta, lane.ReorgFileBuildFailed)

	// the build is blocked inside the map: a reset that waited for it would not return
	resetDone := make(chan error, 1)

	go func() { resetDone <- h.tryReset() }()

	select {
	case err := <-resetDone:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("reset waited for the paused store request")
	}

	close(paused.release)

	got := awaitResult(t, result)

	require.True(t, got.Cancelled, "%+v", got)
	require.False(t, got.OK())
	require.Equal(t, failedBefore, testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed), "a superseded build is not a store failure")
	require.Equal(t, positionsBefore, reorgFileFailures(t, lane.ReorgFilePositions, lane.ReorgFileBuildFailed))
	require.Equal(t, metaBefore, reorgFileFailures(t, lane.ReorgFileMeta, lane.ReorgFileBuildFailed))
}

func TestSubtreeStoreSuperseded_RequestMadeAfterTheReset_StillFailsWhenItsParentIsMissing(t *testing.T) {
	server, _, _, _ := setup(t)
	h := newSupersedeHarness(t)
	p := startStorePipeline(t, server)

	h.reset(t)

	req := h.complete(t)
	parents := &noParents{TxInpointsMap: req.ParentTxMap}
	result := make(chan subtreeprocessor.StoreResult, 1)
	req.ParentTxMap = parents
	req.Result = result

	failedBefore := testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed)

	p.in <- req

	got := awaitResult(t, result)

	require.False(t, got.Cancelled, "%+v", got)
	require.Error(t, got.Err)
	require.Equal(t, failedBefore+1, testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed))
}

func TestSubtreeStoreSuperseded_ReadErrorAfterTheReset_IsNotRetried(t *testing.T) {
	server, _, _, _ := setup(t)
	h := newSupersedeHarness(t)
	p := startStorePipeline(t, server)

	req := h.complete(t)
	h.reset(t)

	reads := &countingFlakyReads{flakyReads: flakyReads{TxInpointsMap: req.ParentTxMap, fails: 1 << 30}}
	result := make(chan subtreeprocessor.StoreResult, 1)
	req.ParentTxMap = reads
	req.Result = result
	p.in <- req

	got := awaitResult(t, result)

	require.True(t, got.Cancelled, "%+v", got)
	require.Equal(t, 1, reads.count(), "a superseded build does not wait and read again")
}

// countingFlakyReads is flakyReads that counts its reads.
type countingFlakyReads struct {
	flakyReads

	cmu   sync.Mutex
	reads int
}

func (m *countingFlakyReads) GetWithErr(hash chainhash.Hash) (*subtreepkg.TxInpoints, bool, error) {
	m.cmu.Lock()
	m.reads++
	m.cmu.Unlock()

	return m.flakyReads.GetWithErr(hash)
}

func (m *countingFlakyReads) count() int {
	m.cmu.Lock()
	defer m.cmu.Unlock()

	return m.reads
}

// Issue 2269, plan PR 3: the storage side adds a subtree's root to the stored set when its store
// ends with everything it has to write stored, and notes a store that failed for good.

func storedSetServer(t *testing.T) (*BlockAssembly, *subtreeprocessor.StoredSet) {
	t.Helper()

	server, _, _, _ := setup(t)
	server.storedSet = subtreeprocessor.NewStoredSet()

	return server, server.storedSet
}

// A stored subtree and its meta add the root to the set when the result is posted, whether the
// first write or a retry stored it; a settled retry is no longer in flight.
func TestStoredSet_AStoredSubtreeAddsTheRoot(t *testing.T) {
	tests := []struct {
		name      string
		failFirst bool
	}{
		{name: "first write"},
		{name: "stored by a retry", failFirst: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			server, set := storedSetServer(t)
			subtree, txMap := makeSubtree(t, 101)

			if tc.failFirst {
				fault := blobfault.New(server.subtreeStore)
				fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtree, blobfault.Rule{FailTimes: 1})
				server.subtreeStore = fault
			}

			p := startStorePipeline(t, server)
			result := awaitResult(t, p.store(subtree, txMap, true))

			require.True(t, result.OK(), "%+v", result)
			require.True(t, set.Has(*subtree.RootHash()), "the root is in the set when the result is posted")
			require.False(t, set.Retrying(*subtree.RootHash()), "nothing is left in flight")
		})
	}
}

func TestStoredSet_ARetryThatIsExhaustedLeavesTheRootOutAndNotesTheFailure(t *testing.T) {
	server, set := storedSetServer(t)
	subtree, txMap := makeSubtree(t, 103)

	fault := blobfault.New(server.subtreeStore)
	fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtree, blobfault.Rule{FailTimes: blobfault.Always})
	server.subtreeStore = fault
	setForTest(t, &subtreeRetryLimit, 1)

	p := startStorePipeline(t, server)
	result := awaitResult(t, p.store(subtree, txMap, true))

	require.Error(t, result.Err)
	require.False(t, set.Has(*subtree.RootHash()))
	require.True(t, set.HasFailed(*subtree.RootHash()), "the processor sends it again from memory")
	require.False(t, set.Retrying(*subtree.RootHash()))
}

// A subtree whose file landed but whose meta did not: the second request for it finds the file and
// must build the meta, or the root never reaches the set and the prefix stops there for good.
func TestStoredSet_AnExistingSubtreeWithoutItsMetaGetsTheMetaBuiltAndIsStored(t *testing.T) {
	server, set := storedSetServer(t)
	subtree, txMap := makeSubtree(t, 104)

	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, server.subtreeStore.Set(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))

	p := startStorePipeline(t, server)

	// no Result channel: the processor's re-enqueue does not ask for one
	errChan := make(chan error, 1)
	p.in <- subtreeprocessor.NewSubtreeRequest{Subtree: subtree, ParentTxMap: txMap, SkipNotification: true, ErrChan: errChan}
	require.NoError(t, <-errChan)

	require.True(t, set.Has(*subtree.RootHash()), "the meta was built")
	require.True(t, exists(t, server.subtreeStore, subtree, fileformat.FileTypeSubtreeMeta))
}

func TestStoredSet_AMetaThatFailedForGoodIsStoredByTheSecondRequest(t *testing.T) {
	server, set := storedSetServer(t)
	subtree, txMap := makeSubtree(t, 105)

	fault := blobfault.New(server.subtreeStore)
	fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, blobfault.Rule{FailTimes: blobfault.Always})
	server.subtreeStore = fault
	setForTest(t, &subtreeRetryLimit, 1)

	p := startStorePipeline(t, server)

	first := awaitResult(t, p.store(subtree, txMap, true))
	require.Error(t, first.Err)
	require.False(t, set.Has(*subtree.RootHash()), "the meta is missing")
	require.True(t, set.HasFailed(*subtree.RootHash()))

	fault.OnSet(subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta, blobfault.Rule{})

	second := awaitResult(t, p.store(subtree, txMap, true))
	require.True(t, second.OK(), "%+v", second)
	require.True(t, set.Has(*subtree.RootHash()))
	require.False(t, set.HasFailed(*subtree.RootHash()), "stored since")
}

func TestStoredSet_WithoutAMetaOnlyTheSubtreeIsNeeded(t *testing.T) {
	server, set := storedSetServer(t)
	server.settings.BlockAssembly.StoreTxInpointsForSubtreeMeta = false
	subtree, txMap := makeSubtree(t, 106)

	p := startStorePipeline(t, server)
	result := awaitResult(t, p.store(subtree, txMap, true))

	require.True(t, result.OK(), "%+v", result)
	require.True(t, set.Has(*subtree.RootHash()))
}

// The processor's stall rule leaves a root alone while its write is in the retry processor, and
// only the store side can tell it so: the count must be up while the retried write is held.
func TestStoredSet_ARootIsRetryingWhileItsRetriedWriteIsHeld(t *testing.T) {
	for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeMeta, fileformat.FileTypeSubtreeLaneBitmaps} {
		t.Run(fileType.String(), func(t *testing.T) {
			server, set := storedSetServer(t)
			subtree, txMap := makeSubtree(t, 107)

			if fileType == fileformat.FileTypeSubtreeLaneBitmaps {
				// at shadow, with the subtree's bitmaps kept, so its lane bitmaps file is written first
				server, _, subtree, txMap = laneStorageFailureServer(t, "retrying", func(m *memory.Memory) blob.Store { return m })
				server.storedSet = subtreeprocessor.NewStoredSet()
				set = server.storedSet
			}

			root := *subtree.RootHash()

			// the first write is held, then fails; the retry meets a second rule that holds it too
			fail, failEntered := make(chan struct{}), make(chan struct{}, 1)
			fault := blobfault.New(server.subtreeStore)
			fault.OnSet(root[:], fileType, blobfault.Rule{FailTimes: 1, Block: fail, Entered: failEntered})
			server.subtreeStore = fault

			p := startStorePipeline(t, server)
			result := p.store(subtree, txMap, true)

			select {
			case <-failEntered:
			case <-time.After(10 * time.Second):
				t.Fatal("the first write never reached the store")
			}

			release, entered := make(chan struct{}), make(chan struct{}, 1)
			fault.OnSet(root[:], fileType, blobfault.Rule{Block: release, Entered: entered})
			close(fail)

			var releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock) // a failed assertion must not leave the write held

			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				t.Fatal("the retry never reached the store")
			}

			require.True(t, set.Retrying(root), "the write is in the retry processor")

			unblock()

			require.True(t, awaitResult(t, result).OK())
			require.False(t, set.Retrying(root), "the retry settled")
		})
	}
}

// Every way a request settles must leave the retry count where it was, or the progress rule,
// which waits for no retry in flight, would stay off for good.
func TestStoredSet_EveryWayARequestSettlesBalancesTheRetryCount(t *testing.T) {
	initPrometheusMetrics() // fail counts the request; the counter is nil until initialised

	root := chainhash.HashH([]byte("outcome"))
	boom := errors.NewStorageError("boom")

	for name, settle := range map[string]func(o *subtreeStoreOutcome){
		"stored":         func(o *subtreeStoreOutcome) { o.subtreeStored(false); o.metaStored() },
		"existed":        func(o *subtreeStoreOutcome) { o.subtreeStored(true); o.metaAbsent() },
		"retry stored":   func(o *subtreeStoreOutcome) { o.toRetry(); o.subtreeStored(false); o.metaStored() },
		"retry failed":   func(o *subtreeStoreOutcome) { o.toRetry(); o.fail(boom); o.metaStored() },
		"cancelled":      func(o *subtreeStoreOutcome) { o.toRetry(); o.cancel(boom); o.cancel(boom) },
		"aborted":        func(o *subtreeStoreOutcome) { o.abort(boom) },
		"both retrying":  func(o *subtreeStoreOutcome) { o.toRetry(); o.toRetry(); o.subtreeStored(false); o.metaStored() },
		"settled twice":  func(o *subtreeStoreOutcome) { o.subtreeStored(false); o.metaStored(); o.fail(boom) },
		"meta not built": func(o *subtreeStoreOutcome) { o.subtreeStored(false); o.fail(boom) },
		"retry too late": func(o *subtreeStoreOutcome) { o.subtreeStored(false); o.metaStored(); o.toRetry() },
	} {
		t.Run(name, func(t *testing.T) {
			set := subtreeprocessor.NewStoredSet()
			o := newSubtreeStoreOutcome(subtreeprocessor.NewSubtreeRequest{}, true, nil)
			o.track(set, root)

			settle(o)

			require.False(t, set.Retrying(root))
		})
	}
}

// TestNoDeleteBeforeLastReader pins that a subtree whose existing meta could not take the new
// delete-at height is never reported stored with the meta's old height, so a pruner pass below the
// new height leaves every file the stored subtree's block needs, and none without a deletion row.
func TestNoDeleteBeforeLastReader(t *testing.T) {
	for i, tc := range []struct {
		name string
		// subtreeExists stores the subtree file first too, which takes the existing-subtree path.
		subtreeExists bool
		// firstSetFails fails the first meta write, so the retry meets the existing meta.
		firstSetFails bool
	}{
		{"meta already stored and the DAH update fails", false, false},
		{"meta already stored, its write retried and the DAH update fails", false, true},
		{"subtree and meta already stored and the meta's DAH update fails", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, _, _, _ := setup(t)
			setForTest(t, &subtreeRetryLimit, 2)

			h := deletesafety.New(t, ulogger.TestLogger{}, test.CreateBaseTestSettings(t))
			subtree, txMap := makeSubtree(t, 400+i)
			root := subtree.RootHash()[:]

			// The files were stored when the tip was lower, so their deletion is due before the
			// delete-at height this request gives them.
			height := server.blockAssembler.utxoStore.GetBlockHeight()
			newDAH := height + server.settings.GlobalBlockHeightRetention
			oldDAH := height
			require.Greater(t, newDAH, oldDAH+1, "setup: retention leaves a height between the two")

			if tc.subtreeExists {
				subtreeBytes, err := subtree.Serialize()
				require.NoError(t, err)
				require.NoError(t, h.Store.Set(t.Context(), root, fileformat.FileTypeSubtree, subtreeBytes, options.WithDeleteAt(oldDAH)))
			}

			require.NoError(t, h.Store.Set(t.Context(), root, fileformat.FileTypeSubtreeMeta, []byte("meta"), options.WithDeleteAt(oldDAH)))

			// The file store's Set reschedules an existing meta before it reports it exists; a store
			// such as the memory store's does not, which is the store the meta's DAH update is for.
			inner := blobfault.New(h.Store)
			if !tc.subtreeExists {
				inner = blobfault.New(existingKeepsDAHStore{Store: h.Store})
			}

			if tc.firstSetFails {
				inner.OnSet(root, fileformat.FileTypeSubtreeMeta, blobfault.Rule{FailTimes: 1})
			}

			server.subtreeStore = &metaDAHFault{Store: inner, failTimes: 1}

			p := startStorePipeline(t, server)
			result := awaitResult(t, p.store(subtree, txMap, true))
			require.True(t, result.MetaStored, "setup: the retried update lands, so the meta is stored: %+v", result)

			// What the store reports kept, the block built on the subtree reads.
			if result.SubtreeStored {
				h.Need(root, fileformat.FileTypeSubtree)
			}

			if result.MetaStored {
				h.Need(root, fileformat.FileTypeSubtreeMeta)
			}

			h.Prune(newDAH - 1)
			h.RequireSafe(t)
		})
	}
}

// existingKeepsDAHStore refuses a Set of an existing file without touching its delete-at height,
// as the memory store does; the file store moves the height first and then refuses.
type existingKeepsDAHStore struct {
	blob.Store
}

func (s existingKeepsDAHStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	if !options.NewFileOptions(opts...).AllowOverwrite {
		exists, err := s.Exists(ctx, key, fileType)
		if err != nil {
			return err
		}

		if exists {
			return errors.NewBlobAlreadyExistsError("blob already exists")
		}
	}

	return s.Store.Set(ctx, key, fileType, value, opts...)
}
