package blockassembly

import (
	"context"
	"fmt"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/testutil/blobfault"
	"github.com/bsv-blockchain/teranode/util/testutil/deletesafety"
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
	m.mu.Lock()
	defer m.mu.Unlock()

	m.reads++

	if m.fails > 0 {
		m.fails--

		return nil, false, errors.NewStorageError("disk tx map read failed")
	}

	inpoints, found := m.TxInpointsMap.Get(hash)

	return inpoints, found, nil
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
		wantStored bool
	}{
		{name: "fails then succeeds: meta stored", fails: 1, wantStored: true},
		{name: "always fails: failed after the retries", fails: 1 << 30},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server, store, _, _ := setup(t)
			subtree, txMap := makeSubtree(t, 9)

			initPrometheusMetrics()

			before := testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed)
			reads := &flakyReads{TxInpointsMap: txMap, fails: tt.fails}

			p := startStorePipeline(t, server)
			result := awaitResult(t, p.store(subtree, reads, false))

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

// Shutdown during a retry's backoff settles the part as cancelled instead of leaving the result open.
func TestSubtreeStoreResult_ShutdownDuringRetryBackoff_Cancelled(t *testing.T) {
	server, _, _, _ := setup(t)
	setForTest(t, &subtreeRetryBackoffUnit, time.Hour)

	outcome, resultChan := outcomeWithResult()
	outcome.subtreeStored(false)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	retryChan := make(chan *subtreeRetrySend, 1)
	entry := &subtreeRetrySend{subtreeMetaBytes: []byte{1}, outcome: outcome, lastErr: errors.NewStorageError("write failed")}

	server.handleRetryLogic(ctx, entry, retryChan, "subtree meta")
	cancel()

	result := awaitResult(t, resultChan)

	require.True(t, result.Cancelled, "%+v", result)
	require.Error(t, result.Err)
	require.Empty(t, retryChan, "a cancelled entry is not queued again")
}

// A reset clears the tx map that the store requests of the state it retires were built from. A meta
// build of such a request that finds no parent is the reset's own side effect: it is cancelled, not
// failed (issue 2269, PR 4a).

// replaceSubtreeProcessor stops the assembly's subtree processor and makes one, not yet started, that
// has the assembly's stores and sends its store requests on requests.
func replaceSubtreeProcessor(t *testing.T, items *baTestItems, requests chan subtreeprocessor.NewSubtreeRequest, opts ...subtreeprocessor.Options) *subtreeprocessor.SubtreeProcessor {
	t.Helper()

	items.blockAssembler.subtreeProcessor.Stop(t.Context())

	stp, err := subtreeprocessor.NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, items.blockAssembler.settings, items.blobStore, items.blockchainClient, items.utxoStore, requests, opts...)
	require.NoError(t, err)

	return stp
}

// supersedeHarness is a real subtree processor whose subtree requests the test takes off the channel
// and feeds to a store pipeline itself.
type supersedeHarness struct {
	stp      *subtreeprocessor.SubtreeProcessor
	requests chan subtreeprocessor.NewSubtreeRequest
	seq      int
}

func newSupersedeHarness(t *testing.T) *supersedeHarness {
	t.Helper()

	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t)
	stp := replaceSubtreeProcessor(t, items, items.newSubtreeChan)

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

	h.stp.AddBatch(nodes, inpoints)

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
	server, _, _, _ := setup(t)
	h := newSupersedeHarness(t)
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

// blockMoveHarness is a started subtree processor that a test moves block by block, holding every
// store request it sends. maps records every parent map a request has carried.
type blockMoveHarness struct {
	stp      *subtreeprocessor.SubtreeProcessor
	client   blockchain.ClientI
	store    blob.Store
	requests chan subtreeprocessor.NewSubtreeRequest
	tip      *chainhash.Hash
	blocks   uint32
	txs      []chainhash.Hash
	parents  map[chainhash.Hash]chainhash.Hash
	maps     map[subtreeprocessor.TxInpointsMap]struct{}
	dirs     []string
}

// blockMoveTxCount fills three 4-leaf subtrees behind the coinbase placeholder and leaves the open one empty.
const blockMoveTxCount = 11

var blockMoveModes = []struct {
	name string
	disk bool
}{{name: "memory map"}, {name: "disk map", disk: true}}

func newBlockMoveHarness(t *testing.T, disk bool) *blockMoveHarness {
	t.Helper()

	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t, func(s *settings.Settings) {
		s.BlockAssembly.DoubleSpendWindow = 0
		s.BlockAssembly.TxMapDirs = nil
		s.BlockAssembly.SubtreeMmapDir = ""
	})

	h := &blockMoveHarness{
		client:   items.blockchainClient,
		store:    items.blobStore,
		requests: make(chan subtreeprocessor.NewSubtreeRequest, 100),
		parents:  make(map[chainhash.Hash]chainhash.Hash),
		maps:     make(map[subtreeprocessor.TxInpointsMap]struct{}),
	}

	var opts []subtreeprocessor.Options
	if disk {
		h.dirs = []string{t.TempDir()}
		opts = append(opts, subtreeprocessor.WithTxMapDirs(h.dirs))
	}

	stp := replaceSubtreeProcessor(t, items, h.requests, opts...)

	genesis, _, err := items.blockchainClient.GetBestBlockHeader(t.Context())
	require.NoError(t, err)

	h.tip = genesis.Hash()
	stp.SetCurrentBlockHeader(genesis)
	stp.Start(t.Context())
	t.Cleanup(func() { stp.Stop(context.Background()) })

	h.stp = stp

	return h
}

// heldStores fills the processor, moves two blocks, and returns the requests of the first block's
// subtrees, still to be read, with the old map kept for them.
func (h *blockMoveHarness) heldStores(t *testing.T) []subtreeprocessor.NewSubtreeRequest {
	t.Helper()

	done(h.fill(t))
	queued := h.move(t)
	require.Len(t, queued, 3)
	done(h.move(t))
	require.Equal(t, 2, h.populatedMaps(), "the old map is kept for the queued stores")

	return queued
}

// next takes one request off the processor.
func (h *blockMoveHarness) next(t *testing.T) subtreeprocessor.NewSubtreeRequest {
	t.Helper()

	select {
	case req := <-h.requests:
		h.maps[req.ParentTxMap] = struct{}{}

		return req
	case <-time.After(10 * time.Second):
		t.Fatal("the processor sent no subtree")

		return subtreeprocessor.NewSubtreeRequest{}
	}
}

// taken takes every request already sent.
func (h *blockMoveHarness) taken(t *testing.T) []subtreeprocessor.NewSubtreeRequest {
	t.Helper()

	var reqs []subtreeprocessor.NewSubtreeRequest

	for len(h.requests) > 0 {
		reqs = append(reqs, h.next(t))
	}

	return reqs
}

// done ends requests no test reads, as a worker does when it has finished with one.
func done(reqs []subtreeprocessor.NewSubtreeRequest) {
	for _, req := range reqs {
		req.Done()
	}
}

// fill queues the pending transactions and returns the requests their subtrees made.
func (h *blockMoveHarness) fill(t *testing.T) []subtreeprocessor.NewSubtreeRequest {
	t.Helper()

	nodes := make([]subtreepkg.Node, 0, blockMoveTxCount)
	inpoints := make([]*subtreepkg.TxInpoints, 0, blockMoveTxCount)

	for i := range blockMoveTxCount {
		hash := chainhash.HashH([]byte(fmt.Sprintf("block-move-tx-%d", i)))
		parent := chainhash.HashH([]byte(fmt.Sprintf("block-move-parent-%d", i)))

		in := &bt.Input{PreviousTxOutIndex: 0}
		require.NoError(t, in.PreviousTxIDAdd(&parent))

		ti, err := subtreepkg.NewTxInpointsFromInputs([]*bt.Input{in})
		require.NoError(t, err)

		h.txs = append(h.txs, hash)
		h.parents[hash] = parent
		nodes = append(nodes, subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 100})
		inpoints = append(inpoints, &ti)
	}

	h.stp.AddBatch(nodes, inpoints)

	return []subtreeprocessor.NewSubtreeRequest{h.next(t), h.next(t), h.next(t)}
}

// block is the next block on the tip, with one subtree holding mined, or a transaction block
// assembly does not have when none is given.
func (h *blockMoveHarness) block(t *testing.T, mined ...chainhash.Hash) *model.Block {
	t.Helper()

	h.blocks++

	if len(mined) == 0 {
		mined = []chainhash.Hash{chainhash.HashH([]byte(fmt.Sprintf("foreign-tx-%d", h.blocks)))}
	}

	leaves := 2
	for leaves < len(mined)+1 {
		leaves *= 2
	}

	st, err := subtreepkg.NewTreeByLeafCount(leaves)
	require.NoError(t, err)
	require.NoError(t, st.AddCoinbaseNode())

	for _, hash := range mined {
		require.NoError(t, st.AddNode(hash, 1, 100))
	}

	stBytes, err := st.Serialize()
	require.NoError(t, err)
	require.NoError(t, h.store.Set(t.Context(), st.RootHash()[:], fileformat.FileTypeSubtree, stBytes))

	coinbase, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
	require.NoError(t, err)

	block := &model.Block{
		Header: &model.BlockHeader{
			Version:        1,
			HashPrevBlock:  h.tip,
			HashMerkleRoot: st.RootHash(),
			Timestamp:      uint32(time.Now().Unix()), //nolint:gosec // test time
			Bits:           model.NBit{0xff, 0xff, 0x7f, 0x20},
			Nonce:          h.blocks,
		},
		CoinbaseTx:       coinbase,
		TransactionCount: uint64(len(mined) + 1),
		Subtrees:         []*chainhash.Hash{st.RootHash()},
		Height:           h.blocks,
	}

	require.NoError(t, h.client.AddBlock(t.Context(), block, "", blockchainoptions.WithMinedSet(true)))

	h.tip = block.Header.Hash()

	return block
}

// move moves one block forward, waits for the work that follows the answer, and returns the requests it sent.
func (h *blockMoveHarness) move(t *testing.T, mined ...chainhash.Hash) []subtreeprocessor.NewSubtreeRequest {
	t.Helper()

	require.NoError(t, h.stp.MoveForwardBlock(h.block(t, mined...)))
	h.stp.GetCurrentLength()

	return h.taken(t)
}

// reset resets the processor onto a block with nothing to move or reload.
func (h *blockMoveHarness) reset(t *testing.T) {
	t.Helper()

	require.NoError(t, h.stp.Reset(&model.BlockHeader{
		Version:        1,
		HashPrevBlock:  &chainhash.Hash{},
		HashMerkleRoot: &chainhash.Hash{},
		Nonce:          2269,
	}, nil, nil, false, func() error { return nil }).Err)
}

// populatedMaps is how many of the parent maps the requests have carried still hold entries.
func (h *blockMoveHarness) populatedMaps() int {
	n := 0

	for m := range h.maps {
		if m.Length() > 0 {
			n++
		}
	}

	return n
}

// feed sends held requests into a store pipeline and returns their results.
func (p *storePipeline) feed(reqs []subtreeprocessor.NewSubtreeRequest) []chan subtreeprocessor.StoreResult {
	results := make([]chan subtreeprocessor.StoreResult, len(reqs))

	for i, req := range reqs {
		results[i] = make(chan subtreeprocessor.StoreResult, 1)
		req.Result = results[i]
		p.in <- req
	}

	return results
}

// requireStoredMeta asserts the stored meta of subtree holds every transaction's parent.
func (h *blockMoveHarness) requireStoredMeta(t *testing.T, store blob.Store, subtree *subtreepkg.Subtree) {
	t.Helper()

	metaBytes, err := store.Get(t.Context(), subtree.RootHash()[:], fileformat.FileTypeSubtreeMeta)
	require.NoError(t, err)

	meta, err := subtreepkg.NewSubtreeMetaFromBytes(subtree, metaBytes)
	require.NoError(t, err)

	for i, node := range subtree.Nodes {
		if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			continue
		}

		got, err := meta.GetParentTxHashes(i)
		require.NoError(t, err)
		require.Equal(t, []chainhash.Hash{h.parents[node.Hash]}, got)
	}
}

// A store still queued when the next block commits reads the parents it was made with, so its
// subtree keeps its meta file.
func TestSubtreeStoreQueued_ReadAfterTheNextBlockCommits_WritesTheMeta(t *testing.T) {
	nextBlock := func(t *testing.T, h *blockMoveHarness) []subtreeprocessor.NewSubtreeRequest {
		return h.heldStores(t)
	}

	for _, tc := range []struct {
		name  string
		disk  bool
		queue func(t *testing.T, h *blockMoveHarness) []subtreeprocessor.NewSubtreeRequest
	}{
		{name: "next block, memory map", queue: nextBlock},
		{name: "next block, disk map", disk: true, queue: nextBlock},
		// a catch-up of one block keeps the map from before it, which is that block's input
		{name: "one-block catch-up, disk map", disk: true, queue: func(t *testing.T, h *blockMoveHarness) []subtreeprocessor.NewSubtreeRequest {
			queued := h.fill(t)
			require.NoError(t, h.stp.Reorg([]*model.Block{}, []*model.Block{h.block(t)}))
			done(h.taken(t))
			require.Equal(t, 2, h.populatedMaps(), "the old map is kept for the queued stores")

			return queued
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, store, _, _ := setup(t)
			h := newBlockMoveHarness(t, tc.disk)
			p := startStorePipeline(t, server)

			queued := tc.queue(t, h)
			require.NotEmpty(t, queued)

			for i, result := range p.feed(queued) {
				got := awaitResult(t, result)
				require.True(t, got.OK(), "%+v", got)
				require.True(t, got.MetaStored)
				h.requireStoredMeta(t, store, queued[i].Subtree)
			}

			require.Equal(t, 1, h.populatedMaps(), "the last build empties the old map")
		})
	}
}

// A store still queued when the processor takes the old map back is cancelled, not failed: its
// subtree file is written and its meta file is not.
func TestSubtreeStoreQueued_TheMapIsTakenBack_CancelledNotFailed(t *testing.T) {
	for _, tc := range []struct {
		name     string
		takeBack func(t *testing.T, h *blockMoveHarness)
	}{
		{name: "by a later block", takeBack: func(t *testing.T, h *blockMoveHarness) {
			// this block mines them all, so the map that is filled again does not hold them
			done(h.move(t, h.txs...))
			require.LessOrEqual(t, h.populatedMaps(), 2, "never a third copy")
		}},
		{name: "by a reset", takeBack: func(t *testing.T, h *blockMoveHarness) {
			h.reset(t)
			require.Zero(t, h.populatedMaps(), "a reset empties both maps at once")
		}},
	} {
		for _, mode := range blockMoveModes {
			t.Run(tc.name+"/"+mode.name, func(t *testing.T) {
				server, store, _, _ := setup(t)
				h := newBlockMoveHarness(t, mode.disk)
				p := startStorePipeline(t, server)

				queued := h.heldStores(t)
				tc.takeBack(t, h)

				failedBefore := testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed)

				for i, result := range p.feed(queued) {
					got := awaitResult(t, result)
					require.True(t, got.Cancelled, "%+v", got)
					require.True(t, got.SubtreeStored)
					require.False(t, got.MetaStored)
					require.False(t, exists(t, store, queued[i].Subtree, fileformat.FileTypeSubtreeMeta))
				}

				require.Equal(t, failedBefore, testutil.ToFloat64(prometheusBlockAssemblySubtreeStoreFailed))
			})
		}
	}
}

// metaGate is a subtree store whose meta writes wait until release is closed. With heldDAH set, the
// delete-at-height updates of that file type wait instead, after failFirstDAH has failed a key's first.
type metaGate struct {
	blob.Store

	heldDAH      fileformat.FileType
	failFirstDAH bool
	failed       sync.Map
	entered      chan struct{}
	release      chan struct{}
}

func (g *metaGate) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	if g.heldDAH == "" && fileType == fileformat.FileTypeSubtreeMeta {
		g.entered <- struct{}{}
		<-g.release
	}

	return g.Store.Set(ctx, key, fileType, value, opts...)
}

func (g *metaGate) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error {
	if fileType == g.heldDAH {
		if _, failed := g.failed.LoadOrStore(string(key), true); g.failFirstDAH && !failed {
			return errors.NewStorageError("set DAH failed")
		}

		g.entered <- struct{}{}
		<-g.release
	}

	return g.Store.SetDAH(ctx, key, fileType, dah, opts...)
}

// The old map is emptied once no store will build from it, so a slow subtree store does not keep a
// copy of it.
func TestSubtreeStoreQueued_MapEmptiedBeforeTheSlowWrite(t *testing.T) {
	for _, tc := range []struct {
		name string
		// existing is stored for each subtree before its request is read
		existing     []fileformat.FileType
		heldDAH      fileformat.FileType
		failFirstDAH bool
		storedSet    bool
		metaStored   bool
	}{
		{name: "meta write", metaStored: true},
		{
			name:     "meta write of an existing subtree without one",
			existing: []fileformat.FileType{fileformat.FileTypeSubtree}, storedSet: true, metaStored: true,
		},
		{
			name:     "DAH update of an existing subtree",
			existing: []fileformat.FileType{fileformat.FileTypeSubtree},
			heldDAH:  fileformat.FileTypeSubtree,
		},
		{
			name:     "second DAH update of an existing meta",
			existing: []fileformat.FileType{fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeMeta},
			heldDAH:  fileformat.FileTypeSubtreeMeta, failFirstDAH: true, storedSet: true, metaStored: true,
		},
	} {
		for _, mode := range blockMoveModes {
			t.Run(tc.name+"/"+mode.name, func(t *testing.T) {
				server, store, _, _ := setup(t)
				h := newBlockMoveHarness(t, mode.disk)

				gate := &metaGate{Store: store, heldDAH: tc.heldDAH, failFirstDAH: tc.failFirstDAH, entered: make(chan struct{}, 3), release: make(chan struct{})}
				server.subtreeStore = gate

				if tc.storedSet {
					server.storedSet = subtreeprocessor.NewStoredSet()
				}

				p := startStorePipeline(t, server)
				release := sync.OnceFunc(func() { close(gate.release) })
				t.Cleanup(release)

				queued := h.heldStores(t)

				for _, req := range queued {
					subtreeBytes, err := req.Subtree.Serialize()
					require.NoError(t, err)

					for _, fileType := range tc.existing {
						require.NoError(t, store.Set(t.Context(), req.Subtree.RootHash()[:], fileType, subtreeBytes))
					}
				}

				results := p.feed(queued)

				for range queued {
					select {
					case <-gate.entered:
					case <-time.After(10 * time.Second):
						t.Fatal("a held write never started")
					}
				}

				require.Equal(t, 1, h.populatedMaps(), "no store will build from the old map, so it is empty while the write is held")
				release()

				for _, result := range results {
					got := awaitResult(t, result)
					require.NoError(t, got.Err)
					require.True(t, got.SubtreeStored, "%+v", got)
					require.Equal(t, tc.metaStored, got.MetaStored, "%+v", got)
				}
			})
		}
	}
}

// After a reorg over several blocks only the last step's input stays open for its stores, an older
// map is closed though they are queued, and Stop removes every map's directory, read or not.
func TestSubtreeStoreQueued_DiskMapReorgStep_WritesTheMetaAndStopRemovesTheDirs(t *testing.T) {
	for _, tc := range []struct {
		name  string
		read  bool
		reset bool
	}{{name: "stores read after the reorg", read: true}, {name: "stores never read"}, {name: "stores never read before a reset", reset: true}} {
		t.Run(tc.name, func(t *testing.T) {
			server, store, _, _ := setup(t)
			h := newBlockMoveHarness(t, true)
			p := startStorePipeline(t, server)

			preReorg := h.fill(t)
			blocks := []*model.Block{h.block(t), h.block(t), h.block(t)}
			require.NoError(t, h.stp.Reorg([]*model.Block{}, blocks))

			sent := h.taken(t)
			require.GreaterOrEqual(t, len(sent), 9, "three subtrees from each step")
			firstStep, secondStep := sent[:3], sent[3:6]
			require.NotSame(t, firstStep[0].ParentTxMap, secondStep[0].ParentTxMap, "each step has its own map")
			done(sent[6:])

			require.Zero(t, firstStep[0].ParentTxMap.Length(), "the third step's reset closes a map still held")
			require.True(t, firstStep[0].Superseded())
			done(firstStep)

			require.Equal(t, 2, h.populatedMaps(), "the last step's input and the current map")
			require.True(t, preReorg[0].Superseded(), "the map from before the reorg is closed")
			done(preReorg)

			if tc.read {
				for i, result := range p.feed(secondStep) {
					got := awaitResult(t, result)
					require.True(t, got.OK(), "%+v", got)
					h.requireStoredMeta(t, store, secondStep[i].Subtree)
				}

				require.Zero(t, secondStep[0].ParentTxMap.Length(), "the last build closes the step's map")
			}

			if tc.reset {
				h.reset(t)
				require.Zero(t, secondStep[0].ParentTxMap.Length(), "a reset closes a map still held")
			}

			h.stp.Stop(context.Background())

			for _, dir := range h.dirs {
				left, err := filepath.Glob(filepath.Join(dir, "ba-txmap*"))
				require.NoError(t, err)
				require.Empty(t, left)
			}
		})
	}
}

// A catch-up that fails leaves only the map it restores: the maps of the blocks it takes back are
// closed though their stores are still queued, which supersedes them.
func TestSubtreeStoreQueued_DiskCatchUpRolledBack_ClosesTheAbandonedMaps(t *testing.T) {
	h := newBlockMoveHarness(t, true)

	preCatchUp := h.fill(t)
	blocks := []*model.Block{h.block(t), h.block(t), h.block(t)}
	// the third block cannot be read, so the catch-up fails after two were applied
	require.NoError(t, h.store.Del(t.Context(), blocks[2].Subtrees[0][:], fileformat.FileTypeSubtree))

	require.Error(t, h.stp.Reorg([]*model.Block{}, blocks))

	abandoned := h.taken(t)
	require.Len(t, abandoned, 6, "three subtrees from each block that was applied")

	require.Equal(t, 1, h.populatedMaps(), "only the restored map")
	require.NotZero(t, preCatchUp[0].ParentTxMap.Length())
	require.False(t, preCatchUp[0].Superseded())

	for _, req := range abandoned {
		require.True(t, req.Superseded())
	}

	done(abandoned)
	done(preCatchUp)
}
