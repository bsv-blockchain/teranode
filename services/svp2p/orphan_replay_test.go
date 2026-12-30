package svp2p

import (
	"bytes"
	"context"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/svp2p/bridge"
	"github.com/bsv-blockchain/teranode/services/svp2p/protocol"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// TestRetainedReplayFailureKeepsTheSpool is the second half of the mainnet
// defect of 2026-08-30: the replay of a retained block failed on a local fault
// and the spool entry was deleted anyway, so the bytes were lost as well as the
// download. A transient fault is by definition retryable, so the block stays
// spooled and stays armed under its parent.
func TestRetainedReplayFailureKeepsTheSpool(t *testing.T) {
	parent := testIngestHeader()
	parentHash := parent.BlockHash()
	child := wire.NewBlockHeader(1, &parentHash, &chainhash.Hash{0x02}, 0x207fffff, 2)
	childHash := child.BlockHash()

	br := &stubBridge{preAdmitFor: map[chainhash.Hash]bridge.PreAdmitResult{childHash: {ParentMissing: true}}}
	store := memory.New()

	ingestor, _ := newTestIngestor(t, br)
	ingestor.retained = newOrphanBlocks(ulogger.TestLogger{}, store, 1<<20)

	var (
		mu       sync.Mutex
		reported []protocol.IngestOutcome
	)

	ingestor.retained.report = func(hash chainhash.Hash, outcome protocol.IngestOutcome) {
		mu.Lock()
		defer mu.Unlock()

		require.Equal(t, childHash, hash)

		reported = append(reported, outcome)
	}

	body := []byte("child block transactions")
	outcome := ingestor.Ingest(context.Background(), testIngestRequest(child, &countingStream{Reader: bytes.NewReader(body)}))
	require.True(t, outcome.Retained)

	// The parent lands, but the child's own ingest faults on our store.
	br.mu.Lock()
	br.preAdmitFor[childHash] = bridge.PreAdmitResult{}
	br.errFor = map[chainhash.Hash]error{childHash: errors.NewStorageError("aerospike timeout")}
	br.mu.Unlock()

	outcome = ingestor.Ingest(context.Background(), testIngestRequest(parent, &countingStream{Reader: bytes.NewReader([]byte("parent"))}))
	require.NoError(t, outcome.Err)

	ingestor.retained.Wait()

	spooled, err := store.Exists(context.Background(), childHash[:], fileformat.FileTypeBlock)
	require.NoError(t, err)
	require.True(t, spooled, "a transient replay failure must not throw the spooled bytes away")

	require.Equal(t, 1, ingestor.retained.Len(), "the block stays armed for the next replay")
	require.Equal(t, int64(len(body)), ingestor.retained.Bytes(), "the retained bytes stay accounted for")

	// The scheduler counts a retained block as one we hold, so the failure has
	// to reach it or the block is never offered again.
	mu.Lock()
	defer mu.Unlock()

	require.Len(t, reported, 1, "a failed replay must reach the download scheduler")
	require.Error(t, reported[0].Err)
	require.True(t, reported[0].TransientLocal)
	require.Positive(t, reported[0].RetryAfter, "the scheduler needs the backoff window to defer the re-fetch")
}

// TestRefetchedBlockDiscardsItsRetainedCopy: a block re-armed by a failed
// replay is fetched from the network again once the scheduler offers it. The
// spooled copy is then dead weight against the retention budget, so ingesting
// the block releases it.
func TestRefetchedBlockDiscardsItsRetainedCopy(t *testing.T) {
	parent := testIngestHeader()
	parentHash := parent.BlockHash()
	child := wire.NewBlockHeader(1, &parentHash, &chainhash.Hash{0x04}, 0x207fffff, 2)
	childHash := child.BlockHash()

	br := &stubBridge{preAdmitFor: map[chainhash.Hash]bridge.PreAdmitResult{childHash: {ParentMissing: true}}}
	store := memory.New()

	ingestor, _ := newTestIngestor(t, br)
	ingestor.retained = newOrphanBlocks(ulogger.TestLogger{}, store, 1<<20)

	body := []byte("child block transactions")
	outcome := ingestor.Ingest(context.Background(), testIngestRequest(child, &countingStream{Reader: bytes.NewReader(body)}))
	require.True(t, outcome.Retained)
	require.Equal(t, 1, ingestor.retained.Len())

	// The block now arrives from the network with its parent in our chain.
	br.mu.Lock()
	br.preAdmitFor[childHash] = bridge.PreAdmitResult{}
	br.mu.Unlock()

	outcome = ingestor.Ingest(context.Background(), testIngestRequest(child, &countingStream{Reader: bytes.NewReader(body)}))
	require.NoError(t, outcome.Err)

	require.Zero(t, ingestor.retained.Len(), "the spooled copy must not hold budget after the block is ingested")
	require.Equal(t, int64(0), ingestor.retained.Bytes())

	spooled, err := store.Exists(context.Background(), childHash[:], fileformat.FileTypeBlock)
	require.NoError(t, err)
	require.False(t, spooled, "the spool entry goes with the retained copy")
}

// TestRetainOverwritesAStaleSpoolEntry: the spool is keyed by block hash, and a
// hash can be spooled twice — a replay that finds the parent still missing
// re-retains the block before the first entry is removed. The live symptom was
// "failed to spool orphan block ... [File][allowOverwrite]", after which the
// block was refused instead of retained.
func TestRetainOverwritesAStaleSpoolEntry(t *testing.T) {
	parent := testIngestHeader()
	parentHash := parent.BlockHash()
	child := wire.NewBlockHeader(1, &parentHash, &chainhash.Hash{0x03}, 0x207fffff, 2)
	childHash := child.BlockHash()

	store := memory.New()
	require.NoError(t, store.Set(context.Background(), childHash[:], fileformat.FileTypeBlock, []byte("stale bytes")))

	retained := newOrphanBlocks(ulogger.TestLogger{}, store, 1<<20)

	body := []byte("the bytes the peer actually sent")
	req := testIngestRequest(child, &countingStream{Reader: bytes.NewReader(body)})

	kept, err := retained.Retain(context.Background(), req)
	require.NoError(t, err)
	require.True(t, kept)

	got, err := store.Get(context.Background(), childHash[:], fileformat.FileTypeBlock)
	require.NoError(t, err)
	require.Equal(t, body, got, "the retained bytes must replace whatever the key held")
}

// TestExistingParentReplaysItsRetainedChildren closes the same permanent-stall
// class one level up (review M1). A block can reach our chain without svp2p
// ever running a successful Ingest for it: block validation's own parent
// catchup stores it, or ProcessBlock stores it and then fails, so the next
// delivery answers Exists. Replay used to hang off the success path alone, so
// a child retained under such a parent was never replayed — and the scheduler
// still counted it as held from its Retained report, so it was never re-fetched
// either.
func TestExistingParentReplaysItsRetainedChildren(t *testing.T) {
	parent := testIngestHeader()
	parentHash := parent.BlockHash()
	child := wire.NewBlockHeader(1, &parentHash, &chainhash.Hash{0x05}, 0x207fffff, 2)
	childHash := child.BlockHash()

	br := &stubBridge{preAdmitFor: map[chainhash.Hash]bridge.PreAdmitResult{
		childHash:  {ParentMissing: true},
		parentHash: {Exists: true},
	}}

	ingestor, _ := newTestIngestor(t, br)
	ingestor.retained = newOrphanBlocks(ulogger.TestLogger{}, memory.New(), 1<<20)

	body := []byte("child block transactions")
	outcome := ingestor.Ingest(context.Background(), testIngestRequest(child, &countingStream{Reader: bytes.NewReader(body)}))
	require.True(t, outcome.Retained)

	// The parent is already in our chain by the time it is delivered, and the
	// child's own parent check now passes.
	br.mu.Lock()
	br.preAdmitFor[childHash] = bridge.PreAdmitResult{}
	br.mu.Unlock()

	outcome = ingestor.Ingest(context.Background(), testIngestRequest(parent, &countingStream{Reader: bytes.NewReader([]byte("parent"))}))
	require.NoError(t, outcome.Err)

	ingestor.retained.Wait()

	got := br.ingestedBlocks()
	require.Len(t, got, 1, "the parent itself is not re-ingested, but its child must be")
	require.Equal(t, childHash, got[0].hash)
	require.Equal(t, body, got[0].payload, "the replay must carry the bytes the peer sent")
	require.Zero(t, ingestor.retained.Len(), "a replayed block leaves the spool")
}

// TestParentLandingWhileChildIsSpooledStillReplaysIt: the parent completes after
// the child's parent-missing verdict but before Retain has indexed the child, so
// the parent's own Replay finds nothing. Nothing else replays the child, and the
// scheduler already counts it as held. The ingestor rechecks the parent once the
// child is indexed.
func TestParentLandingWhileChildIsSpooledStillReplaysIt(t *testing.T) {
	parent := testIngestHeader()
	parentHash := parent.BlockHash()
	child := wire.NewBlockHeader(1, &parentHash, &chainhash.Hash{0x05}, 0x207fffff, 2)
	childHash := child.BlockHash()

	br := &stubBridge{preAdmitSeq: map[chainhash.Hash][]bridge.PreAdmitResult{
		childHash: {{ParentMissing: true}, {}},
	}}

	ingestor, _ := newTestIngestor(t, br)
	ingestor.retained = newOrphanBlocks(ulogger.TestLogger{}, memory.New(), 1<<20)

	body := []byte("child block transactions")
	outcome := ingestor.Ingest(context.Background(), testIngestRequest(child, &countingStream{Reader: bytes.NewReader(body)}))
	require.True(t, outcome.Retained)
	require.NotNil(t, outcome.AfterReport, "the recheck runs after the scheduler has the Retained report")
	require.Equal(t, 1, ingestor.retained.Len(), "nothing may replay the child before that report")
	require.Empty(t, br.ingestedBlocks())

	outcome.AfterReport()
	ingestor.retained.Wait()

	require.Zero(t, ingestor.retained.Len(), "the child must not stay retained once its parent is in the chain")

	ingested := br.ingestedBlocks()
	require.Len(t, ingested, 1)
	require.Equal(t, childHash, ingested[0].hash)
	require.Equal(t, body, ingested[0].payload)
}

type failingOpenStore struct {
	blob.Store
	err error
}

func (f failingOpenStore) GetIoReader(context.Context, []byte, fileformat.FileType, ...options.FileOption) (io.ReadCloser, error) {
	return nil, f.err
}

// TestReplayOpenFailureReachesTheScheduler: a retained child whose spool entry
// cannot be opened is reported as a local failure. Without the report the
// scheduler keeps counting the block as held and never offers it again.
func TestReplayOpenFailureReachesTheScheduler(t *testing.T) {
	parent := testIngestHeader()
	parentHash := parent.BlockHash()
	child := wire.NewBlockHeader(1, &parentHash, &chainhash.Hash{0x06}, 0x207fffff, 2)

	tests := []struct {
		name      string
		openErr   error
		wantArmed int
	}{
		{name: "blob gone", openErr: errors.ErrNotFound, wantArmed: 0},
		{name: "store fault", openErr: errors.NewStorageError("disk timeout"), wantArmed: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := memory.New()
			retained := newOrphanBlocks(ulogger.TestLogger{}, store, 1<<20)

			body := []byte("child block transactions")
			kept, err := retained.Retain(context.Background(),
				testIngestRequest(child, &countingStream{Reader: bytes.NewReader(body)}))
			require.NoError(t, err)
			require.True(t, kept)

			retained.store = failingOpenStore{Store: store, err: tt.openErr}

			var (
				mu       sync.Mutex
				reported []protocol.IngestOutcome
			)

			retained.report = func(_ chainhash.Hash, outcome protocol.IngestOutcome) {
				mu.Lock()
				defer mu.Unlock()

				reported = append(reported, outcome)
			}

			retained.Replay(parentHash, func(context.Context, protocol.BlockIngestRequest) protocol.IngestOutcome {
				t.Fatal("a child that cannot be opened must not be ingested")

				return protocol.IngestOutcome{}
			})
			retained.Wait()

			mu.Lock()
			defer mu.Unlock()

			require.Len(t, reported, 1, "the open failure must reach the download scheduler")
			require.Error(t, reported[0].Err)
			require.True(t, reported[0].TransientLocal)
			require.Equal(t, tt.wantArmed, retained.Len())
		})
	}
}

// TestFailedParentRecheckDropsTheRetainedChildAndTellsTheScheduler: when the
// recheck cannot learn whether the parent landed, the child has no guaranteed
// replay, so it is dropped and reported for a fresh fetch.
func TestFailedParentRecheckDropsTheRetainedChildAndTellsTheScheduler(t *testing.T) {
	parent := testIngestHeader()
	parentHash := parent.BlockHash()
	child := wire.NewBlockHeader(1, &parentHash, &chainhash.Hash{0x06}, 0x207fffff, 2)
	childHash := child.BlockHash()

	br := &stubBridge{preAdmitFor: map[chainhash.Hash]bridge.PreAdmitResult{childHash: {ParentMissing: true}}}

	ingestor, _ := newTestIngestor(t, br)
	ingestor.retained = newOrphanBlocks(ulogger.TestLogger{}, memory.New(), 1<<20)

	var (
		mu       sync.Mutex
		reported = map[chainhash.Hash]protocol.IngestOutcome{}
	)

	ingestor.retained.report = func(h chainhash.Hash, o protocol.IngestOutcome) {
		mu.Lock()
		reported[h] = o
		mu.Unlock()
	}

	outcome := ingestor.Ingest(context.Background(), testIngestRequest(child, &countingStream{Reader: bytes.NewReader([]byte("child"))}))
	require.True(t, outcome.Retained)

	br.mu.Lock()
	br.preAdmitErr = errors.New(errors.ERR_SERVICE_UNAVAILABLE, "blockchain lookup failed")
	br.mu.Unlock()

	outcome.AfterReport()

	require.Zero(t, ingestor.retained.Len(), "a child nothing will replay must not stay held")

	mu.Lock()
	defer mu.Unlock()

	got, ok := reported[childHash]
	require.True(t, ok, "the scheduler must hear that the child is gone")
	require.Error(t, got.Err)
	require.True(t, got.TransientLocal)
}

// Stop joins a parent recheck in progress and refuses one that has not started, so none reaches the
// bridge or the manager after Server.Stop returned.
func TestOrphanBlocksStopJoinsTheParentRecheck(t *testing.T) {
	parent := testIngestHeader()
	parentHash := parent.BlockHash()
	child := wire.NewBlockHeader(1, &parentHash, &chainhash.Hash{0x08}, 0x207fffff, 2)

	br := &stubBridge{preAdmitFor: map[chainhash.Hash]bridge.PreAdmitResult{child.BlockHash(): {ParentMissing: true}}}

	ingestor, _ := newTestIngestor(t, br)
	ingestor.retained = newOrphanBlocks(ulogger.TestLogger{}, memory.New(), 1<<20)

	reporting := make(chan struct{})
	release := make(chan struct{})

	ingestor.retained.report = func(chainhash.Hash, protocol.IngestOutcome) {
		close(reporting)
		<-release
	}

	outcome := ingestor.Ingest(context.Background(), testIngestRequest(child, &countingStream{Reader: bytes.NewReader([]byte("child"))}))
	require.True(t, outcome.Retained)

	br.mu.Lock()
	br.preAdmitErr = errors.New(errors.ERR_SERVICE_UNAVAILABLE, "blockchain lookup failed")
	br.mu.Unlock()

	go outcome.AfterReport()
	<-reporting

	stopped := make(chan struct{})

	go func() {
		ingestor.retained.Stop()
		close(stopped)
	}()

	select {
	case <-stopped:
		close(release)
		t.Fatal("Stop returned while a parent recheck was running")
	case <-time.After(100 * time.Millisecond):
	}

	close(release)
	<-stopped

	ingestor.retained.run(func() { t.Error("a recheck must not start after Stop") })
}

// TestRetainedRecheckOutlivesTheDeliveringPeer: the recheck and the replay it
// starts belong to the service, not to the peer that sent the block. That peer
// leaving must not throw away or fail a block that is spooled and good.
func TestRetainedRecheckOutlivesTheDeliveringPeer(t *testing.T) {
	parent := testIngestHeader()
	parentHash := parent.BlockHash()
	child := wire.NewBlockHeader(1, &parentHash, &chainhash.Hash{0x07}, 0x207fffff, 2)
	childHash := child.BlockHash()

	tests := []struct {
		name         string
		stopService  bool
		wantIngested int
		wantRetained int
		wantReported int
	}{
		{name: "the child is replayed after its peer left", wantIngested: 1, wantReported: 1},
		{name: "the child stays retained once the service stopped", stopService: true, wantRetained: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			br := &stubBridge{preAdmitSeq: map[chainhash.Hash][]bridge.PreAdmitResult{
				childHash: {{ParentMissing: true}, {}},
			}}

			store := memory.New()

			ingestor, _ := newTestIngestor(t, br)
			ingestor.retained = newOrphanBlocks(ulogger.TestLogger{}, store, 1<<20)

			var (
				mu       sync.Mutex
				reported []protocol.IngestOutcome
			)

			ingestor.retained.report = func(_ chainhash.Hash, outcome protocol.IngestOutcome) {
				mu.Lock()
				defer mu.Unlock()

				reported = append(reported, outcome)
			}

			peerCtx, peerLeaves := context.WithCancel(context.Background())
			defer peerLeaves()

			outcome := ingestor.Ingest(peerCtx, testIngestRequest(child, &countingStream{Reader: bytes.NewReader([]byte("child"))}))
			require.True(t, outcome.Retained)

			peerLeaves()

			if tt.stopService {
				ingestor.retained.Stop()
			}

			outcome.AfterReport()
			ingestor.retained.Wait()

			require.Len(t, br.ingestedBlocks(), tt.wantIngested)
			require.Equal(t, tt.wantRetained, ingestor.retained.Len())

			mu.Lock()
			defer mu.Unlock()

			require.Len(t, reported, tt.wantReported)

			for _, got := range reported {
				require.NoError(t, got.Err)
			}

			spooled, err := store.Exists(context.Background(), childHash[:], fileformat.FileTypeBlock)
			require.NoError(t, err)
			require.Equal(t, tt.wantRetained == 1, spooled, "the spool file lives as long as the retention")
		})
	}
}

// TestRetainChargesItsBudgetBeforeSpooling: two children that each fit the
// budget alone must not both be retained, and a stream longer than its
// grant is refused instead of overrunning the budget.
func TestRetainChargesItsBudgetBeforeSpooling(t *testing.T) {
	newChild := func(b byte) (*wire.BlockHeader, chainhash.Hash) {
		parent := testIngestHeader()
		parentHash := parent.BlockHash()
		child := wire.NewBlockHeader(1, &parentHash, &chainhash.Hash{b}, 0x207fffff, 2)

		return child, child.BlockHash()
	}

	t.Run("concurrent children share one budget", func(t *testing.T) {
		retained := newOrphanBlocks(ulogger.TestLogger{}, memory.New(), 1024)

		first, _ := newChild(0x10)
		second, _ := newChild(0x11)

		gate := make(chan struct{})
		firstReq := testIngestRequest(first, &gatedStream{Reader: bytes.NewReader(make([]byte, 900)), gate: gate})
		firstReq.SizeBytes = 900

		type retainResult struct {
			kept bool
			err  error
		}

		done := make(chan retainResult, 1)

		go func() {
			kept, err := retained.Retain(context.Background(), firstReq)
			done <- retainResult{kept, err}
		}()

		require.Eventually(t, func() bool {
			retained.mu.Lock()
			defer retained.mu.Unlock()

			return retained.reserved == 900
		}, 5*time.Second, time.Millisecond, "the first child must hold its grant while it spools")

		secondReq := testIngestRequest(second, &countingStream{Reader: bytes.NewReader(make([]byte, 900))})
		secondReq.SizeBytes = 900

		kept, err := retained.Retain(context.Background(), secondReq)
		require.NoError(t, err)
		require.False(t, kept, "a second child that no longer fits must be refused")

		close(gate)

		res := <-done
		require.NoError(t, res.err)
		require.True(t, res.kept)
		require.Equal(t, int64(900), retained.Bytes())
		require.Equal(t, 1, retained.Len())
	})

	t.Run("a second copy of a block still spooling is refused", func(t *testing.T) {
		retained := newOrphanBlocks(ulogger.TestLogger{}, memory.New(), 1024)

		child, _ := newChild(0x13)

		gate := make(chan struct{})
		firstReq := testIngestRequest(child, &gatedStream{Reader: bytes.NewReader(make([]byte, 300)), gate: gate})
		firstReq.SizeBytes = 300

		done := make(chan error, 1)

		go func() {
			_, err := retained.Retain(context.Background(), firstReq)
			done <- err
		}()

		require.Eventually(t, func() bool {
			retained.mu.Lock()
			defer retained.mu.Unlock()

			return retained.reserved == 300
		}, 5*time.Second, time.Millisecond)

		secondReq := testIngestRequest(child, &countingStream{Reader: bytes.NewReader(make([]byte, 300))})
		secondReq.SizeBytes = 300

		kept, err := retained.Retain(context.Background(), secondReq)
		require.NoError(t, err)
		require.False(t, kept, "the same block must not be spooled twice at once")

		close(gate)
		require.NoError(t, <-done)
		require.Equal(t, int64(300), retained.Bytes())

		require.Len(t, retained.take(child.PrevBlock), 1)
		require.Zero(t, retained.Bytes(), "the one retained copy must release every charged byte")
	})

	t.Run("an undeclared size cannot overrun the budget", func(t *testing.T) {
		store := memory.New()
		retained := newOrphanBlocks(ulogger.TestLogger{}, store, 1024)

		child, childHash := newChild(0x12)
		req := testIngestRequest(child, &countingStream{Reader: bytes.NewReader(make([]byte, 5000))})
		req.SizeBytes = 0

		kept, err := retained.Retain(context.Background(), req)
		require.Error(t, err)
		require.False(t, kept)
		require.Zero(t, retained.Bytes())
		require.Zero(t, retained.Len())

		exists, existsErr := store.Exists(context.Background(), childHash[:], fileformat.FileTypeBlock)
		require.NoError(t, existsErr)
		require.False(t, exists, "the partial spool entry must be removed")

		retained.mu.Lock()
		require.Zero(t, retained.reserved, "the grant must be returned")
		retained.mu.Unlock()
	})
}

// gatedStream blocks its first read until gate closes.
type gatedStream struct {
	*bytes.Reader

	gate chan struct{}
	once sync.Once
}

func (g *gatedStream) Read(p []byte) (int, error) {
	g.once.Do(func() { <-g.gate })

	return g.Reader.Read(p)
}

func (g *gatedStream) Close() error { return nil }
