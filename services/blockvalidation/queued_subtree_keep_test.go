package blockvalidation

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/stretchr/testify/require"
)

// TestQueuedBlockKeepsItsSubtreeFiles pins that a node far behind keeps a queued block's subtree
// files until it validates that block, whatever height the peer claimed for the block.
func TestQueuedBlockKeepsItsSubtreeFiles(t *testing.T) {
	const (
		// The incident: the node's tip was 396 when block 417's subtree arrived, so the subtree
		// was stamped 396 + 10, and the pruner deleted it at tip 416, 10 blocks later.
		tip          = uint32(396)
		blockHeight  = uint32(417)
		retention    = uint32(10)
		safetyWindow = uint32(10)
		arrivalDAH   = tip + retention
		workers      = 4
		// Blocks 397 to 416 wait in the queue ahead of block 417, as they did on the lagging node.
		queuedAhead = blockHeight - tip - 1
		// The queued blocks, block 417 among them, and the validation workers are all that can
		// stand between the tip and a queued block.
		reachDAH = tip + queuedAhead + 1 + workers + retention
	)

	// Every subtree file written with a delete-at height, listed here so a type dropped from the
	// keep's own list leaves a file the keep misses.
	subtreeFileTypes := []fileformat.FileType{
		fileformat.FileTypeSubtree,
		fileformat.FileTypeSubtreeMeta,
		fileformat.FileTypeSubtreeToCheck,
		fileformat.FileTypeSubtreeData,
		fileformat.FileTypeSubtreeLaneBitmaps,
		fileformat.FileTypeSubtreeConflicting,
	}

	for _, tt := range []struct {
		name string
		// claimedHeight is the height in the fetched block's body, the peer's claim.
		claimedHeight uint32
		// bestHeightFails fails the best-height read at queue time.
		bestHeightFails bool
		// storeFails fails every extension with a store error.
		storeFails bool
		// noWorkerSetting leaves the worker count unset, which counts as 4.
		noWorkerSetting bool
		// queueDrainsDuringRead has the workers take the blocks ahead while the tip is read, before
		// the tip has moved.
		queueDrainsDuringRead bool
		// headerMissesTarget serves a header whose hash misses its own target.
		headerMissesTarget bool
		// anotherKeepHolds has another queued block's keep hold the slot when this block is queued,
		// and anotherKeepEnds has it end shortly after.
		anotherKeepHolds bool
		anotherKeepEnds  bool
		// announcedAgain has a second peer announce the queued block after the tip has moved.
		announcedAgain bool
		// storeHoldsPastDeadline holds every extension until the keep's deadline, for a block with
		// more subtrees than the keep runs at once.
		storeHoldsPastDeadline bool
		// storePanics panics in every extension.
		storePanics bool
		// queueAboveCap queues more blocks ahead than the keep counts.
		queueAboveCap bool
		permanent     bool
		wantDAH       uint32
	}{
		{name: "files stored before the block is queued", claimedHeight: blockHeight, wantDAH: reachDAH},
		{name: "a failed best-height read keeps the arrival height", claimedHeight: blockHeight, bestHeightFails: true, wantDAH: arrivalDAH},
		{name: "a failed extension keeps the arrival height", claimedHeight: blockHeight, storeFails: true, wantDAH: arrivalDAH},
		{name: "no worker setting counts 4 workers", claimedHeight: blockHeight, noWorkerSetting: true, wantDAH: reachDAH},
		{name: "a queue drained while the tip is read still counts", claimedHeight: blockHeight, queueDrainsDuringRead: true, wantDAH: reachDAH},
		{name: "a claimed height of 0 is not trusted", claimedHeight: 0, wantDAH: reachDAH},
		{name: "a claimed height below the true one is not trusted", claimedHeight: 1, wantDAH: reachDAH},
		{name: "a claimed height past what the queue can hold is not trusted", claimedHeight: 1_000_000, wantDAH: reachDAH},
		{name: "a header that misses its target keeps the arrival height", claimedHeight: blockHeight, headerMissesTarget: true, wantDAH: arrivalDAH},
		{name: "a block queued while another keep runs waits for it", claimedHeight: blockHeight, anotherKeepHolds: true, anotherKeepEnds: true, wantDAH: reachDAH},
		{name: "a block whose wait for another keep runs out keeps the arrival height", claimedHeight: blockHeight, anotherKeepHolds: true, wantDAH: arrivalDAH},
		{name: "a second announcement of a queued block starts no second keep", claimedHeight: blockHeight, announcedAgain: true, wantDAH: reachDAH},
		{name: "a keep stops at its deadline", claimedHeight: blockHeight, storeHoldsPastDeadline: true, wantDAH: arrivalDAH},
		{name: "a panicking extension keeps the arrival height", claimedHeight: blockHeight, storePanics: true, wantDAH: arrivalDAH},
		{name: "a queue longer than the keep counts is capped", claimedHeight: blockHeight, queueAboveCap: true, wantDAH: tip + queuedKeepMaxQueued + workers + retention},
		{name: "a permanent file stays permanent", claimedHeight: blockHeight, permanent: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			s, _, block := newProcessBlockFoundHarness(ctx, t)
			s.settings.GlobalBlockHeightRetention = retention
			s.settings.SubtreeValidation.BlockHeightRetentionAdjustment = 0
			s.settings.BlockValidation.MaxParallelForks = workers
			if tt.noWorkerSetting {
				s.settings.BlockValidation.MaxParallelForks = 0
			}

			chain := &failingBestHeightClient{bestHeightClient: bestHeightClient{ClientI: s.blockchainClient, height: tip}}
			if tt.bestHeightFails {
				chain.failures.Store(1)
			}

			var aheadHashes []*chainhash.Hash

			if tt.queueDrainsDuringRead {
				chain.duringRead = func() {
					for _, ahead := range aheadHashes {
						s.blockPriorityQueue.takeIfPresent(ahead)
					}
				}
			}

			s.blockchainClient = chain

			warnings := &warnCaptureLogger{Logger: s.logger}
			s.logger = warnings

			fileStore, deletions := realSubtreeStore(t, s.logger, s.settings)
			s.subtreeStore = fileStore
			var setDAHCalls atomic.Int32

			if tt.storeFails {
				s.subtreeStore = failingSetDAHStore{Store: fileStore, calls: &setDAHCalls}
			}

			if tt.storePanics {
				s.subtreeStore = panickingSetDAHStore{Store: fileStore}
			}

			if tt.storeHoldsPastDeadline {
				s.subtreeStore = deadlineSetDAHStore{Store: fileStore, calls: &setDAHCalls}
				timeout := queuedKeepTimeout
				queuedKeepTimeout = 200 * time.Millisecond
				t.Cleanup(func() { queuedKeepTimeout = timeout })
			}

			if tt.headerMissesTarget {
				header := *block.Header
				for met, _, _ := header.HasMetTargetDifficulty(); met; met, _, _ = header.HasMetTargetDifficulty() {
					header.Nonce++
				}

				var err error
				block, err = model.NewBlock(&header, block.CoinbaseTx, nil, block.TransactionCount, block.SizeInBytes, 0, 0)
				require.NoError(t, err)
			}

			subtreeHash := chainhash.HashH([]byte("block 417's subtree"))
			block.Subtrees = []*chainhash.Hash{nil, &subtreeHash, &subtreeHash}

			if tt.storeHoldsPastDeadline {
				for i := 0; i < 2*queuedSubtreeKeepConcurrency; i++ {
					other := chainhash.HashH([]byte{byte(i), 'k'})
					block.Subtrees = append(block.Subtrees, &other)
				}
			}
			block.Height = tt.claimedHeight

			for _, fileType := range subtreeFileTypes {
				require.NoError(t, fileStore.Set(ctx, subtreeHash[:], fileType, []byte("subtree file"), options.WithDeleteAt(arrivalDAH)))

				if tt.permanent {
					require.NoError(t, fileStore.SetDAH(ctx, subtreeHash[:], fileType, 0))
				}
			}

			for height := tip + 1; height < blockHeight; height++ {
				ahead := chainhash.HashH([]byte{byte(height), byte(height >> 8)})
				aheadHashes = append(aheadHashes, &ahead)
				s.blockPriorityQueue.Add(processBlockFound{hash: &ahead, baseURL: waitTestPeer}, PriorityChainExtending, height)
			}

			if tt.queueAboveCap {
				for i := 0; i < queuedKeepMaxQueued; i++ {
					extra := chainhash.HashH([]byte{byte(i), 'q'})
					s.blockPriorityQueue.Add(processBlockFound{hash: &extra, baseURL: waitTestPeer}, PriorityChainExtending, blockHeight+1)
				}
			}

			if tt.anotherKeepHolds {
				require.True(t, s.queuedKeepSlot().TryAcquire(1))

				if tt.anotherKeepEnds {
					time.AfterFunc(100*time.Millisecond, func() { s.queuedKeepSlot().Release(1) })
				} else {
					wait := queuedKeepWait
					queuedKeepWait = 20 * time.Millisecond
					t.Cleanup(func() { queuedKeepWait = wait })
				}
			}

			s.queueFetchedBlock(ctx, processBlockFound{hash: block.Hash(), baseURL: waitTestPeer}, block)
			require.True(t, s.blockPriorityQueue.Contains(*block.Hash()), "setup: the block must be queued")

			if tt.announcedAgain {
				chain.height = tip + 5
				s.queueFetchedBlock(ctx, processBlockFound{hash: block.Hash(), baseURL: "http://another-peer"}, block)
			}

			stillHeld := tt.anotherKeepHolds && !tt.anotherKeepEnds
			require.Equal(t, !stillHeld, s.queuedKeepSlot().TryAcquire(1), "a keep frees its slot when it ends, and leaves another keep's slot alone")

			if tt.storeFails {
				require.Equal(t, int32(len(queuedSubtreeFileTypes)), setDAHCalls.Load(), "a subtree the peer lists twice is kept once")
			}

			if tt.storeHoldsPastDeadline {
				require.Less(t, setDAHCalls.Load(), int32((len(block.Subtrees)-2)*len(queuedSubtreeFileTypes)), "the keep stops starting subtrees once it sees its deadline")
				require.True(t, slices.ContainsFunc(warnings.warned(), func(warning string) bool {
					return strings.Contains(warning, "stopped at its deadline")
				}), "the deadline stop is logged: %v", warnings.warned())
			}

			if tt.queueAboveCap {
				require.True(t, slices.ContainsFunc(warnings.warned(), func(warning string) bool {
					return strings.Contains(warning, "the keep counts only")
				}), "the cap is logged: %v", warnings.warned())
			}

			scheduled, _, err := deletions.ListScheduledBlobDeletions(ctx, &blockchainsql.ListFilters{Limit: 10})
			require.NoError(t, err)

			if tt.permanent {
				require.Empty(t, scheduled, "a permanent file stays permanent")

				return
			}

			require.Len(t, scheduled, len(subtreeFileTypes))

			for _, deletion := range scheduled {
				require.Equal(t, tt.wantDAH, deletion.DeleteAtHeight, "file type %s", deletion.FileType)
			}

			// The pruner at the tip before the block deletes what is due by then.
			due, err := deletions.GetPendingBlobDeletions(ctx, blockHeight-1-safetyWindow, 10)
			require.NoError(t, err)

			if tt.wantDAH == arrivalDAH {
				require.Len(t, due, len(subtreeFileTypes), "files the keep did not reach keep their arrival height")

				return
			}

			require.Empty(t, due, "the pruner must not delete a queued block's subtree files before the node reaches it")
		})
	}

	t.Run("the keep height stops at the highest height", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		s, _, _ := newProcessBlockFoundHarness(ctx, t)
		s.settings.GlobalBlockHeightRetention = retention
		s.settings.SubtreeValidation.BlockHeightRetentionAdjustment = 0
		s.settings.BlockValidation.MaxParallelForks = workers

		require.Equal(t, uint32(1000+queuedKeepMaxQueued-1+workers+retention), s.queuedKeepHeight(1000, queuedKeepMaxQueued-1), "a queue below the cap counts in full")
		require.Equal(t, uint32(1000+queuedKeepMaxQueued+workers+retention), s.queuedKeepHeight(1000, queuedKeepMaxQueued+50), "a queue past the cap counts as the cap")
		require.Equal(t, ^uint32(0)-6, s.queuedKeepHeight(^uint32(0)-20, 0))
		require.Equal(t, ^uint32(0), s.queuedKeepHeight(^uint32(0)-10, 0), "retention past the cap must not wrap")
		require.Equal(t, ^uint32(0), s.queuedKeepHeight(^uint32(0)-1, 0))
	})
}

// failingSetDAHStore fails every delete-at height change with a store error, counting them.
type failingSetDAHStore struct {
	blob.Store
	calls *atomic.Int32
}

func (f failingSetDAHStore) SetDAH(context.Context, []byte, fileformat.FileType, uint32, ...options.FileOption) error {
	f.calls.Add(1)

	return errors.NewStorageError("disk unavailable")
}

// deadlineSetDAHStore holds every delete-at height change until its context ends, counting them.
type deadlineSetDAHStore struct {
	blob.Store
	calls *atomic.Int32
}

func (d deadlineSetDAHStore) SetDAH(ctx context.Context, _ []byte, _ fileformat.FileType, _ uint32, _ ...options.FileOption) error {
	<-ctx.Done()
	d.calls.Add(1)

	return ctx.Err()
}

// panickingSetDAHStore panics in every delete-at height change.
type panickingSetDAHStore struct {
	blob.Store
}

func (panickingSetDAHStore) SetDAH(context.Context, []byte, fileformat.FileType, uint32, ...options.FileOption) error {
	panic("store bug")
}

// failingBestHeightClient fails as many best-height reads as failures holds, then answers. It
// runs duringRead, when set, before it answers.
type failingBestHeightClient struct {
	bestHeightClient
	failures   atomic.Int32
	duringRead func()
}

func (c *failingBestHeightClient) GetBestHeightAndTime(ctx context.Context) (uint32, uint32, error) {
	if c.duringRead != nil {
		c.duringRead()
	}

	if c.failures.Add(-1) >= 0 {
		return 0, 0, errors.NewServiceError("best height unavailable")
	}

	return c.bestHeightClient.GetBestHeightAndTime(ctx)
}
