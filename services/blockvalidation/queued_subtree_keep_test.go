package blockvalidation

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// TestQueuedBlockKeepsItsSubtreeFiles pins that a node far behind keeps a queued block's subtree
// files until it validates that block, whether they landed before or after the block was queued,
// and whatever height the peer claimed for the block.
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

	for _, tt := range []struct {
		name string
		// claimedHeight is the height in the fetched block's body, the peer's claim.
		claimedHeight uint32
		// storedAfterQueue writes the subtree files after the block is queued, as a subtree whose
		// validation finishes after its block arrives does; another block's validation ends then.
		storedAfterQueue bool
		// leftQueue takes the block off the queue before the files land.
		leftQueue bool
		// bestHeightFails fails the first best-height read; no other block's validation ends.
		bestHeightFails bool
		permanent       bool
		wantDAH         uint32
	}{
		{name: "files stored before the block is queued", claimedHeight: blockHeight, wantDAH: reachDAH},
		{name: "files stored after the block is queued", claimedHeight: blockHeight, storedAfterQueue: true, wantDAH: reachDAH},
		{name: "a failed best-height read is tried again", claimedHeight: blockHeight, bestHeightFails: true, wantDAH: reachDAH},
		{name: "a block that left the queue keeps nothing more", claimedHeight: blockHeight, storedAfterQueue: true, leftQueue: true, wantDAH: arrivalDAH},
		{name: "a claimed height of 0 is not trusted", claimedHeight: 0, wantDAH: reachDAH},
		{name: "a claimed height below the true one is not trusted", claimedHeight: 1, wantDAH: reachDAH},
		{name: "a claimed height past what the queue can hold is not trusted", claimedHeight: 1_000_000, wantDAH: reachDAH},
		{name: "a permanent file stays permanent", claimedHeight: blockHeight, permanent: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			s, _, block := newProcessBlockFoundHarness(ctx, t)
			s.settings.GlobalBlockHeightRetention = retention
			s.settings.SubtreeValidation.BlockHeightRetentionAdjustment = 0
			s.settings.BlockValidation.MaxParallelForks = workers

			chain := &failingBestHeightClient{bestHeightClient: bestHeightClient{ClientI: s.blockchainClient, height: tip}}
			if tt.bestHeightFails {
				chain.failures.Store(1)
			}

			s.blockchainClient = chain

			fileStore, deletions := realSubtreeStore(t, s.logger, s.settings)
			s.subtreeStore = fileStore

			subtreeHash := chainhash.HashH([]byte("block 417's subtree"))
			block.Subtrees = []*chainhash.Hash{&subtreeHash}
			block.Height = tt.claimedHeight

			storeFiles := func() {
				for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtreeMeta, fileformat.FileTypeSubtree} {
					require.NoError(t, fileStore.Set(ctx, subtreeHash[:], fileType, []byte("subtree file"), options.WithDeleteAt(arrivalDAH)))

					if tt.permanent {
						require.NoError(t, fileStore.SetDAH(ctx, subtreeHash[:], fileType, 0))
					}
				}
			}

			for height := tip + 1; height < blockHeight; height++ {
				ahead := chainhash.HashH([]byte{byte(height), byte(height >> 8)})
				s.blockPriorityQueue.Add(processBlockFound{hash: &ahead, baseURL: waitTestPeer}, PriorityChainExtending, height)
			}

			if !tt.storedAfterQueue {
				storeFiles()
			}

			s.queueFetchedBlock(ctx, processBlockFound{hash: block.Hash(), baseURL: waitTestPeer}, block)
			require.True(t, s.blockPriorityQueue.Contains(*block.Hash()), "setup: the block must be queued")

			if tt.storedAfterQueue {
				if tt.leftQueue {
					s.blockPriorityQueue.Clear()
				}

				// The queue-time keep's own pass may still run; let it end before the files land.
				require.Eventually(t, s.queuedKeeps.idle, 10*time.Second, 10*time.Millisecond)

				storeFiles()

				otherBlock := chainhash.HashH([]byte("a block validated meanwhile"))
				s.settleValidatedBlock(s.blockchainClient, &otherBlock, nil)
			}

			if tt.storedAfterQueue || tt.bestHeightFails {
				// The retry runs in the background; it is done once it has nothing left to keep.
				require.Eventually(t, func() bool {
					return len(s.queuedKeeps.snapshot()) == 0 && s.queuedKeeps.idle()
				}, 10*time.Second, 10*time.Millisecond)
			}

			scheduled, _, err := deletions.ListScheduledBlobDeletions(ctx, &blockchainsql.ListFilters{Limit: 10})
			require.NoError(t, err)

			if tt.permanent {
				require.Empty(t, scheduled, "a permanent file stays permanent")

				return
			}

			require.Len(t, scheduled, 2)

			for _, deletion := range scheduled {
				require.Equal(t, tt.wantDAH, deletion.DeleteAtHeight, "file type %s", deletion.FileType)
			}

			// The pruner at the tip before the block deletes what is due by then.
			due, err := deletions.GetPendingBlobDeletions(ctx, blockHeight-1-safetyWindow, 10)
			require.NoError(t, err)

			if tt.wantDAH == arrivalDAH {
				require.Len(t, due, 2, "files of a block that left the queue keep their arrival height")

				return
			}

			require.Empty(t, due, "the pruner must not delete a queued block's subtree files before the node reaches it")
		})
	}
}

// TestQueuedSubtreeKeepsBookkeeping pins the orders the keeps race with: a block queued again
// while a pass or an older keep holds its old entry, and a pass asked for while one is running.
func TestQueuedSubtreeKeepsBookkeeping(t *testing.T) {
	blockHash := chainhash.HashH([]byte("a queued block"))
	subtreeHash := chainhash.HashH([]byte("its subtree"))
	older := queuedSubtreeKeep{dah: 431, subtrees: []chainhash.Hash{subtreeHash}, gen: 1}
	newer := queuedSubtreeKeep{subtrees: []chainhash.Hash{subtreeHash}, gen: 2}

	t.Run("the queue numbers each new entry and only new entries", func(t *testing.T) {
		queue := NewBlockPriorityQueue(ulogger.TestLogger{})

		first := queue.Add(processBlockFound{hash: &blockHash, baseURL: waitTestPeer}, PriorityChainExtending, 417)
		require.NotZero(t, first)
		require.Zero(t, queue.Add(processBlockFound{hash: &blockHash, baseURL: waitTestPeer}, PriorityChainExtending, 417), "another announcer only adds a source")

		_, taken := queue.takeIfPresent(&blockHash)
		require.True(t, taken)
		require.Greater(t, queue.Add(processBlockFound{hash: &blockHash, baseURL: waitTestPeer}, PriorityChainExtending, 417), first, "queued again after a take is a new, later entry")
	})

	t.Run("an older queueing that records late leaves the newer entry alone", func(t *testing.T) {
		var keeps queuedSubtreeKeeps

		require.True(t, keeps.record(blockHash, newer))
		require.False(t, keeps.record(blockHash, older))
		require.Equal(t, newer, keeps.snapshot()[blockHash])
	})

	t.Run("a pass that read an old entry leaves a newer one alone", func(t *testing.T) {
		var keeps queuedSubtreeKeeps

		require.True(t, keeps.record(blockHash, older))
		require.True(t, keeps.record(blockHash, newer))

		keeps.update(blockHash, queuedSubtreeKeep{gen: older.gen})
		require.Contains(t, keeps.snapshot(), blockHash, "forgetting the old entry must not drop the new one")

		keeps.update(blockHash, older)
		require.Equal(t, newer, keeps.snapshot()[blockHash], "updating the old entry must not overwrite the new one")
	})

	t.Run("a pass that finds the block gone leaves its newer entry alone", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		s, _, _ := newProcessBlockFoundHarness(ctx, t)

		require.True(t, s.queuedKeeps.record(blockHash, older))
		require.True(t, s.queuedKeeps.record(blockHash, newer))

		require.False(t, s.isBlockInFlight(&blockHash), "setup: the pass must see the block as gone")
		s.retryQueuedKeep(ctx, blockHash, older)
		require.Equal(t, newer, s.queuedKeeps.snapshot()[blockHash])
	})

	t.Run("an older queue-time keep leaves a newer entry alone", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		s, _, _ := newProcessBlockFoundHarness(ctx, t)
		s.subtreeStore = memory.New()

		require.True(t, s.queuedKeeps.record(blockHash, older))
		require.True(t, s.queuedKeeps.record(blockHash, newer))

		s.keepQueuedSubtrees(ctx, &blockHash, older)
		require.Equal(t, newer, s.queuedKeeps.snapshot()[blockHash], "the older keep must not replace the newer entry")
	})

	t.Run("a pass asked for while one runs runs once more", func(t *testing.T) {
		var keeps queuedSubtreeKeeps

		require.True(t, keeps.requestPass(), "the first request starts a pass")
		require.True(t, keeps.nextPass())
		require.False(t, keeps.requestPass(), "a request while it runs starts nothing new")
		require.True(t, keeps.nextPass(), "the running pass goes round again for it")
		require.False(t, keeps.nextPass())
		require.True(t, keeps.idle())
	})
}

// failingBestHeightClient fails as many best-height reads as failures holds, then answers.
type failingBestHeightClient struct {
	bestHeightClient
	failures atomic.Int32
}

func (c *failingBestHeightClient) GetBestHeightAndTime(ctx context.Context) (uint32, uint32, error) {
	if c.failures.Add(-1) >= 0 {
		return 0, 0, errors.NewServiceError("best height unavailable")
	}

	return c.bestHeightClient.GetBestHeightAndTime(ctx)
}
