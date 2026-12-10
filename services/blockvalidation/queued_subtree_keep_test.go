package blockvalidation

import (
	"context"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/stretchr/testify/require"
)

// TestQueuedBlockKeepsItsSubtreeFiles pins that a node far behind keeps a queued block's subtree
// files until it validates that block, whether they landed before or after the block was queued,
// and that a peer's claimed height cannot keep them past what the queue can hold.
func TestQueuedBlockKeepsItsSubtreeFiles(t *testing.T) {
	const (
		// The incident: the node's tip was 396 when block 417's subtree arrived, so the subtree
		// was stamped 396 + 10, and the pruner deleted it at tip 416, 10 blocks later.
		tip          = uint32(396)
		blockHeight  = uint32(417)
		retention    = uint32(10)
		safetyWindow = uint32(10)
		arrivalDAH   = tip + retention
		keptDAH      = blockHeight + retention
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
		permanent bool
		wantDAH   uint32
	}{
		{name: "files stored before the block is queued", claimedHeight: blockHeight, wantDAH: keptDAH},
		{name: "files stored after the block is queued", claimedHeight: blockHeight, storedAfterQueue: true, wantDAH: keptDAH},
		{name: "a block that left the queue keeps nothing more", claimedHeight: blockHeight, storedAfterQueue: true, leftQueue: true, wantDAH: arrivalDAH},
		{name: "a claimed height of 0 counts from what the queue can hold", claimedHeight: 0, wantDAH: reachDAH},
		{name: "a claimed height past what the queue can hold is held to it", claimedHeight: 1_000_000, wantDAH: reachDAH},
		{name: "a permanent file stays permanent", claimedHeight: blockHeight, permanent: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			s, _, block := newProcessBlockFoundHarness(ctx, t)
			s.settings.GlobalBlockHeightRetention = retention
			s.settings.SubtreeValidation.BlockHeightRetentionAdjustment = 0
			s.settings.BlockValidation.MaxParallelForks = workers
			s.blockchainClient = bestHeightClient{ClientI: s.blockchainClient, height: tip}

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

				storeFiles()

				otherBlock := chainhash.HashH([]byte("a block validated meanwhile"))
				s.settleValidatedBlock(s.blockchainClient, &otherBlock, nil)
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
