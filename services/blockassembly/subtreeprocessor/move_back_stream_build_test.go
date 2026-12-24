package subtreeprocessor

import (
	"context"
	"fmt"
	"net/url"
	"runtime"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// splitRuns cuts nodes into runs at the given positions.
func splitRuns(nodes []subtreepkg.Node, cuts ...int) [][]subtreepkg.Node {
	var runs [][]subtreepkg.Node

	prev := 0

	for _, cut := range cuts {
		runs = append(runs, nodes[prev:cut])
		prev = cut
	}

	return append(runs, nodes[prev:])
}

func requireSameSubtrees(t *testing.T, want, got *SubtreeProcessor) {
	t.Helper()

	require.Len(t, got.chainedSubtrees, len(want.chainedSubtrees))

	for i := range want.chainedSubtrees {
		require.Equal(t, want.chainedSubtrees[i].Nodes, got.chainedSubtrees[i].Nodes, "chained subtree %d", i)
		require.Equal(t, want.chainedSubtrees[i].RootHash(), got.chainedSubtrees[i].RootHash(), "root of chained subtree %d", i)
	}

	require.Equal(t, want.currentSubtree.Load().Nodes, got.currentSubtree.Load().Nodes, "the open subtree")
	require.Equal(t, want.chainedSubtreeCount.Load(), got.chainedSubtreeCount.Load())
	require.Equal(t, want.chainedSubtreesTotalSize.Load(), got.chainedSubtreesTotalSize.Load())
}

// streamBuildSubtrees reads its nodes from several slices in place and must leave exactly what
// bulkBuildSubtrees leaves for the same nodes in one slice: whole subtrees, a partial one, none, and
// the edge where the open subtree fills exactly.
func TestStreamBuildSubtrees_MatchesBulkBuild(t *testing.T) {
	t.Parallel()

	// the open subtree of a new processor holds the coinbase placeholder, so it takes size-1 nodes; a
	// size of 1 is full from the start
	for _, size := range []int{1, 2, 64} {
		for _, n := range []int{0, 1, size - 2, size - 1, size, 2*size - 2, 2*size - 1, 2 * size, 5*size + 7, 6*size - 1} {
			if n < 0 {
				continue
			}

			for _, cuts := range [][]int{nil, {n / 2}, {n / 3, 2 * n / 3}, {0, n}} {
				for _, disk := range []bool{false, true} {
					// The disk map only adds the subtree index the build writes; `make test` checks it at
					// size 64 over three runs, heavy tests (`make test-heavy`, the mutant script) everywhere.
					if disk && !heavyTests() && (size != 64 || len(cuts) != 2) {
						continue
					}

					t.Run(fmt.Sprintf("size=%d/n=%d/cuts=%v/disk=%t", size, n, cuts, disk), func(t *testing.T) {
						var opts []Options
						if disk {
							opts = append(opts, WithTxMapDirs([]string{t.TempDir(), t.TempDir()}))
						}

						nodes := batchTestNodes(0, n)

						// closed when this case ends, so the disk maps of the cases before it are gone
						bulk, cleanupBulk := newAddNodesBenchProcessor(t, size, opts...)
						t.Cleanup(cleanupBulk)

						stream, cleanupStream := newAddNodesBenchProcessor(t, size, opts...)
						t.Cleanup(cleanupStream)

						if disk {
							// a failed disk map falls back to the in-memory one and leaves this nil
							require.NotNil(t, bulk.diskTxMap, "the bulk processor has a disk map")
							require.NotNil(t, stream.diskTxMap, "the stream processor has a disk map")

							setAll(bulk, nodes)
							setAll(stream, nodes)
						}

						require.NoError(t, bulk.bulkBuildSubtrees(context.Background(), nodes, size), "size %d, %d nodes", size, n)
						require.NoError(t, stream.streamBuildSubtrees(context.Background(), splitRuns(nodes, cuts...), size), "size %d, %d nodes", size, n)

						requireSameSubtrees(t, bulk, stream)

						if disk && n > size {
							require.Positive(t, requireIndexesMatchChain(t, stream))
						}
					})
				}
			}
		}
	}
}

// The move-back build must not copy every node of the new assembly into one list first. The subtrees
// are mapped off-heap, so that list shows as the heap difference between a move-back that builds it
// and one that does not.
func TestMoveBackBulkBuild_ReadsThePendingNodesInPlace(t *testing.T) {
	const (
		size    = 1024
		pending = 200_000
		lost    = 2_000
	)

	heapBytes := func(alreadyPending int) uint64 {
		stp, cleanup := newAddNodesBenchProcessor(t, size, WithMmapDir(t.TempDir()))
		defer cleanup()

		for _, node := range batchTestNodes(1_000_000, pending) {
			require.NoError(t, stp.addNode(node, &subtreepkg.TxInpoints{}, true))
		}

		block := &model.Block{Header: model.GenesisBlockHeader}
		nodes := append([]subtreepkg.Node{{Hash: subtreepkg.CoinbasePlaceholderHashValue}}, batchTestNodes(0, lost)...)

		// the lost block's first transactions are already pending: a child of one would be held behind it
		for i := 0; i < alreadyPending; i++ {
			nodes[1+i] = batchTestNodes(1_000_000+i, 1)[0]
		}

		inpoints := make([]subtreepkg.TxInpoints, len(nodes))

		chained, current := stp.chainedSubtrees, stp.currentSubtree.Load()

		var before, after runtime.MemStats

		runtime.GC()
		runtime.ReadMemStats(&before)

		_, _, err := stp.moveBackBlockBulkBuild(context.Background(), block, true, chained, current,
			[][]subtreepkg.Node{nodes}, [][]subtreepkg.TxInpoints{inpoints}, nil, nil)
		require.NoError(t, err)

		runtime.ReadMemStats(&after)

		return after.TotalAlloc - before.TotalAlloc
	}

	const nodeBytes = 48

	list := uint64(pending * nodeBytes)

	// Both builds hash and index the same subtrees, so what separates them is the list: the held path
	// has to materialise it, the in-place path does not.
	inPlace, held := heapBytes(0), heapBytes(1)

	require.Greater(t, held, inPlace+list*7/10, "a transaction already pending holds its children, which needs the whole list; none pending reads in place (%d against %d bytes)", inPlace, held)
}

// A failed build installs none of the subtrees it allocated and retires them all. A build whose
// context is already cancelled leaves the open subtree untouched; after a chunk fails mid-build the
// open subtree holds part of the list, which the caller's restore puts back.
func TestStreamBuildSubtrees_AFailedBuildRetiresWhatItBuilt(t *testing.T) {
	const size = 64

	tests := []struct {
		name string
		// setup returns the build's context
		setup         func(t *testing.T, stp *SubtreeProcessor) context.Context
		openIsTouched bool
	}{
		{
			name: "cancelled before the build",
			setup: func(*testing.T, *SubtreeProcessor) context.Context {
				ctx, cancel := context.WithCancel(context.Background())
				cancel()

				return ctx
			},
		},
		{
			// an open subtree with room for less than the build gives it fails its chunk once full,
			// after other chunks were built
			name: "a chunk fails mid-build",
			setup: func(t *testing.T, stp *SubtreeProcessor) context.Context {
				small, err := stp.newSubtree(size / 2)
				require.NoError(t, err)
				require.NoError(t, small.AddCoinbaseNode())
				stp.retireSubtrees(stp.currentSubtree.Load())
				stp.currentSubtree.Store(small)

				return context.Background()
			},
			openIsTouched: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			stp, cleanup := newAddNodesBenchProcessor(t, size, WithMmapDir(t.TempDir()))
			defer cleanup()

			ctx := tt.setup(t, stp)

			open := stp.currentSubtree.Load()
			openNodes := len(open.Nodes)
			retiredBefore := len(stp.retiredSubtrees)

			// the open subtree takes 63 nodes, then three full subtrees and one with a single node
			err := stp.streamBuildSubtrees(ctx, splitRuns(batchTestNodes(0, 4*size), size), size)
			require.Error(t, err)

			require.Empty(t, stp.chainedSubtrees)
			require.Same(t, open, stp.currentSubtree.Load())
			require.Len(t, stp.retiredSubtrees, retiredBefore+4, "every subtree it allocated is retired, to be closed")

			if tt.openIsTouched {
				require.Greater(t, len(open.Nodes), openNodes, "the open subtree took part of the list before the failure")
			} else {
				require.Len(t, open.Nodes, openNodes, "the open subtree is untouched when the build never started")
			}
		})
	}
}

// moveBackBuildBeforePR9 is moveBackBlockBulkBuild as it was before issue 2269 (PR 9), for a lost block
// none of whose transactions is pending: every node of the new assembly is copied into one list, which
// bulkBuildSubtrees then builds from.
func (stp *SubtreeProcessor) moveBackBuildBeforePR9(ctx context.Context, block []subtreepkg.Node, inpoints []subtreepkg.TxInpoints,
	previousChained []*subtreepkg.Subtree, previousCurrent *subtreepkg.Subtree, subtreeSize int) error {
	total := len(block) - 1

	for _, st := range previousChained {
		total += len(st.Nodes)
	}

	total += len(previousCurrent.Nodes)

	allNodes := make([]subtreepkg.Node, 0, total)
	flatHashes := make([]chainhash.Hash, 0, len(block)-1)
	flatInpoints := make([]*subtreepkg.TxInpoints, 0, len(block)-1)
	flatNodes := make([]subtreepkg.Node, 0, len(block)-1)

	for i := 1; i < len(block); i++ {
		flatHashes = append(flatHashes, block[i].Hash)
		flatInpoints = append(flatInpoints, &inpoints[i])
		flatNodes = append(flatNodes, block[i])
	}

	wasSet := make([]bool, len(flatHashes))
	stp.currentTxMap.(*SplitTxInpointsMap).ParallelBulkSetIfNotExists(flatHashes, flatInpoints, wasSet)

	allNodes = append(allNodes, flatNodes...)

	for _, st := range previousChained {
		for _, node := range st.Nodes {
			if !node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
				allNodes = append(allNodes, node)
			}
		}
	}

	for _, node := range previousCurrent.Nodes {
		if !node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			allNodes = append(allNodes, node)
		}
	}

	newSubtree, err := stp.newSubtree(subtreeSize)
	if err != nil {
		return err
	}

	_ = newSubtree.AddCoinbaseNode()

	stp.retireSubtrees(previousCurrent)
	stp.currentSubtree.Store(newSubtree)
	stp.retireChainedSubtrees()

	return stp.bulkBuildSubtrees(ctx, allNodes, subtreeSize)
}

// BenchmarkReorgMoveBackBuild times the move-back build three ways: before copies every node into one
// list; stream reads the nodes in place (no lost transaction pending); held is the walk for a block
// with a pending transaction, which still needs the list. B/op is the list and the block's arrays.
func BenchmarkReorgMoveBackBuild(b *testing.B) {
	// the timed region is a few milliseconds behind a processor and a pending set built per iteration,
	// which the benchmark-compare job's -short run (-benchtime=1s, three times) would repeat for minutes
	if testing.Short() {
		b.Skip("builds a processor per iteration")
	}

	const size, pending, lost = 1 << 14, 1 << 20, 1 << 16

	for _, impl := range []string{"before", "stream", "held"} {
		b.Run("impl="+impl, func(b *testing.B) {
			b.ReportAllocs()

			for i := 0; i < b.N; i++ {
				b.StopTimer()

				stp, cleanup := newAddNodesBenchProcessor(b, size, WithMmapDir(b.TempDir()))

				for _, node := range batchTestNodes(1_000_000, pending) {
					if err := stp.addNode(node, &subtreepkg.TxInpoints{}, true); err != nil {
						b.Fatal(err)
					}
				}

				nodes := append([]subtreepkg.Node{{Hash: subtreepkg.CoinbasePlaceholderHashValue}}, batchTestNodes(0, lost)...)
				if impl == "held" {
					nodes[1] = batchTestNodes(1_000_000, 1)[0]
				}

				inpoints := make([]subtreepkg.TxInpoints, len(nodes))
				chained, current := stp.chainedSubtrees, stp.currentSubtree.Load()

				b.StartTimer()

				var err error

				if impl == "before" {
					err = stp.moveBackBuildBeforePR9(context.Background(), nodes, inpoints, chained, current, size)
				} else {
					_, _, err = stp.moveBackBlockBulkBuild(context.Background(), &model.Block{Header: model.GenesisBlockHeader}, true, chained, current,
						[][]subtreepkg.Node{nodes}, [][]subtreepkg.TxInpoints{inpoints}, nil, nil)
				}

				b.StopTimer()

				if err != nil {
					b.Fatal(err)
				}

				cleanup()
			}
		})
	}
}

// A transaction the tx era keeps out must be left out of the held walk's nodes at the same positions
// as its arrays, or a kept-out one enters the template and a kept one is lost. b spends a kept-out
// transaction, so it goes with its pending child; c is pending, which takes the held walk.
func TestMoveBackBulkBuild_LeavesOutWhatTheTxEraKeepsOut(t *testing.T) {
	stp := newTestSubtreeProcessorForDequeueStaleness(t, context.Background())
	stp.SetTxEra(150)

	blockchainClient := &blockchain.Mock{}
	blockchainClient.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	stp.blockchainClient = blockchainClient

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	require.NoError(t, err)
	utxoStore, err := sql.New(t.Context(), ulogger.TestLogger{}, test.CreateBaseTestSettings(t), utxoStoreURL)
	require.NoError(t, err)
	stp.utxoStore = utxoStore

	keptOut := chainhash.HashH([]byte("era-kept-out-parent"))
	confirmed := chainhash.HashH([]byte("era-confirmed-parent"))
	b := chainhash.HashH([]byte("era-b-spends-kept-out"))
	a := chainhash.HashH([]byte("era-a"))
	c := chainhash.HashH([]byte("era-c-already-pending"))
	childOfB := chainhash.HashH([]byte("era-pending-child-of-b"))

	st, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, st.AddCoinbaseNode())

	for i, h := range []chainhash.Hash{b, a, c} {
		require.NoError(t, st.AddNode(h, uint64(i+1), 250)) //nolint:gosec // test fees
	}

	meta := subtreepkg.NewSubtreeMeta(st)
	for idx, parent := range []chainhash.Hash{{}, keptOut, confirmed, confirmed} {
		if idx == 0 {
			continue
		}

		input := &bt.Input{PreviousTxOutIndex: 0}
		require.NoError(t, input.PreviousTxIDAdd(&parent))
		inpoints, err := subtreepkg.NewTxInpointsFromInputs([]*bt.Input{input})
		require.NoError(t, err)
		require.NoError(t, meta.SetTxInpoints(idx, inpoints))
	}

	subtreeBytes, err := st.Serialize()
	require.NoError(t, err)
	require.NoError(t, stp.subtreeStore.Set(t.Context(), st.RootHash()[:], fileformat.FileTypeSubtree, subtreeBytes))
	metaBytes, err := meta.Serialize()
	require.NoError(t, err)
	require.NoError(t, stp.subtreeStore.Set(t.Context(), st.RootHash()[:], fileformat.FileTypeSubtreeMeta, metaBytes))

	_, _ = utxoStore.Create(t.Context(), coinbaseTx, 0)
	stp.InitCurrentBlockHeader(blockHeader)

	stp.droppedMu.Lock()
	stp.recordDroppedLocked(keptOut)
	stp.droppedMu.Unlock()

	require.NoError(t, stp.AddNodesDirectly([]*utxostore.UnminedTransaction{
		{Node: &subtreepkg.Node{Hash: c, Fee: 3, SizeInBytes: 250}, TxInpoints: inpointsWithParent(confirmed)},
		{Node: &subtreepkg.Node{Hash: childOfB, Fee: 1, SizeInBytes: 250}, TxInpoints: inpointsWithParent(b)},
	}, true))

	_, _, err = stp.moveBackBlock(t.Context(), &model.Block{
		Header:     prevBlockHeader,
		Height:     150,
		Subtrees:   []*chainhash.Hash{st.RootHash()},
		CoinbaseTx: coinbaseTx,
	}, true)
	require.NoError(t, err)

	held := map[chainhash.Hash]int{}
	for _, node := range assemblyNodes(stp) {
		held[node.Hash]++
	}

	require.Equal(t, 1, held[a], "a kept transaction of the lost block is in the template once")
	require.Equal(t, 1, held[c], "the pending transaction stays, once")
	require.Zero(t, held[b], "the kept-out transaction stays out")
	require.Zero(t, held[childOfB], "its pending child goes with it")

	_, inMap := stp.currentTxMap.Get(b)
	require.False(t, inMap)
}
