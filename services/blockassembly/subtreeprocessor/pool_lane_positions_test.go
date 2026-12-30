package subtreeprocessor

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobfile "github.com/bsv-blockchain/teranode/stores/blob/file"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// At utxostore_laneMigration shadow every path that moves a transaction into or around block
// assembly's pool keeps its own lane position with it, so the lane bitmaps of the subtrees built
// from the pool hold it: the dequeue and drain paths, the re-chain after a conflict removal, a
// block moved back in a reorg, and the restart reload. At off none is kept.

// ownOnly is a positions column of own positions alone, as at shadow.
func ownOnly(own []uint64) []lane.TxPositions {
	positions := make([]lane.TxPositions, len(own))
	for i := range own {
		positions[i] = lane.TxPositions{Own: own[i]}
	}

	return positions
}

// testFileParents are the positions a test's subtree file gives a tx's count parents, told apart
// from every other tx's.
func testFileParents(hash chainhash.Hash, count int) []uint64 {
	positions := make([]uint64, 0, count)

	for i := range count {
		positions = append(positions, lane.Pack(6, uint64(binary.LittleEndian.Uint32(hash[:4]))+uint64(i)+1))
	}

	return positions
}

// encodeTestLanes is the lane positions file of st with own, giving each parent meta lists a
// position. A nil meta lists none.
func encodeTestLanes(t testing.TB, st *subtreepkg.Subtree, own []uint64, meta *subtreepkg.Meta) []byte {
	t.Helper()

	parents := make([]uint64, 0, len(st.Nodes))

	parentsOf := func(node int) int {
		if meta == nil || st.Nodes[node].Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
			return 0
		}

		return len(meta.TxInpoints[node].ParentTxHashes)
	}

	for node := range st.Nodes {
		parents = append(parents, testFileParents(st.Nodes[node].Hash, parentsOf(node))...)
	}

	data, err := lane.EncodeSubtreeLanes(st, own, parents, parentsOf)
	require.NoError(t, err)

	return data
}

// lanePoolProcessor is a subtree processor of 4-node subtrees, its UTXO store an in-memory SQLite,
// on the disk tx map or the in-memory one, at shadow or off. Start is not called, so the test
// drives it directly.
func lanePoolProcessor(t *testing.T, disk, shadow bool) (*SubtreeProcessor, utxo.Store) {
	t.Helper()

	return lanePoolProcessorWith(t, disk, shadow)
}

// lanePoolProcessorWith is lanePoolProcessor with extra processor options.
func lanePoolProcessorWith(t *testing.T, disk, shadow bool, extra ...Options) (*SubtreeProcessor, utxo.Store) {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4
	tSettings.BlockAssembly.UseDynamicSubtreeSize = false

	if shadow {
		tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	}

	utxoStoreURL, err := url.Parse("sqlitememory:///lanepool")
	require.NoError(t, err)

	utxoStore, err := sql.New(t.Context(), ulogger.TestLogger{}, tSettings, utxoStoreURL)
	require.NoError(t, err)

	newSubtreeChan := make(chan NewSubtreeRequest, 64)
	done := make(chan struct{})

	go func() {
		for {
			select {
			case req := <-newSubtreeChan:
				if req.ErrChan != nil {
					req.ErrChan <- nil
				}
			case <-done:
				return
			}
		}
	}()

	t.Cleanup(func() { close(done) })

	var opts []Options
	if disk {
		opts = append(opts, WithTxMapDirs([]string{t.TempDir(), t.TempDir()}))
	}

	opts = append(opts, extra...)

	stp, err := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, tSettings, memory.New(), nil, utxoStore, newSubtreeChan, opts...)
	require.NoError(t, err)

	if disk {
		require.NotNil(t, stp.diskTxMap, "the processor runs on the disk tx map")
	}

	return stp, utxoStore
}

func lanePoolTxHash(i int) chainhash.Hash {
	return chainhash.HashH([]byte{0x1a, 0x7e, byte(i), byte(i >> 8)})
}

func lanePoolInpoints(i int) *subtreepkg.TxInpoints {
	p := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{chainhash.HashH([]byte{0x9a, byte(i)})}, []uint32{1, 0})

	return &p
}

// lanePoolSteps are the steps whose pool keeps lane positions; only lanes keeps the parents' too.
var lanePoolSteps = []settings.LaneMigration{settings.LaneMigrationShadow, settings.LaneMigrationLanes}

// lanePoolPositions is what a caller hands stp for a tx with one parent, as lanePoolInpoints gives
// it, the parent's position only at lanes; nothing for a tx without a position.
func lanePoolPositions(stp *SubtreeProcessor, own uint64) lane.TxPositions {
	if own == 0 {
		return lane.TxPositions{}
	}

	positions := lane.TxPositions{Own: own}
	if stp.keepsParentPositions() {
		positions.Parents = []uint64{own + 1<<20}
	}

	return positions
}

// requirePoolParents checks the parents' positions the pool keeps beside each tx's own.
func requirePoolParents(t *testing.T, stp *SubtreeProcessor, want map[chainhash.Hash]uint64) {
	t.Helper()

	for hash, position := range want {
		require.Equal(t, lanePoolPositions(stp, position).Parents, stp.currentTxMap.Positions(hash).Parents, "parents of tx %s", hash)
	}
}

// requirePoolPositions checks the lane position the pool keeps for each tx.
func requirePoolPositions(t *testing.T, stp *SubtreeProcessor, want map[chainhash.Hash]uint64) {
	t.Helper()

	for hash, position := range want {
		require.True(t, stp.currentTxMap.Exists(hash), "tx %s is in the pool", hash)
		require.Equal(t, position, stp.currentTxMap.Position(hash), "tx %s", hash)
	}
}

func TestPoolKeepsLanePositionThroughConflictRemoval(t *testing.T) {
	for _, disk := range []bool{false, true} {
		for _, step := range lanePoolSteps {
			t.Run(map[bool]string{false: "in-memory map", true: "disk map"}[disk]+", "+string(step), func(t *testing.T) {
				stp, _ := lanePoolProcessor(t, disk, true)
				stp.settings.UtxoStore.LaneMigration = step

				want := make(map[chainhash.Hash]uint64)

				// two chained subtrees and a current one: coinbase plus three, four, then two
				for i := 0; i < 9; i++ {
					hash := lanePoolTxHash(i)
					position := lane.Pack(uint8(3+i%2), uint64(100+i))

					if i == 4 {
						position = 0 // a tx that reached block assembly without one
					}

					require.NoError(t, stp.addNodeAt(subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1}, lanePoolInpoints(i), lanePoolPositions(stp, position), true))
					want[hash] = position
				}

				require.Len(t, stp.chainedSubtrees, 2)

				// Removing a tx from the first chained subtree re-chains every subtree after it.
				removed := lanePoolTxHash(1)
				removedPositions := lanePoolPositions(stp, want[removed])
				require.NoError(t, stp.removeTxFromSubtrees(context.Background(), removed))

				// the store workers read a removed tx from here
				deleted, ok := stp.deletedTxs.Get(removed)
				require.True(t, ok)
				require.Equal(t, removedPositions, deleted.Positions)
				delete(want, removed)

				require.False(t, stp.currentTxMap.Exists(removed))
				requirePoolPositions(t, stp, want)
				requirePoolParents(t, stp, want)
			})
		}
	}
}

func TestPoolKeepsLanePositionThroughReload(t *testing.T) {
	for _, disk := range []bool{false, true} {
		for _, step := range lanePoolSteps {
			t.Run(map[bool]string{false: "in-memory map", true: "disk map"}[disk]+", "+string(step), func(t *testing.T) {
				stp, _ := lanePoolProcessor(t, disk, true)
				stp.settings.UtxoStore.LaneMigration = step

				want := make(map[chainhash.Hash]uint64)
				txs := make([]*utxo.UnminedTransaction, 0, 6)

				for i := 0; i < 6; i++ {
					hash := lanePoolTxHash(100 + i)
					position := lane.Pack(9, uint64(5_000+i))

					if i == 2 {
						position = 0
					}

					txs = append(txs, &utxo.UnminedTransaction{
						Node:                &subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1},
						TxInpoints:          lanePoolInpoints(i),
						LanePosition:        position,
						ParentLanePositions: lanePoolPositions(stp, position).Parents,
					})
					want[hash] = position
				}

				require.NoError(t, stp.AddNodesDirectly(txs[:4], true))

				// the reload's one-at-a-time path
				for _, tx := range txs[4:] {
					require.NoError(t, stp.AddDirectlyAt(tx.Node, tx.TxInpoints, lane.TxPositions{Own: tx.LanePosition, Parents: tx.ParentLanePositions}, true, false))
				}

				requirePoolPositions(t, stp, want)
				requirePoolParents(t, stp, want)
			})
		}
	}
}

func TestPoolKeepsLanePositionThroughBlockMovementDequeue(t *testing.T) {
	for _, disk := range []bool{false, true} {
		for _, step := range lanePoolSteps {
			t.Run(map[bool]string{false: "in-memory map", true: "disk map"}[disk]+", "+string(step), func(t *testing.T) {
				stp, _ := lanePoolProcessor(t, disk, true)
				stp.settings.UtxoStore.LaneMigration = step

				want := make(map[chainhash.Hash]uint64)

				batch := func(start int) ([]subtreepkg.Node, []*subtreepkg.TxInpoints, []uint64) {
					nodes := make([]subtreepkg.Node, 3)
					inpoints := make([]*subtreepkg.TxInpoints, 3)
					positions := make([]uint64, 3)

					for i := range nodes {
						hash := lanePoolTxHash(start + i)
						nodes[i] = subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1}
						inpoints[i] = lanePoolInpoints(start + i)
						positions[i] = lane.Pack(4, uint64(start+i+1))
						want[hash] = positions[i]
					}

					return nodes, inpoints, positions
				}

				// the sequential drain during a block movement
				withParents := func(own []uint64) []lane.TxPositions {
					out := make([]lane.TxPositions, len(own))
					for i := range own {
						out[i] = lanePoolPositions(stp, own[i])
					}

					return out
				}

				nodes, inpoints, positions := batch(200)
				require.Equal(t, Admitted, stp.queue.enqueuePositionedBatchBounded(nodes, inpoints, false, nil, withParents(positions)))
				require.NoError(t, stp.dequeueDuringBlockMovement(nil, nil, nil, true))

				// the parallel drain after a block, with one batch without positions
				nodes, inpoints, positions = batch(300)
				plainNodes, plainInpoints, _ := batch(400)

				for _, node := range plainNodes {
					want[node.Hash] = 0
				}

				_, err := stp.addDrainedBatches(context.Background(), []*TxBatch{
					{nodes: nodes, txInpoints: inpoints, positions: withParents(positions)},
					{nodes: plainNodes, txInpoints: plainInpoints},
				}, &deferredBlockDrain{})
				require.NoError(t, err)

				requirePoolPositions(t, stp, want)
				requirePoolParents(t, stp, want)
			})
		}
	}
}

// laneMoveBackBlock stores the txs as a block's one subtree, with the coinbase placeholder first,
// and returns the block and what moveBackBlockBulkBuild is handed for it.
func laneMoveBackBlock(t *testing.T, stp *SubtreeProcessor, hashes []chainhash.Hash) (*model.Block, [][]subtreepkg.Node, [][]subtreepkg.TxInpoints) {
	t.Helper()

	st, err := subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, st.AddCoinbaseNode())

	for _, hash := range hashes {
		require.NoError(t, st.AddNode(hash, 1, 1))
	}

	inpoints := make([]subtreepkg.TxInpoints, len(st.Nodes))
	for i := range hashes {
		inpoints[i+1] = *lanePoolInpoints(i)
	}

	block := &model.Block{Header: prevBlockHeader, Subtrees: []*chainhash.Hash{st.RootHash()}}

	return block, [][]subtreepkg.Node{st.Nodes}, [][]subtreepkg.TxInpoints{inpoints}
}

// createWithLanePosition creates a tx in the UTXO store with position, 0 for none.
func createWithLanePosition(t *testing.T, store utxo.Store, seed byte, position uint64) chainhash.Hash {
	t.Helper()

	parentHash := chainhash.Hash{0x7a, seed}

	tx := bt.NewTx()
	tx.Inputs = []*bt.Input{{PreviousTxOutIndex: 0, PreviousTxSatoshis: 2000, UnlockingScript: bscript.NewFromBytes([]byte{})}}
	require.NoError(t, tx.Inputs[0].PreviousTxIDAdd(&parentHash))
	require.NoError(t, tx.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000+uint64(seed)))

	opts := []utxo.CreateOption{utxo.WithCreateOnly()}
	if position != 0 {
		opts = append(opts, utxo.WithLanePosition(position))
	}

	_, _, err := store.SpendAndCreate(t.Context(), tx, 0, opts...)
	require.NoError(t, err)

	return *tx.TxIDChainHash()
}

// laneReadRecordingStore records the fields each BatchDecorate asks for.
type laneReadRecordingStore struct {
	utxo.Store
	reads [][]fields.FieldName
}

func (s *laneReadRecordingStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, fieldNames ...fields.FieldName) error {
	s.reads = append(s.reads, fieldNames)

	return s.Store.BatchDecorate(ctx, items, fieldNames...)
}

func TestPoolKeepsLanePositionThroughMoveBack(t *testing.T) {
	for _, disk := range []bool{false, true} {
		t.Run(map[bool]string{false: "in-memory map", true: "disk map"}[disk], func(t *testing.T) {
			stp, store := lanePoolProcessor(t, disk, true)

			first := createWithLanePosition(t, store, 1, lane.Pack(12, 3_000))
			second := createWithLanePosition(t, store, 2, 0)
			gone := lanePoolTxHash(500) // in no store: its record was pruned

			block, nodes, inpoints := laneMoveBackBlock(t, stp, []chainhash.Hash{first, second, gone})

			_, _, err := stp.moveBackBlockBulkBuild(context.Background(), block, true, nil, nil, nodes, inpoints, nil, nil)
			require.NoError(t, err)

			requirePoolPositions(t, stp, map[chainhash.Hash]uint64{first: lane.Pack(12, 3_000), second: 0, gone: 0})
		})
	}
}

func TestPoolKeepsNoLanePositionAtOff(t *testing.T) {
	stp, store := lanePoolProcessor(t, false, false)
	recording := &laneReadRecordingStore{Store: store}
	stp.utxoStore = recording

	first := createWithLanePosition(t, store, 3, lane.Pack(12, 4_000))

	block, nodes, inpoints := laneMoveBackBlock(t, stp, []chainhash.Hash{first})

	_, _, err := stp.moveBackBlockBulkBuild(context.Background(), block, true, nil, nil, nodes, inpoints, nil, nil)
	require.NoError(t, err)

	require.Zero(t, stp.currentTxMap.Position(first), "at off the pool keeps no position")
	require.Empty(t, recording.reads, "at off a move-back reads nothing from the UTXO store for lanes")
}

// After a block the pool is copied into the other half of the double buffer, one at a time below
// blockassembly_parallelSetIfNotExistsThreshold and in parallel above it, on our own block's path
// and a peer's. Each tx keeps its positions, on both maps; at off none is copied.
func TestPoolKeepsLanePositionThroughTheCopyAfterABlock(t *testing.T) {
	t.Parallel()

	for _, disk := range []bool{false, true} {
		for _, step := range append([]settings.LaneMigration{settings.LaneMigrationOff}, lanePoolSteps...) {
			shadow := step != settings.LaneMigrationOff
			name := map[bool]string{false: "in-memory map", true: "disk map"}[disk] + ", " + map[bool]string{true: string(step), false: "off"}[shadow]

			t.Run(name, func(t *testing.T) {
				paths := []string{"own block", "peer block remainder"}
				// the parallel copy moves whole records, and at off none holds a position
				if shadow {
					paths = append(paths, "own block, parallel", "peer block remainder, parallel")
				}

				for _, path := range paths {
					stp, _ := lanePoolProcessor(t, disk, shadow)
					if step == settings.LaneMigrationLanes {
						stp.settings.UtxoStore.LaneMigration = step
					}

					require.Greater(t, stp.settings.BlockAssembly.ParallelSetIfNotExistsThreshold, 3)

					if strings.HasSuffix(path, ", parallel") {
						stp.settings.BlockAssembly.ParallelSetIfNotExistsThreshold = 1
					}

					// the half the block found the pool in, holding three txs with positions
					var old TxInpointsMap = NewSplitTxInpointsMap(16)

					if disk {
						m, err := NewDiskTxMap(DiskTxMapOptions{BasePaths: []string{t.TempDir()}})
						require.NoError(t, err)
						t.Cleanup(func() { _ = m.Close() })

						old = m
					}

					st, err := subtreepkg.NewTreeByLeafCount(4)
					require.NoError(t, err)

					want := make(map[chainhash.Hash]uint64)

					for i := 0; i < 3; i++ {
						hash := lanePoolTxHash(600 + i)
						position := lane.Pack(11, uint64(70+i))

						require.NoError(t, st.AddNode(hash, 1, 1))
						old.SetAt(hash, lanePoolInpoints(i), lanePoolPositions(stp, position))

						want[hash] = position
						if !shadow {
							want[hash] = 0
						}
					}

					block := &model.Block{Header: prevBlockHeader}

					if strings.HasPrefix(path, "own block") {
						require.NoError(t, stp.processOwnBlockSubtreeNodes(block, st.Nodes, old, 0, nil, true))
					} else {
						require.NoError(t, stp.processRemainderTxHashes(context.Background(), []*subtreepkg.Subtree{st}, frozenEmptyHashSet(), nil, nil, old, true))
					}

					requirePoolPositions(t, stp, want)
					requirePoolParents(t, stp, want)
				}
			})
		}
	}
}

// frozenEmptyHashSet is a block's transaction set holding none of the pool's txs.
func frozenEmptyHashSet() *SortedHashSet {
	s := NewSortedHashSet(0)
	_ = s.Freeze(1)

	return s
}

// TestPoolKeepsLanePositionAcrossMapKinds: the copy between halves of the double buffer handles a
// disk map and an in-memory map of different kinds by decoding each tx and inserting it again. No
// production path pairs them today (a disk half that cannot be created leaves both halves in
// memory, and a reorg that cannot create one fails), but the copy must still keep each tx's lane
// position at shadow if one ever does.
func TestPoolKeepsLanePositionAcrossMapKinds(t *testing.T) {
	for _, toDisk := range []bool{false, true} {
		for _, step := range lanePoolSteps {
			t.Run(map[bool]string{false: "disk to in-memory", true: "in-memory to disk"}[toDisk]+", "+string(step), func(t *testing.T) {
				stp, _ := lanePoolProcessor(t, toDisk, true)
				stp.settings.UtxoStore.LaneMigration = step

				var src TxInpointsMap = NewSplitTxInpointsMap(16)

				if !toDisk {
					m, err := NewDiskTxMap(DiskTxMapOptions{BasePaths: []string{t.TempDir()}})
					require.NoError(t, err)
					t.Cleanup(func() { _ = m.Close() })

					src = m
				}

				nodes := make([]subtreepkg.Node, 0, 4)
				want := make(map[chainhash.Hash]uint64)

				for i := 0; i < 4; i++ {
					hash := lanePoolTxHash(700 + i)
					position := lane.Pack(12, uint64(300+i))

					src.SetAt(hash, lanePoolInpoints(i), lanePoolPositions(stp, position))
					nodes = append(nodes, subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1})
					want[hash] = position
				}

				wasInserted := make([]bool, len(nodes))
				require.NoError(t, stp.parallelGetAndSetIfNotExists(nodes, src, 0, 2, wasInserted))

				for i := range wasInserted {
					require.True(t, wasInserted[i])
				}

				requirePoolPositions(t, stp, want)
				requirePoolParents(t, stp, want)
			})
		}
	}
}

// overlapProbeStore records how many BatchDecorate calls run at once. The first `limit` calls
// each wait until all of them have started, so calls that never overlap show as a wait that runs
// out.
type overlapProbeStore struct {
	utxo.Store

	limit    int
	mu       sync.Mutex
	inFlight int
	maxSeen  int
	started  int
	allIn    chan struct{}
	timedOut bool
}

func (s *overlapProbeStore) BatchDecorate(ctx context.Context, unresolved []*utxo.UnresolvedMetaData, fieldsToRead ...fields.FieldName) error {
	s.mu.Lock()
	s.inFlight++
	s.maxSeen = max(s.maxSeen, s.inFlight)
	s.started++

	if s.started == s.limit {
		close(s.allIn)
	}

	waits := s.started <= s.limit
	s.mu.Unlock()

	if waits {
		select {
		case <-s.allIn:
		case <-time.After(5 * time.Second):
			s.mu.Lock()
			s.timedOut = true
			s.mu.Unlock()
		}
	}

	err := s.Store.BatchDecorate(ctx, unresolved, fieldsToRead...)

	s.mu.Lock()
	s.inFlight--
	s.mu.Unlock()

	return err
}

// TestMoveBackReadsLanePositionsInConcurrentBatches: a move-back's position reads run as
// concurrent batches, as many at once as blockassembly_moveBackBlockConcurrency and no more, and
// each batch's positions land on its own txs.
func TestMoveBackReadsLanePositionsInConcurrentBatches(t *testing.T) {
	stp, store := lanePoolProcessor(t, false, true)

	previous := moveBackStoreReadBatchSize
	moveBackStoreReadBatchSize = 1

	t.Cleanup(func() { moveBackStoreReadBatchSize = previous })

	const limit = 2

	stp.settings.BlockAssembly.MoveBackBlockConcurrency = limit

	probe := &overlapProbeStore{Store: store, limit: limit, allIn: make(chan struct{})}
	stp.utxoStore = probe

	hashes := make([]chainhash.Hash, 5)
	want := make([]uint64, 5)

	for i := range hashes {
		want[i] = lane.Pack(uint8(20+i), uint64(i+1))
		hashes[i] = createWithLanePosition(t, store, byte(30+i), want[i])
	}

	got, err := stp.lanePositionsFromUtxoStore(context.Background(), &model.Block{Header: prevBlockHeader}, hashes)
	require.NoError(t, err)
	require.Equal(t, ownOnly(want), got)
	require.False(t, probe.timedOut, "the first batches ran at the same time")
	require.Equal(t, limit, probe.maxSeen, "no more batches at once than the limit")
}

// TestTxEraFilterKeepsEachTxsLanePosition: a transaction the era filter drops from a dequeued
// batch takes its lane position with it, so each kept transaction keeps its own. Regtest: next
// height 150 shares rules with [100, 199], so a tx validated at 250 is dropped.
func TestTxEraFilterKeepsEachTxsLanePosition(t *testing.T) {
	stp := newTestSubtreeProcessorForDequeueStaleness(t, context.Background())
	stp.SetTxEra(150)

	nodes := []subtreepkg.Node{
		{Hash: chainhash.HashH([]byte("era-lane-kept-1")), Fee: 1, SizeInBytes: 1},
		{Hash: chainhash.HashH([]byte("era-lane-dropped")), Fee: 1, SizeInBytes: 1},
		{Hash: chainhash.HashH([]byte("era-lane-kept-2")), Fee: 1, SizeInBytes: 1},
	}

	batch := &TxBatch{
		nodes:            nodes,
		txInpoints:       []*subtreepkg.TxInpoints{{}, {}, {}},
		validatedHeights: []uint32{150, 250, 150},
		positions:        ownOnly([]uint64{lane.Pack(3, 1), lane.Pack(3, 2), lane.Pack(3, 3)}),
	}

	stp.filterTxEra([]*TxBatch{batch})

	require.Equal(t, []chainhash.Hash{nodes[0].Hash, nodes[2].Hash}, []chainhash.Hash{batch.nodes[0].Hash, batch.nodes[1].Hash})
	require.Len(t, batch.nodes, 2)
	require.Equal(t, ownOnly([]uint64{lane.Pack(3, 1), lane.Pack(3, 3)}), batch.positions)
}

// TestPositionsOfTheWrongLengthAreDropped: a batch whose positions column does not have one entry
// per node is queued without positions, so the drains, which read positions[i] for nodes[i], never
// index past it; its txs enter the pool without a position.
func TestPositionsOfTheWrongLengthAreDropped(t *testing.T) {
	stp, _ := lanePoolProcessor(t, false, true)

	nodes := []subtreepkg.Node{
		{Hash: lanePoolTxHash(500), Fee: 1, SizeInBytes: 1},
		{Hash: lanePoolTxHash(501), Fee: 1, SizeInBytes: 1},
	}
	inpoints := []*subtreepkg.TxInpoints{lanePoolInpoints(500), lanePoolInpoints(501)}

	require.Equal(t, Admitted, stp.AddPositionedBatchBounded(nodes, inpoints, false, nil, ownOnly([]uint64{lane.Pack(4, 1)})))
	require.NoError(t, stp.dequeueDuringBlockMovement(nil, nil, nil, true))

	requirePoolPositions(t, stp, map[chainhash.Hash]uint64{nodes[0].Hash: 0, nodes[1].Hash: 0})
}

// failingBatchStore refuses every BatchDecorate call whose batch holds failHash.
type failingBatchStore struct {
	utxo.Store
	failHash chainhash.Hash
}

func (s failingBatchStore) BatchDecorate(ctx context.Context, unresolved []*utxo.UnresolvedMetaData, fieldsToRead ...fields.FieldName) error {
	for _, item := range unresolved {
		if item.Hash == s.failHash {
			return errors.NewStorageError("batch read refused")
		}
	}

	return s.Store.BatchDecorate(ctx, unresolved, fieldsToRead...)
}

// TestMoveBackLanePositionReads: below strict lane input a move-back's position read that fails,
// a missing record or one without a position leaves that tx at 0 and never stops the reorg. Under
// strict lane input each fails the move-back, before the block's txs enter the pool.
func TestMoveBackLanePositionReads(t *testing.T) {
	previous := moveBackStoreReadBatchSize
	moveBackStoreReadBatchSize = 1

	t.Cleanup(func() { moveBackStoreReadBatchSize = previous })

	const (
		readFails = iota
		recordGone
		noPosition
		checkpointMarker
		allPositioned
	)

	cases := []struct {
		name     string
		strict   bool
		fault    int
		want     []int // the case's positions by index, -1 for 0
		wantErr  string
		refusals float64
	}{
		{name: "shadow, a batch read fails", fault: readFails, want: []int{0, -1, 2}},
		{name: "shadow, a record is gone", fault: recordGone, want: []int{0, -1, 2}},
		{name: "shadow, a record has no position", fault: noPosition, want: []int{0, -1, 2}},
		{name: "strict, every record has its position", strict: true, fault: allPositioned, want: []int{0, 1, 2}},
		{name: "strict, a batch read fails", strict: true, fault: readFails, wantErr: "could not be read"},
		{name: "strict, a record is gone", strict: true, fault: recordGone, wantErr: "could not be read"},
		{name: "strict, a record has no position", strict: true, fault: noPosition, wantErr: "has no valid lane position", refusals: 1},
		{name: "strict, a record holds the checkpoint marker", strict: true, fault: checkpointMarker, wantErr: "has no valid lane position", refusals: 1},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			stp, store := lanePoolProcessor(t, false, true)
			stp.settings.UtxoStore.SetLaneConversionFinished(c.strict)

			hashes := make([]chainhash.Hash, 3)
			positions := make([]uint64, 3)

			for i := range hashes {
				positions[i] = lane.Pack(uint8(40+i), uint64(i+1))

				switch {
				case i == 1 && c.fault == recordGone:
					hashes[i] = lanePoolTxHash(600) // in no store
				case i == 1 && c.fault == noPosition:
					hashes[i] = createWithLanePosition(t, store, byte(60+i), lane.None)
				default:
					hashes[i] = createWithLanePosition(t, store, byte(60+i), positions[i])
				}
			}

			switch c.fault {
			case readFails:
				stp.utxoStore = failingBatchStore{Store: store, failHash: hashes[1]}
			case checkpointMarker: // a create refuses the marker, so only a read can hand it back
				stp.utxoStore = &lanePositionAnsweringStore{Store: store, positions: map[chainhash.Hash]uint64{
					hashes[0]: positions[0], hashes[1]: lane.CheckpointSpender, hashes[2]: positions[2],
				}}
			}

			refusedBefore := lane.StrictRefusals(laneStrictService, lane.StrictStoreRead, lane.StrictReasonOwnMissing)
			got, err := stp.lanePositionsFromUtxoStore(context.Background(), &model.Block{Header: prevBlockHeader}, hashes)
			require.Equal(t, c.refusals, lane.StrictRefusals(laneStrictService, lane.StrictStoreRead, lane.StrictReasonOwnMissing)-refusedBefore)

			if c.wantErr != "" {
				require.ErrorContains(t, err, c.wantErr)
				require.Nil(t, got)

				// The move-back stops before any of the block's txs enters the pool.
				block, nodes, inpoints := laneMoveBackBlock(t, stp, hashes)
				_, _, err = stp.moveBackBlockBulkBuild(context.Background(), block, true, nil, nil, nodes, inpoints, nil, nil)
				require.ErrorContains(t, err, c.wantErr)

				for _, hash := range hashes {
					require.False(t, stp.currentTxMap.Exists(hash), "tx %s", hash)
				}

				return
			}

			require.NoError(t, err)

			want := make([]uint64, len(c.want))
			for i, idx := range c.want {
				if idx >= 0 {
					want[i] = positions[idx]
				}
			}

			require.Equal(t, ownOnly(want), got)
		})
	}
}

// TestDrainedPositionsKeepsEachBatchsOffset: the positions of several drained batches land at each
// batch's own offset, and a batch without positions leaves its slots 0.
func TestDrainedPositionsKeepsEachBatchsOffset(t *testing.T) {
	batches := []*TxBatch{
		{nodes: make([]subtreepkg.Node, 2), positions: ownOnly([]uint64{11, 12})},
		{nodes: make([]subtreepkg.Node, 1)},
		{nodes: make([]subtreepkg.Node, 2), positions: ownOnly([]uint64{31, 32})},
	}

	require.Equal(t, ownOnly([]uint64{11, 12, 0, 31, 32}), drainedPositions(batches, 5))
	require.Nil(t, drainedPositions([]*TxBatch{{nodes: make([]subtreepkg.Node, 3)}}, 3), "no batch with positions, no positions")
}

// A transaction a kept block set holds is dropped from a positioned hand-off with its own
// position, so each transaction left keeps its own, and the queued batch is checked up to the
// newest kept set.
func TestPositionedHandOffDropsAMinedTxWithItsPosition(t *testing.T) {
	stp, _ := newMinedSetProcessor(t, 10*time.Second)

	a, b, c := chainhash.HashH([]byte("a")), chainhash.HashH([]byte("b")), chainhash.HashH([]byte("c"))
	stp.keepMinedSet(minedSetBlock(1), frozenHashSet(t, b))

	in := batchOf(a, b, c)
	positions := []uint64{lane.Pack(1, 11), lane.Pack(1, 12), lane.Pack(1, 13)}

	require.Equal(t, Admitted, stp.AddPositionedBatchBounded(in.nodes, in.txInpoints, false, in.validatedHeights, ownOnly(positions)))

	queued := stp.queue.head.next.Load()
	require.NotNil(t, queued)
	require.Equal(t, []chainhash.Hash{a, c}, batchHashes(queued))
	require.Equal(t, ownOnly([]uint64{lane.Pack(1, 11), lane.Pack(1, 13)}), queued.positions)
	require.Equal(t, uint64(1), queued.checkedSeq)
	require.Equal(t, []uint64{lane.Pack(1, 11), lane.Pack(1, 12), lane.Pack(1, 13)}, positions, "the caller's positions are left as they were")
}

// A queued transaction a block kept after its batch arrived is dropped when placed, with its own
// position.
func TestPlacementDropsAMinedTxWithItsPosition(t *testing.T) {
	stp, _ := newMinedSetProcessor(t, 10*time.Second)

	a, b, c := chainhash.HashH([]byte("a")), chainhash.HashH([]byte("b")), chainhash.HashH([]byte("c"))
	stp.keepMinedSet(minedSetBlock(1), frozenHashSet(t, b))

	batch := batchOf(a, b, c)
	batch.positions = ownOnly([]uint64{lane.Pack(2, 21), lane.Pack(2, 22), lane.Pack(2, 23)})

	stp.filterRecentlyMined([]*TxBatch{batch}, nil)

	require.Equal(t, []chainhash.Hash{a, c}, batchHashes(batch))
	require.Equal(t, ownOnly([]uint64{lane.Pack(2, 21), lane.Pack(2, 23)}), batch.positions)
}

// startedReorg starts sc's processor and reorgs it from the lost block to the winning blocks
// through Reorg, with the fast path on or off.
func startedReorg(t *testing.T, sc *reorgScenario, fast bool) error {
	t.Helper()

	sc.stp.settings.BlockAssembly.ReorgFastPath = fast
	sc.stp.Start(t.Context())

	return sc.stp.Reorg([]*model.Block{sc.lost}, sc.forward)
}

// mineOwnBlock makes the lost block this node's own: its transactions are pending, with positions,
// on the block's parent, and the block then moves forward on the started processor.
func mineOwnBlock(t *testing.T, sc *reorgScenario) {
	t.Helper()

	sc.stp.InitCurrentBlockHeader(sc.genesis)

	txs := make([]scenarioTx, len(sc.lostIDs))
	batch := make([]*utxo.UnminedTransaction, len(sc.lostIDs))

	for i, id := range sc.lostIDs {
		txs[i] = sc.tx(t, id)
		batch[i] = &utxo.UnminedTransaction{Node: &txs[i].node, TxInpoints: &txs[i].inpoints, LanePosition: scenarioLanePosition(txs[i].node.Hash)}
	}

	require.NoError(t, sc.stp.AddNodesDirectly(batch, true))

	sc.stp.Start(t.Context())
	require.NoError(t, sc.stp.MoveForwardBlock(sc.lost))

	for _, id := range sc.lostIDs {
		require.False(t, sc.stp.currentTxMap.Exists(sc.hash(id)), "the block's own transactions left the pool")
	}
}

// lostSubtreesHolding returns which of the lost block's subtrees hold any of hashes.
func lostSubtreesHolding(t *testing.T, sc *reorgScenario, hashes []chainhash.Hash) []int {
	t.Helper()

	want := make(map[chainhash.Hash]struct{}, len(hashes))
	for _, hash := range hashes {
		want[hash] = struct{}{}
	}

	var out []int

	for i, root := range sc.lost.Subtrees {
		data, err := sc.blobStore.Get(t.Context(), root[:], fileformat.FileTypeSubtree)
		require.NoError(t, err)

		st, err := subtreepkg.NewSubtreeFromBytes(data)
		require.NoError(t, err)

		if slices.ContainsFunc(st.Nodes, func(node subtreepkg.Node) bool {
			_, ok := want[node.Hash]

			return ok
		}) {
			out = append(out, i)
		}
	}

	return out
}

// requireBitmapsHoldThePool requires each chained subtree's lane bitmaps to hold exactly the
// positions the pool keeps for its txs.
func requireBitmapsHoldThePool(t *testing.T, sc *reorgScenario) {
	t.Helper()

	require.NotEmpty(t, sc.stp.chainedSubtrees)

	for _, st := range sc.stp.chainedSubtrees {
		var want []uint64

		for _, node := range st.Nodes {
			if !node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
				want = append(want, sc.stp.currentTxMap.Position(node.Hash))
			}
		}

		require.ElementsMatch(t, want, sc.laneKeeper.positions(t, *st.RootHash()), "lane bitmaps of subtree %s", st.RootHash())
	}
}

func reorgFilesScenarioConfig(step settings.LaneMigration) reorgScenarioConfig {
	return reorgScenarioConfig{seed: 7, pending: 40, lost: 40, pendingInWinners: 0.25, winnerOnly: 8, subtreeSize: 8, laneStep: step}
}

// At utxostore_laneMigration lanes a reorg returns each of the lost block's transactions to the pool
// with the position its subtree's file holds, and reads neither parents nor positions from the UTXO
// store for them. Below lanes it reads both.
func TestReorgReturnsEachTxWithTheParentsAndPositionOfItsSubtreeFiles(t *testing.T) {
	const lanes, shadow = settings.LaneMigrationLanes, settings.LaneMigrationShadow

	// half the lost block is in the winners and sits first, so effective D1 is in later subtrees only
	laterSubtrees := func(cfg *reorgScenarioConfig) { cfg.lostInWinners, cfg.lostSharedFirst = 0.5, true }

	for _, tc := range []struct {
		name      string
		step      settings.LaneMigration
		fast      bool
		ownBlock  bool
		refuseOne bool // one tx in the middle of the block has a parent already kept out
		toCheck   bool // the lost block's subtrees are stored only as FileTypeSubtreeToCheck
		tweak     func(cfg *reorgScenarioConfig)
	}{
		{name: "slow path, a peer's block", step: lanes},
		{name: "slow path, the lost block's subtrees stored only as to-check", step: lanes, toCheck: true},
		{name: "slow path, our own block", step: lanes, ownBlock: true},
		{name: "fast path, a peer's block", step: lanes, fast: true, tweak: laterSubtrees},
		{name: "fast path, our own block", step: lanes, fast: true, ownBlock: true, tweak: laterSubtrees},
		{name: "slow path, a tx in the middle of the block refused", step: lanes, refuseOne: true},
		{name: "slow path, txs already pending", step: lanes, tweak: func(cfg *reorgScenarioConfig) { cfg.lostAlsoPending = 4 }},
		{name: "below lanes, slow path", step: shadow},
		{name: "below lanes, fast path", step: shadow, fast: true, tweak: laterSubtrees},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := reorgFilesScenarioConfig(tc.step)
			if tc.tweak != nil {
				tc.tweak(&cfg)
			}

			sc := newReorgScenario(t, cfg)

			if tc.toCheck {
				for _, root := range sc.lost.Subtrees {
					data, err := sc.blobStore.Get(t.Context(), root[:], fileformat.FileTypeSubtree)
					require.NoError(t, err)
					require.NoError(t, sc.blobStore.Set(t.Context(), root[:], fileformat.FileTypeSubtreeToCheck, data))
					require.NoError(t, sc.blobStore.Del(t.Context(), root[:], fileformat.FileTypeSubtree))
				}
			}

			// the pool keeps the position it has for a tx already pending
			pending := sc.hashSet(sc.pendingIDs)

			var lost, returned []chainhash.Hash

			parentCounts := make(map[chainhash.Hash]int)

			for _, id := range sc.lostIDs {
				lost = append(lost, sc.hash(id))

				if id.kind() == kindRawD1 {
					returned = append(returned, sc.hash(id))
					parentCounts[sc.hash(id)] = len(sc.tx(t, id).inpoints.ParentTxHashes)
				}
			}

			alsoPending := 0

			for _, hash := range returned {
				if _, ok := pending[hash]; ok {
					alsoPending++
				}
			}

			require.Equal(t, cfg.lostAlsoPending, alsoPending, "returned txs that are already pending")

			var refused chainhash.Hash

			if tc.refuseOne {
				middle := len(sc.lostIDs) / 2
				refused = sc.hash(sc.lostIDs[middle])

				sc.stp.droppedMu.Lock()
				sc.stp.recordDroppedLocked(sc.tx(t, sc.lostIDs[middle]).inpoints.ParentTxHashes[0])
				sc.stp.droppedMu.Unlock()
			}

			if tc.ownBlock {
				mineOwnBlock(t, sc)
			}

			watch := watchFastPath(sc.stp)
			sc.reads.forget()

			sc.stp.settings.BlockAssembly.ReorgFastPath = tc.fast
			if !tc.ownBlock {
				sc.stp.Start(t.Context())
			}

			require.NoError(t, sc.stp.Reorg([]*model.Block{sc.lost}, sc.forward))

			// the processor answers this after the fast path's deferred drain
			require.NotEmpty(t, sc.stp.GetTransactionHashes(t.Context()))

			if tc.fast {
				require.Equal(t, fastPathCounts{applied: 1, declined: map[string]float64{}}, watch.counts(), "the fast path applied")

				holding := lostSubtreesHolding(t, sc, returned)
				require.NotEmpty(t, holding)
				require.NotContains(t, holding, 0, "effective D1 is in later subtrees only")
			}

			distinct := make(map[uint64]struct{})

			for _, hash := range returned {
				if tc.refuseOne && hash == refused {
					require.False(t, sc.stp.currentTxMap.Exists(hash), "the refused tx %s", hash)

					continue
				}

				want := sc.filePositions[hash]
				if _, ok := pending[hash]; ok || tc.step == shadow {
					want = scenarioLanePosition(hash)
				}

				require.True(t, sc.stp.currentTxMap.Exists(hash), "tx %s is back in the pool", hash)
				require.Equal(t, want, sc.stp.currentTxMap.Position(hash), "tx %s", hash)

				// only a tx put back from the subtree files has its parents' positions here
				var wantParents []uint64
				if _, ok := pending[hash]; !ok && tc.step == lanes {
					wantParents = testFileParents(hash, parentCounts[hash])
				}

				require.Equal(t, wantParents, sc.stp.currentTxMap.Positions(hash).Parents, "the parents of tx %s", hash)

				distinct[want] = struct{}{}
			}

			if tc.step == lanes {
				wantDistinct := len(returned)
				if tc.refuseOne {
					wantDistinct--
				}

				require.Len(t, distinct, wantDistinct, "a shift of one tx would show")
			}

			requireBitmapsHoldThePool(t, sc)

			for _, field := range []fields.FieldName{fields.TxInpoints, fields.LanePosition} {
				if tc.step == lanes {
					require.Empty(t, sc.reads.readOf(field, lost), "%s reads of the lost block's txs", field)
				} else {
					require.NotEmpty(t, sc.reads.readOf(field, lost), "below lanes %s is read from the store", field)
				}
			}
		})
	}
}

// At lanes a moved-back tx takes the position at its own place in the files, and positions that do
// not match the txs one for one fail the move-back rather than shift onto other txs.
func TestMovedBackLanePositionsMatchTheTxsOneForOne(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	stp := &SubtreeProcessor{settings: tSettings}

	block := &model.Block{Header: &model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}}
	at := func(own uint64) lane.TxPositions { return lane.TxPositions{Own: own, Parents: []uint64{own + 100}} }
	files := func() [][]lane.TxPositions {
		return [][]lane.TxPositions{{{}, at(11), at(12)}, {at(13), at(14)}} // the first is the coinbase's
	}
	dropped := map[int]struct{}{1: {}} // the tx at 12

	read := files()
	got, err := stp.movedBackLanePositions(t.Context(), block, make([]chainhash.Hash, 3), read, dropped)
	require.NoError(t, err)
	require.Equal(t, []lane.TxPositions{at(11), at(13), at(14)}, got)
	require.Equal(t, make([][]lane.TxPositions, 2), read, "the files' slices are released once copied")

	for _, txs := range []int{2, 4} {
		_, err = stp.movedBackLanePositions(t.Context(), block, make([]chainhash.Hash, txs), files(), dropped)
		require.ErrorContains(t, err, "lane positions for")
	}
}

// At lanes the pending txs that spent the lost block's coinbase are saved, and on the return to
// that block restored with the positions their live record holds: the one read lanes still makes.
// A record with no copy of its parents' positions fails the reorg.
func TestReorgBackToABlockReadsItsRestoredCoinbaseSpendersFromTheStore(t *testing.T) {
	for _, hasCopy := range []bool{true, false} {
		t.Run(fmt.Sprintf("records with a copy %t", hasCopy), func(t *testing.T) {
			cfg := reorgFilesScenarioConfig(settings.LaneMigrationLanes)
			cfg.coinbaseChildren = 2

			sc := newReorgScenario(t, cfg)

			copies := make(map[chainhash.Hash][]uint64)
			spenders := make([]chainhash.Hash, len(sc.cbChildTxs))

			for i, tx := range sc.cbChildTxs {
				spenders[i] = *tx.TxIDChainHash()
				copies[spenders[i]] = []uint64{lane.Pack(6, uint64(i+1))}
			}

			require.NoError(t, startedReorg(t, sc, false))

			for _, hash := range spenders {
				require.False(t, sc.stp.currentTxMap.Exists(hash), "spender %s left with the coinbase", hash)
			}

			back := slices.Clone(sc.forward)
			slices.Reverse(back)
			sc.reads.forget()

			if hasCopy {
				sc.reads.parentCopies = copies
			}

			err := sc.stp.Reorg(back, []*model.Block{sc.lost})
			if !hasCopy {
				require.ErrorContains(t, err, "no valid lane position for each of its parents")

				return
			}

			require.NoError(t, err)
			require.NotEmpty(t, sc.stp.GetTransactionHashes(t.Context()))

			require.ElementsMatch(t, spenders, sc.reads.readOf(fields.LanePosition, spenders))
			require.ElementsMatch(t, spenders, sc.reads.readOf(fields.ParentLanePositions, spenders))

			for _, hash := range spenders {
				require.Equal(t, lane.TxPositions{Own: scenarioLanePosition(hash), Parents: copies[hash]}, sc.stp.currentTxMap.Positions(hash), "spender %s", hash)
			}
		})
	}
}

// reorgFileFailureCounts reads teranode_lane_reorg_file_failures_total, keyed "file/reason".
func reorgFileFailureCounts(t *testing.T) map[string]float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	counts := make(map[string]float64)

	for _, family := range families {
		if family.GetName() != "teranode_lane_reorg_file_failures_total" {
			continue
		}

		for _, m := range family.GetMetric() {
			labels := make(map[string]string, 2)
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			counts[labels["file"]+"/"+labels["reason"]] = m.GetCounter().GetValue()
		}
	}

	return counts
}

// faultyReadStore fails the open of one file, or with breakAfter the read part way through it.
type faultyReadStore struct {
	blob.Store

	key        chainhash.Hash
	fileType   fileformat.FileType
	breakAfter int
}

func (s faultyReadStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	if fileType != s.fileType || chainhash.Hash(key) != s.key {
		return s.Store.GetIoReader(ctx, key, fileType, opts...)
	}

	if s.breakAfter == 0 {
		return nil, errors.NewStorageError("open refused for the test")
	}

	data, err := s.Store.Get(ctx, key, fileType, opts...)
	if err != nil {
		return nil, err
	}

	return io.NopCloser(io.MultiReader(bytes.NewReader(data[:s.breakAfter]), iotest.ErrReader(errors.NewStorageError("read broken for the test")))), nil
}

// At lanes a positions or meta file that is missing, unreadable or damaged fails the reorg and is
// counted by reason, and nothing is read from the UTXO store in its place. The fast path declines
// on it first, so the file is counted twice.
func TestReorgFailsOnAFaultySubtreeFileWithoutReadingTheStore(t *testing.T) {
	positionsType, metaType := fileformat.FileTypeSubtreeLanePositions, fileformat.FileTypeSubtreeMeta

	replace := func(t *testing.T, sc *reorgScenario, fileType fileformat.FileType, data []byte) {
		t.Helper()

		require.NoError(t, sc.blobStore.Set(t.Context(), sc.lost.Subtrees[1][:], fileType, data, options.WithAllowOverwrite(true)))
	}

	stored := func(t *testing.T, sc *reorgScenario, subtree int, fileType fileformat.FileType) []byte {
		t.Helper()

		data, err := sc.blobStore.Get(t.Context(), sc.lost.Subtrees[subtree][:], fileType)
		require.NoError(t, err)

		return slices.Clone(data)
	}

	faults := []struct {
		name   string
		reason string
		apply  func(t *testing.T, sc *reorgScenario, fileType fileformat.FileType)
	}{
		{"missing", lane.ReorgFileMissing, func(t *testing.T, sc *reorgScenario, fileType fileformat.FileType) {
			require.NoError(t, sc.blobStore.Del(t.Context(), sc.lost.Subtrees[1][:], fileType))
		}},
		{"damaged", lane.ReorgFileDamaged, func(t *testing.T, sc *reorgScenario, fileType fileformat.FileType) {
			data := stored(t, sc, 1, fileType)

			if fileType == metaType {
				// the meta has no checksum, so it is cut short rather than changed
				replace(t, sc, fileType, data[:len(data)-5])

				return
			}

			data[len(data)/2] ^= 0x01
			replace(t, sc, fileType, data)
		}},
		{"another subtree's file", lane.ReorgFileDamaged, func(t *testing.T, sc *reorgScenario, fileType fileformat.FileType) {
			replace(t, sc, fileType, stored(t, sc, 2, fileType))
		}},
		{"open refused", lane.ReorgFileReadFailed, func(t *testing.T, sc *reorgScenario, fileType fileformat.FileType) {
			sc.stp.subtreeStore = faultyReadStore{Store: sc.stp.subtreeStore, key: *sc.lost.Subtrees[1], fileType: fileType}
		}},
		{"read broken part way", lane.ReorgFileReadFailed, func(t *testing.T, sc *reorgScenario, fileType fileformat.FileType) {
			sc.stp.subtreeStore = faultyReadStore{Store: sc.stp.subtreeStore, key: *sc.lost.Subtrees[1], fileType: fileType, breakAfter: 40}
		}},
	}

	for _, file := range []struct {
		name     string
		fileType fileformat.FileType
	}{{lane.ReorgFilePositions, positionsType}, {lane.ReorgFileMeta, metaType}} {
		for _, fault := range faults {
			for _, fast := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, %s, fast path %t", file.name, fault.name, fast), func(t *testing.T) {
					sc := newReorgScenario(t, reorgFilesScenarioConfig(settings.LaneMigrationLanes))
					require.Greater(t, len(sc.lost.Subtrees), 2)

					fault.apply(t, sc, file.fileType)

					watch := watchFastPath(sc.stp)
					before := reorgFileFailureCounts(t)

					require.Error(t, startedReorg(t, sc, fast))

					want := 1.0
					if fast {
						want = 2
						require.Equal(t, []string{"read_failed"}, watch.counts().declinedSince(fastPathCounts{}))
					}

					after := reorgFileFailureCounts(t)
					for key, value := range after {
						after[key] = value - before[key]
						if after[key] == 0 {
							delete(after, key)
						}
					}

					require.Equal(t, map[string]float64{file.name + "/" + fault.reason: want}, after)

					lost := sc.hashes(sc.lostIDs)
					require.Empty(t, sc.reads.readOf(fields.TxInpoints, lost))
					require.Empty(t, sc.reads.readOf(fields.LanePosition, lost))
				})
			}
		}
	}
}

// A blob with a bad header is damaged and a store fault is read_failed, never missing, and a
// failure is counted only while the reorg's context is live.
func TestReorgFileFailureReasonAndCount(t *testing.T) {
	dir := t.TempDir()
	storeURL, err := url.Parse("file://" + dir)
	require.NoError(t, err)

	store, err := blobfile.New(ulogger.TestLogger{}, storeURL)
	require.NoError(t, err)

	key := chainhash.Hash{1}
	fileType := fileformat.FileTypeSubtreeLanePositions
	require.NoError(t, store.Set(t.Context(), key[:], fileType, []byte("positions")))

	paths, err := filepath.Glob(filepath.Join(dir, "*."+fileType.String()))
	require.NoError(t, err)
	require.Len(t, paths, 1)
	require.NoError(t, os.Truncate(paths[0], 4))

	_, cutHeader := store.GetIoReader(t.Context(), key[:], fileType)
	require.ErrorIs(t, cutHeader, errors.ErrStorageError)

	for _, c := range []struct {
		name   string
		err    error
		reason string
	}{
		{"not found", errors.NewNotFoundError("no file"), lane.ReorgFileMissing},
		{"storage error wrapping not found", errors.NewStorageError("open failed", errors.ErrNotFound), lane.ReorgFileReadFailed},
		{"storage error", errors.NewStorageError("open failed"), lane.ReorgFileReadFailed},
		{"file store header cut short", cutHeader, lane.ReorgFileDamaged},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.reason, reorgFileOpenFailure(c.err))
		})
	}

	t.Run("counted only while the context is live", func(t *testing.T) {
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		stp := &SubtreeProcessor{settings: tSettings, logger: ulogger.TestLogger{}}
		block := &model.Block{Header: &model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}}

		cancelled, cancel := context.WithCancel(t.Context())
		cancel()

		want := reorgFileFailureCounts(t)

		stp.reorgFileFailed(cancelled, block, &key, lane.ReorgFilePositions, lane.ReorgFileDamaged, cutHeader)
		require.Equal(t, want, reorgFileFailureCounts(t), "cancelled context")

		want[lane.ReorgFilePositions+"/"+lane.ReorgFileDamaged]++

		stp.reorgFileFailed(t.Context(), block, &key, lane.ReorgFilePositions, lane.ReorgFileDamaged, cutHeader)
		require.Equal(t, want, reorgFileFailureCounts(t), "live context")
	})
}
