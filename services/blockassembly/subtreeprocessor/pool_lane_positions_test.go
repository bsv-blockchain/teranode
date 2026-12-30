package subtreeprocessor

import (
	"context"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// At utxostore_laneMigration shadow every path that moves a transaction into or around block
// assembly's pool keeps its own lane position with it, so the lane bitmaps of the subtrees built
// from the pool hold it: the dequeue and drain paths, the re-chain after a conflict removal, a
// block moved back in a reorg, and the restart reload. At off none is kept.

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
		t.Run(map[bool]string{false: "in-memory map", true: "disk map"}[disk], func(t *testing.T) {
			stp, _ := lanePoolProcessor(t, disk, true)

			want := make(map[chainhash.Hash]uint64)

			// two chained subtrees and a current one: coinbase plus three, four, then two
			for i := 0; i < 9; i++ {
				hash := lanePoolTxHash(i)
				position := lane.Pack(uint8(3+i%2), uint64(100+i))

				if i == 4 {
					position = 0 // a tx that reached block assembly without one
				}

				require.NoError(t, stp.addNodeAt(subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1}, lanePoolInpoints(i), position, true))
				want[hash] = position
			}

			require.Len(t, stp.chainedSubtrees, 2)

			// Removing a tx from the first chained subtree re-chains every subtree after it.
			removed := lanePoolTxHash(1)
			require.NoError(t, stp.removeTxFromSubtrees(context.Background(), removed))
			delete(want, removed)

			require.False(t, stp.currentTxMap.Exists(removed))
			requirePoolPositions(t, stp, want)
		})
	}
}

func TestPoolKeepsLanePositionThroughReload(t *testing.T) {
	for _, disk := range []bool{false, true} {
		t.Run(map[bool]string{false: "in-memory map", true: "disk map"}[disk], func(t *testing.T) {
			stp, _ := lanePoolProcessor(t, disk, true)

			want := make(map[chainhash.Hash]uint64)
			txs := make([]*utxo.UnminedTransaction, 0, 6)

			for i := 0; i < 6; i++ {
				hash := lanePoolTxHash(100 + i)
				position := lane.Pack(9, uint64(5_000+i))

				if i == 2 {
					position = 0
				}

				txs = append(txs, &utxo.UnminedTransaction{
					Node:         &subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1},
					TxInpoints:   lanePoolInpoints(i),
					LanePosition: position,
				})
				want[hash] = position
			}

			require.NoError(t, stp.AddNodesDirectly(txs[:4], true))

			// the reload's one-at-a-time path
			for _, tx := range txs[4:] {
				require.NoError(t, stp.AddDirectlyAt(tx.Node, tx.TxInpoints, tx.LanePosition, true, false))
			}

			requirePoolPositions(t, stp, want)
		})
	}
}

func TestPoolKeepsLanePositionThroughBlockMovementDequeue(t *testing.T) {
	for _, disk := range []bool{false, true} {
		t.Run(map[bool]string{false: "in-memory map", true: "disk map"}[disk], func(t *testing.T) {
			stp, _ := lanePoolProcessor(t, disk, true)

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
			nodes, inpoints, positions := batch(200)
			require.Equal(t, Admitted, stp.queue.enqueuePositionedBatchBounded(nodes, inpoints, false, nil, positions))
			require.NoError(t, stp.dequeueDuringBlockMovement(nil, nil, nil, true))

			// the parallel drain after a block, with one batch without positions
			nodes, inpoints, positions = batch(300)
			plainNodes, plainInpoints, _ := batch(400)

			for _, node := range plainNodes {
				want[node.Hash] = 0
			}

			_, err := stp.addDrainedBatches(context.Background(), []*TxBatch{
				{nodes: nodes, txInpoints: inpoints, positions: positions},
				{nodes: plainNodes, txInpoints: plainInpoints},
			}, &deferredBlockDrain{})
			require.NoError(t, err)

			requirePoolPositions(t, stp, want)
		})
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

			_, _, err := stp.moveBackBlockBulkBuild(context.Background(), block, true, nil, nil, nodes, inpoints, nil)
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

	_, _, err := stp.moveBackBlockBulkBuild(context.Background(), block, true, nil, nil, nodes, inpoints, nil)
	require.NoError(t, err)

	require.Zero(t, stp.currentTxMap.Position(first), "at off the pool keeps no position")
	require.Empty(t, recording.reads, "at off a move-back reads nothing from the UTXO store for lanes")
}

// TestPoolKeepsLanePositionThroughTheSequentialCopyAfterABlock: after a block, fewer pool txs than
// blockassembly_parallelSetIfNotExistsThreshold are copied into the new half of the double buffer
// one at a time, on our own block's path and on the remainder path of a peer's block. Each keeps
// its lane position, on both maps; at off none is copied.
func TestPoolKeepsLanePositionThroughTheSequentialCopyAfterABlock(t *testing.T) {
	t.Parallel()

	for _, disk := range []bool{false, true} {
		for _, shadow := range []bool{true, false} {
			name := map[bool]string{false: "in-memory map", true: "disk map"}[disk] + map[bool]string{true: ", shadow", false: ", off"}[shadow]

			t.Run(name, func(t *testing.T) {
				for _, path := range []string{"own block", "peer block remainder"} {
					stp, _ := lanePoolProcessor(t, disk, shadow)
					require.Greater(t, stp.settings.BlockAssembly.ParallelSetIfNotExistsThreshold, 3)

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
						old.SetAt(hash, lanePoolInpoints(i), position)

						want[hash] = position
						if !shadow {
							want[hash] = 0
						}
					}

					block := &model.Block{Header: prevBlockHeader}

					if path == "own block" {
						require.NoError(t, stp.processOwnBlockSubtreeNodes(block, st.Nodes, old, 0, nil, true))
					} else {
						require.NoError(t, stp.processRemainderTxHashes(context.Background(), []*subtreepkg.Subtree{st}, frozenEmptyHashSet(), nil, nil, old, true))
					}

					requirePoolPositions(t, stp, want)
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
		t.Run(map[bool]string{false: "disk to in-memory", true: "in-memory to disk"}[toDisk], func(t *testing.T) {
			stp, _ := lanePoolProcessor(t, toDisk, true)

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

				src.SetAt(hash, lanePoolInpoints(i), position)
				nodes = append(nodes, subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1})
				want[hash] = position
			}

			wasInserted := make([]bool, len(nodes))
			require.NoError(t, stp.parallelGetAndSetIfNotExists(nodes, src, 0, 2, wasInserted))

			for i := range wasInserted {
				require.True(t, wasInserted[i])
			}

			requirePoolPositions(t, stp, want)
		})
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
	require.Equal(t, want, got)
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
		positions:        []uint64{lane.Pack(3, 1), lane.Pack(3, 2), lane.Pack(3, 3)},
	}

	stp.filterTxEra([]*TxBatch{batch})

	require.Equal(t, []chainhash.Hash{nodes[0].Hash, nodes[2].Hash}, []chainhash.Hash{batch.nodes[0].Hash, batch.nodes[1].Hash})
	require.Len(t, batch.nodes, 2)
	require.Equal(t, []uint64{lane.Pack(3, 1), lane.Pack(3, 3)}, batch.positions)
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

	require.Equal(t, Admitted, stp.AddPositionedBatchBounded(nodes, inpoints, false, nil, []uint64{lane.Pack(4, 1)}))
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
				_, _, err = stp.moveBackBlockBulkBuild(context.Background(), block, true, nil, nil, nodes, inpoints, nil)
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

			require.Equal(t, want, got)
		})
	}
}

// TestDrainedPositionsKeepsEachBatchsOffset: the positions of several drained batches land at each
// batch's own offset, and a batch without positions leaves its slots 0.
func TestDrainedPositionsKeepsEachBatchsOffset(t *testing.T) {
	batches := []*TxBatch{
		{nodes: make([]subtreepkg.Node, 2), positions: []uint64{11, 12}},
		{nodes: make([]subtreepkg.Node, 1)},
		{nodes: make([]subtreepkg.Node, 2), positions: []uint64{31, 32}},
	}

	require.Equal(t, []uint64{11, 12, 0, 31, 32}, drainedPositions(batches, 5))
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

	require.Equal(t, Admitted, stp.AddPositionedBatchBounded(in.nodes, in.txInpoints, false, in.validatedHeights, positions))

	queued := stp.queue.head.next.Load()
	require.NotNil(t, queued)
	require.Equal(t, []chainhash.Hash{a, c}, batchHashes(queued))
	require.Equal(t, []uint64{lane.Pack(1, 11), lane.Pack(1, 13)}, queued.positions)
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
	batch.positions = []uint64{lane.Pack(2, 21), lane.Pack(2, 22), lane.Pack(2, 23)}

	stp.filterRecentlyMined([]*TxBatch{batch}, nil)

	require.Equal(t, []chainhash.Hash{a, c}, batchHashes(batch))
	require.Equal(t, []uint64{lane.Pack(2, 21), lane.Pack(2, 23)}, batch.positions)
}
