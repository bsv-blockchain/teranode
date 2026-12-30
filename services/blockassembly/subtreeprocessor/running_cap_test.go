package subtreeprocessor

import (
	"context"
	"encoding/binary"
	"fmt"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	blob_memory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// The cap the fixture's reader returns: lane 3's cap grant starts at position 100, and lane 4 is
// quiet (its cap grant does not exist, so it caps nothing).
const (
	capTestLane      = 3
	capTestFirst     = 100
	capTestQuietLane = 4
	capTestRetention = 10
	capTestKeep      = 20
	capTestTip       = 100
)

var (
	capOverPosition  = lane.Pack(capTestLane, 5)
	capFreshPosition = lane.Pack(capTestLane, 150)
	capQuietPosition = lane.Pack(capTestQuietLane, 5)
)

// capOverDrops is a reload's dropped set of hashes whose own positions are over the cap.
func capOverDrops(hashes ...chainhash.Hash) map[chainhash.Hash]*utxo.UnminedTransaction {
	return capDropsAt(capOverPosition, hashes...)
}

// capDropsAt is a reload's dropped set of hashes at position.
func capDropsAt(position uint64, hashes ...chainhash.Hash) map[chainhash.Hash]*utxo.UnminedTransaction {
	dropped := make(map[chainhash.Hash]*utxo.UnminedTransaction, len(hashes))
	for _, hash := range hashes {
		dropped[hash] = &utxo.UnminedTransaction{Node: &subtreepkg.Node{Hash: hash}, LanePosition: position}
	}

	return dropped
}

// capLockStore records the store's lock calls on a UTXO store, and fails them while fail is set.
type capLockStore struct {
	utxo.Store

	mu     sync.Mutex
	locked map[chainhash.Hash]bool
	calls  int
	fail   error
	// failAt fails only that call (counted from 1) while fail is set; 0 fails every call
	failAt int
	// lockFirst is how many hashes a failing LockUnmined locks before it fails, as a partial batch
	lockFirst int
	// mined are mined on the longest chain, so LockUnmined skips them
	mined map[chainhash.Hash]bool
	// onLock runs at the start of each LockUnmined call
	onLock func()
	// forkMined are contained in a fork block, so LockUnmined reports them when it locks them
	forkMined map[chainhash.Hash]bool
	// conflicting are reported in a conflict by BatchDecorate, which reports mined ones mined and
	// fails with readErr; recordErr fails the read of one record, as a per-record error
	conflicting map[chainhash.Hash]bool
	readErr     error
	recordErr   map[chainhash.Hash]error
	// reads counts the BatchDecorate calls that succeed, attempts every call; readDelay slows each
	// read that succeeds, as a store that does not stop for a deadline
	reads     int
	attempts  atomic.Int32
	readDelay time.Duration
	// unlockErr fails SetLocked(false) while set; unlocked records the hashes SetLocked(false) took
	unlockErr error
	unlocked  []chainhash.Hash
	// missing are records the store no longer holds: SetLocked of a batch holding one fails, as Aerospike's does
	missing map[chainhash.Hash]bool
	// hangLock holds LockUnmined from call hangFrom on (counted from 1; 0 holds every call), and
	// hangUnlock SetLocked(false), until the call's context ends
	hangLock, hangUnlock atomic.Bool
	hangFrom             int
	// hangOver holds LockUnmined and SetLocked(false) calls of more than hangOver hashes, while set,
	// as a store too slow to finish a large set within one deadline
	hangOver atomic.Int32
}

// heldFor reports whether a call of n hashes is too large for hangOver.
func (s *capLockStore) heldFor(n int) bool {
	over := s.hangOver.Load()

	return over != 0 && n > int(over)
}

func (s *capLockStore) BatchDecorate(ctx context.Context, reads []*utxo.UnresolvedMetaData, fieldNames ...fields.FieldName) error {
	s.attempts.Add(1)

	if err := s.Store.BatchDecorate(ctx, reads, fieldNames...); err != nil {
		return err
	}

	time.Sleep(s.readDelay)

	s.mu.Lock()
	defer s.mu.Unlock()

	s.reads++

	for _, read := range reads {
		if err := s.recordErr[read.Hash]; err != nil {
			read.Data, read.Err = nil, err

			continue
		}

		if read.Data == nil {
			continue
		}

		// Aerospike returns only the bins asked for; the SQL store reads conflicting on every read
		if slices.Contains(fieldNames, fields.Conflicting) {
			read.Data.Conflicting = read.Data.Conflicting || s.conflicting[read.Hash]
		} else {
			read.Data.Conflicting = false
		}

		if s.mined[read.Hash] {
			read.Data.UnminedSince = 0
		}
	}

	return s.readErr
}

func (s *capLockStore) failing() bool {
	return s.fail != nil && (s.failAt == 0 || s.failAt == s.calls)
}

func (s *capLockStore) LockUnmined(ctx context.Context, hashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	if s.onLock != nil {
		s.onLock()
	}

	s.mu.Lock()
	s.calls++
	hang := (s.hangLock.Load() && s.calls >= s.hangFrom) || s.heldFor(len(hashes))
	s.mu.Unlock()

	if hang {
		<-ctx.Done()

		return nil, nil, ctx.Err()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.failing() {
		for _, hash := range hashes[:min(s.lockFirst, len(hashes))] {
			s.locked[hash] = true
		}

		return nil, nil, s.fail
	}

	var locked, forkMined []chainhash.Hash

	for _, hash := range hashes {
		if s.mined[hash] {
			continue
		}

		s.locked[hash] = true
		locked = append(locked, hash)

		if s.forkMined[hash] {
			forkMined = append(forkMined, hash)
		}
	}

	return locked, forkMined, nil
}

func (s *capLockStore) setMined(hash chainhash.Hash) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.mined == nil {
		s.mined = map[chainhash.Hash]bool{}
	}

	s.mined[hash] = true
}

func (s *capLockStore) clearMined() {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.mined = nil
}

func (s *capLockStore) SetLocked(ctx context.Context, hashes []chainhash.Hash, value bool) error {
	if !value && (s.hangUnlock.Load() || s.heldFor(len(hashes))) {
		<-ctx.Done()

		return ctx.Err()
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.calls++

	if s.failing() {
		return s.fail
	}

	if !value && s.unlockErr != nil {
		return s.unlockErr
	}

	for _, hash := range hashes {
		if s.missing[hash] {
			return errors.NewTxNotFoundError("transaction not found: %s", hash)
		}
	}

	if !value {
		s.unlocked = append(s.unlocked, hashes...)
	}

	for _, hash := range hashes {
		s.locked[hash] = value
	}

	return nil
}

func (s *capLockStore) isLocked(hash chainhash.Hash) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.locked[hash]
}

func (s *capLockStore) lockCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.calls
}

func (s *capLockStore) failWith(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.fail, s.failAt, s.lockFirst = err, 0, 0
}

// shortCapStoreTimeout cuts the cap's store deadline for t, so a held store call fails fast.
func shortCapStoreTimeout(t *testing.T) {
	t.Helper()

	old := capStoreTimeout
	capStoreTimeout = 50 * time.Millisecond

	t.Cleanup(func() { capStoreTimeout = old })
}

// hangNextLock holds the nth LockUnmined call from now, and every one after it, until its deadline.
func (s *capLockStore) hangNextLock(nth int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.hangFrom = s.calls + nth
	s.hangLock.Store(true)
}

// failNextWith fails the nth lock call from now, after it locks lockFirst of its hashes.
func (s *capLockStore) failNextWith(err error, nth, lockFirst int) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.fail, s.failAt, s.lockFirst = err, s.calls+nth, lockFirst
}

// capFixture is a subtree processor at shadow, strict (the conversion finished) or count-only, on an
// in-memory SQLite UTXO store whose lock calls are recorded, with retention 10 and a 20-block
// dropped set. Start is not called unless a test does.
type capFixture struct {
	stp   *SubtreeProcessor
	store *capLockStore
	sql   *sql.Store
	blob  *blob_memory.Memory
	tip   *model.BlockHeader
	reads atomic.Int32
	// readErr fails the cap reads while set; readGate holds them until closed; unknown reports the
	// capped lane's grants as unreadable
	readErr  atomic.Pointer[error]
	readGate atomic.Pointer[chan struct{}]
	unknown  atomic.Bool
	// laneIdx is the process's lane index at lanes (installLaneIndex), nil below it; laneIDs numbers
	// its blocks
	laneIdx *lane.Index
	laneIDs uint32
	// indexLags stops block adding the blocks it builds to the lane index, as an index a block behind;
	// nextRows are the positions the next block block builds takes in the index
	indexLags bool
	nextRows  []uint64
}

// newCapFixtureAt is newCapFixture at a named step: "strict" (shadow after the conversion), "lanes"
// (lanes after the conversion, with a lane index of the fixture's chain), or a count-only shadow
// before it.
func newCapFixtureAt(t testing.TB, step string) *capFixture {
	t.Helper()

	f := newCapFixture(t, step != "shadow, count only")
	if step == "lanes" {
		f.stp.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		f.installLaneIndex(t)
	}

	return f
}

// installLaneIndex makes the process's lane index hold the fixture's current block, whose rows take
// lane 3's position 1, so the lane is known to the index, and the positions mined. Each block the
// fixture builds after it joins the index with no rows (block).
func (f *capFixture) installLaneIndex(t testing.TB, mined ...uint64) {
	t.Helper()

	f.installLaneIndexWith(t, append([]uint64{lane.Pack(capTestLane, 1)}, mined...)...)
}

// installLaneIndexWith is installLaneIndex with rows taking only the positions given.
func (f *capFixture) installLaneIndexWith(t testing.TB, positions ...uint64) {
	t.Helper()

	f.laneIdx, f.laneIDs = lane.NewIndex(lanetest.Depth), 0
	f.indexBlock(t, f.tip, positions...)
	lanereader.InstallIndex(ulogger.TestLogger{}, f.laneIdx)

	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })
}

// indexBlock adds header to the fixture's lane index as its tip, its rows taking the positions mined.
func (f *capFixture) indexBlock(t testing.TB, header *model.BlockHeader, mined ...uint64) {
	t.Helper()

	rows := capRows(t, mined...)

	f.laneIDs++
	require.NoError(t, f.laneIdx.AddBlock(lane.IndexBlock{ID: f.laneID(), Height: f.laneIDs, Hash: *header.Hash(), Parent: *header.HashPrevBlock}, rows))
	require.NoError(t, f.laneIdx.SetTip(*header.Hash()))
}

// laneID is the index's ID of the last block indexBlock added, apart from its height so a judge that
// confuses the two fails.
func (f *capFixture) laneID() uint32 {
	return 1000 + 7*f.laneIDs
}

// capRows is the index rows of the lane positions mined.
func capRows(t testing.TB, mined ...uint64) []lane.MapRow {
	t.Helper()

	byLane := map[uint8]*roaring64.Bitmap{}

	for _, pos := range mined {
		l, p := lane.Unpack(pos)
		if byLane[l] == nil {
			byLane[l] = roaring64.New()
		}

		byLane[l].Add(p)
	}

	var rows []lane.MapRow

	for l, taken := range byLane {
		laneRows, err := lane.BuildMapRows(l, taken)
		require.NoError(t, err)

		rows = append(rows, laneRows...)
	}

	return rows
}

func newCapFixture(t testing.TB, strict bool) *capFixture {
	t.Helper()

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	tSettings.UtxoStore.SetLaneConversionFinished(strict)
	tSettings.UtxoStore.UnminedTxRetention = capTestRetention
	tSettings.GlobalBlockHeightRetention = capTestKeep

	utxoStoreURL, err := url.Parse("sqlitememory:///runningcap")
	require.NoError(t, err)

	sqlStore, err := sql.New(t.Context(), ulogger.TestLogger{}, tSettings, utxoStoreURL)
	require.NoError(t, err)

	f := &capFixture{
		store: &capLockStore{Store: sqlStore, locked: map[chainhash.Hash]bool{}},
		sql:   sqlStore,
		blob:  blob_memory.New(),
		tip:   prevBlockHeader,
	}

	bc := &blockchain.Mock{}
	bc.On("GetBlocksMinedNotSet", mock.Anything).Return([]*model.Block{}, nil)
	bc.On("SetBlockProcessedAt", mock.Anything, mock.Anything, mock.Anything).Return(nil)
	bc.On("GetBlockHeader", mock.Anything, mock.Anything).Return(prevBlockHeader, &model.BlockHeaderMeta{}, nil)
	bc.On("GetBlockIsMined", mock.Anything, mock.Anything).Return(true, nil)

	newSubtreeChan := make(chan NewSubtreeRequest, 64)

	go func() {
		for req := range newSubtreeChan {
			if req.ErrChan != nil {
				req.ErrChan <- nil
			}
		}
	}()

	t.Cleanup(func() { close(newSubtreeChan) })

	f.stp, err = NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, tSettings, f.blob, bc, f.store, newSubtreeChan, WithLaneCapReader(f.readCap))
	require.NoError(t, err)

	f.stp.InitCurrentBlockHeader(prevBlockHeader)

	// the cap a reload publishes, read for the block below the first one a test moves onto
	f.stp.RecordReloadCap(capTestTip-1, f.testCap(), nil)

	return f
}

func (f *capFixture) testCap() *lane.Cap {
	return &lane.Cap{Grants: []lane.CapGrant{
		{Lane: capTestLane, First: capTestFirst},
		{Lane: capTestQuietLane, First: lane.FirstPosition},
	}}
}

// capView is the fixture's cap as published for the block at tip.
func (f *capFixture) capView(tip uint32) *laneCapView {
	return newLaneCapView(tip, f.testCap())
}

func (f *capFixture) readCap(_ context.Context, _ *chainhash.Hash, height uint32) (*lane.Cap, error) {
	f.reads.Add(1)

	if gate := f.readGate.Load(); gate != nil {
		<-*gate
	}

	if err := f.readErr.Load(); err != nil {
		return nil, *err
	}

	c := f.testCap()
	c.Height = height

	if f.unknown.Load() {
		c.Grants, c.Unknown = c.Grants[1:], []uint8{capTestLane}
	}

	return c, nil
}

func capTxHash(name string) chainhash.Hash {
	return chainhash.HashH([]byte("running-cap-" + name))
}

// capInpoints is one input spending output 0 of parent.
func capInpoints(parent chainhash.Hash) *subtreepkg.TxInpoints {
	p := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{parent}, []uint32{1, 0})

	return &p
}

// pool adds each tx (hash, parent, position) to the pool as a reload does.
func (f *capFixture) pool(t testing.TB, txs ...capTx) {
	t.Helper()

	batch := make([]*utxo.UnminedTransaction, len(txs))
	for i, tx := range txs {
		batch[i] = &utxo.UnminedTransaction{Node: &subtreepkg.Node{Hash: tx.hash, Fee: 1, SizeInBytes: 1}, TxInpoints: capInpoints(tx.parent), LanePosition: tx.position}
	}

	require.NoError(t, f.stp.AddNodesDirectly(batch, true))
}

type capTx struct {
	hash, parent chainhash.Hash
	position     uint64
}

// block builds the next block at height, mining txs, through a subtree in the blob store; none for an
// empty block.
func (f *capFixture) block(t *testing.T, height uint32, coinbase int, txs ...chainhash.Hash) *model.Block {
	t.Helper()

	var subtrees []*chainhash.Hash

	if len(txs) > 0 {
		nodes := make([]subtreepkg.Node, len(txs))
		for i, hash := range txs {
			nodes[i] = subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1}
		}

		subtrees = []*chainhash.Hash{storeReorgSubtree(t, t.Context(), f.blob, nodes)}
	}

	header := childHeader(f.tip, height)
	f.tip = header

	if f.laneIdx != nil && !f.indexLags {
		f.indexBlock(t, header, f.nextRows...)
	}

	f.nextRows = nil

	cb := coinbaseTx2
	if coinbase == 3 {
		cb = coinbaseTx3
	}

	return &model.Block{Height: height, CoinbaseTx: cb, Subtrees: subtrees, Header: header}
}

// ownBlock is a block of the pool's completed subtrees, as one this node mined.
func (f *capFixture) ownBlock(t *testing.T, height uint32, coinbase int) *model.Block {
	t.Helper()

	block := f.block(t, height, coinbase)
	for _, subtree := range f.stp.chainedSubtrees {
		block.Subtrees = append(block.Subtrees, subtree.RootHash())
	}

	return block
}

// smallSubtrees makes the pool's subtrees hold n nodes, so a few transactions complete one.
func (f *capFixture) smallSubtrees(t testing.TB, n int) {
	t.Helper()

	subtree, err := subtreepkg.NewTreeByLeafCount(n)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	f.stp.currentItemsPerFile.Store(int32(n))
	f.stp.currentSubtree.Store(subtree)
}

// moveForward moves the processor onto block as its goroutine does, the running cap included.
func (f *capFixture) moveForward(t *testing.T, block *model.Block) {
	t.Helper()

	errCh := make(chan error, 1)
	f.stp.handleMoveForwardRequest(t.Context(), moveBlockRequest{block: block, errChan: errCh})
	require.NoError(t, <-errCh)

	// the block's cap read, in the background
	f.stp.capReadWG.Wait()
}

func (f *capFixture) requireInPool(t *testing.T, in bool, hashes ...chainhash.Hash) {
	t.Helper()

	for _, hash := range hashes {
		require.Equal(t, in, f.stp.currentTxMap.Exists(hash), "tx %s in the pool", hash)
	}
}

// poolIndexes is each pooled hash's place in the pool's order.
func (f *capFixture) poolIndexes() map[chainhash.Hash]int {
	at := make(map[chainhash.Hash]int)

	subtrees := slices.Clone(f.stp.chainedSubtrees)
	if current := f.stp.currentSubtree.Load(); current != nil {
		subtrees = append(subtrees, current)
	}

	for _, st := range subtrees {
		for _, node := range st.Nodes {
			at[node.Hash] = len(at)
		}
	}

	return at
}

// filter runs one arriving batch through the dequeue filter and returns the hashes it kept.
func (f *capFixture) filter(txs ...capTx) []chainhash.Hash {
	batch := &TxBatch{}

	for _, tx := range txs {
		batch.nodes = append(batch.nodes, subtreepkg.Node{Hash: tx.hash, Fee: 1, SizeInBytes: 1})
		batch.txInpoints = append(batch.txInpoints, capInpoints(tx.parent))
		batch.positions = append(batch.positions, tx.position)
	}

	f.stp.filterTxEra([]*TxBatch{batch})

	kept := make([]chainhash.Hash, len(batch.nodes))
	for i, node := range batch.nodes {
		kept[i] = node.Hash
	}

	return kept
}

// Each block's copy of the pool tests every tx it copies, on our own block's path and a peer block's
// remainder path, one at a time and in parallel. Only a position below its lane's cap grant is over:
// a quiet lane's old tx and a tx with no position are kept.
func TestRunningCapWalkFindsTheTxsOverTheCap(t *testing.T) {
	for _, parallel := range []bool{false, true} {
		for _, path := range []string{"own block", "peer block remainder"} {
			t.Run(path+map[bool]string{false: ", sequential", true: ", parallel"}[parallel], func(t *testing.T) {
				f := newCapFixture(t, true)

				if parallel {
					f.stp.settings.BlockAssembly.ParallelSetIfNotExistsThreshold = 1
				}

				st, err := subtreepkg.NewTreeByLeafCount(8)
				require.NoError(t, err)

				var old TxInpointsMap = NewSplitTxInpointsMap(16)

				over, fresh, quiet, none := capTxHash("over"), capTxHash("fresh"), capTxHash("quiet"), capTxHash("none")
				for i, tx := range []capTx{{over, capTxHash("p1"), capOverPosition}, {fresh, capTxHash("p2"), capFreshPosition}, {quiet, capTxHash("p3"), capQuietPosition}, {none, capTxHash("p4"), 0}} {
					require.NoError(t, st.AddNode(tx.hash, 1, 1))
					old.SetAt(tx.hash, lanePoolInpoints(i), tx.position)
				}

				f.stp.laneCap.Store(newLaneCapView(capTestTip, f.testCap()))
				f.stp.startCapWalk()

				block := &model.Block{Header: prevBlockHeader}

				if path == "own block" {
					require.NoError(t, f.stp.processOwnBlockSubtreeNodes(block, st.Nodes, old, 0, nil, true))
				} else {
					require.NoError(t, f.stp.processRemainderTxHashes(t.Context(), []*subtreepkg.Subtree{st}, frozenEmptyHashSet(), nil, nil, old, true))
				}

				require.Equal(t, []chainhash.Hash{over}, f.stp.capRoots, "only the tx below its lane's cap grant is over; the quiet lane's is kept")
			})
		}
	}
}

// After a block, under strict lane input, the pooled tx over the cap and its pooled descendants at
// any depth are locked and then dropped; the rest stay. At lanes the lane index finds none of them
// mined. At shadow before the conversion the block only counts what is over and locks nothing.
func TestRunningCapBlockLocksThenDropsTheTxsOverTheCap(t *testing.T) {
	for _, step := range []string{"strict", "shadow, count only", "lanes"} {
		strict := step != "shadow, count only"

		t.Run(step, func(t *testing.T) {
			f := newCapFixtureAt(t, step)

			stuck, child, grandchild := capTxHash("stuck"), capTxHash("child"), capTxHash("grandchild")
			fresh, quiet, none := capTxHash("fresh"), capTxHash("quiet"), capTxHash("none")

			f.pool(t,
				capTx{stuck, capTxHash("stuck-parent"), capOverPosition},
				capTx{child, stuck, capFreshPosition},
				capTx{grandchild, child, capFreshPosition + 1},
				capTx{fresh, capTxHash("fresh-parent"), capFreshPosition + 2},
				capTx{quiet, capTxHash("quiet-parent"), capQuietPosition},
				capTx{none, capTxHash("none-parent"), 0},
			)

			overBefore := promtestutil.ToFloat64(prometheusRunningCapDropped.WithLabelValues(capDropOverCap))
			descBefore := promtestutil.ToFloat64(prometheusRunningCapDropped.WithLabelValues(capDropDescendant))
			storeLocks := 0
			f.store.onLock = func() {
				storeLocks++
				if !f.stp.heldTransferMu.TryRLock() {
					t.Error("queue admission waited on the store's lock call")
				} else {
					f.stp.heldTransferMu.RUnlock()
				}
			}
			defer func() { f.store.onLock = nil }()

			transfers := 0
			f.stp.heldTransferHook = func() {
				transfers++
				if f.stp.heldTransferMu.TryRLock() {
					f.stp.heldTransferMu.RUnlock()
					t.Error("queue admission could read the overlapping pool-to-drop count")
				}
			}

			f.moveForward(t, f.block(t, capTestTip, 2, capTxHash("mined")))

			require.Equal(t, int32(1), f.reads.Load(), "one cap read per block")
			require.Equal(t, uint32(capTestTip), f.stp.laneCap.Load().tip, "the block's cap is read after it")
			require.InDelta(t, 1, promtestutil.ToFloat64(prometheusRunningCapOver), 0, "one pooled tx over the cap")
			f.requireInPool(t, true, fresh, quiet, none)

			if !strict {
				f.requireInPool(t, true, stuck, child, grandchild)
				require.Zero(t, f.store.lockCalls(), "count only locks nothing")

				return
			}
			require.Positive(t, transfers)
			require.Positive(t, storeLocks)

			f.requireInPool(t, false, stuck, child, grandchild)

			for _, hash := range []chainhash.Hash{stuck, child, grandchild} {
				require.True(t, f.store.isLocked(hash), "locked before it was dropped: %s", hash)
			}

			require.False(t, f.store.isLocked(quiet), "a quiet lane's tx is kept, not locked")
			require.InDelta(t, 1, promtestutil.ToFloat64(prometheusRunningCapDropped.WithLabelValues(capDropOverCap))-overBefore, 0)
			require.InDelta(t, 2, promtestutil.ToFloat64(prometheusRunningCapDropped.WithLabelValues(capDropDescendant))-descBefore, 0)
			require.Equal(t, int64(3), f.stp.capDroppedCount.Load())
			require.InDelta(t, 3, promtestutil.ToFloat64(prometheusRunningCapDroppedSet), 0, "the gauge follows the set")
			heldReads := 0
			f.stp.heldReadHook = func() {
				heldReads++
				if f.stp.heldTransferMu.TryLock() {
					f.stp.heldTransferMu.Unlock()
					t.Error("queue admission read the held count without the transfer lock")
				}
			}
			require.Equal(t, int64(f.stp.txCount.Load())+3, f.stp.heldBase(), "the in-memory limit counts the dropped set") //nolint:gosec
			require.Equal(t, 1, heldReads, "the held count is read under the transfer lock")
			f.stp.heldReadHook = nil

			count := f.stp.txCount.Load()
			f.stp.setTxCountFromSubtrees()
			require.Equal(t, f.stp.txCount.Load(), count, "the pool's count already leaves the drops out")
		})
	}
}

// A block with no transactions copies nothing, so the test waits for the next block that has some.
func TestRunningCapEmptyBlockWaitsForTheNextBlock(t *testing.T) {
	f := newCapFixture(t, true)

	stuck := capTxHash("stuck")
	f.pool(t, capTx{stuck, capTxHash("stuck-parent"), capOverPosition})

	f.moveForward(t, f.block(t, capTestTip, 2))
	f.requireInPool(t, true, stuck)
	require.Zero(t, f.store.lockCalls())
	require.Equal(t, uint32(capTestTip), f.stp.laneCap.Load().tip, "the empty block's cap is read for the next walk")

	f.moveForward(t, f.block(t, capTestTip+1, 3, capTxHash("mined")))
	f.requireInPool(t, false, stuck)
	require.True(t, f.store.isLocked(stuck))
}

// A lock that fails leaves the txs in the pool, what it locked still locked, and the next block's walk
// drops them. A root a block mined as the lock landed is skipped by the store and stays in the pool.
func TestRunningCapFailedLockKeepsTheTxsForTheNextBlock(t *testing.T) {
	shortCapStoreTimeout(t)

	stuck, child := capTxHash("stuck"), capTxHash("child")
	refused := errors.NewStorageError("lock refused")

	offIndex := func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) }

	// At lanes nothing would unlock a record that stays in the pool, so what a failed lock locked is
	// unlocked at the next block unless that block drops it (TestRunningCapAtLanesUndoesAFailedLockAtTheNextBlock);
	// the lane index judges first, and a root it cannot judge, or finds mined, is not locked.
	for _, c := range []struct {
		name     string
		fail     func(f *capFixture)
		mend     func(f *capFixture)
		failures float64
		locked   []chainhash.Hash
		atLanes  bool
	}{
		{"at lanes, lock fails part way", func(f *capFixture) { f.store.failNextWith(refused, 1, 1) }, func(f *capFixture) { f.store.failWith(nil) }, 1, []chainhash.Hash{stuck}, true},
		{"at lanes, descendants' lock fails", func(f *capFixture) { f.store.failNextWith(refused, 2, 0) }, func(f *capFixture) { f.store.failWith(nil) }, 1, []chainhash.Hash{stuck}, true},
		{"at lanes, the lane index cannot judge", func(*capFixture) { offIndex() }, func(f *capFixture) { f.installLaneIndex(t) }, 1, nil, true},
		{"at lanes, the lane index holds nothing of the lane", func(f *capFixture) { f.installLaneIndexWith(t, capQuietPosition) }, func(f *capFixture) { f.installLaneIndex(t) }, 1, nil, true},
		{"at lanes, the lane index finds the root mined", func(f *capFixture) { f.installLaneIndex(t, capOverPosition) }, func(f *capFixture) { f.installLaneIndex(t) }, 0, nil, true},
		{"lock fails", func(f *capFixture) { f.store.failWith(refused) }, func(f *capFixture) { f.store.failWith(nil) }, 1, nil, false},
		{"lock fails part way", func(f *capFixture) { f.store.failNextWith(refused, 1, 1) }, func(f *capFixture) { f.store.failWith(nil) }, 1, []chainhash.Hash{stuck}, false},
		{"descendants' lock fails", func(f *capFixture) { f.store.failNextWith(refused, 2, 0) }, func(f *capFixture) { f.store.failWith(nil) }, 1, []chainhash.Hash{stuck}, false},
		{"root mined as the lock landed", func(f *capFixture) { f.store.setMined(stuck) }, func(f *capFixture) { f.store.clearMined() }, 0, nil, false},
		{"lock outlives its deadline", func(f *capFixture) { f.store.hangLock.Store(true) }, func(f *capFixture) { f.store.hangLock.Store(false) }, 1, nil, false},
		{"descendants' lock outlives its deadline", func(f *capFixture) { f.store.hangNextLock(2) }, func(f *capFixture) { f.store.hangLock.Store(false) }, 1, []chainhash.Hash{stuck}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCapFixture(t, true)
			if c.atLanes {
				f = newCapFixtureAt(t, "lanes")
			}

			f.pool(t, capTx{stuck, capTxHash("stuck-parent"), capOverPosition}, capTx{child, stuck, capFreshPosition})

			failuresBefore := promtestutil.ToFloat64(prometheusRunningCapLockFailures)

			c.fail(f)
			f.moveForward(t, f.block(t, capTestTip, 2, capTxHash("mined-1")))

			f.requireInPool(t, true, stuck, child)
			require.Zero(t, f.stp.capDroppedCount.Load(), "nothing is dropped before its lock commits")
			require.InDelta(t, c.failures, promtestutil.ToFloat64(prometheusRunningCapLockFailures)-failuresBefore, 0)

			for _, hash := range []chainhash.Hash{stuck, child} {
				require.Equal(t, slices.Contains(c.locked, hash), f.store.isLocked(hash), "locked: %s", hash)
			}

			c.mend(f)
			f.moveForward(t, f.block(t, capTestTip+1, 3, capTxHash("mined-2")))

			f.requireInPool(t, false, stuck, child)
			require.True(t, f.store.isLocked(stuck))
			require.True(t, f.store.isLocked(child))
		})
	}
}

// A set larger than the store can lock or unlock within one deadline goes chunk by chunk, each chunk
// with its own deadline, so it still gets through.
func TestRunningCapLocksAndUnlocksALargeSetInChunks(t *testing.T) {
	shortCapStoreTimeout(t)

	oldChunk := capLockChunk
	capLockChunk = 1

	t.Cleanup(func() { capLockChunk = oldChunk })

	f := newCapFixture(t, true)
	f.store.hangOver.Store(1)

	first, second := capTxHash("stuck-1"), capTxHash("stuck-2")
	f.pool(t, capTx{first, capTxHash("stuck-1-parent"), capOverPosition}, capTx{second, capTxHash("stuck-2-parent"), capOverPosition})

	f.moveForward(t, f.block(t, capTestTip, 2, capTxHash("mined")))
	f.requireInPool(t, false, first, second)
	require.True(t, f.store.isLocked(first))
	require.True(t, f.store.isLocked(second))

	require.NoError(t, f.stp.capUnlock(t.Context(), []chainhash.Hash{first, second}))
	require.False(t, f.store.isLocked(first))
	require.False(t, f.store.isLocked(second))
}

// A descendant the store skips (at lanes, the lane index finds mined), mined on the longest chain with
// its root, leaves the pool with the root but is not kept as dropped. Its own dropped child rejoins
// the pool, as the skipped descendant is noted for re-admission.
func TestRunningCapMinedDescendantIsNotKept(t *testing.T) {
	for _, step := range []string{"strict", "lanes"} {
		t.Run(step, func(t *testing.T) {
			f := newCapFixtureAt(t, step)

			stuck := capTxHash("stuck")
			child := createCapRecord(t, f.store.Store, 0x5a, capFreshPosition)
			grandchild := createCapRecord(t, f.store.Store, 0x5b, capFreshPosition+1)
			f.pool(t, capTx{stuck, capTxHash("stuck-parent"), capOverPosition}, capTx{child, stuck, capFreshPosition}, capTx{grandchild, child, capFreshPosition + 1})

			if step == "lanes" {
				f.installLaneIndex(t, capFreshPosition)
			} else {
				f.store.setMined(child)
			}

			f.moveForward(t, f.block(t, capTestTip, 2, capTxHash("mined-1")))

			f.requireInPool(t, false, stuck, child)
			require.Contains(t, f.stp.capDropped, stuck)
			require.NotContains(t, f.stp.capDropped, child)

			f.requireInPool(t, true, grandchild)
			require.NotContains(t, f.stp.capDropped, grandchild, "a child of the mined descendant rejoins the pool")
			require.False(t, f.store.isLocked(grandchild))
		})
	}
}

// An arrival over the cap (a lost handoff retried late) is kept out, and so is any later arrival
// spending a dropped hash, at any depth. Their locks come after: at once on the dequeue path, retried
// while they fail. At shadow before the conversion an arrival over the cap is only counted.
func TestRunningCapArrivalsOverTheCapAndLateDescendantsAreKeptOut(t *testing.T) {
	shortCapStoreTimeout(t)

	t.Run("strict", func(t *testing.T) {
		f := newCapFixture(t, true)

		dropped := capTxHash("dropped-at-reload")
		f.stp.RecordReloadCap(capTestTip, f.testCap(), capOverDrops(dropped))

		late, lateChild, grandchild := capTxHash("late"), capTxHash("late-child"), capTxHash("late-grandchild")
		orphan, fresh, quiet := capTxHash("child-of-dropped"), capTxHash("fresh"), capTxHash("quiet")

		require.Equal(t, []chainhash.Hash{fresh, quiet}, f.filter(
			capTx{late, capTxHash("late-parent"), capOverPosition},
			capTx{fresh, capTxHash("fresh-parent"), capFreshPosition},
			capTx{lateChild, late, capFreshPosition + 1},
			capTx{quiet, capTxHash("quiet-parent"), capQuietPosition},
		))
		require.Empty(t, f.filter(
			capTx{grandchild, lateChild, capFreshPosition + 2},
			capTx{orphan, dropped, capFreshPosition + 3},
		), "a later batch's descendants of a dropped hash are kept out too")

		f.store.failWith(errors.NewStorageError("lock refused"))
		f.stp.lockPendingCapDrops(t.Context())
		require.Equal(t, 4, f.stp.capPendingLock, "a failed lock stays pending")
		f.store.failWith(nil)

		f.store.hangLock.Store(true)
		f.stp.lockPendingCapDrops(t.Context())
		require.Equal(t, 4, f.stp.capPendingLock, "so does one that outlives its deadline")
		f.store.hangLock.Store(false)

		f.store.failWith(nil)
		f.store.setMined(lateChild)
		f.stp.lockPendingCapDrops(t.Context())
		require.Zero(t, f.stp.capPendingLock)
		require.False(t, f.store.isLocked(lateChild), "one mined as the lock landed is not locked")
		require.NotContains(t, f.stp.capDropped, lateChild, "and forgotten")

		for _, hash := range []chainhash.Hash{late, grandchild, orphan} {
			require.True(t, f.store.isLocked(hash), "kept out and locked: %s", hash)
		}
	})

	t.Run("strict, children of an unmined parent over the cap", func(t *testing.T) {
		f := newCapFixture(t, true)
		f.stp.RecordReloadCap(capTestTip, f.testCap(), nil)

		child, fresh, none := capTxHash("child-of-capped"), capTxHash("child-of-fresh"), capTxHash("no-list")

		// a zero wait (blockassembly_queueFullWaitTimeout 0) still takes a free round lock
		held, err := holdArrivals(t.Context(), f.stp, 0,
			[]subtreepkg.Node{{Hash: child}, {Hash: fresh}, {Hash: none}},
			[][]uint64{{lane.None, capOverPosition}, {capFreshPosition}, nil})
		require.NoError(t, err)
		require.Equal(t, []bool{true, false, false}, held)

		held, err = holdArrivals(t.Context(), f.stp, time.Second, []subtreepkg.Node{{Hash: fresh}}, [][]uint64{{capFreshPosition}})
		require.NoError(t, err)
		require.Nil(t, held, "none held")

		// a batch whose rest is refused leaves its holds unrecorded; admit runs under the round lock
		refused := capTxHash("held-then-refused")
		arrivalsBefore := promtestutil.ToFloat64(prometheusRunningCapArrivals.WithLabelValues(capArrivalCappedParent, capArrivalRefused))

		admitted, err := f.stp.HoldChildrenOfCappedParents(t.Context(), time.Second,
			[]subtreepkg.Node{{Hash: refused}, {Hash: fresh}}, nil, nil, [][]uint64{{capOverPosition}, {capFreshPosition}}, func(held []bool) bool {
				require.Equal(t, []bool{true, false}, held)
				require.False(t, f.stp.capRound().TryAcquire(1), "admit runs under the round lock")

				return false
			})
		require.NoError(t, err)
		require.False(t, admitted)
		require.NotContains(t, f.stp.capDropped, refused)
		require.Equal(t, 1, f.stp.capPendingLock)
		require.EqualValues(t, 1, f.stp.capDroppedCount.Load())
		require.InDelta(t, arrivalsBefore, promtestutil.ToFloat64(prometheusRunningCapArrivals.WithLabelValues(capArrivalCappedParent, capArrivalRefused)), 0)

		f.stp.lockPendingCapDrops(t.Context())
		require.True(t, f.store.isLocked(child), "held and locked")
		require.False(t, f.store.isLocked(fresh))

		grandchild := capTxHash("grandchild-of-capped")
		require.Empty(t, f.filter(capTx{grandchild, child, capFreshPosition + 5}), "a child of a held child is kept out too")
	})

	// A fork block's mine releases the validator's creation lock early, so a child can be pooled
	// before its parent is kept out; only then is the pool walked for its descendants.
	t.Run("strict, a fork-mined arrival's pooled descendants are dropped", func(t *testing.T) {
		f := newCapFixture(t, true)
		f.stp.RecordReloadCap(capTestTip, f.testCap(), nil)

		forked, plain := capTxHash("fork-mined"), capTxHash("not-mined")
		child, grandchild := capTxHash("child-of-fork-mined"), capTxHash("grandchild-of-fork-mined")
		plainChild, other := capTxHash("child-of-not-mined"), capTxHash("unrelated")

		// the grandchild is pooled ahead of its child, as a fork block's mine can let it be
		f.pool(t,
			capTx{grandchild, child, capFreshPosition + 1},
			capTx{child, forked, capFreshPosition},
			capTx{plainChild, plain, capFreshPosition + 2},
			capTx{other, capTxHash("unrelated-parent"), capFreshPosition + 3},
		)

		require.Empty(t, f.filter(
			capTx{forked, capTxHash("fork-mined-parent"), capOverPosition},
			capTx{plain, capTxHash("not-mined-parent"), capOverPosition},
		))

		f.store.forkMined = map[chainhash.Hash]bool{forked: true}
		dropped := promtestutil.ToFloat64(prometheusRunningCapDropped.WithLabelValues(capDropDescendant))

		// the descendants' lock is the second call; it fails, so all stay and the arrival stays pending
		f.store.failNextWith(errors.NewStorageError("lock refused"), 2, 0)
		f.stp.lockPendingCapDrops(t.Context())
		f.requireInPool(t, true, child, grandchild)
		require.Equal(t, 1, f.stp.capPendingLock, "the fork-mined arrival is walked again")

		f.store.failWith(nil)
		snapshot := f.stp.GetPrecomputedMiningData()
		forkTransfers := 0
		f.stp.heldTransferHook = func() {
			forkTransfers++
			if f.stp.heldTransferMu.TryRLock() {
				f.stp.heldTransferMu.RUnlock()
				t.Error("queue admission could read the overlapping fork-drop count")
			}
		}
		f.stp.lockPendingCapDrops(t.Context())
		require.Positive(t, forkTransfers)
		require.Zero(t, f.stp.capPendingLock)
		f.requireInPool(t, false, child, grandchild)
		require.NotSame(t, snapshot, f.stp.GetPrecomputedMiningData(), "the mining snapshot is replaced after the removal")
		f.requireInPool(t, true, plainChild, other)
		require.InDelta(t, 2, promtestutil.ToFloat64(prometheusRunningCapDropped.WithLabelValues(capDropDescendant))-dropped, 0)

		for _, hash := range []chainhash.Hash{forked, plain, child, grandchild} {
			require.True(t, f.store.isLocked(hash), "locked: %s", hash)
			require.Contains(t, f.stp.capDropped, hash, "kept as dropped: %s", hash)
		}

		require.False(t, f.store.isLocked(plainChild), "a not-mined arrival's pool is not walked")

		count := f.stp.txCount.Load()
		f.stp.setTxCountFromSubtrees()
		require.Equal(t, f.stp.txCount.Load(), count, "the pool's count already leaves the dropped descendants out")
	})

	// At lanes a parent the caller sends as unmined holds nothing if the lane index finds it mined, and
	// one the index cannot judge holds as the caller says.
	t.Run("lanes, children of a parent the lane index finds mined", func(t *testing.T) {
		f := newCapFixtureAt(t, "lanes")
		f.installLaneIndex(t, capOverPosition)
		f.stp.RecordReloadCap(capTestTip, f.testCap(), nil)

		nodes := []subtreepkg.Node{{Hash: capTxHash("child-of-mined")}, {Hash: capTxHash("child-of-capped")}}
		parents := [][]uint64{{capOverPosition}, {lane.Pack(capTestLane, 6)}}

		held, err := holdArrivals(t.Context(), f.stp, time.Second, nodes, parents)
		require.NoError(t, err)
		require.Equal(t, []bool{false, true}, held)

		lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)

		held, err = holdArrivals(t.Context(), f.stp, time.Second, []subtreepkg.Node{{Hash: capTxHash("child-unjudged")}}, [][]uint64{{capOverPosition}})
		require.NoError(t, err)
		require.Equal(t, []bool{true}, held, "a parent the index cannot judge holds")
	})

	for _, step := range []string{"shadow, count only"} {
		t.Run(step, func(t *testing.T) {
			f := newCapFixtureAt(t, step)
			f.stp.RecordReloadCap(capTestTip, f.testCap(), nil)

			held, err := holdArrivals(t.Context(), f.stp, time.Second, []subtreepkg.Node{{Hash: capTxHash("child")}}, [][]uint64{{capOverPosition}})
			require.NoError(t, err)
			require.Nil(t, held, "nothing is held where the cap only counts")

			counted := promtestutil.ToFloat64(prometheusRunningCapArrivals.WithLabelValues(capArrivalOverCap, capArrivalCounted))
			late := capTxHash("late")

			require.Equal(t, []chainhash.Hash{late}, f.filter(capTx{late, capTxHash("late-parent"), capOverPosition}))
			require.InDelta(t, 1, promtestutil.ToFloat64(prometheusRunningCapArrivals.WithLabelValues(capArrivalOverCap, capArrivalCounted))-counted, 0)
			require.Zero(t, f.stp.capDroppedCount.Load())
		})
	}

	t.Run("dequeue locks at once", func(t *testing.T) {
		f := newCapFixture(t, true)
		f.stp.RecordReloadCap(capTestTip, f.testCap(), nil)

		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)

		late := capTxHash("late")
		require.Equal(t, Admitted, f.stp.AddPositionedBatchBounded(
			[]subtreepkg.Node{{Hash: late, Fee: 1, SizeInBytes: 1}}, []*subtreepkg.TxInpoints{capInpoints(capTxHash("late-parent"))}, false, nil, []uint64{capOverPosition}))

		f.stp.Start(ctx)
		t.Cleanup(func() { f.stp.Stop(context.Background()) })

		require.Eventually(t, func() bool { return f.store.isLocked(late) }, 2*time.Second, 5*time.Millisecond)
		require.False(t, f.stp.GetCurrentTxMap().Exists(late))
	})

	// A child and grandchild queued ahead of their refused parent in the same round never join a
	// subtree: the round is checked against the drops again until nothing more is refused.
	t.Run("dequeue keeps the round's own children of a refused arrival out", func(t *testing.T) {
		f := newCapFixture(t, true)
		f.stp.RecordReloadCap(capTestTip, f.testCap(), nil)

		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)

		forked, child, grandchild := capTxHash("fork-mined"), capTxHash("child-of-fork-mined"), capTxHash("grandchild-of-fork-mined")
		f.store.forkMined = map[chainhash.Hash]bool{forked: true}

		// refused before insertion, they count as late children; a walk after insertion would count
		// them as dropped descendants instead
		lateRefused := promtestutil.ToFloat64(prometheusRunningCapArrivals.WithLabelValues(capArrivalLateChild, capArrivalRefused))
		walkDropped := promtestutil.ToFloat64(prometheusRunningCapDropped.WithLabelValues(capDropDescendant))

		require.Equal(t, Admitted, f.stp.AddPositionedBatchBounded(
			[]subtreepkg.Node{{Hash: grandchild, Fee: 1, SizeInBytes: 1}, {Hash: child, Fee: 1, SizeInBytes: 1}, {Hash: forked, Fee: 1, SizeInBytes: 1}},
			[]*subtreepkg.TxInpoints{capInpoints(child), capInpoints(forked), capInpoints(capTxHash("fork-mined-parent"))},
			false, nil, []uint64{capFreshPosition + 1, capFreshPosition, capOverPosition}))

		f.stp.Start(ctx)
		t.Cleanup(func() { f.stp.Stop(context.Background()) })

		require.Eventually(t, func() bool { return f.store.isLocked(child) && f.store.isLocked(grandchild) }, 2*time.Second, 5*time.Millisecond)
		require.True(t, f.store.isLocked(forked))
		f.requireInPool(t, false, forked, child, grandchild)
		require.InDelta(t, 2, promtestutil.ToFloat64(prometheusRunningCapArrivals.WithLabelValues(capArrivalLateChild, capArrivalRefused))-lateRefused, 0)
		require.InDelta(t, 0, promtestutil.ToFloat64(prometheusRunningCapDropped.WithLabelValues(capDropDescendant))-walkDropped, 0, "none entered the pool")
	})

	// The dequeue loop passes every idle sleep, so after a failed lock it tries again on a new drop or
	// once the retry interval has passed; a block's applyRunningCap retries regardless.
	t.Run("a failed arrival lock is retried on a new drop or after the interval, not every pass", func(t *testing.T) {
		f := newCapFixture(t, true)
		f.stp.capLockRetryAfter = time.Hour
		f.stp.RecordReloadCap(capTestTip, f.testCap(), nil)
		f.store.failWith(errors.NewStorageError("lock refused"))

		calls := func() int {
			f.store.mu.Lock()
			defer f.store.mu.Unlock()

			return f.store.calls
		}

		first, second := capTxHash("held-lock-fails"), capTxHash("held-after-the-failure")

		_, err := holdArrivals(t.Context(), f.stp, time.Second, []subtreepkg.Node{{Hash: first}}, [][]uint64{{capOverPosition}})
		require.NoError(t, err)

		f.stp.retryPendingCapDrops(t.Context())
		f.stp.retryPendingCapDrops(t.Context())
		require.Equal(t, 1, calls(), "no retry before a new drop")

		_, err = holdArrivals(t.Context(), f.stp, time.Second, []subtreepkg.Node{{Hash: second}}, [][]uint64{{capOverPosition}})
		require.NoError(t, err)

		f.stp.retryPendingCapDrops(t.Context())
		require.Equal(t, 2, calls(), "a new drop retries")

		f.stp.retryPendingCapDrops(t.Context())
		require.Equal(t, 2, calls(), "no retry inside the interval")

		f.stp.capLockFailedAt.Add(-int64(2 * time.Hour))
		f.stp.retryPendingCapDrops(t.Context())
		require.Equal(t, 3, calls(), "the interval passing retries with no new drop")

		f.store.failWith(nil)
		f.stp.lockPendingCapDrops(t.Context())
		require.Equal(t, 4, calls(), "the block path retries regardless")
		require.True(t, f.store.isLocked(first))
		require.True(t, f.store.isLocked(second))
		require.Zero(t, f.stp.capLockFailedSeq.Load())
	})

	// A block-movement drain re-checks its chunk under the round lock, so a hold recorded after the
	// drain's filter still keeps the held transaction's child out of its subtrees.
	t.Run("a block-movement drain refuses a child held after its filter", func(t *testing.T) {
		f := newCapFixture(t, true)
		f.stp.RecordReloadCap(capTestTip, f.testCap(), nil)

		held, child := capTxHash("held-mid-drain"), capTxHash("child-of-held-mid-drain")

		require.Equal(t, Admitted, f.stp.AddPositionedBatchBounded(
			[]subtreepkg.Node{{Hash: child, Fee: 1, SizeInBytes: 1}}, []*subtreepkg.TxInpoints{capInpoints(held)}, false, nil, []uint64{capFreshPosition}))

		// the hold lands after the drain's filters
		f.stp.capDrainFilteredHook = func() {
			f.stp.droppedMu.Lock()
			f.stp.recordCapDropLocked(held, capDrop{height: capTestTip, position: capOverPosition, locked: false})
			f.stp.droppedMu.Unlock()
		}

		var placed []chainhash.Hash

		require.NoError(t, f.stp.forEachDrainChunk(drainChunkItems, func(batches []*TxBatch) (int, error) {
			require.False(t, f.stp.capRound().TryAcquire(1), "the drain places its chunk under the round lock")

			for _, batch := range batches {
				for _, node := range batch.nodes {
					placed = append(placed, node.Hash)
				}
			}

			return 0, nil
		}))

		require.NotContains(t, placed, child)
		require.Contains(t, f.stp.capDropped, child, "refused as a late child")
	})

	// An intake hold that lands during a dequeue round waits until the round's transactions are in
	// subtrees, so the next round's walk finds a child the round admitted.
	t.Run("an intake hold waits for the dequeue round", func(t *testing.T) {
		f := newCapFixture(t, true)
		f.stp.RecordReloadCap(capTestTip, f.testCap(), nil)

		ctx, cancel := context.WithCancel(t.Context())
		t.Cleanup(cancel)

		held, child := capTxHash("held-mid-round"), capTxHash("child-of-held-mid-round")
		f.store.forkMined = map[chainhash.Hash]bool{held: true}

		holdDone := make(chan []bool, 1)

		var (
			once            sync.Once
			holdFinished    atomic.Bool
			pooledAtHold    atomic.Bool
			pooledAtRelease atomic.Bool
		)

		f.stp.capRoundHook = func(released bool) {
			if released {
				// the first round to release after the hold started is the one holding it off
				if !holdFinished.Load() && !pooledAtRelease.Load() {
					pooledAtRelease.Store(f.stp.GetCurrentTxMap().Exists(child))
				}

				return
			}

			once.Do(func() {
				// a request that ends while the round holds the lock gives up, holding nothing
				expired, cancelExpired := context.WithCancel(context.Background())
				cancelExpired()

				gaveUp, err := holdArrivals(expired, f.stp, time.Second, []subtreepkg.Node{{Hash: held}}, [][]uint64{{capOverPosition}})
				require.ErrorIs(t, err, context.Canceled)
				require.Nil(t, gaveUp)

				// and a live request stops waiting once its wait is up
				gaveUp, err = holdArrivals(context.Background(), f.stp, 10*time.Millisecond, []subtreepkg.Node{{Hash: held}}, [][]uint64{{capOverPosition}})
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.Nil(t, gaveUp)
				require.NotContains(t, f.stp.capDropped, held)

				go func() {
					got, err := holdArrivals(context.Background(), f.stp, 30*time.Second, []subtreepkg.Node{{Hash: held}}, [][]uint64{{capOverPosition}})
					require.NoError(t, err)
					pooledAtHold.Store(f.stp.GetCurrentTxMap().Exists(child))
					holdFinished.Store(true)
					holdDone <- got
				}()

				// the hold cannot be recorded while the round holds the lock
				time.Sleep(50 * time.Millisecond)
				require.False(t, holdFinished.Load())
			})
		}

		require.Equal(t, Admitted, f.stp.AddPositionedBatchBounded(
			[]subtreepkg.Node{{Hash: child, Fee: 1, SizeInBytes: 1}}, []*subtreepkg.TxInpoints{capInpoints(held)}, false, nil, []uint64{capFreshPosition}))

		f.stp.Start(ctx)
		t.Cleanup(func() { f.stp.Stop(context.Background()) })

		select {
		case got := <-holdDone:
			require.Equal(t, []bool{true}, got)
			require.True(t, pooledAtHold.Load(), "the round's child was in the pool before the hold was recorded")
			require.True(t, pooledAtRelease.Load(), "the round lets the hold in only after its insertion")
		case <-time.After(2 * time.Second):
			require.FailNow(t, "the hold never ran")
		}

		require.Eventually(t, func() bool { return f.store.isLocked(child) && !f.stp.GetCurrentTxMap().Exists(child) }, 2*time.Second, 5*time.Millisecond,
			"the round admitted the child before the hold, and the next round's walk takes it out")
	})

	// A drop recorded unlocked, then locked by a later drop, leaves nothing pending, in either order.
	t.Run("a pending drop locked by a later drop leaves nothing pending", func(t *testing.T) {
		f := newCapFixture(t, true)

		for _, order := range [][]bool{{false, true}, {true, false}} {
			hash := capTxHash(fmt.Sprintf("dropped-%t", order[0]))

			f.stp.droppedMu.Lock()
			for _, locked := range order {
				f.stp.recordCapDropLocked(hash, capDrop{height: capTestTip, position: capOverPosition, locked: locked})
			}
			f.stp.droppedMu.Unlock()

			require.Zero(t, f.stp.capPendingLock, "recorded locked %v", order)
		}
	})
}

// A block that mines a dropped hash takes it out of the set, and its mined write unlocks it, so a later
// child is admitted.
func TestRunningCapMinedDroppedParentReleasesItsChildren(t *testing.T) {
	f := newCapFixture(t, true)

	dropped := capTxHash("dropped")
	f.stp.RecordReloadCap(capTestTip, f.testCap(), capOverDrops(dropped))

	require.Empty(t, f.filter(capTx{capTxHash("early-child"), dropped, capFreshPosition}))

	f.moveForward(t, f.block(t, capTestTip, 2, dropped))
	require.NotContains(t, f.store.unlocked, dropped, "below lanes the block's mined write unlocks it, not block assembly")

	child := capTxHash("child")
	require.Equal(t, []chainhash.Hash{child}, f.filter(capTx{child, dropped, capFreshPosition + 1}),
		"a child of a dropped tx another miner has since mined is admitted")
}

// A held child rejoins when a block mines its parent before the cap drops it (a peer's block, one of the
// pool's own subtrees, or one moved onto before the hold lands); a parent mined as the lock lands keeps
// its child held until the move onto the block that mines it; a child pooled too leaves with its own block.
func TestRunningCapHeldChildRejoinsWhenItsParentIsMinedBeforeItsDrop(t *testing.T) {
	for _, c := range []struct {
		step          string
		minedAtLock   bool
		parentInPool  bool
		ownBlock      bool
		heldAfterMove bool
		childPooled   bool
		droppedChild  bool
	}{
		{step: "strict"},
		{step: "lanes"},
		{step: "strict", minedAtLock: true, parentInPool: true},
		{step: "lanes", minedAtLock: true, parentInPool: true},
		{step: "strict", ownBlock: true},
		{step: "lanes", ownBlock: true},
		{step: "strict", heldAfterMove: true},
		{step: "strict", ownBlock: true, childPooled: true},
		{step: "lanes", ownBlock: true, childPooled: true},
		{step: "strict", ownBlock: true, childPooled: true, droppedChild: true},
		{step: "lanes", ownBlock: true, childPooled: true, droppedChild: true},
	} {
		t.Run(fmt.Sprintf("%s, mined as the lock lands %v, own block %v, held after the move %v, child pooled %v, dropped child %v", c.step, c.minedAtLock, c.ownBlock, c.heldAfterMove, c.childPooled, c.droppedChild), func(t *testing.T) {
			f := newCapFixtureAt(t, c.step)

			parent := capTxHash("capped-parent")
			child := createCapRecord(t, f.store.Store, 0x51, capFreshPosition)

			if c.ownBlock {
				// the parent and two others fill a subtree of four with the coinbase placeholder; the
				// second may be the child, pooled before a resent hand-off holds it
				second := capTx{capTxHash("filler-1"), capTxHash("filler-parent"), capFreshPosition + 5}
				if c.childPooled {
					second = capTx{child, parent, capFreshPosition}
				}

				f.smallSubtrees(t, 4)
				f.pool(t, capTx{parent, capTxHash("capped-grandparent"), capOverPosition}, second,
					capTx{capTxHash("filler-2"), capTxHash("filler-parent"), capFreshPosition + 6})
				require.NotEmpty(t, f.stp.chainedSubtrees, "the parent's subtree is complete")
			} else {
				f.pool(t, capTx{parent, capTxHash("capped-grandparent"), capOverPosition})
			}

			hold := func() {
				_, err := f.stp.HoldChildrenOfCappedParents(t.Context(), time.Second,
					[]subtreepkg.Node{{Hash: child, Fee: 1, SizeInBytes: 1}}, []*subtreepkg.TxInpoints{capInpoints(parent)}, []uint64{capFreshPosition},
					[][]uint64{{capOverPosition}}, func([]bool) bool { return true })
				require.NoError(t, err)
				require.Contains(t, f.stp.capDropped, child, "held for its parent over the cap")
			}

			if c.heldAfterMove {
				// the validator still read the parent as unmined when block assembly had moved onto its block
				f.moveForward(t, f.block(t, capTestTip, 2, parent))
				hold()
				f.moveForward(t, f.block(t, capTestTip+1, 3, capTxHash("mined-1")))

				f.requireInPool(t, false, parent)
				f.requireInPool(t, true, child)
				require.NotContains(t, f.stp.capDropped, child)
				require.False(t, f.store.isLocked(child))

				return
			}

			hold()
			var droppedChild chainhash.Hash
			if c.droppedChild {
				droppedChild = createCapRecord(t, f.store.Store, 0x52, capFreshPosition+1)
				require.Empty(t, f.filter(capTx{droppedChild, child, capFreshPosition + 1}))
				require.Contains(t, f.stp.capDropped, droppedChild, "the pooled-and-dropped parent holds its child")
			}

			if c.childPooled && c.step == "lanes" {
				f.stp.lockPendingCapDrops(t.Context())
				require.True(t, f.store.isLocked(child), "the hold's lock landed")
			}

			mines := []chainhash.Hash{parent}

			switch {
			case c.minedAtLock && c.step == "lanes":
				f.installLaneIndex(t, capOverPosition)
				mines = []chainhash.Hash{capTxHash("mined-1")}
			case c.minedAtLock:
				f.store.setMined(parent)
				mines = []chainhash.Hash{capTxHash("mined-1")}
			default:
				f.nextRows = []uint64{capOverPosition}
			}

			if c.ownBlock {
				f.moveForward(t, f.ownBlock(t, capTestTip, 2))
			} else {
				f.moveForward(t, f.block(t, capTestTip, 2, mines...))
			}

			if c.childPooled {
				// the block mined the child: it is not dropped, and not put back in the pool
				f.requireInPool(t, false, parent, child)
				if c.droppedChild {
					f.requireInPool(t, true, droppedChild)
					require.NotContains(t, f.stp.capDropped, droppedChild, "the mined pooled-and-dropped parent's note releases its child")
					require.False(t, f.store.isLocked(droppedChild))
				}
				require.NotContains(t, f.stp.capDropped, child)
				require.Zero(t, f.stp.capDroppedCount.Load())
				require.Zero(t, f.stp.capPendingLock, "a lock still pending is not left counted")

				if c.step == "lanes" {
					// no block writes the record at lanes: block assembly unlocks it, and the move it
					// records holds its position for the lane judge
					require.False(t, f.store.isLocked(child), "the lock the hold took goes with the move")

					moves := f.stp.capMoveMined.Load()
					require.NotNil(t, moves)
					require.Contains(t, (*moves)[len(*moves)-1].positions, capFreshPosition)
				}

				return
			}

			f.requireInPool(t, c.parentInPool, parent)
			require.NotContains(t, f.stp.capDropped, parent)

			if c.parentInPool {
				f.requireInPool(t, false, child)
				require.Contains(t, f.stp.capDropped, child, "held until the parent's block is moved onto")

				f.moveForward(t, f.block(t, capTestTip+1, 3, parent))
				f.requireInPool(t, false, parent)
			}

			f.requireInPool(t, true, child)
			require.NotContains(t, f.stp.capDropped, child)
			require.False(t, f.store.isLocked(child))
		})
	}
}

// At lanes no block writes a record, so block assembly unlocks what the cap dropped once it moves onto
// the block that mines it: block 101 mines stuck after block assembly, still on block 100, locked it.
// A dropped child the block leaves rejoins the pool unless the lane index finds it mined.
func TestRunningCapAtLanesTheMoveOntoTheMiningBlockUnlocks(t *testing.T) {
	for _, c := range []struct {
		name        string
		minesChild  bool
		childMined  bool
		unjudged    bool
		childInPool bool
	}{
		{"the block mines the root and its child", true, false, false, false},
		{"the block mines the root, and its child rejoins the pool", false, false, false, true},
		{"the block mines the root, and a child the lane index finds mined stays out", false, true, false, false},
		{"the block mines the root, and a child the lane index cannot judge waits for the next block", false, false, true, false},
	} {
		for _, rowsOnly := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, block 101 in the index without rows %t", c.name, rowsOnly), func(t *testing.T) {
				f := newCapFixtureAt(t, "lanes")

				stuck := capTxHash("stuck")
				child := createCapRecord(t, f.store.Store, 0x61, capFreshPosition)
				f.pool(t, capTx{stuck, capTxHash("stuck-parent"), capOverPosition}, capTx{child, stuck, capFreshPosition})

				f.moveForward(t, f.block(t, capTestTip, 2, capTxHash("mined-1")))
				f.requireInPool(t, false, stuck, child)
				require.True(t, f.store.isLocked(stuck), "locked while block assembly is on block 100")
				require.True(t, f.store.isLocked(child))

				if c.childMined {
					f.installLaneIndex(t, capFreshPosition)
				}

				if c.unjudged {
					f.installLaneIndexWith(t, capQuietPosition)
				}

				// the lane index has not loaded block 101 yet, or holds it without its rows
				f.indexLags = !rowsOnly

				mines := []chainhash.Hash{stuck}
				if c.minesChild {
					mines = append(mines, child)
				}

				f.moveForward(t, f.block(t, capTestTip+1, 3, mines...))

				// a child retrying its refused spend once the unlock lands, before the index loads block 101
				held, err := holdArrivals(t.Context(), f.stp, time.Second, []subtreepkg.Node{{Hash: capTxHash("late-child")}}, [][]uint64{{capOverPosition}})
				require.NoError(t, err)
				require.Nil(t, held, "a child of a parent the move's block mined is not held")

				require.False(t, f.store.isLocked(stuck), "unlocked by the move onto the block that mined it")
				require.NotContains(t, f.stp.capDropped, stuck)
				f.requireInPool(t, false, stuck)
				f.requireInPool(t, c.childInPool, child)
				stillDropped := c.childMined || c.unjudged
				require.Equal(t, stillDropped, f.store.isLocked(child), "the child is unlocked unless it stays dropped")
				require.Equal(t, stillDropped, f.stp.capDropped[child].locked)

				if c.unjudged {
					f.installLaneIndex(t)
					f.moveForward(t, f.block(t, capTestTip+2, 2, capTxHash("mined-3")))
					f.requireInPool(t, true, child)
					require.False(t, f.store.isLocked(child), "the next block puts it back once the index can judge")
				}
			})
		}
	}
}

// At lanes the lane index can hold block assembly's block and its parents before their rows, or not at
// all yet. The drops those moves mined are judged mined from the moves block assembly recorded, so a
// child arriving then, during a later move too, is not held.
func TestRunningCapAtLanesJudgesAMovesMinedDropsUntilTheIndexHasTheirRows(t *testing.T) {
	for _, c := range []struct {
		rowsOnly, empty102 bool
		// more is the moves after block 102, so the next move would push block 101's off a record
		// that kept no more than capMovesKept
		more int
	}{{false, false, 0}, {true, false, 0}, {false, true, 0}, {true, true, 0}, {true, false, capMovesKept - 2}} {
		rowsOnly := c.rowsOnly

		t.Run(fmt.Sprintf("blocks in the index without rows %t, block 102 empty %t, moves after it %d", c.rowsOnly, c.empty102, c.more), func(t *testing.T) {
			f := newCapFixtureAt(t, "lanes")

			stuck := capTxHash("stuck")
			f.pool(t, capTx{stuck, capTxHash("stuck-parent"), capOverPosition})
			f.moveForward(t, f.block(t, capTestTip, 2, capTxHash("mined-1")))
			require.True(t, f.store.isLocked(stuck))

			forkPoint := *f.tip.Hash()
			f.indexLags = !rowsOnly
			f.moveForward(t, f.block(t, capTestTip+1, 3, stuck))
			if c.empty102 {
				f.moveForward(t, f.block(t, capTestTip+2, 2))
			} else {
				f.moveForward(t, f.block(t, capTestTip+2, 2, capTxHash("mined-3")))
			}

			for i := range c.more {
				f.moveForward(t, f.block(t, capTestTip+3+uint32(i), 2))
			}

			late := []subtreepkg.Node{{Hash: capTxHash("late-child")}}
			held, err := holdArrivals(t.Context(), f.stp, time.Second, late, [][]uint64{{capOverPosition}})
			require.NoError(t, err)
			require.Nil(t, held, "a child of a parent block 101 mined is not held on block 102")

			// the next move records itself before block assembly's block changes, and a failed one
			// takes its record back
			moves := len(*f.stp.capMoveMined.Load())
			onto, parent := capTxHash("block-103"), *f.tip.Hash()
			forgotten := f.stp.forgetMinedCapDrops(nil, 0, &onto, &parent)

			held, err = holdArrivals(t.Context(), f.stp, time.Second, late, [][]uint64{{capOverPosition}})
			require.NoError(t, err)
			require.Nil(t, held, "nor during the next move")

			f.stp.restoreForgottenCapDrops(forgotten)
			require.Len(t, *f.stp.capMoveMined.Load(), moves)

			if c.more != 0 {
				return
			}

			// a branch abandoned by a reorg takes no place from the moves block assembly's block
			// follows: the longest whose own moves still hold block 101's
			at := *f.tip.Hash()
			for i := range capMovesKept - 1 {
				next := capTxHash(fmt.Sprintf("fork-%d", i))
				f.stp.forgetMinedCapDrops(nil, 0, &next, &at)
				at = next
			}

			f.stp.forgetMinedCapDrops(nil, 0, &onto, &parent)

			held, err = holdArrivals(t.Context(), f.stp, time.Second, late, [][]uint64{{capOverPosition}})
			require.NoError(t, err)
			require.Nil(t, held, "nor after a branch longer than the record")

			// nor while a reorg onto another branch from block 100 is under way
			winner := capTxHash("winner")
			f.stp.forgetMinedCapDrops(nil, 0, &winner, &forkPoint)

			held, err = holdArrivals(t.Context(), f.stp, time.Second, late, [][]uint64{{capOverPosition}})
			require.NoError(t, err)
			require.Nil(t, held, "nor while a reorg that abandons block 101 is under way")
		})
	}
}

// A catch-up that fails part-way puts back the drops its earlier blocks mined, so the next block does
// not unlock a capped transaction the chain no longer mines.
func TestRunningCapAtLanesAFailedCatchUpKeepsItsBlocksDropsLocked(t *testing.T) {
	f := newCapFixtureAt(t, "lanes")

	stuck := capTxHash("stuck")
	f.pool(t, capTx{stuck, capTxHash("stuck-parent"), capOverPosition})
	f.moveForward(t, f.block(t, capTestTip, 2, capTxHash("mined-1")))
	require.True(t, f.store.isLocked(stuck))

	before, moves := f.tip, f.stp.capMoveMined.Load()

	mines := f.block(t, capTestTip+1, 3, stuck)
	empty := f.block(t, capTestTip+2, 2)
	fails := f.block(t, capTestTip+3, 3, capTxHash("mined-4"))
	missing := chainhash.HashH([]byte("catch-up-missing-subtree"))
	fails.Subtrees = []*chainhash.Hash{&missing}

	require.Error(t, f.stp.reorgBlocks(t.Context(), []*model.Block{}, []*model.Block{mines, empty, fails}))
	require.Equal(t, before.Hash(), f.stp.GetCurrentBlockHeader().Hash(), "the catch-up rolled back")
	require.Contains(t, f.stp.capDropped, stuck, "its block's mined drop is put back")
	require.NotContains(t, f.stp.capReadmitFrom, stuck, "with the note its block set taken back")
	require.NotContains(t, f.stp.capUnlockPending, stuck, "without the unlock its block queued")
	require.Equal(t, moves, f.stp.capMoveMined.Load(), "and its recorded moves")

	f.tip = before
	f.moveForward(t, f.block(t, capTestTip+1, 2, capTxHash("other")))
	require.True(t, f.store.isLocked(stuck), "the next block does not unlock it")

	// until block assembly's block is put back, the records cover the catch-up's last block and the
	// one before it
	f.stp.catchUpRollbackPinned = true
	at, first, second := *f.tip.Hash(), capTxHash("catch-up-first"), capTxHash("catch-up-second")
	prior := f.stp.capMoveMined.Load()
	f.stp.keepForCatchUpRollback(f.stp.forgetMinedCapDrops(nil, 0, &first, &at))
	f.stp.keepForCatchUpRollback(f.stp.forgetMinedCapDrops(nil, 0, &second, &first))

	finish := f.stp.restoreCatchUpCapDrops()
	f.stp.catchUpRollbackPinned = false

	var blocks []chainhash.Hash
	for _, m := range *f.stp.capMoveMined.Load() {
		blocks = append(blocks, m.block)
	}

	require.Subset(t, blocks, []chainhash.Hash{at, first, second})

	finish()
	require.Equal(t, prior, f.stp.capMoveMined.Load())
}

// At lanes a parent mined before its child was dropped is neither noted nor in the recorded moves, so
// while the lane index lacks that block's rows, "unmined" may be a block without rows. The dropped
// child waits for the next block rather than staying dropped.
func TestRunningCapAtLanesReadmitWaitsForTheRowsOfAParentsBlock(t *testing.T) {
	f := newCapFixtureAt(t, "lanes")
	// keeps no mined set, so only the index can say the parent never dropped was mined
	f.stp.settings.BlockAssembly.MinedTxSetRetention = 0

	stuck := capTxHash("stuck")
	other := createCapRecord(t, f.store.Store, 0x71, capFreshPosition)
	child := createCapRecord(t, f.store.Store, 0x72, capFreshPosition+1)
	sibling := createCapRecord(t, f.store.Store, 0x73, capFreshPosition+2)
	// the child spends the sibling, a dropped child of the dropped parent, and the parent never dropped
	twoParents := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{sibling, other}, []uint32{1, 0, 1, 0})
	oneParent := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{stuck}, []uint32{1, 1})

	f.pool(t, capTx{stuck, capTxHash("stuck-parent"), capOverPosition}, capTx{other, capTxHash("other-parent"), capFreshPosition})
	require.NoError(t, f.stp.AddNodesDirectly([]*utxo.UnminedTransaction{
		{Node: &subtreepkg.Node{Hash: sibling, Fee: 1, SizeInBytes: 1}, TxInpoints: &oneParent, LanePosition: capFreshPosition + 2},
		{Node: &subtreepkg.Node{Hash: child, Fee: 1, SizeInBytes: 1}, TxInpoints: &twoParents, LanePosition: capFreshPosition + 1},
	}, true))

	// the block that drops them also mines the parent never dropped, before the child is dropped; block
	// 101 mines the dropped one, and the index holds both without their rows
	f.moveForward(t, f.block(t, capTestTip, 2, capTxHash("mined"), other))
	minesOther := f.laneID()
	f.requireInPool(t, false, stuck, child, sibling)

	failures := promtestutil.ToFloat64(prometheusRunningCapReadmitReadFailures)

	f.moveForward(t, f.block(t, capTestTip+1, 3, stuck))
	f.requireInPool(t, false, child)
	f.requireInPool(t, true, sibling)
	require.InDelta(t, 0, promtestutil.ToFloat64(prometheusRunningCapReadmitReadFailures)-failures, 0, "waiting on the index is not a read failure")

	_, err := f.laneIdx.FillRows(minesOther, capRows(t, capFreshPosition))
	require.NoError(t, err)

	f.moveForward(t, f.block(t, capTestTip+2, 2, capTxHash("next")))
	f.requireInPool(t, true, child)

	// a drop whose own position the index cannot judge waits too, and the rest of its batch goes on;
	blind := createCapRecord(t, f.store.Store, 0x75, 0)
	fresh := createCapRecord(t, f.store.Store, 0x76, capFreshPosition+3)
	none := &subtreepkg.TxInpoints{}

	// and so does a drop whose parent's position it cannot judge
	blindParent := createCapRecord(t, f.store.Store, 0x77, 0)
	spendsBlind := createCapRecord(t, f.store.Store, 0x78, capFreshPosition+4)
	onBlind := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{blindParent}, []uint32{1, 0})

	ok, waiting, retry, err := f.stp.capReadmittable(t.Context(), capTestTip+2, []chainhash.Hash{blind, spendsBlind, fresh}, []capDrop{{inpoints: none}, {inpoints: &onBlind}, {inpoints: none}}, nil)
	require.NoError(t, err)
	require.NoError(t, retry)
	require.Equal(t, []bool{false, false, true}, ok)
	require.Equal(t, []bool{true, true, false}, waiting)
}

// The judge does not read the move records while a replacement of them is under way, so it never
// pairs block assembly's block with records half replaced.
func TestRunningCapAtLanesJudgeWaitsForAReplacementOfTheMoves(t *testing.T) {
	f := newCapFixtureAt(t, "lanes")

	f.stp.capMoveGen.Add(1)

	judged := make(chan *capLaneJudge, 1)
	go func() { judged <- f.stp.newCapLaneJudge() }()

	require.Never(t, func() bool { return len(judged) != 0 }, 50*time.Millisecond, 5*time.Millisecond)

	moves := []capMove{{block: *f.tip.Hash(), parent: *f.tip.HashPrevBlock, positions: map[uint64]struct{}{capOverPosition: {}}}}
	f.stp.capMoveMined.Store(&moves)
	f.stp.capMoveGen.Add(1)

	select {
	case j := <-judged:
		require.Equal(t, capLaneMined, j.judge(capOverPosition), "it reads the records the replacement left")
	case <-time.After(5 * time.Second):
		t.Fatal("the judge never read the records")
	}
}

// At lanes the pruner can delete a locked record once its delete height passes. Unlocking a batch that
// holds one unlocks the rest and passes over it, rather than failing the batch on every block.
func TestRunningCapUnlockPassesOverAMissingRecord(t *testing.T) {
	f := newCapFixtureAt(t, "lanes")

	gone, live := capTxHash("gone"), createCapRecord(t, f.store.Store, 0x74, capFreshPosition)
	f.store.mu.Lock()
	f.store.locked[live] = true
	f.store.missing = map[chainhash.Hash]bool{gone: true}
	f.store.mu.Unlock()

	f.stp.unlockReadmitted(t.Context(), []chainhash.Hash{gone, live})
	require.Equal(t, []chainhash.Hash{live}, f.stp.capUnlockPending, "the next block retries only the record still held")

	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	attempts := f.store.attempts.Load()
	require.Equal(t, []chainhash.Hash{gone, live}, f.stp.capHeld(cancelled, []chainhash.Hash{gone, live}), "a read cut off keeps what it did not read")
	require.Equal(t, attempts, f.store.attempts.Load(), "and reads nothing once cancelled")

	retry := f.stp.capUnlockPending
	f.stp.capUnlockPending = nil
	f.stp.unlockReadmitted(t.Context(), retry)

	require.False(t, f.store.isLocked(live))
	require.Empty(t, f.stp.capUnlockPending)

	// a read that fails keeps every hash
	f.store.mu.Lock()
	f.store.readErr = errors.NewStorageError("read failed")
	f.store.mu.Unlock()
	require.Equal(t, []chainhash.Hash{gone, live}, f.stp.capHeld(t.Context(), []chainhash.Hash{gone, live}))

	f.store.mu.Lock()
	f.store.readErr = nil
	f.store.mu.Unlock()

	// reads past the deadline stop between batches, keeping those not read
	readKeys, timeout := capReadmitReadKeys, capStoreTimeout
	capReadmitReadKeys, capStoreTimeout = 1, 50*time.Millisecond
	f.store.readDelay = capStoreTimeout + 10*time.Millisecond

	t.Cleanup(func() { capReadmitReadKeys, capStoreTimeout = readKeys, timeout })

	ghost := capTxHash("ghost")
	require.Equal(t, []chainhash.Hash{live, ghost}, f.stp.capHeld(t.Context(), []chainhash.Hash{gone, live, ghost}))
}

// At lanes a lock that failed part way is undone at the next block, not at once: a failed lock can
// still have writes in flight when its deadline or the store's batcher wait ends. A hash that block
// drops again keeps its lock.
func TestRunningCapAtLanesUndoesAFailedLockAtTheNextBlock(t *testing.T) {
	shortCapStoreTimeout(t)

	f := newCapFixtureAt(t, "lanes")

	stuck, child := capTxHash("stuck"), capTxHash("stuck-child")
	f.pool(t, capTx{stuck, capTxHash("stuck-parent"), capOverPosition}, capTx{child, stuck, capFreshPosition})

	f.store.failNextWith(errors.NewStorageError("lock refused"), 1, 1)
	f.moveForward(t, f.block(t, capTestTip, 2, capTxHash("mined-1")))
	f.requireInPool(t, true, stuck, child)
	require.True(t, f.store.isLocked(stuck), "the undo waits for the next block")

	// the next block cannot judge, so nothing is dropped again
	f.installLaneIndexWith(t, capQuietPosition)
	f.moveForward(t, f.block(t, capTestTip+1, 3, capTxHash("mined-2")))
	f.requireInPool(t, true, stuck, child)
	require.False(t, f.store.isLocked(stuck), "unlocked at the next block")
}

// At lanes the cap judges on block assembly's chain, not the lane index's tip: with block 101, which
// mines stuck, already in the index while block assembly moves onto block 100, stuck is locked on
// block 100 and unlocked by the move onto block 101.
func TestRunningCapAtLanesJudgesOnBlockAssemblysChainNotTheIndexTip(t *testing.T) {
	f := newCapFixtureAt(t, "lanes")

	stuck := capTxHash("stuck")
	f.pool(t, capTx{stuck, capTxHash("stuck-parent"), capOverPosition})

	block100 := f.block(t, capTestTip, 2, capTxHash("mined-1"))
	f.nextRows = []uint64{capOverPosition}
	block101 := f.block(t, capTestTip+1, 3, stuck)

	f.moveForward(t, block100)
	f.requireInPool(t, false, stuck)
	require.True(t, f.store.isLocked(stuck), "unmined on block 100, though the index's tip mined it")

	f.moveForward(t, block101)
	require.False(t, f.store.isLocked(stuck))
	require.NotContains(t, f.stp.capDropped, stuck)
}

// At lanes a block can mine a record after the cap judged it unmined and before the store locks it.
// The move onto that block unlocks it and keeps it out of the pool, for each lock of a drop the cap
// keeps. A drop over the cap that expires is forgotten still locked, and has no row here.
func TestRunningCapAtLanesTheMoveUnlocksARecordMinedAsTheLockLands(t *testing.T) {
	target, root := capTxHash("target"), capTxHash("target-root")

	// expired drops target a full retention below the cap published for block assembly's block
	expired := func(_ *testing.T, fixture *capFixture) {
		fixture.stp.RecordReloadCap(capTestTip-1-capTestKeep, fixture.testCap(), capDropsAt(capFreshPosition, target))
		fixture.stp.RecordReloadCap(capTestTip-1, fixture.testCap(), nil)
	}

	for _, tc := range []struct {
		name string
		// add leaves target where the next block's cap pass locks it
		add func(*testing.T, *capFixture)
		// lockCall is the LockUnmined call, counted from 1, that locks target
		lockCall int
		// mines is what the racing block mines, and rows the lane positions those take
		mines []chainhash.Hash
		rows  []uint64
	}{
		{"over the cap", func(t *testing.T, fixture *capFixture) {
			fixture.pool(t, capTx{target, capTxHash("target-parent"), capOverPosition})
		}, 1, []chainhash.Hash{target}, []uint64{capOverPosition}},
		{"a pooled descendant", func(t *testing.T, fixture *capFixture) {
			fixture.pool(t, capTx{root, capTxHash("root-parent"), capOverPosition}, capTx{target, root, capFreshPosition})
		}, 2, []chainhash.Hash{root, target}, []uint64{capOverPosition, capFreshPosition}},
		{"an arrival", func(t *testing.T, fixture *capFixture) {
			require.Empty(t, fixture.filter(capTx{target, capTxHash("target-parent"), capOverPosition}))
		}, 1, []chainhash.Hash{target}, []uint64{capOverPosition}},
		{"an expired drop not over the cap", expired, 1, []chainhash.Hash{target}, []uint64{capFreshPosition}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newCapFixtureAt(t, "lanes")
			tc.add(t, fixture)

			before := fixture.block(t, capTestTip, 2, capTxHash("mined-1"))
			fixture.indexLags = true
			mining := fixture.block(t, capTestTip+1, 3, tc.mines...)

			// the racing block's rows reach the index after the judge answered and before the lock
			calls := 0
			fixture.store.onLock = func() {
				calls++
				if calls != tc.lockCall {
					return
				}

				require.False(t, fixture.store.isLocked(target), "not locked yet as the rows land")
				fixture.indexBlock(t, mining.Header, tc.rows...)
			}

			fixture.moveForward(t, before)

			view, loaded := fixture.laneIdx.Snapshot().ViewFrom(*mining.Header.Hash())
			require.True(t, loaded, "the rows landed")
			require.True(t, view.Lookup(tc.rows[len(tc.rows)-1]).Mined, "the racing block mines target")
			require.True(t, fixture.store.isLocked(target), "judged unmined, so the lock landed")

			fixture.moveForward(t, mining)

			require.False(t, fixture.store.isLocked(target), "target unlocked by the move onto the block that mined it")
			fixture.requireInPool(t, false, target)
			require.NotContains(t, fixture.stp.capDropped, target)

			for _, hash := range tc.mines {
				require.False(t, fixture.store.isLocked(hash), "%s unlocked by the move onto the block that mined it", hash)
				fixture.requireInPool(t, false, hash)
				require.NotContains(t, fixture.stp.capDropped, hash)
			}
		})
	}
}

// At lanes a dropped hash is judged by the lane index at expiry and on arrival: one a block of block
// assembly's chain mined is forgotten and unlocked, as the block's mined write unlocks it below lanes,
// and one the index cannot judge is kept. A queued unlock runs with no cap published too.
func TestRunningCapAtLanesForgetsAndUnlocksADropTheLaneIndexFindsMined(t *testing.T) {
	shortCapStoreTimeout(t)

	t.Run("expiry", func(t *testing.T) {
		f := newCapFixtureAt(t, "lanes")

		mined, unmined := capTxHash("mined"), capTxHash("unmined")
		f.stp.RecordReloadCap(capTestTip, f.testCap(), capOverDrops(mined))
		f.stp.RecordReloadCap(capTestTip, f.testCap(), capDropsAt(lane.Pack(capTestLane, 7), unmined))
		require.NoError(t, f.store.SetLocked(t.Context(), []chainhash.Hash{mined, unmined}, true))

		view := f.capView(capTestTip + capTestKeep)

		lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
		f.stp.expireCapDrops(t.Context(), view)
		require.Equal(t, int64(2), f.stp.capDroppedCount.Load(), "one the lane index cannot judge is kept")

		f.installLaneIndex(t, capOverPosition)
		f.stp.expireCapDrops(t.Context(), view)
		require.Zero(t, f.stp.capDroppedCount.Load())

		f.stp.readmitCapDrops(t.Context(), view)
		require.False(t, f.store.isLocked(mined), "a block mined it, so it is unlocked")
		require.True(t, f.store.isLocked(unmined), "one over the cap and unmined stays locked when forgotten")
	})

	t.Run("arrival", func(t *testing.T) {
		f := newCapFixtureAt(t, "lanes")
		f.installLaneIndex(t, capOverPosition)
		f.stp.RecordReloadCap(capTestTip, f.testCap(), nil)

		late := capTxHash("late")
		require.Empty(t, f.filter(capTx{late, capTxHash("late-parent"), capOverPosition}), "kept out by its own position")

		// an earlier lock that failed part way left it locked
		require.NoError(t, f.store.SetLocked(t.Context(), []chainhash.Hash{late}, true))

		f.stp.lockPendingCapDrops(t.Context())
		require.NotContains(t, f.stp.capDropped, late, "a block mined it, so it is forgotten")

		f.stp.readmitCapDrops(t.Context(), nil)
		require.False(t, f.store.isLocked(late), "and unlocked, with no cap published")
	})
}

// At lanes a dropped transaction rejoins by its lane position: a fork block that took it, else the side
// of the next rule change it was handed out on; just past the last change only the fork block counts. A
// grant read that fails, hangs or cannot judge fails the pass; an unread fork row makes only its own wait.
func TestRunningCapAtLanesReadmitsByTheEraOfThePosition(t *testing.T) {
	granted := func(grants []lane.CapGrant, unknown ...uint8) func() (*lane.Cap, error) {
		return func() (*lane.Cap, error) { return &lane.Cap{Grants: grants, Unknown: unknown}, nil }
	}
	noBlock := func() (*lane.Cap, error) { return nil, errors.NewNotFoundError("no block is stored that high") }
	failed := func() (*lane.Cap, error) { return nil, errors.NewStorageError("read failed") }
	grant := []lane.CapGrant{{Lane: capTestLane, First: capTestFirst + 100}}
	noCap := func() (*lane.Cap, error) { return nil, nil }

	// the one row that sets no reader at all
	const noReader = "no lane cap reader"

	for _, c := range []struct {
		name string
		era  txEra
		// read answers the grant read, nil when none may be made
		read  func() (*lane.Cap, error)
		reads int
		// want is for positions 150, 210, 220 (taken by a fork block at height 1) and 160 (taken by
		// a fork block at height 150)
		want    []bool
		wantErr string
	}{
		// the tip is within the retention of the activation: only a fork block inside the era admits
		{"activation below the tip", txEra{lo: 101, hi: lastEraHi}, granted(grant), 0, []bool{false, false, false, true}, ""},
		{"activation below the tip, a failing read", txEra{lo: 101, hi: lastEraHi}, failed, 0, []bool{false, false, false, true}, ""},
		{"activation past the retention", txEra{lo: 90, hi: lastEraHi}, nil, 0, []bool{true, true, false, true}, ""},
		{"activation the retention below the tip", txEra{lo: capTestTip + 2 - capTestRetention, hi: lastEraHi}, nil, 0, []bool{true, true, false, true}, ""},
		{"activation one short of the retention", txEra{lo: capTestTip + 3 - capTestRetention, hi: lastEraHi}, nil, 0, []bool{false, false, false, true}, ""},
		{"activation above the tip", txEra{lo: 0, hi: 200}, granted(grant), 1, []bool{true, false, true, true}, ""},
		{"another lane unknown", txEra{lo: 0, hi: 200}, granted(grant, capTestLane+1), 1, []bool{true, false, true, true}, ""},
		{"unknown lane", txEra{lo: 0, hi: 200}, granted(nil, capTestLane), 1, nil, fmt.Sprintf("lane %d", capTestLane)},
		{"no grant", txEra{lo: 0, hi: 200}, granted(nil), 1, []bool{false, false, true, true}, ""},
		{"no block past the activation", txEra{lo: 0, hi: 200}, noBlock, 1, []bool{true, true, true, true}, ""},
		{"failed read", txEra{lo: 0, hi: 200}, failed, 1, nil, "read failed"},
		{"a read with no cap", txEra{lo: 0, hi: 200}, noCap, 1, nil, "no lane cap returned"},
		{"no reader", txEra{lo: 0, hi: 200}, nil, 0, nil, noReader},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCapFixtureAt(t, "lanes")

			positions := []uint64{capFreshPosition, capFreshPosition + 60, capFreshPosition + 70, capFreshPosition + 10}
			for i, height := range []uint32{1, 150} {
				require.NoError(t, f.laneIdx.AddBlock(lane.IndexBlock{ID: 5000 + height, Height: height, Hash: chainhash.HashH([]byte{byte(height)}), Parent: *f.tip.HashPrevBlock}, capRows(t, positions[2+i])))
			}

			require.NoError(t, f.laneIdx.SetTip(*f.tip.Hash()))

			order := make([]chainhash.Hash, len(positions))
			drops := make([]capDrop, len(positions))

			for i, pos := range positions {
				order[i] = createCapRecord(t, f.store.Store, byte(0x81+i), pos)
				drops[i] = capDrop{inpoints: &subtreepkg.TxInpoints{}}
			}

			var reads int

			f.stp.laneCapRead = func(context.Context, *chainhash.Hash, uint32) (*lane.Cap, error) {
				reads++

				if c.read == nil {
					return nil, errors.NewStorageError("no grant read expected")
				}

				return c.read()
			}

			if c.wantErr == noReader {
				f.stp.laneCapRead = nil
			}

			f.stp.txEra.Store(&c.era)

			ok, _, retry, err := f.stp.capReadmittable(t.Context(), capTestTip+2, order, drops, nil)
			if c.wantErr != "" {
				require.ErrorContains(t, err, c.wantErr)

				return
			}

			require.NoError(t, err)
			require.NoError(t, retry)
			require.Equal(t, c.want, ok)
			require.Equal(t, c.reads, reads, "one read for the bound, however many transactions, and none in the window")
		})
	}

	t.Run("a grant read that never answers", func(t *testing.T) {
		shortCapStoreTimeout(t)

		f := newCapFixtureAt(t, "lanes")
		f.installLaneIndex(t, capOverPosition)

		// the parent is mined by its position; its dropped child is noted to rejoin
		parent := createCapRecord(t, f.store.Store, 0x81, capOverPosition)
		child := createCapRecord(t, f.store.Store, 0x82, capFreshPosition)
		childDrop := capDropsAt(capFreshPosition, child)
		childDrop[child].TxInpoints = capInpoints(parent)
		f.stp.RecordReloadCap(capTestTip, f.testCap(), childDrop)
		require.NoError(t, f.store.SetLocked(t.Context(), []chainhash.Hash{child}, true))

		f.stp.droppedMu.Lock()
		f.stp.noteCapReadmitLocked(parent, 0)
		f.stp.droppedMu.Unlock()

		var answers atomic.Bool

		f.stp.laneCapRead = func(ctx context.Context, _ *chainhash.Hash, _ uint32) (*lane.Cap, error) {
			if !answers.Load() {
				<-ctx.Done()

				return nil, ctx.Err()
			}

			return &lane.Cap{Grants: grant}, nil
		}
		f.stp.txEra.Store(&txEra{lo: 0, hi: 200})

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		done := make(chan struct{})

		go func() {
			defer close(done)
			f.stp.readmitCapDrops(ctx, f.capView(capTestTip+1))
		}()

		select {
		case <-done:
		case <-time.After(5 * time.Second):
			cancel()
			<-done
			require.Fail(t, "the grant read ran past the store deadline")
		}

		f.requireInPool(t, false, child)
		require.Contains(t, f.stp.capDropped, child)

		answers.Store(true)
		f.stp.readmitCapDrops(t.Context(), f.capView(capTestTip+1))

		f.requireInPool(t, true, child)
		require.False(t, f.store.isLocked(child))
	})

	t.Run("a spilled fork row", func(t *testing.T) {
		f := newCapFixtureAt(t, "lanes")

		// only the fork block's row can admit the position, above the row's first hole
		spilled := capRows(t, capFreshPosition+20, capFreshPosition+22)
		over := lane.NewOverflow(0, func(context.Context, uint32) ([]lane.MapRow, error) { return spilled, nil }, time.Second)
		f.laneIdx, f.laneIDs = lane.NewIndexWithOverflow(lanetest.Depth, over), 0
		f.indexBlock(t, f.tip, lane.Pack(capTestLane, 1))
		require.NoError(t, f.laneIdx.AddBlock(lane.IndexBlock{ID: 5150, Height: 150, Hash: chainhash.HashH([]byte("fork")), Parent: *f.tip.HashPrevBlock}, spilled))
		require.NoError(t, f.laneIdx.SetTip(*f.tip.Hash()))
		lanereader.InstallIndex(ulogger.TestLogger{}, f.laneIdx)

		order := []chainhash.Hash{
			createCapRecord(t, f.store.Store, 0x81, capFreshPosition+60),
			createCapRecord(t, f.store.Store, 0x82, capFreshPosition+22),
		}
		drops := []capDrop{{inpoints: &subtreepkg.TxInpoints{}}, {inpoints: &subtreepkg.TxInpoints{}}}

		f.stp.laneCapRead = func(context.Context, *chainhash.Hash, uint32) (*lane.Cap, error) {
			return nil, errors.NewStorageError("nothing reads the grants just past the activation")
		}
		f.stp.txEra.Store(&txEra{lo: 101, hi: lastEraHi})

		ok, waiting, retry, err := f.stp.capReadmittable(t.Context(), capTestTip+2, order, drops, nil)
		require.NoError(t, err)
		require.NoError(t, retry)
		require.Equal(t, []bool{false, false}, ok)
		require.Equal(t, []bool{false, true}, waiting, "only the one whose fork row is unread waits")

		require.NoError(t, over.Wait(t.Context()))

		ok, waiting, retry, err = f.stp.capReadmittable(t.Context(), capTestTip+2, order, drops, nil)
		require.NoError(t, err)
		require.NoError(t, retry)
		require.Equal(t, []bool{false, true}, ok, "the next pass dates it by the fork block")
		require.Equal(t, []bool{false, false}, waiting)
	})
}

// createCapRecord creates an unmined record at the lane position, spending a parent that is not stored.
func createCapRecord(t *testing.T, store utxo.Store, seed byte, position uint64) chainhash.Hash {
	t.Helper()

	parentHash := chainhash.Hash{0x7b, seed}

	tx := bt.NewTx()
	tx.Inputs = []*bt.Input{{PreviousTxOutIndex: 0, PreviousTxSatoshis: 2000, UnlockingScript: bscript.NewFromBytes([]byte{})}}
	require.NoError(t, tx.Inputs[0].PreviousTxIDAdd(&parentHash))
	require.NoError(t, tx.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000+uint64(seed)))

	_, _, err := store.SpendAndCreate(t.Context(), tx, capTestTip-5, utxo.WithCreateOnly(), utxo.WithLanePosition(position))
	require.NoError(t, err)

	return *tx.TxIDChainHash()
}

// When a block mines a dropped parent, its dropped descendants whose own positions are not over the cap
// rejoin the pool, parents first, and are unlocked. One spending another parent still unmined outside
// the pool, one whose own position is over the cap, one in a conflict and one already mined stay out.
func TestRunningCapMinedDroppedParentReadmitsItsDroppedDescendants(t *testing.T) {
	f := newCapFixture(t, true)

	// the store is read a few keys at a time
	readKeys := capReadmitReadKeys
	capReadmitReadKeys = 4
	t.Cleanup(func() { capReadmitReadKeys = readKeys })

	stuck := capTxHash("stuck")
	child := createCapRecord(t, f.store.Store, 0x61, capFreshPosition)
	grandchild := createCapRecord(t, f.store.Store, 0x62, capFreshPosition+1)
	outside := createCapRecord(t, f.store.Store, 0x63, capFreshPosition+2)
	blocked := createCapRecord(t, f.store.Store, 0x64, capFreshPosition+3)
	conflicted := createCapRecord(t, f.store.Store, 0x65, capFreshPosition+4)
	oldArrival := createCapRecord(t, f.store.Store, 0x66, capOverPosition)
	minedElsewhere := createCapRecord(t, f.store.Store, 0x67, capFreshPosition+5)
	arrived := createCapRecord(t, f.store.Store, 0x68, capFreshPosition+6)
	conflictedChild := createCapRecord(t, f.store.Store, 0x69, capFreshPosition+7)
	unreadable := createCapRecord(t, f.store.Store, 0x6a, capFreshPosition+14)
	unreadableGrandchild := createCapRecord(t, f.store.Store, 0x6b, capFreshPosition+15)

	// each spends stuck and child, so goes after child
	diamonds := make([]chainhash.Hash, 6)
	for i := range diamonds {
		diamonds[i] = createCapRecord(t, f.store.Store, 0x90+byte(i), capFreshPosition+8+uint64(i))
	}

	twoParents := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{stuck, outside}, []uint32{1, 0, 1, 0})

	f.pool(t,
		capTx{stuck, capTxHash("stuck-parent"), capOverPosition},
		capTx{child, stuck, capFreshPosition},
		capTx{grandchild, child, capFreshPosition + 1},
		capTx{conflicted, stuck, capFreshPosition + 4},
		capTx{minedElsewhere, stuck, capFreshPosition + 5},
		capTx{conflictedChild, conflicted, capFreshPosition + 7},
		capTx{unreadable, stuck, capFreshPosition + 14},
		capTx{unreadableGrandchild, child, capFreshPosition + 15},
	)

	for i, diamond := range diamonds {
		parents := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{stuck, child}, []uint32{1, 0, 1, 0})
		require.NoError(t, f.stp.AddNodesDirectly([]*utxo.UnminedTransaction{
			{Node: &subtreepkg.Node{Hash: diamond, Fee: 1, SizeInBytes: 1}, TxInpoints: &parents, LanePosition: capFreshPosition + 8 + uint64(i)},
		}, true))
	}
	require.NoError(t, f.stp.AddNodesDirectly([]*utxo.UnminedTransaction{
		{Node: &subtreepkg.Node{Hash: blocked, Fee: 7, SizeInBytes: 9}, TxInpoints: &twoParents, LanePosition: capFreshPosition + 3},
	}, true))

	f.moveForward(t, f.block(t, capTestTip, 2, capTxHash("mined")))
	f.requireInPool(t, false, stuck, child, grandchild, blocked, conflicted, minedElsewhere, conflictedChild, unreadable, unreadableGrandchild)
	f.requireInPool(t, false, diamonds...)
	require.Empty(t, f.filter(capTx{oldArrival, stuck, capOverPosition}), "an arrival over the cap is kept out")

	// the dropped set keeps its own copy of an arrival's parents, not the batch's
	arrival := &TxBatch{
		nodes:      []subtreepkg.Node{{Hash: arrived, Fee: 1, SizeInBytes: 1}},
		txInpoints: []*subtreepkg.TxInpoints{capInpoints(stuck)},
		positions:  []uint64{capFreshPosition + 6},
	}
	f.stp.filterTxEra([]*TxBatch{arrival})
	require.Empty(t, arrival.nodes, "an arriving child of a dropped parent is kept out")
	arrival.txInpoints = arrival.txInpoints[:1]
	arrival.txInpoints[0].ParentTxHashes[0] = capTxHash("reused")

	require.Equal(t, int64(17), f.stp.capDroppedCount.Load())

	f.store.setMined(minedElsewhere)

	f.store.mu.Lock()
	f.store.conflicting = map[chainhash.Hash]bool{conflicted: true}
	f.store.recordErr = map[chainhash.Hash]error{
		unreadable:           errors.NewStorageError("record unreadable"),
		unreadableGrandchild: errors.NewStorageError("record unreadable"),
	}
	f.store.mu.Unlock()

	f.store.mu.Lock()
	f.store.reads = 0
	f.store.mu.Unlock()
	readmitTransfers := 0
	f.stp.heldTransferHook = func() {
		readmitTransfers++
		if f.stp.heldTransferMu.TryRLock() {
			f.stp.heldTransferMu.RUnlock()
			t.Error("queue admission could read the overlapping drop-to-pool count")
		}
	}

	placements := 0
	f.stp.readmitPlaceHook = func() {
		placements++
		if !f.stp.heldTransferMu.TryRLock() {
			t.Error("queue admission waited on re-admission's placement")
		} else {
			f.stp.heldTransferMu.RUnlock()
		}
	}

	f.moveForward(t, f.block(t, capTestTip+1, 3, stuck))
	require.Positive(t, readmitTransfers)
	require.Positive(t, placements)
	f.stp.heldTransferHook = nil
	f.stp.readmitPlaceHook = nil

	f.store.mu.Lock()
	require.GreaterOrEqual(t, f.store.reads, 4, "read in batches of capReadmitReadKeys")
	f.store.mu.Unlock()

	f.requireInPool(t, true, child, grandchild, arrived)
	f.requireInPool(t, true, diamonds...)

	at := f.poolIndexes()
	for _, diamond := range diamonds {
		require.Less(t, at[child], at[diamond], "a parent goes back before its child")
	}
	require.False(t, f.store.isLocked(child), "unlocked once back in the pool")
	require.False(t, f.store.isLocked(grandchild))
	require.False(t, f.store.isLocked(arrived))

	f.requireInPool(t, false, blocked, conflicted, oldArrival, minedElsewhere)
	f.requireInPool(t, false, conflictedChild)
	require.True(t, f.store.isLocked(blocked), "a parent still unmined outside the pool keeps it out")

	for _, hash := range []chainhash.Hash{blocked, conflicted, oldArrival, minedElsewhere, conflictedChild} {
		require.Contains(t, f.stp.capDropped, hash)
	}

	require.Equal(t, int64(f.stp.txCount.Load()), int64(len(f.poolIndexes())), "re-admitted transactions are counted") //nolint:gosec

	// an unreadable record stays out alone, and the next block tries it again, also one whose parent
	// rejoined the pool in the same pass
	f.requireInPool(t, false, unreadable, unreadableGrandchild)
	require.Equal(t, int64(7), f.stp.capDroppedCount.Load())

	f.store.mu.Lock()
	f.store.recordErr = nil
	f.store.mu.Unlock()

	f.moveForward(t, f.block(t, capTestTip+2, 2, capTxHash("mined-3")))
	f.requireInPool(t, true, unreadable, unreadableGrandchild)
	require.False(t, f.store.isLocked(unreadable))
	require.False(t, f.store.isLocked(unreadableGrandchild))
	require.Equal(t, int64(5), f.stp.capDroppedCount.Load())
}

// A dropped child rejoins the pool when one block mines its dropped parent and its other parent before
// the store reports that one mined; a failed store read or unlock retries at the next block, and one
// validated under other rules than the next block's stays out.
func TestRunningCapReadmitsWithASameBlockParentAndRetriesAFailedRead(t *testing.T) {
	shortCapStoreTimeout(t)

	for _, c := range []struct {
		name                                     string
		failRead, otherEra, failedUnlock, hangUp bool
		// otherFirst mines the other parent a block before stuck, before the store reports it mined
		otherFirst bool
		// noKeptSets keeps no block's transaction set, so only the block's note says other is mined
		noKeptSets bool
	}{
		{name: "same block"},
		{name: "same block, no kept block sets", noKeptSets: true},
		{name: "other parent mined a block earlier", otherFirst: true},
		{name: "failed read", failRead: true},
		{name: "validated under other rules", otherEra: true},
		{name: "failed unlock", failedUnlock: true},
		{name: "unlock outlives its deadline", failedUnlock: true, hangUp: true},
	} {
		failRead := c.failRead

		t.Run(c.name, func(t *testing.T) {
			f := newCapFixture(t, true)

			if c.noKeptSets {
				f.stp.settings.BlockAssembly.MinedTxSetRetention = 0
				f.stp.settings.BlockAssembly.DoubleSpendWindow = 0
			}

			stuck := capTxHash("stuck")
			other := createCapRecord(t, f.store.Store, 0x71, capFreshPosition)
			child := createCapRecord(t, f.store.Store, 0x72, capFreshPosition+1)
			twoParents := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{stuck, other}, []uint32{1, 0, 1, 0})

			f.pool(t, capTx{stuck, capTxHash("stuck-parent"), capOverPosition}, capTx{other, capTxHash("other-parent"), capFreshPosition})
			require.NoError(t, f.stp.AddNodesDirectly([]*utxo.UnminedTransaction{
				{Node: &subtreepkg.Node{Hash: child, Fee: 1, SizeInBytes: 1}, TxInpoints: &twoParents, LanePosition: capFreshPosition + 1},
			}, true))

			f.moveForward(t, f.block(t, capTestTip, 2, capTxHash("mined")))
			f.requireInPool(t, false, stuck, child)
			f.requireInPool(t, true, other)

			if failRead {
				f.store.mu.Lock()
				f.store.readErr = errors.NewStorageError("read failed")
				f.store.mu.Unlock()
			}

			if c.otherEra {
				// the child was validated at capTestTip-5, below the next block's era
				f.stp.txEra.Store(&txEra{lo: capTestTip - 2, hi: capTestTip + 100})
			}

			failures := promtestutil.ToFloat64(prometheusRunningCapReadmitReadFailures)
			unlockFailures := promtestutil.ToFloat64(prometheusRunningCapReadmitUnlockFailures)

			if c.failedUnlock {
				f.store.mu.Lock()
				if !c.hangUp {
					f.store.unlockErr = errors.NewStorageError("unlock failed")
				}
				f.store.mu.Unlock()
				f.store.hangUnlock.Store(c.hangUp)
			}

			if c.otherFirst {
				f.moveForward(t, f.block(t, capTestTip+1, 3, other))
				f.requireInPool(t, false, other, child)
				f.moveForward(t, f.block(t, capTestTip+2, 2, stuck))
			} else {
				f.moveForward(t, f.block(t, capTestTip+1, 3, stuck, other))
			}

			if c.failedUnlock {
				f.requireInPool(t, true, child)
				require.True(t, f.store.isLocked(child), "a failed unlock leaves it locked")
				require.InDelta(t, 1, promtestutil.ToFloat64(prometheusRunningCapReadmitUnlockFailures)-unlockFailures, 0)

				f.store.mu.Lock()
				f.store.unlockErr = nil
				f.store.mu.Unlock()
				f.store.hangUnlock.Store(false)

				f.moveForward(t, f.block(t, capTestTip+2, 2, capTxHash("next")))
			}

			if c.otherEra {
				f.requireInPool(t, false, child)
				require.Contains(t, f.stp.capDropped, child, "a transaction validated under other rules stays dropped")

				return
			}

			if failRead {
				f.requireInPool(t, false, child)
				require.InDelta(t, 1, promtestutil.ToFloat64(prometheusRunningCapReadmitReadFailures)-failures, 0)

				f.store.mu.Lock()
				f.store.readErr = nil
				f.store.mu.Unlock()

				f.moveForward(t, f.block(t, capTestTip+2, 2, capTxHash("next")))
			}

			f.requireInPool(t, true, child)
			require.False(t, f.store.isLocked(child))
			require.Zero(t, f.stp.capDroppedCount.Load())

			_, position, found := f.stp.getWithLanePosition(child)
			require.True(t, found)
			require.Equal(t, capFreshPosition+1, position, "it rejoins with its lane position")
		})
	}
}

// At expiry a dropped child rejoins the pool once its parent is mined on the longest chain: a dropped
// parent forgotten as mined, or a parent outside the dropped set mined while the child was kept. A
// parent in a conflict whose unmined mark is clear is not mined, so the child stays out.
func TestRunningCapExpiryReadmitsAChildOfAMinedParent(t *testing.T) {
	for _, tc := range []struct{ parentDropped, conflicting bool }{{true, false}, {false, false}, {true, true}, {false, true}} {
		parentDropped := tc.parentDropped

		t.Run(fmt.Sprintf("parent dropped %v, conflicting %v", parentDropped, tc.conflicting), func(t *testing.T) {
			f := newCapFixture(t, true)
			ctx := t.Context()

			parent := createCapRecord(t, f.store.Store, 0x81, capOverPosition)
			child := createCapRecord(t, f.store.Store, 0x82, capFreshPosition)
			childDrop := capDropsAt(capFreshPosition, child)
			childDrop[child].TxInpoints = capInpoints(parent)

			// the parent expires a block before the child
			expiry := uint32(capTestTip + capTestKeep)
			if parentDropped {
				f.stp.RecordReloadCap(capTestTip, f.testCap(), capOverDrops(parent))
				f.stp.RecordReloadCap(capTestTip+1, f.testCap(), childDrop)
			} else {
				f.stp.RecordReloadCap(capTestTip, f.testCap(), childDrop)
			}

			f.stp.readmitCapDrops(ctx, f.capView(capTestTip+1))
			f.requireInPool(t, false, child)

			f.store.setMined(parent)

			if tc.conflicting {
				f.store.mu.Lock()
				f.store.conflicting = map[chainhash.Hash]bool{parent: true}
				f.store.mu.Unlock()
			}

			f.stp.expireCapDrops(ctx, f.capView(expiry))
			f.stp.readmitCapDrops(ctx, f.capView(expiry))

			if tc.conflicting {
				f.requireInPool(t, false, child)
				require.Contains(t, f.stp.capDropped, child, "a child of a conflicting parent stays dropped")

				return
			}

			f.requireInPool(t, true, child)
			require.False(t, f.store.isLocked(child))
			require.Zero(t, f.stp.capDroppedCount.Load())
		})
	}
}

// A locked drop is kept for global_blockHeightRetention blocks, then locked again and forgotten once
// its own position is over the cap or the store no longer holds it unmined; a failed or pending lock
// keeps it, and one recorded with no cap published is dated by the next expiry's tip.
func TestRunningCapDroppedSetExpires(t *testing.T) {
	shortCapStoreTimeout(t)

	f := newCapFixture(t, true)

	locked, pending := capTxHash("locked"), capTxHash("pending")
	f.stp.RecordReloadCap(capTestTip, f.testCap(), capOverDrops(locked))

	// a descendant whose own position is not over the cap, and a drop recorded with no cap published
	fresh, undated := capTxHash("fresh"), capTxHash("undated")
	f.stp.RecordReloadCap(capTestTip, f.testCap(), capDropsAt(capFreshPosition, fresh))

	f.stp.droppedMu.Lock()
	f.stp.recordCapDropLocked(undated, capDrop{height: 0, position: capOverPosition, locked: true})
	f.stp.droppedMu.Unlock()

	f.stp.expireCapDrops(t.Context(), f.capView(capTestTip))
	require.Equal(t, uint32(capTestTip), f.stp.capDropped[undated].height, "an undated drop takes the tip, and is not forgotten as kept since height 0")

	f.stp.droppedMu.Lock()
	f.stp.recordCapDropLocked(pending, capDrop{height: capTestTip, position: capOverPosition, locked: false})
	f.stp.droppedMu.Unlock()

	f.stp.expireCapDrops(t.Context(), f.capView(capTestTip+capTestKeep-1))
	require.Equal(t, int64(4), f.stp.capDroppedCount.Load())
	require.Zero(t, f.store.lockCalls(), "nothing expires yet")

	// the record was unlocked after the cap's lock, as the validator's late unlock leaves it
	require.False(t, f.store.isLocked(locked))

	f.store.failWith(errors.NewStorageError("lock refused"))
	f.stp.expireCapDrops(t.Context(), f.capView(capTestTip+capTestKeep))
	require.Equal(t, int64(4), f.stp.capDroppedCount.Load(), "a failed lock keeps them")

	f.store.failWith(nil)
	f.store.hangLock.Store(true)
	f.stp.expireCapDrops(t.Context(), f.capView(capTestTip+capTestKeep))
	require.Equal(t, int64(4), f.stp.capDroppedCount.Load(), "so does one that outlives its deadline")
	f.store.hangLock.Store(false)

	f.store.failWith(nil)
	f.stp.expireCapDrops(t.Context(), f.capView(capTestTip+capTestKeep))
	require.Equal(t, int64(2), f.stp.capDroppedCount.Load())
	require.Contains(t, f.stp.capDropped, pending)
	require.True(t, f.store.isLocked(locked), "locked again before it is forgotten")
	require.NotContains(t, f.stp.capDropped, undated, "forgotten a retention after the tip that dated it")

	require.Contains(t, f.stp.capDropped, fresh, "a position not over the cap keeps it: its lock may cover only the master record")
	require.True(t, f.store.isLocked(fresh))
	require.Equal(t, uint32(capTestTip+capTestKeep), f.stp.capDropped[fresh].height, "and its retention starts again")

	f.store.setMined(fresh)
	f.stp.expireCapDrops(t.Context(), f.capView(capTestTip+2*capTestKeep))
	require.NotContains(t, f.stp.capDropped, fresh, "one the store no longer holds unmined is forgotten")
	require.Equal(t, int64(1), f.stp.capDroppedCount.Load())
}

// A reorg's move-back returns an old tx to the pool, and the walk of the reorg's forward block finds
// it over the cap.
func TestRunningCapReorgMovesBackATxPastTheCap(t *testing.T) {
	f := newCapFixture(t, true)
	ctx := t.Context()

	stuck := createWithLanePosition(t, f.store.Store, 0x51, capOverPosition)

	movedBack := &model.Block{Height: capTestTip - 1, CoinbaseTx: coinbaseTx2, Header: childHeader(prevBlockHeader, 7001),
		Subtrees: []*chainhash.Hash{storeReorgSubtree(t, ctx, f.blob, []subtreepkg.Node{{Hash: stuck, Fee: 1, SizeInBytes: 1}})}}
	forward := &model.Block{Height: capTestTip - 1, CoinbaseTx: coinbaseTx3, Header: childHeader(prevBlockHeader, 7002),
		Subtrees: []*chainhash.Hash{storeReorgSubtree(t, ctx, f.blob, []subtreepkg.Node{{Hash: capTxHash("forward-mined"), Fee: 1, SizeInBytes: 1}})}}

	_, err := f.sql.Create(ctx, coinbaseTx2, capTestTip-1)
	require.NoError(t, err)
	_, err = f.sql.Create(ctx, coinbaseTx3, capTestTip-1)
	require.NoError(t, err)

	f.stp.InitCurrentBlockHeader(movedBack.Header)
	f.stp.Start(ctx)
	t.Cleanup(func() { f.stp.Stop(context.Background()) })

	require.NoError(t, f.stp.Reorg([]*model.Block{movedBack}, []*model.Block{forward}))

	require.Eventually(t, func() bool { return f.store.isLocked(stuck) }, 2*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return !f.stp.GetCurrentTxMap().Exists(stuck) }, 2*time.Second, 5*time.Millisecond)
}

// A reload starts its own dropped set from the store; a failed reload restores the one it replaced.
func TestRunningCapRestartDroppedTxs(t *testing.T) {
	for _, reloaded := range []bool{true, false} {
		f := newCapFixture(t, true)

		dropped := capTxHash("dropped")
		f.stp.RecordReloadCap(capTestTip, f.testCap(), capOverDrops(dropped))

		finish := f.stp.RestartDroppedTxs()
		require.Zero(t, f.stp.capDroppedCount.Load())

		finish(reloaded)

		if reloaded {
			require.Zero(t, f.stp.capDroppedCount.Load(), "a reload that did not skip the tx again forgets it")
		} else {
			require.Contains(t, f.stp.capDropped, dropped, "a failed reload keeps the set it was replacing")
		}
	}
}

// A record a reload's lock found mined is noted, so the reload's skipped child of it rejoins the pool at
// the next block's re-admission instead of waiting for expiry.
func TestRunningCapReloadNotesWhatItsLockFoundMined(t *testing.T) {
	f := newCapFixture(t, true)

	parent := createCapRecord(t, f.store.Store, 0x83, capFreshPosition)
	child := createCapRecord(t, f.store.Store, 0x84, capFreshPosition+1)
	childDrop := capDropsAt(capFreshPosition+1, child)
	childDrop[child].TxInpoints = capInpoints(parent)
	f.store.setMined(parent)

	f.stp.RecordReloadCap(capTestTip, f.testCap(), childDrop, parent)
	f.stp.readmitCapDrops(t.Context(), f.capView(capTestTip+1))

	f.requireInPool(t, true, child)
	require.Zero(t, f.stp.capDroppedCount.Load())
}

// The cap is read in the background after each block. A failed read, or where the cap acts one with
// an unknown lane, leaves the previous cap; at shadow before the conversion, where it only counts,
// that read is published. A
// read a reorg or reset overtook, or one for a lower block than the published cap, is discarded.
func TestRunningCapReadsTheCapInTheBackground(t *testing.T) {
	f := newCapFixture(t, true)

	failures := promtestutil.ToFloat64(prometheusRunningCapReadFailures)
	var readErr error = errors.NewServiceError("blockchain unavailable")
	f.readErr.Store(&readErr)

	f.moveForward(t, f.block(t, capTestTip, 2, capTxHash("mined-1")))
	require.Equal(t, uint32(capTestTip-1), f.stp.laneCap.Load().tip, "a failed read leaves the previous cap")
	require.InDelta(t, 1, promtestutil.ToFloat64(prometheusRunningCapReadFailures)-failures, 0)

	f.readErr.Store(nil)
	f.moveForward(t, f.block(t, capTestTip+1, 3, capTxHash("mined-2")))
	require.Equal(t, uint32(capTestTip+1), f.stp.laneCap.Load().tip)

	require.False(t, f.stp.laneCap.Load().over(lane.Pack(capTestLane, capTestFirst)), "a position at the cap grant is not over")
	require.True(t, f.stp.laneCap.Load().over(lane.Pack(capTestLane, capTestFirst-1)))

	f.unknown.Store(true)
	f.moveForward(t, f.block(t, capTestTip+2, 2, capTxHash("mined-unknown")))
	require.Equal(t, uint32(capTestTip+1), f.stp.laneCap.Load().tip, "a read with an unknown lane leaves the previous cap")
	require.True(t, f.stp.laneCap.Load().over(capOverPosition))
	require.InDelta(t, 2, promtestutil.ToFloat64(prometheusRunningCapReadFailures)-failures, 0)
	f.unknown.Store(false)

	// a block applied while a read runs is read when it ends
	gate := make(chan struct{})
	f.readGate.Store(&gate)
	readsBefore := f.reads.Load()
	f.stp.noteCapRead(f.block(t, capTestTip+3, 4, capTxHash("mined-3")))
	f.stp.startLaneCapRead(t.Context())
	require.Eventually(t, func() bool { return f.reads.Load() == readsBefore+1 }, 2*time.Second, time.Millisecond, "the first read is running")
	f.stp.noteCapRead(f.block(t, capTestTip+4, 5, capTxHash("mined-4")))
	f.stp.startLaneCapRead(t.Context())
	close(gate)
	f.stp.capReadWG.Wait()
	require.Equal(t, uint32(capTestTip+4), f.stp.laneCap.Load().tip)

	gen := f.stp.capGen.Load()
	f.stp.publishLaneCap(gen, &laneCapView{tip: capTestTip})
	require.Equal(t, uint32(capTestTip+4), f.stp.laneCap.Load().tip, "a cap for a lower block is not published")

	f.stp.publishLaneCap(gen-1, &laneCapView{tip: capTestTip + 6})
	require.Equal(t, uint32(capTestTip+4), f.stp.laneCap.Load().tip, "a read a reorg or reset overtook is discarded")

	countOnly := newCapFixtureAt(t, "shadow, count only")
	failures = promtestutil.ToFloat64(prometheusRunningCapReadFailures)

	countOnly.unknown.Store(true)
	countOnly.moveForward(t, countOnly.block(t, capTestTip, 2, capTxHash("mined-unknown-count-only")))
	require.Equal(t, uint32(capTestTip), countOnly.stp.laneCap.Load().tip, "where the cap only counts a read with an unknown lane is published")
	require.Zero(t, promtestutil.ToFloat64(prometheusRunningCapReadFailures)-failures)
}

// A reorg keeps the cap only when it was read for a block no higher than its last forward block; a
// reset always drops it, and its reload publishes its own. One that moves blocks back no longer trusts
// a note that a block at or above the lowest of them mined a parent.
func TestRunningCapClearedByReorgAndReset(t *testing.T) {
	for _, c := range []struct {
		name     string
		keepUpTo uint32
		kept     bool
		// moveBack is the height of a block the reorg moves back, 0 for none
		moveBack uint32
	}{
		{"reorg onto a higher block", capTestTip, true, 0},
		{"reorg onto the same height", capTestTip - 1, true, 0},
		{"reorg onto a lower block", capTestTip - 2, false, 0},
		{"reset, or a reorg with no known height", 0, false, 0},
		{"reorg moving back the block that mined the parent", 0, false, capTestTip - 1},
		{"reorg moving back only a newer block", 0, false, capTestTip},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCapFixture(t, true)

			parent := createCapRecord(t, f.store.Store, 0x85, capFreshPosition)
			child := createCapRecord(t, f.store.Store, 0x86, capFreshPosition+1)
			childDrop := capDropsAt(capFreshPosition+1, child)
			childDrop[child].TxInpoints = capInpoints(parent)
			f.stp.RecordReloadCap(f.stp.laneCap.Load().tip, f.testCap(), childDrop)
			f.stp.capReadmitFrom = map[chainhash.Hash]uint32{parent: capTestTip - 1}

			f.stp.capRoots = []chainhash.Hash{capTxHash("stale")}
			f.stp.capRootsReady = true
			gen := f.stp.capGen.Load()

			// a reorg clears the cap from its last forward block before anything else, so one that
			// fails afterwards, here on a missing subtree, shows what it kept
			var forward []*model.Block
			if c.keepUpTo != 0 {
				missing := capTxHash("missing-subtree")
				forward = []*model.Block{{Height: c.keepUpTo, CoinbaseTx: coinbaseTx3, Header: childHeader(prevBlockHeader, 9001), Subtrees: []*chainhash.Hash{&missing}}}
			}

			var back []*model.Block
			if c.moveBack != 0 {
				missing := capTxHash("missing-back-subtree")
				back = []*model.Block{{Height: c.moveBack, CoinbaseTx: coinbaseTx2, Header: childHeader(prevBlockHeader, 9002), Subtrees: []*chainhash.Hash{&missing}}}
			}

			_ = f.stp.reorgBlocks(t.Context(), back, forward)

			require.Equal(t, c.kept, f.stp.laneCap.Load() != nil)
			require.False(t, f.stp.capRootsReady, "the last walk's findings are dropped")
			require.Equal(t, gen+1, f.stp.capGen.Load(), "a read in flight is discarded")

			// a note kept trusts the block, though the store has not marked the parent mined yet; once
			// that block is moved back the store is asked, and still holds the parent unmined
			distrusted := c.moveBack != 0 && c.moveBack <= capTestTip-1
			f.stp.readmitCapDrops(t.Context(), f.capView(capTestTip+1))
			f.requireInPool(t, !distrusted, child)
			require.Equal(t, distrusted, f.stp.capDropped[child].inpoints != nil)
		})
	}
}

// A reset that commits stops trusting a re-admission note for a block it moves back and drops the
// cap; one that fails before its rotation keeps its old tip and pool, so it changes neither.
func TestRunningCapResetDistrustsTheNotesOfTheBlocksItMovesBack(t *testing.T) {
	for _, c := range []struct {
		name      string
		commits   bool
		subtreeOK bool
	}{
		{"a reset that fails on a missing subtree", false, false},
		{"a reset that commits", true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCapFixture(t, true)

			movedBack, stays := capTxHash("parent-mined-by-a-moved-back-block"), capTxHash("parent-mined-below")
			f.stp.capReadmitFrom = map[chainhash.Hash]uint32{movedBack: capTestTip - 1, stays: capTestTip - 2}

			back := f.block(t, capTestTip-1, 2, capTxHash("moved-back-tx"))
			if !c.subtreeOK {
				missing := capTxHash("missing-reset-subtree")
				back = &model.Block{Height: capTestTip - 1, CoinbaseTx: coinbaseTx2, Header: childHeader(prevBlockHeader, 9003), Subtrees: []*chainhash.Hash{&missing}}
			}

			// past the rotation the reset reads the parent block, which this one fails: it commits all the same
			if c.commits {
				f.stp.blockchainClient.(*blockchain.Mock).On("GetBlock", mock.Anything, mock.Anything).Return(nil, errors.NewProcessingError("no parent block")).Once()
			}

			err := f.stp.reset(prevBlockHeader, []*model.Block{back}, nil, false, nil)
			require.Equal(t, c.commits, f.stp.lastResetRotated.Load(), "%v", err)

			want := map[chainhash.Hash]uint32{movedBack: capTestTip - 1, stays: capTestTip - 2}
			if c.commits {
				want[movedBack] = 0
			}

			f.stp.droppedMu.Lock()
			require.Equal(t, want, f.stp.capReadmitFrom)
			f.stp.droppedMu.Unlock()
			require.Equal(t, c.commits, f.stp.laneCap.Load() == nil, "the cap goes only with a committed reset")
		})
	}
}

// Without a reader option the processor reads the cap through its blockchain client.
func TestRunningCapReadsThroughTheBlockchainClient(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.UnminedTxRetention = capTestRetention

	bc := &blockchain.Mock{}
	bc.On("LaneCap", mock.Anything, mock.Anything, uint32(capTestTip-capTestRetention)).
		Return(&lane.Cap{Grants: []lane.CapGrant{{Lane: capTestLane, First: capTestFirst}}}, nil).Once()
	t.Cleanup(func() { bc.AssertExpectations(t) })

	stp, err := NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, tSettings, blob_memory.New(), bc, nil, make(chan NewSubtreeRequest))
	require.NoError(t, err)

	view, err := stp.readLaneCap(t.Context(), &capReadRequest{height: capTestTip})
	require.NoError(t, err)
	require.True(t, view.over(lane.Pack(capTestLane, capTestFirst-1)))
}

// A dropped child walked to from a mined parent stays out while another parent over the cap is still
// in the pool, or while a block set block assembly keeps already mines the child itself.
func TestRunningCapReadmitKeepsOutAChildItCannotJoin(t *testing.T) {
	for _, c := range []struct {
		name        string
		step        string
		overParent  bool
		keptAsMined bool
		want        string
	}{
		{"neither", "", false, false, "readmitted"},
		{"a parent over the cap still pooled", "", true, false, "dropped"},
		{"mined by a kept block set", "", false, true, "forgotten"},
		{"mined by a kept block set, at lanes", "lanes", false, true, "forgotten"},
	} {
		t.Run(c.name, func(t *testing.T) {
			f := newCapFixture(t, true)
			if c.step != "" {
				f = newCapFixtureAt(t, c.step)
			}

			mined := createCapRecord(t, f.store.Store, 0x91, capFreshPosition)
			child := createCapRecord(t, f.store.Store, 0x92, capFreshPosition+1)
			drop := capDropsAt(capFreshPosition+1, child)
			drop[child].TxInpoints = capInpoints(mined)

			if c.overParent {
				over := capTxHash("over-parent")
				f.pool(t, capTx{over, capTxHash("over-grandparent"), capOverPosition})

				both := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{mined, over}, []uint32{1, 0, 1, 0})
				drop[child].TxInpoints = &both
			}

			if c.keptAsMined {
				set := NewSortedHashSet(1)
				require.NoError(t, set.Put(child))
				require.NoError(t, set.Freeze(1))
				f.stp.keepMinedSet(f.block(t, capTestTip, 2), set)
			}

			f.stp.RecordReloadCap(f.stp.laneCap.Load().tip, f.testCap(), drop)
			f.stp.capReadmitFrom = map[chainhash.Hash]uint32{mined: capTestTip}

			if c.keptAsMined {
				// a drop whose lock has not landed yet, counted as pending
				f.stp.droppedMu.Lock()
				d := f.stp.capDropped[child]
				d.locked = false
				f.stp.capDropped[child] = d
				f.stp.capPendingLock = 1
				f.stp.droppedMu.Unlock()
			}

			f.stp.readmitCapDrops(t.Context(), f.capView(capTestTip+1))
			f.requireInPool(t, c.want == "readmitted", child)
			require.Equal(t, c.want == "dropped", f.stp.capDropped[child].inpoints != nil)

			if c.want == "forgotten" {
				require.Contains(t, f.stp.capReadmitFrom, child, "noted for its own dropped children")
				require.Zero(t, f.stp.capDroppedCount.Load(), "the dropped count follows the set")
				require.Zero(t, f.stp.capPendingLock, "nor is its lock still pending")
				require.Equal(t, c.step == "lanes", slices.Contains(f.stp.capUnlockPending, child), "at lanes no mined write clears its lock")
			}
		})
	}
}

// A failed re-admission unlock is retried at the next re-admission, unless the cap dropped the
// transaction again meanwhile.
func TestRunningCapRetriesAFailedReadmitUnlock(t *testing.T) {
	f := newCapFixture(t, true)

	again, retried := capTxHash("dropped-again"), capTxHash("retried")
	f.stp.RecordReloadCap(capTestTip, f.testCap(), capOverDrops(again))

	f.store.mu.Lock()
	f.store.locked[again], f.store.locked[retried] = true, true
	f.store.mu.Unlock()

	f.stp.droppedMu.Lock()
	f.stp.capUnlockPending = []chainhash.Hash{again, retried}
	f.stp.droppedMu.Unlock()

	f.stp.readmitCapDrops(t.Context(), &laneCapView{tip: capTestTip})

	require.True(t, f.store.isLocked(again), "dropped again, so it stays locked")
	require.False(t, f.store.isLocked(retried))
	require.Empty(t, f.stp.capUnlockPending)
}

// A move that fails after forgetting the drops its block mines puts them back, with the re-admission
// notes it replaced, those for a dropped child's other parents included.
func TestRunningCapFailedMoveRestoresForgottenDrops(t *testing.T) {
	f := newCapFixture(t, true)

	mined, kept, other, noted := capTxHash("mined"), capTxHash("kept"), capTxHash("other"), capTxHash("noted")
	f.stp.RecordReloadCap(capTestTip, f.testCap(), capOverDrops(mined, kept))

	// kept spends mined and two parents the block also mines, one already noted as not mined
	parents := subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{mined, other, noted}, []uint32{1, 0, 1, 0, 1, 0})
	f.stp.droppedMu.Lock()
	d := f.stp.capDropped[kept]
	d.inpoints = &parents
	f.stp.capDropped[kept] = d
	f.stp.noteCapReadmitLocked(noted, 0)
	f.stp.droppedMu.Unlock()

	set := NewSortedHashSet(3)
	for _, hash := range []chainhash.Hash{mined, other, noted} {
		require.NoError(t, set.Put(hash))
	}
	require.NoError(t, set.Freeze(1))

	forgotten := f.stp.forgetMinedCapDrops(set, capTestTip, nil, nil)
	require.Contains(t, forgotten.drops, mined)
	require.NotContains(t, f.stp.capDropped, mined)
	require.Contains(t, f.stp.capDropped, kept)
	require.Equal(t, map[chainhash.Hash]uint32{mined: capTestTip, other: capTestTip, noted: capTestTip}, f.stp.capReadmitFrom, "its dropped children are looked at")

	f.stp.restoreForgottenCapDrops(forgotten)
	require.Contains(t, f.stp.capDropped, mined)
	require.Equal(t, map[chainhash.Hash]uint32{noted: 0}, f.stp.capReadmitFrom, "a block that did not land readmits nothing")
	require.Equal(t, int64(2), f.stp.capDroppedCount.Load())
}

// A tx the walk found over the cap that has left the pool since, by a conflict removal for one, is
// neither locked nor dropped.
func TestRunningCapSkipsARootThatLeftThePool(t *testing.T) {
	f := newCapFixture(t, true)

	f.stp.dropOverCap(t.Context(), []chainhash.Hash{capTxHash("gone")}, capTestTip)

	require.Zero(t, f.store.lockCalls())
	require.Zero(t, f.stp.capDroppedCount.Load())
}

// At off the pool keeps no positions, and the cap is neither published nor read.
func TestRunningCapOffPublishesNothing(t *testing.T) {
	stp, _ := lanePoolProcessor(t, false, false)

	stp.RecordReloadCap(capTestTip, &lane.Cap{}, nil)
	require.Nil(t, stp.laneCap.Load())

	stp.noteCapRead(&model.Block{Header: prevBlockHeader, Height: capTestTip})
	require.Nil(t, stp.capNextRead.Load())
}

// BenchmarkRunningCapDrop is one drop under strict lane input: some pooled transactions over the cap,
// each with one pooled child, found, locked (a store that does nothing) and taken out of a pool of
// 1M, whose subtrees are rebuilt.
func BenchmarkRunningCapDrop(b *testing.B) {
	const size = 1 << 20

	for _, over := range []int{1, 10, 100} {
		b.Run(fmt.Sprintf("pool=%d/over=%d", size, over), func(b *testing.B) {
			txs := make([]capTx, size)
			roots := make([]chainhash.Hash, 0, over)

			for i := range txs {
				hash := chainhash.HashH([]byte(fmt.Sprintf("cap-bench-%d", i)))
				parent := chainhash.HashH([]byte(fmt.Sprintf("cap-bench-parent-%d", i)))
				position := lane.Pack(capTestLane, capTestFirst+uint64(i)) //nolint:gosec // i < 2^20

				switch {
				case i < over:
					position = lane.Pack(capTestLane, 1)
					roots = append(roots, hash)
				case i < 2*over:
					parent = txs[i-over].hash
				}

				txs[i] = capTx{hash, parent, position}
			}

			b.ReportAllocs()

			for i := 0; i < b.N; i++ {
				b.StopTimer()

				f := newCapFixture(b, true)
				f.pool(b, txs...)

				b.StartTimer()

				f.stp.dropOverCap(b.Context(), roots, capTestTip)
			}
		})
	}
}

// BenchmarkRunningCapForkMinedWalk times the walk a fork-mined arrival triggers on the processor
// goroutine: every pooled transaction is checked against the dropped parent.
func BenchmarkRunningCapForkMinedWalk(b *testing.B) {
	for _, size := range []int{1_000_000, 10_000_000} {
		b.Run(fmt.Sprintf("pool %d", size), func(b *testing.B) {
			f := newCapFixture(b, true)

			const chunk = 100_000

			for start := 0; start < size; start += chunk {
				batch := make([]*utxo.UnminedTransaction, 0, chunk)

				for i := start; i < min(start+chunk, size); i++ {
					var hash, parent chainhash.Hash

					binary.LittleEndian.PutUint64(hash[:], uint64(i)+1)    //nolint:gosec // a small index
					binary.LittleEndian.PutUint64(parent[8:], uint64(i)+1) //nolint:gosec // a small index

					batch = append(batch, &utxo.UnminedTransaction{Node: &subtreepkg.Node{Hash: hash, Fee: 1, SizeInBytes: 1}, TxInpoints: capInpoints(parent)})
				}

				require.NoError(b, f.stp.AddNodesDirectly(batch, true))
			}

			roots := []chainhash.Hash{capTxHash("fork-mined")}

			for b.Loop() {
				require.Empty(b, f.stp.inAssemblyDescendantsOf(roots, nil))
			}
		})
	}
}

// holdArrivals runs HoldChildrenOfCappedParents with an admit that queues the rest, and returns
// which transactions it held.
func holdArrivals(ctx context.Context, stp *SubtreeProcessor, wait time.Duration, nodes []subtreepkg.Node, unminedParents [][]uint64) ([]bool, error) {
	var held []bool

	_, err := stp.HoldChildrenOfCappedParents(ctx, wait, nodes, nil, nil, unminedParents, func(h []bool) bool {
		held = h

		return true
	})

	return held, err
}
