package blockassembly

import (
	"context"
	"fmt"
	"maps"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly/blockassembly_api"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxoaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/usql"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// laneWindowClient answers the reload's cap read with cap, at the height asked, and its target's
// chain with ids.
type laneWindowClient struct {
	blockchain.ClientI
	cap    *lane.Cap
	ids    []uint32
	capErr error
	// era answers the reads at the transaction era's bounds, by height; eraReads counts them
	era      map[uint32]func() (*lane.Cap, error)
	eraReads *atomic.Int32
	// tip is the highest stored block: a read above it finds none
	tip uint32
	// onBestChain answers whether the block asked about is on the best chain; nil answers true.
	onBestChain func(ctx context.Context) (bool, error)
	// asked collects the hashes of the blocks whose header was asked for, when not nil.
	asked *[]chainhash.Hash
	// best is the best block header and its height, when not nil.
	best       *model.BlockHeader
	bestHeight uint32
}

func (c laneWindowClient) GetBlockHeader(_ context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	if c.asked != nil {
		*c.asked = append(*c.asked, *hash)
	}

	if c.best != nil {
		return c.best, &model.BlockHeaderMeta{ID: 1, Height: c.bestHeight}, nil
	}

	return nil, &model.BlockHeaderMeta{ID: 1}, nil
}

// GetBlockLocator and GetBlockHeaders give a reset onto best, the block assembler's own block, no
// blocks to move.
func (c laneWindowClient) GetBlockLocator(ctx context.Context, hash *chainhash.Hash, height uint32) ([]*chainhash.Hash, error) {
	if c.best == nil {
		return c.ClientI.GetBlockLocator(ctx, hash, height)
	}

	return []*chainhash.Hash{c.best.Hash()}, nil
}

func (c laneWindowClient) GetBlockHeaders(ctx context.Context, hash *chainhash.Hash, count uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if c.best == nil {
		return c.ClientI.GetBlockHeaders(ctx, hash, count)
	}

	if count == 0 {
		return nil, nil, nil
	}

	return []*model.BlockHeader{c.best}, []*model.BlockHeaderMeta{{ID: 1, Height: c.bestHeight}}, nil
}

func (c laneWindowClient) CheckBlockIsInCurrentChain(ctx context.Context, _ []uint32) (bool, error) {
	if c.onBestChain == nil {
		return true, nil
	}

	return c.onBestChain(ctx)
}

func (c laneWindowClient) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	if c.best == nil {
		return c.ClientI.GetBestBlockHeader(ctx)
	}

	return c.best, &model.BlockHeaderMeta{Height: c.bestHeight}, nil
}

func (c laneWindowClient) LaneCap(_ context.Context, _ *chainhash.Hash, height uint32) (*lane.Cap, error) {
	if read, ok := c.era[height]; ok {
		c.eraReads.Add(1)

		return read()
	}

	if c.capErr != nil {
		return nil, c.capErr
	}

	if height > c.tip {
		return nil, errors.NewNotFoundError("no block is stored at or above height %d", height)
	}

	capped := *c.cap
	capped.Height = height

	return &capped, nil
}

func (c laneWindowClient) GetBlockHeaderIDs(context.Context, *chainhash.Hash, uint64) ([]uint32, error) {
	return c.ids, nil
}

// GetBlockByID gives a main-chain block's height for the era filter, from laneWindowBlockID.
func (c laneWindowClient) GetBlockByID(_ context.Context, id uint64) (*model.Block, error) {
	return &model.Block{Height: uint32(id) - 10_000}, nil //nolint:gosec // a test block ID
}

// laneWindowStore is the SQL store with a lane window of the records a test adds, read as a store
// reads one: a record the window does not want comes without its parents.
type laneWindowStore struct {
	utxo.Store
	records []utxo.LaneWindowRecord
	// window is the last read's, and reads every read's.
	window utxo.LaneWindow
	reads  []utxo.LaneWindow
	// unreadable holds the records BatchDecorate fails to read, as against reporting them not found.
	unreadable map[chainhash.Hash]bool
}

func (s *laneWindowStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, f ...fields.FieldName) error {
	err := s.Store.BatchDecorate(ctx, items, f...)

	for _, item := range items {
		if s.unreadable[item.Hash] {
			item.Data, item.Err = nil, errors.NewStorageError("read of %s failed", item.Hash.String())
		}
	}

	return err
}

func (s *laneWindowStore) ReadLaneWindow(_ context.Context, w utxo.LaneWindow, fn func([]utxo.LaneWindowRecord) error) (utxo.LaneWindowStats, error) {
	s.reads = append(s.reads, w)
	s.window = w

	records := s.records

	// Only names the records to read: the ones the store holds, and a Missing record for the rest.
	if len(w.Only) > 0 {
		held := make(map[chainhash.Hash]utxo.LaneWindowRecord, len(s.records))
		for _, rec := range s.records {
			held[rec.Hash] = rec
		}

		records = nil

		for _, hash := range w.Only {
			rec, ok := held[hash]
			if !ok {
				rec = utxo.LaneWindowRecord{Hash: hash, Missing: true}
			}

			records = append(records, rec)
		}
	}

	batch := make([]utxo.LaneWindowRecord, len(records))

	for i, rec := range records {
		if rec.Tx != nil {
			tx := *rec.Tx
			node := *tx.Node
			tx.Node = &node

			switch {
			case rec.Conflicting || rec.Creating || rec.Coinbase:
				tx.TxInpoints = nil
			case w.Wants != nil:
				var want bool

				want, rec.Answer = w.Wants(rec.LanePosition)
				rec.Asked = true

				if !want {
					tx.TxInpoints = nil
				}
			}

			rec.Tx = &tx
		}

		batch[i] = rec
	}

	return utxo.LaneWindowStats{Records: uint64(len(batch))}, fn(batch)
}

// LockUnmined locks through the SQL store's SetLocked, which has no conditional lock; no record a
// test caps is mined.
func (s *laneWindowStore) LockUnmined(ctx context.Context, hashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	if err := s.Store.SetLocked(ctx, hashes, true); err != nil {
		return nil, nil, err
	}

	return hashes, nil, nil
}

// add creates a record spending parent at the lane position in the SQL store, locked or not, and
// adds it to the window, changed by edit when given. Records are created in seed order.
func (s *laneWindowStore) add(t *testing.T, parent chainhash.Hash, seed uint64, pos uint64, locked bool, edit func(*utxo.LaneWindowRecord)) chainhash.Hash {
	t.Helper()

	tx := bt.NewTx()
	tx.Inputs = []*bt.Input{{PreviousTxOutIndex: 0, PreviousTxSatoshis: 5000, UnlockingScript: bscript.NewFromBytes([]byte{})}}
	require.NoError(t, tx.Inputs[0].PreviousTxIDAdd(&parent))
	require.NoError(t, tx.AddP2PKHOutputFromAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000+seed))

	_, _, err := s.SpendAndCreate(t.Context(), tx, 1, utxo.WithCreateOnly(), utxo.WithLanePosition(pos), utxo.WithLocked(locked))
	require.NoError(t, err)

	inpoints, err := subtree.NewTxInpointsFromTx(tx)
	require.NoError(t, err)

	hash := *tx.TxIDChainHash()
	rec := utxo.LaneWindowRecord{Hash: hash, LanePosition: pos, CreatedAt: int64(seed), Tx: &utxo.UnminedTransaction{ //nolint:gosec // a test seed
		Node:         &subtree.Node{Hash: hash, Fee: 1, SizeInBytes: 100},
		TxInpoints:   &inpoints,
		CreatedAt:    int(seed), //nolint:gosec // a test seed
		Locked:       locked,
		UnminedSince: 1,
		LanePosition: pos,
	}, ParentLanePositions: []uint64{laneWindowParentPos}}

	if edit != nil {
		edit(&rec)
	}

	s.records = append(s.records, rec)

	return hash
}

// laneWindowParentPos is the parent position add gives a record: unmined, and above every cap grant.
var laneWindowParentPos = lane.Pack(1, 1_000_000)

// laneWindowBlockID is the block ID of main-chain block height, distinct from its height so a height
// used for an ID shows.
func laneWindowBlockID(height uint32) uint32 { return height + 10_000 }

// laneWindowIndex is a lane index of main-chain blocks 900 to 1010, IDs from laneWindowBlockID, each
// with its coinbase's row in the coinbase lane, and the rows takes adds by height. With from above
// 900 it holds only the blocks from there, so it folds nothing. extra adds blocks off the main chain.
func laneWindowIndex(t *testing.T, from uint32, takes map[uint32]map[uint8][]uint64, extra ...lane.IndexBlock) *lane.Index {
	t.Helper()

	return fillLaneWindowIndex(t, lane.NewIndex(lanetest.Depth), from, takes, extra...)
}

// fillLaneWindowIndex adds laneWindowIndex's blocks to idx.
func fillLaneWindowIndex(t *testing.T, idx *lane.Index, from uint32, takes map[uint32]map[uint8][]uint64, extra ...lane.IndexBlock) *lane.Index {
	t.Helper()

	for h := from; h <= 1010; h++ {
		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: laneWindowBlockID(h), Height: h, Hash: laneTestHash(h), Parent: laneTestHash(h - 1)}, laneWindowRows(t, h, takes)))
	}

	// An extra block's rows are takes' at its ID.
	for _, b := range extra {
		require.NoError(t, idx.AddBlock(b, laneWindowRows(t, b.ID, takes)))
	}

	require.NoError(t, idx.SetTip(laneTestHash(1010)))

	return idx
}

// laneWindowRows is the rows fillLaneWindowIndex gives block h: its coinbase's and takes' at h.
func laneWindowRows(t *testing.T, h uint32, takes map[uint32]map[uint8][]uint64) []lane.MapRow {
	t.Helper()

	rows, err := lane.BuildMapRows(lane.CoinbaseLane, roaring64.BitmapOf(uint64(h)))
	require.NoError(t, err)

	for l, ps := range takes[h] {
		more, err := lane.BuildMapRows(l, roaring64.BitmapOf(ps...))
		require.NoError(t, err)

		rows = append(rows, more...)
	}

	return rows
}

// laneWindowIndexWithoutRows is laneWindowIndex's main-chain blocks 900 to 1010 with the rows of block
// height missing.
func laneWindowIndexWithoutRows(t *testing.T, height uint32) *lane.Index {
	t.Helper()

	idx := lane.NewIndex(lanetest.Depth)

	for h := uint32(900); h <= 1010; h++ {
		var rows []lane.MapRow

		if h != height {
			rows = laneWindowRows(t, h, nil)
		}

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: laneWindowBlockID(h), Height: h, Hash: laneTestHash(h), Parent: laneTestHash(h - 1)}, rows))
	}

	require.NoError(t, idx.SetTip(laneTestHash(1010)))

	return idx
}

// installLaneWindowIndex makes idx the process's lane index and the reload's view of it the real
// one, so the reload's own checks of the index run.
func installLaneWindowIndex(t *testing.T, idx *lane.Index, real func(uint32, map[uint32]bool) *lane.ChainView) {
	t.Helper()

	laneReloadIndexView = real
	lanereader.InstallIndex(ulogger.TestLogger{}, idx)

	t.Cleanup(func() { lanereader.Start(context.Background(), nil, &settings.Settings{}, nil) })
}

// laneWindowIDs is the target's chain as block IDs, from to height.
func laneWindowIDs(from, height uint32) []uint32 {
	ids := make([]uint32, 0, height-from+1)
	for h := from; h <= height; h++ {
		ids = append(ids, laneWindowBlockID(h))
	}

	return ids
}

// setupLaneWindowReload is a block assembler at utxostore_laneMigration rows, cap 10, reloading
// against block height (cap height height-10) on the chain ids, with idx as its lane index. Lane 1's
// cap grant starts at 15 and lane 2's at 1,000; lane 4 has too few grants to cap anything.
func setupLaneWindowReload(t *testing.T, diskSort bool, idx *lane.Index, height uint32, ids []uint32) (*BlockAssembler, *laneWindowStore) {
	t.Helper()

	ba, sqlStore, cleanup := setupDiskSortTest(t)
	t.Cleanup(cleanup)

	store := &laneWindowStore{Store: sqlStore}
	ba.utxoStore = store

	ba.settings.BlockAssembly.UnminedTxDiskSortEnabled = diskSort
	ba.settings.BlockAssembly.OnRestartValidateParentChain = false
	ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationRows
	ba.settings.UtxoStore.UnminedTxRetention = 10

	ba.blockchainClient = laneWindowClient{ClientI: ba.blockchainClient, ids: ids, tip: height, cap: &lane.Cap{ScanHeight: height - 10, Grants: []lane.CapGrant{
		{Lane: 1, First: 15}, {Lane: 2, First: 1_000}, {Lane: 4, First: lane.FirstPosition},
	}}}

	header, _ := ba.CurrentBlock()
	ba.setBestBlockHeader(header, height)

	view := laneReloadIndexView

	laneReloadIndexView = func(_ uint32, ids map[uint32]bool) *lane.ChainView { return idx.Snapshot().ViewOfIDs(ids) }

	t.Cleanup(func() { laneReloadIndexView = view })

	shortLaneWindowWait(t)

	// the process's index, as at lanes: the reload dates records for the transaction era by it
	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, &settings.Settings{}, nil) })

	return ba, store
}

// candidateTxHashes is the transactions of a candidate's subtrees in block order, without the coinbase
// placeholder.
func candidateTxHashes(subtrees []*subtree.Subtree) []chainhash.Hash {
	hashes := []chainhash.Hash{}

	for _, st := range subtrees {
		for _, node := range st.Nodes {
			if !node.Hash.IsEqual(subtree.CoinbasePlaceholderHash) {
				hashes = append(hashes, node.Hash)
			}
		}
	}

	return hashes
}

// laneWindowChain makes ba's blockchain client answer whether the reload target is on the best chain
// with onBestChain, and returns the hashes it is asked about.
func laneWindowChain(ba *BlockAssembler, onBestChain func(ctx context.Context) (bool, error)) *[]chainhash.Hash {
	asked := &[]chainhash.Hash{}

	client := ba.blockchainClient.(laneWindowClient)
	client.onBestChain, client.asked = onBestChain, asked
	ba.blockchainClient = client

	return asked
}

func laneWindowOffTheChain(context.Context) (bool, error) { return false, nil }

// shortLaneWindowWait makes the window load's wait for the lane index short.
func shortLaneWindowWait(t *testing.T) {
	t.Helper()

	wait, poll, check := laneRestartViewWait, laneReloadPoll, laneReloadChainCheckWait
	laneRestartViewWait, laneReloadPoll, laneReloadChainCheckWait = 50*time.Millisecond, 10*time.Millisecond, 5*time.Millisecond

	t.Cleanup(func() { laneRestartViewWait, laneReloadPoll, laneReloadChainCheckWait = wait, poll, check })
}

func laneWindowLocked(t *testing.T, store utxo.Store, hash chainhash.Hash) bool {
	t.Helper()

	meta, err := store.Get(t.Context(), &hash, fields.Locked)
	require.NoError(t, err)

	return meta.Locked
}

func laneWindowUnminedSince(t *testing.T, store utxo.Store, hash chainhash.Hash) uint32 {
	t.Helper()

	meta, err := store.Get(t.Context(), &hash, fields.UnminedSince)
	require.NoError(t, err)

	return meta.UnminedSince
}

// At rows and lanes the reload loads from the lane window what reads unmined on the target's chain
// and is inside the cap, unlocked; it leaves out, and locks where capped, everything else. At lanes
// it also unlocks a record the rows call mined that it read locked.
func TestLaneWindowReloadLoadsByRows(t *testing.T) {
	const single, batched, oneByOne = 1, 1024 * 1024 * 10, 0 // blockassembly_unminedLoadingBatchSize: its default is batched

	for _, tc := range []struct {
		step      settings.LaneMigration
		diskSort  bool
		batchSize int
	}{
		{settings.LaneMigrationRows, false, single}, {settings.LaneMigrationRows, true, single},
		{settings.LaneMigrationLanes, false, single}, {settings.LaneMigrationLanes, true, single},
		{settings.LaneMigrationLanes, false, batched}, {settings.LaneMigrationLanes, true, batched},
		{settings.LaneMigrationLanes, false, oneByOne}, {settings.LaneMigrationLanes, true, oneByOne},
	} {
		diskSort := tc.diskSort

		t.Run(fmt.Sprintf("%s/%s/batch %d", tc.step, map[bool]string{false: "in memory", true: "disk sort"}[diskSort], tc.batchSize), func(t *testing.T) {
			// Lane 1: 1 to 10 in block 905, folded into the floor; 20 in 1003; 61 in 1004; 60 in 1008,
			// above the target. Lane 2: 300 in block 2004, a fork off 1003 the reorg left.
			idx := laneWindowIndex(t, 900, map[uint32]map[uint8][]uint64{
				905: {1: {1, 2, 3, 4, 5, 6, 7, 8, 9, 10}}, 1003: {1: {20}}, 1004: {1: {61, 62}}, 1008: {1: {60}}, 2004: {2: {300}},
			}, lane.IndexBlock{ID: 2004, Height: 1004, Hash: laneTestHash(2004), Parent: laneTestHash(1003)})

			ba, store := setupLaneWindowReload(t, diskSort, idx, 1005, laneWindowIDs(900, 1005))
			ba.settings.UtxoStore.LaneMigration = tc.step
			ba.settings.BlockAssembly.UnminedLoadingBatchSize = tc.batchSize
			// A sort that spills, so at batch 1 a descendant stamped before its parent is drained in an
			// earlier batch than the parent.
			ba.settings.BlockAssembly.UnminedTxSortBufferRecords = 2
			p := chainhash.HashH([]byte("window-parent"))

			// A lost handoff: created locked, never handed to block assembly, inside the cap. Its
			// block IDs name a block of the chain that rows do not: rows decide.
			lost := store.add(t, p, 1, lane.Pack(1, 30), true, func(r *utxo.LaneWindowRecord) { r.Tx.BlockIDs = []uint32{laneWindowBlockID(1003)} })
			// Taken by block 1008, above the target: unmined as far as the target is concerned.
			above := store.add(t, p, 2, lane.Pack(1, 60), false, nil)
			// A quiet lane's old position: lane 4 caps nothing.
			quiet := store.add(t, p, 3, lane.Pack(4, 5), false, nil)
			// Taken by block 1004, unmined_since already cleared: neither loaded nor repaired.
			mined := store.add(t, p, 4, lane.Pack(1, 61), false, func(r *utxo.LaneWindowRecord) { r.Tx.UnminedSince = 0 })
			// An old parent a spend inside the window touched, below the floor, unmined_since still
			// set: not loaded, and repaired.
			oldParent := store.add(t, p, 5, lane.Pack(1, 5), false, nil)
			// A grant idle for days: lane 2's position 500 is below its cap grant, so it is capped.
			idle := store.add(t, p, 6, lane.Pack(2, 500), false, nil)
			// A reorg past the cap: block 2004 took it and left the chain; below lane 2's cap grant.
			reorged := store.add(t, p, 7, lane.Pack(2, 300), true, nil)
			// A child whose parent is capped and outside the window, judged by the position it carries.
			child := store.add(t, chainhash.HashH([]byte("capped-parent")), 8, lane.Pack(1, 40), false, func(r *utxo.LaneWindowRecord) {
				r.ParentLanePositions = []uint64{lane.Pack(2, 400)}
			})
			// A child whose carried parent is mined: loaded.
			minedParentChild := store.add(t, chainhash.HashH([]byte("mined-parent")), 9, lane.Pack(1, 41), false, func(r *utxo.LaneWindowRecord) {
				r.ParentLanePositions = []uint64{lane.Pack(1, 20)}
			})
			loser := store.add(t, p, 10, lane.Pack(1, 42), false, func(r *utxo.LaneWindowRecord) { r.Conflicting = true })
			// Capped, and its parents could not be read (a Skip record): locked all the same.
			capSkip := store.add(t, p, 12, lane.Pack(2, 600), false, func(r *utxo.LaneWindowRecord) { r.Tx.Skip, r.Tx.TxInpoints = true, nil })
			coinbase := store.add(t, p, 11, lane.Pack(1, 43), false, func(r *utxo.LaneWindowRecord) { r.Coinbase = true })
			// A child of a capped parent whose own parents could not be read (a Skip record): locked too.
			childSkip := store.add(t, chainhash.HashH([]byte("capped-parent")), 13, lane.Pack(1, 44), false, func(r *utxo.LaneWindowRecord) {
				r.Tx.Skip, r.Tx.TxInpoints = true, nil
				r.ParentLanePositions = []uint64{lane.Pack(2, 400)}
			})
			// Mid create-first, inside the cap: left out, as the unmined scan leaves it out.
			creating := store.add(t, p, 14, lane.Pack(1, 45), false, func(r *utxo.LaneWindowRecord) { r.Creating = true })
			// More distinct parents than a create carries positions for. The cap cannot tell whether a
			// parent is over it, so it skips and locks it.
			wide := store.add(t, p, 33, lane.Pack(1, 46), false, func(r *utxo.LaneWindowRecord) {
				r.ParentLanePositions, r.ParentsNotCarried = nil, true
			})
			// Its descendants, each stamped before its parent: a record written again, or validators
			// whose clocks disagree. Every one of them is skipped and locked with wide.
			wideChild := store.add(t, wide, 32, lane.Pack(1, 47), false, nil)
			wideGrandchild := store.add(t, wideChild, 31, lane.Pack(1, 48), false, nil)
			wideGreatGrandchild := store.add(t, wideGrandchild, 30, lane.Pack(1, 49), false, nil)
			// Mined and still locked, by a row and below the floor: a crash after block assembly's move
			// onto the block, before its queued unlock. At lanes no block unlocks it, so the reload does.
			minedLocked := store.add(t, p, 15, lane.Pack(1, 62), true, nil)
			floorLocked := store.add(t, p, 16, lane.Pack(1, 3), true, nil)
			// The store returns the lost handoff twice, as when its body partition drops during the read.
			store.records = append(store.records, store.records[0])

			require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))

			ba.laneRestart.mu.Lock()
			require.Nil(t, ba.laneRestart.cancel, "no dry run at rows: the reload is the window's")
			ba.laneRestart.mu.Unlock()

			require.Zero(t, store.window.FromHeight, "a record created below the scan height can still wait")
			require.NotNil(t, store.window.Wants)

			pool := ba.subtreeProcessor.GetCurrentTxMap()

			for _, h := range []chainhash.Hash{lost, above, quiet, minedParentChild} {
				require.True(t, pool.Exists(h), "%s is loaded", h)
			}

			copies := map[chainhash.Hash]int{}
			for _, st := range append(ba.subtreeProcessor.GetChainedSubtrees(), ba.subtreeProcessor.GetCurrentSubtree()) {
				for _, node := range st.Nodes {
					copies[node.Hash]++
				}
			}

			require.Equal(t, map[chainhash.Hash]int{subtree.CoinbasePlaceholderHashValue: 1, lost: 1, above: 1, quiet: 1, minedParentChild: 1}, copies,
				"each loaded transaction is in the subtrees once")

			for _, h := range []chainhash.Hash{mined, oldParent, idle, reorged, child, loser, coinbase, capSkip, childSkip, creating, wide, minedLocked, floorLocked} {
				require.False(t, pool.Exists(h), "%s is not loaded", h)
			}

			require.True(t, laneWindowLocked(t, store, wide), "a record whose parents are not carried is locked where the cap acts")

			for _, h := range []chainhash.Hash{wideChild, wideGrandchild, wideGreatGrandchild} {
				require.False(t, pool.Exists(h), "a descendant of a skipped record is not loaded, whatever its timestamp: %s", h)
				require.True(t, laneWindowLocked(t, store, h), "a descendant of a skipped record is locked, whatever its timestamp: %s", h)
			}

			require.False(t, laneWindowLocked(t, store, lost), "a lost handoff is unlocked")
			require.True(t, laneWindowLocked(t, store, idle), "a capped record is locked")
			require.True(t, laneWindowLocked(t, store, capSkip), "a capped record is locked when its parents could not be read")
			require.True(t, laneWindowLocked(t, store, reorged), "a record a reorg moved back past the cap stays locked")
			require.True(t, laneWindowLocked(t, store, child), "a child of a capped parent is locked")
			require.True(t, laneWindowLocked(t, store, childSkip), "a child of a capped parent is locked when its parents could not be read")
			require.False(t, laneWindowLocked(t, store, minedParentChild))

			require.Equal(t, tc.step != settings.LaneMigrationLanes, laneWindowLocked(t, store, minedLocked), "at lanes a mined record read locked is unlocked")
			require.Equal(t, tc.step != settings.LaneMigrationLanes, laneWindowLocked(t, store, floorLocked), "below the floor too")

			if tc.step == settings.LaneMigrationLanes {
				require.NotZero(t, laneWindowUnminedSince(t, store, oldParent), "lanes leaves unmined_since set: no repair")
			} else {
				require.Zero(t, laneWindowUnminedSince(t, store, oldParent), "a record rows call mined goes to the repair")
			}
			require.NotZero(t, laneWindowUnminedSince(t, store, lost))
		})
	}
}

// A record the store asked about is judged by the answer its parents were read or left by, though
// the view answers it otherwise by the time the batch is judged.
func TestLaneWindowJudgeJudgesByTheAnswerAsked(t *testing.T) {
	j := laneWindowJudge{lookup: func(uint64) lane.Answer { return lane.Answer{} }}
	rec := &utxo.LaneWindowRecord{LanePosition: lane.Pack(1, 41), Asked: true, Answer: lane.Answer{Via: lane.ViaUnread}}

	require.Equal(t, laneRecNotLoaded, j.verdict(rec), "its parents were left unread")

	rec.Asked = false
	require.Equal(t, laneRecKeep, j.verdict(rec), "a record not asked is looked up")
}

// The reload's parent check at lanes, where a mined parent's record says nothing about it: the lane rows of the target's chain decide whether a parent the reload did not load
// is mined. At rows the check reads unmined_since as before.
func TestLaneWindowReloadParentCheck(t *testing.T) {
	for _, tc := range []struct {
		step     settings.LaneMigration
		validate bool
	}{{settings.LaneMigrationRows, false}, {settings.LaneMigrationLanes, false}, {settings.LaneMigrationRows, true}, {settings.LaneMigrationLanes, true}} {
		step := tc.step

		t.Run(string(step)+map[bool]string{false: "", true: "/validating inputs"}[tc.validate], func(t *testing.T) {
			idx := laneWindowIndex(t, 900, map[uint32]map[uint8][]uint64{1003: {1: {20, 21, 22}}})
			ba, store := setupLaneWindowReload(t, false, idx, 1005, laneWindowIDs(900, 1005))
			ba.settings.UtxoStore.LaneMigration = step
			ba.settings.BlockAssembly.OnRestartValidateParentChain = true
			ba.settings.BlockAssembly.OnRestartRemoveInvalidParentChainTxs = true
			p := chainhash.HashH([]byte("window-parent"))

			// Block 1003 took it, and it keeps unmined_since and no block IDs.
			minedParent := store.add(t, p, 1, lane.Pack(1, 20), false, nil)
			// No row takes it, and the window does not hold it, so the reload does not load it.
			unminedParent := store.add(t, p, 2, lane.Pack(1, 31), false, nil)
			store.records = store.records[:len(store.records)-1]

			childOfMined := store.add(t, minedParent, 3, lane.Pack(1, 30), false, func(r *utxo.LaneWindowRecord) {
				r.ParentLanePositions = []uint64{lane.Pack(1, 20)}
			})
			childOfUnmined := store.add(t, unminedParent, 4, lane.Pack(1, 32), false, func(r *utxo.LaneWindowRecord) {
				r.ParentLanePositions = []uint64{lane.Pack(1, 31)}
			})
			// Block 1003 took it, and the pruner has since deleted its record: at lanes nothing
			// preserves the parent of an unmined child.
			prunedParent := store.add(t, p, 5, lane.Pack(1, 21), false, nil)
			store.records = store.records[:len(store.records)-1]
			require.NoError(t, store.Delete(t.Context(), &prunedParent))

			childOfPruned := store.add(t, prunedParent, 6, lane.Pack(1, 33), false, func(r *utxo.LaneWindowRecord) {
				r.ParentLanePositions = []uint64{lane.Pack(1, 21)}
			})
			// Below lane 2's cap grant: the cap acts at rows and lanes, so it does not load.
			cappedChild := store.add(t, minedParent, 7, lane.Pack(2, 500), false, func(r *utxo.LaneWindowRecord) {
				r.ParentLanePositions = []uint64{lane.Pack(1, 20)}
			})
			// Its block IDs name block 1003, but no row takes its position: the rows say unmined.
			staleBlockIDs := store.add(t, minedParent, 8, lane.Pack(1, 34), false, func(r *utxo.LaneWindowRecord) {
				r.ParentLanePositions = []uint64{lane.Pack(1, 20)}
				r.Tx.BlockIDs = []uint32{laneWindowBlockID(1003)}
			})

			// Block 1003 took it, but the parent check's read of it fails: a read that fails is not a
			// pruned parent.
			unreadParent := store.add(t, p, 9, lane.Pack(1, 22), false, nil)
			store.records = store.records[:len(store.records)-1]
			store.unreadable = map[chainhash.Hash]bool{unreadParent: true}

			childOfUnread := store.add(t, unreadParent, 10, lane.Pack(1, 36), false, func(r *utxo.LaneWindowRecord) {
				r.ParentLanePositions = []uint64{lane.Pack(1, 22)}
			})

			// More distinct parents than a create carries positions for: the check cannot judge its
			// parents, so it is left out with its children, as a record whose parents cannot be read.
			wide := store.add(t, minedParent, 11, lane.Pack(1, 37), false, func(r *utxo.LaneWindowRecord) {
				r.ParentLanePositions, r.ParentsNotCarried = nil, true
			})
			childOfWide := store.add(t, wide, 12, lane.Pack(1, 38), false, func(r *utxo.LaneWindowRecord) {
				r.ParentLanePositions = []uint64{lane.Pack(1, 37)}
			})

			require.NoError(t, ba.loadUnminedTransactions(t.Context(), false, tc.validate))

			pool := ba.subtreeProcessor.GetCurrentTxMap()
			require.Equal(t, step == settings.LaneMigrationLanes, pool.Exists(childOfMined), "a child of a parent a row takes loads at lanes")
			require.False(t, pool.Exists(childOfUnmined), "a child of an unmined parent the reload did not load is dropped")
			// A reset that validates inputs cannot check a pruned parent's spender, so it leaves the child out.
			require.Equal(t, step == settings.LaneMigrationLanes && !tc.validate, pool.Exists(childOfPruned), "a child of a pruned parent a row takes loads at lanes")
			require.False(t, pool.Exists(childOfUnread), "a parent the store failed to read is not judged as pruned")
			require.False(t, pool.Exists(cappedChild), "a capped record does not load where the cap acts")
			require.Equal(t, step == settings.LaneMigrationLanes, pool.Exists(staleBlockIDs), "the rows, not its block IDs, say it is unmined")
			require.False(t, pool.Exists(minedParent))
			require.False(t, pool.Exists(wide), "a record whose parents are not carried is not judged on them")
			require.False(t, pool.Exists(childOfWide))

			// A record without its parents' lane positions cannot be judged at lanes.
			if step == settings.LaneMigrationLanes {
				view := idx.Snapshot().ViewOfIDs(map[uint32]bool{laneWindowBlockID(1003): true})

				for _, positions := range [][]uint64{nil, {lane.None}} {
					noPositions := *store.records[1].Tx
					noPositions.ParentLanePositions = positions

					_, err := ba.validateParentChainOn(t.Context(), []*utxo.UnminedTransaction{&noPositions}, nil, view, true)
					require.ErrorContains(t, err, "carries no lane position for its parent 0")
				}
			}
		})
	}

	// The index spills block 1003's row and cannot read it back, so it cannot judge position 41.
	t.Run("a parent the index cannot judge fails the reload at lanes", func(t *testing.T) {
		idx := fillLaneWindowIndex(t, lane.NewIndexWithOverflow(lanetest.Depth, lane.NewOverflow(0, func(context.Context, uint32) ([]lane.MapRow, error) {
			return nil, context.DeadlineExceeded
		}, time.Second)), 900, map[uint32]map[uint8][]uint64{1003: {1: {40, 42}}})

		ba, store := setupLaneWindowReload(t, false, idx, 1005, laneWindowIDs(900, 1005))
		ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		ba.settings.BlockAssembly.OnRestartValidateParentChain = true

		parent := store.add(t, chainhash.HashH([]byte("window-parent")), 1, lane.Pack(1, 41), false, nil)
		store.records = store.records[:len(store.records)-1]

		store.add(t, parent, 2, lane.Pack(4, 5), false, func(r *utxo.LaneWindowRecord) {
			r.ParentLanePositions = []uint64{lane.Pack(1, 41)}
		})

		require.ErrorContains(t, ba.loadUnminedTransactions(t.Context(), false), "cannot read a row that may take parent")
	})

	// Where the cap acts it routes a record whose parents are not carried to itself, whether or not the
	// parent check judges parents by the rows and removes what it rejects: skipped and locked with its
	// child, and the reload does not fail.
	for _, step := range []settings.LaneMigration{settings.LaneMigrationRows, settings.LaneMigrationLanes} {
		for _, remove := range []bool{false, true} {
			t.Run(fmt.Sprintf("a record whose parents are not carried goes to the cap, %s, removing invalid %t", step, remove), func(t *testing.T) {
				idx := laneWindowIndex(t, 900, map[uint32]map[uint8][]uint64{1003: {1: {20}}})
				ba, store := setupLaneWindowReload(t, false, idx, 1005, laneWindowIDs(900, 1005))
				ba.settings.UtxoStore.LaneMigration = step
				ba.settings.BlockAssembly.OnRestartValidateParentChain = true
				ba.settings.BlockAssembly.OnRestartRemoveInvalidParentChainTxs = remove

				p := chainhash.HashH([]byte("window-parent"))
				wide := store.add(t, p, 1, lane.Pack(1, 37), false, func(r *utxo.LaneWindowRecord) {
					r.ParentLanePositions, r.ParentsNotCarried = nil, true
				})
				childOfWide := store.add(t, wide, 2, lane.Pack(1, 38), false, func(r *utxo.LaneWindowRecord) {
					r.ParentLanePositions = []uint64{lane.Pack(1, 37)}
				})
				require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))

				pool := ba.subtreeProcessor.GetCurrentTxMap()
				require.False(t, pool.Exists(wide))
				require.False(t, pool.Exists(childOfWide))
				require.True(t, laneWindowLocked(t, store, wide), "the cap locks it")
				require.True(t, laneWindowLocked(t, store, childOfWide), "and its child")
			})
		}
	}

	// After a restart the overflow cache is empty: block 1003's row spilled, and the first lookup of
	// a position it may hold only queues its read. The reload waits for it, and judges each record by
	// the one answer its parents were read or left by.
	t.Run("a cold cache is read back at lanes", func(t *testing.T) {
		// Lane 3 caps nothing, so only the parent check asks about block 1002's row; lane 2 is capped
		// below 1,000, so the cap's parent check asks about block 1001's.
		takes := map[uint32]map[uint8][]uint64{1001: {2: {300, 302}}, 1002: {3: {18, 20, 22}}, 1003: {1: {40, 42, 44}}}
		idx := fillLaneWindowIndex(t, lane.NewIndexWithOverflow(lanetest.Depth, lane.NewOverflow(0, func(_ context.Context, id uint32) ([]lane.MapRow, error) {
			return laneWindowRows(t, id-laneWindowBlockID(0), takes), nil
		}, time.Second)), 900, takes)

		ba, store := setupLaneWindowReload(t, false, idx, 1005, laneWindowIDs(900, 1005))
		ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		ba.settings.BlockAssembly.OnRestartValidateParentChain = true
		ba.settings.BlockAssembly.OnRestartRemoveInvalidParentChainTxs = true

		// Taken by block 1002, outside the window.
		minedParent := store.add(t, chainhash.HashH([]byte("window-parent")), 1, lane.Pack(3, 20), false, nil)
		store.records = store.records[:len(store.records)-1]

		parent := store.add(t, minedParent, 2, lane.Pack(1, 41), false, func(r *utxo.LaneWindowRecord) {
			r.ParentLanePositions = []uint64{lane.Pack(3, 20)}
		})
		mined := store.add(t, minedParent, 3, lane.Pack(1, 42), false, func(r *utxo.LaneWindowRecord) {
			r.ParentLanePositions = []uint64{lane.Pack(3, 20)}
		})
		child := store.add(t, parent, 4, lane.Pack(1, 43), false, func(r *utxo.LaneWindowRecord) {
			r.ParentLanePositions = []uint64{lane.Pack(1, 41)}
		})
		// Its parent is below lane 2's cap grant, taken by block 1001 past its row's first hole, so only
		// the spilled row can say so.
		cappedParent := store.add(t, chainhash.HashH([]byte("capped-parent")), 5, lane.Pack(2, 302), false, nil)
		store.records = store.records[:len(store.records)-1]

		cappedParentChild := store.add(t, cappedParent, 6, lane.Pack(1, 46), false, func(r *utxo.LaneWindowRecord) {
			r.ParentLanePositions = []uint64{lane.Pack(2, 302)}
		})

		require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))

		pool := ba.subtreeProcessor.GetCurrentTxMap()
		require.True(t, pool.Exists(parent))
		require.True(t, pool.Exists(child))
		require.False(t, pool.Exists(mined))
		require.True(t, pool.Exists(cappedParentChild), "a capped parent's spilled row is read back: it is mined")
	})
}

// A first restart on an index that has never folded, so it has no floor: rows alone judge the
// window, and a position no row takes is unmined.
func TestLaneWindowReloadWithNoFloor(t *testing.T) {
	idx := laneWindowIndex(t, 990, map[uint32]map[uint8][]uint64{1003: {1: {20}}})
	ba, store := setupLaneWindowReload(t, false, idx, 1005, laneWindowIDs(990, 1005))
	p := chainhash.HashH([]byte("window-parent"))

	unmined := store.add(t, p, 1, lane.Pack(1, 30), false, nil)
	mined := store.add(t, p, 2, lane.Pack(1, 20), false, nil)

	// The index reaches the target only on the reload's second look, inside the wait.
	view, looks := laneReloadIndexView, 0
	laneReloadIndexView = func(h uint32, ids map[uint32]bool) *lane.ChainView {
		if looks++; looks == 1 {
			return nil
		}

		return view(h, ids)
	}

	require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))
	require.Equal(t, 2, looks)

	pool := ba.subtreeProcessor.GetCurrentTxMap()
	require.True(t, pool.Exists(unmined))
	require.False(t, pool.Exists(mined))
	require.Zero(t, laneWindowUnminedSince(t, store, mined), "repaired")
}

// A reload target not worth waiting for fails at once, so the start leaves the load to a
// reset onto the current tip: it is at or below the floor anchor, or it is off the best chain and the
// index has no complete view of its chain.
func TestLaneWindowReloadAtStartCannotJudgeTheTarget(t *testing.T) {
	const belowAnchor = "cannot be judged against the lane index's floor anchor at 910"

	const offChain = "is not on the best chain"

	for _, tc := range []struct {
		name         string
		from, target uint32
		ids          []uint32
		// offChain makes the chain check say the target left the best chain.
		offChain bool
		want     string
	}{
		{name: "a target the index holds", from: 880, target: 905, ids: laneWindowIDs(880, 905), want: belowAnchor},
		{name: "a target below the index's start", from: 890, target: 885, ids: laneWindowIDs(880, 885), want: belowAnchor},
		{name: "a fork the index does not hold", from: 880, target: 905, ids: append(laneWindowIDs(880, 904), 99_999), want: belowAnchor},
		{name: "a fork at the anchor's height", from: 880, target: 910, ids: append(laneWindowIDs(880, 909), 99_999), want: belowAnchor},
		{name: "a target off the best chain that the index does not hold", from: 900, target: 1005, ids: append(laneWindowIDs(900, 1004), 99_999), offChain: true, want: offChain},
		{name: "a target off the best chain above the index's tip", from: 900, target: 1020, ids: laneWindowIDs(900, 1020), offChain: true, want: offChain},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idx := laneWindowIndex(t, tc.from, nil)
			real := laneReloadIndexView

			ba, store := setupLaneWindowReload(t, false, idx, tc.target, tc.ids)
			installLaneWindowIndex(t, idx, real)
			ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			laneRestartViewWait = time.Minute

			var asked *[]chainhash.Hash
			if tc.offChain {
				asked = laneWindowChain(ba, laneWindowOffTheChain)
			}

			store.add(t, chainhash.HashH([]byte("window-parent")), 1, lane.Pack(1, 30), false, nil)

			start := time.Now()
			require.ErrorContains(t, ba.loadUnminedTransactions(t.Context(), true), tc.want, "a reset's reload fails, for its retry")
			require.NoError(t, ba.loadUnminedAtStart(t.Context()))
			require.Less(t, time.Since(start), 10*time.Second, "neither waits out the index")
			require.Nil(t, store.window.Wants, "the window is not read")

			if tc.offChain {
				target, _ := ba.CurrentBlock()
				require.Equal(t, []chainhash.Hash{*target.Hash(), *target.Hash()}, *asked, "each load asks about block assembly's current block, once")
			}

			require.True(t, ba.unminedReloadPending.Load(), "the load is left to a reset onto the current tip")
			require.True(t, ba.retryFailedUnminedReload(), "at the first tick")

			select {
			case req := <-ba.resetCh:
				require.False(t, req.FullReset)
				require.False(t, req.ValidateInputs)
				req.ErrCh <- nil
			case <-time.After(5 * time.Second):
				t.Fatal("no reset queued")
			}
		})
	}

	// The check runs on each look at the index, so a target that leaves the best chain after the wait
	// began ends it then.
	t.Run("a target that leaves the best chain during the wait", func(t *testing.T) {
		idx := laneWindowIndex(t, 900, nil)

		ba, store := setupLaneWindowReload(t, false, idx, 1005, append(laneWindowIDs(900, 1004), 99_999))
		laneReloadIndexView = func(uint32, map[uint32]bool) *lane.ChainView { return nil }
		laneRestartViewWait = time.Minute

		answers := 0
		laneWindowChain(ba, func(context.Context) (bool, error) {
			answers++

			return answers < 2, nil
		})

		start := time.Now()
		require.ErrorContains(t, ba.loadUnminedTransactions(t.Context(), false), offChain)
		require.Equal(t, 2, answers)
		require.Less(t, time.Since(start), 10*time.Second)
		require.Nil(t, store.window.Wants, "the window is not read")
	})

	// Each question has its own bound, shorter than the wait's, so one that never answers does not keep
	// the reload from the index once it holds the target.
	t.Run("a chain check that never answers while the index catches up", func(t *testing.T) {
		ba, _ := setupLaneWindowReload(t, false, laneWindowIndex(t, 900, nil), 1005, laneWindowIDs(900, 1005))
		held := laneReloadIndexView
		laneRestartViewWait = 10 * time.Second

		looks := 0
		laneReloadIndexView = func(height uint32, ids map[uint32]bool) *lane.ChainView {
			if looks++; looks == 1 {
				return nil
			}

			return held(height, ids)
		}

		laneReloadChainCheckWait = 200 * time.Millisecond
		asked := 0

		laneWindowChain(ba, func(ctx context.Context) (bool, error) {
			deadline, ok := ctx.Deadline()
			require.True(t, ok, "the question has its own deadline")
			require.LessOrEqual(t, time.Until(deadline), laneReloadChainCheckWait)

			asked++
			<-ctx.Done()

			return false, ctx.Err()
		})

		start := time.Now()
		require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))
		require.Positive(t, asked)
		require.Less(t, time.Since(start), 5*time.Second, "a guard against a hang")
	})

	// An index that holds the target but lacks the rows of a cap block gives no complete view, so the
	// question is asked: a target off the best chain ends the wait at once.
	t.Run("a target off the best chain that the index holds without every row", func(t *testing.T) {
		ba, store := setupLaneWindowReload(t, false, laneWindowIndexWithoutRows(t, 1000), 1005, laneWindowIDs(900, 1005))
		laneRestartViewWait = time.Minute
		laneWindowChain(ba, laneWindowOffTheChain)

		start := time.Now()
		require.ErrorContains(t, ba.loadUnminedTransactions(t.Context(), false), offChain)
		require.Less(t, time.Since(start), 10*time.Second)
		require.Nil(t, store.window.Wants, "the window is not read")
	})

	// A view the index gives is used as it is, on the best chain or off it, with no question asked.
	t.Run("a target off the best chain that the index holds", func(t *testing.T) {
		idx := laneWindowIndex(t, 900, map[uint32]map[uint8][]uint64{1003: {1: {20}}})

		ba, store := setupLaneWindowReload(t, false, idx, 1005, laneWindowIDs(900, 1005))
		asked := laneWindowChain(ba, laneWindowOffTheChain)

		p := chainhash.HashH([]byte("window-parent"))
		unmined := store.add(t, p, 1, lane.Pack(1, 30), false, nil)
		mined := store.add(t, p, 2, lane.Pack(1, 20), false, nil)

		require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))
		require.Empty(t, *asked)

		pool := ba.subtreeProcessor.GetCurrentTxMap()
		require.True(t, pool.Exists(unmined))
		require.False(t, pool.Exists(mined))
	})

	// The best chain moves back to the saved tip between the check and the reset the start left the
	// load to. That reset's target is the block assembly already stands on, and it still reloads.
	// Until then a child of an unloaded transaction can arrive, and no candidate may carry it alone.
	t.Run("the best chain returns to the saved tip before the reset", func(t *testing.T) {
		initPrometheusMetrics()

		idx := laneWindowIndex(t, 900, nil)

		ba, store := setupLaneWindowReload(t, false, idx, 1005, laneWindowIDs(900, 1005))
		ba.heartbeatInterval = time.Hour
		held := laneReloadIndexView
		ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		ba.SetSkipWaitForPendingBlocks(true)
		laneRestartViewWait = time.Minute

		savedTip, _ := ba.CurrentBlock()
		client := ba.blockchainClient.(laneWindowClient)
		client.best, client.bestHeight = savedTip, 1005
		ba.blockchainClient = client

		// The processor is parked on the saved tip, as a start after a saved state leaves it.
		ba.subtreeProcessor.InitCurrentBlockHeader(savedTip)

		var onChain atomic.Bool

		laneWindowChain(ba, func(context.Context) (bool, error) { return onChain.Load(), nil })
		laneReloadIndexView = func(uint32, map[uint32]bool) *lane.ChainView { return nil }

		unmined := store.add(t, chainhash.HashH([]byte("window-parent")), 1, lane.Pack(1, 30), false, nil)
		child := store.add(t, unmined, 2, lane.Pack(1, 31), false, func(r *utxo.LaneWindowRecord) {
			r.ParentLanePositions = []uint64{lane.Pack(1, 30)}
		})

		reloadFailures := testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("unmined_reload"))

		require.NoError(t, ba.Start(t.Context()))
		t.Cleanup(func() { ba.subtreeProcessor.Stop(context.Background()) })
		require.True(t, ba.unminedReloadPending.Load(), "the start left the load to a reset")
		require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(unmined))
		require.Equal(t, reloadFailures+1, testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("unmined_reload")))
		require.Eventually(t, func() bool { return ba.GetCurrentRunningState() == StateRunning }, 10*time.Second, 10*time.Millisecond)

		// The child arrives the way the propagation service delivers it, its parent not loaded.
		record := store.records[len(store.records)-1]

		require.Equal(t, subtreeprocessor.Admitted, ba.AddTxBatchBounded(
			[]subtree.Node{*record.Tx.Node}, []*subtree.TxInpoints{record.Tx.TxInpoints}, false, nil))
		require.Eventually(t, func() bool { return ba.subtreeProcessor.GetCurrentTxMap().Exists(child) }, 10*time.Second, 10*time.Millisecond)

		candidate, subtrees, err := ba.GetMiningCandidate(t.Context())
		require.NoError(t, err)
		require.Zero(t, candidate.NumTxs, "a candidate with the child and not its parent is not a valid block")
		require.Empty(t, candidate.SubtreeHashes)
		require.Empty(t, subtrees)

		// The chain and the index hold the saved tip again.
		onChain.Store(true)

		laneReloadIndexView = held

		require.True(t, ba.retryFailedUnminedReload(), "at the first tick")
		require.Eventually(t, func() bool {
			return !ba.unminedReloadPending.Load() && !ba.unminedPoolOut() && ba.subtreeProcessor.GetCurrentTxMap().Exists(unmined)
		}, 30*time.Second, 50*time.Millisecond, "the reset onto the block assembly already stands on loads the unmined transactions")

		// Candidates stay coinbase-only until the reset has returned, which is just after its reload.
		require.Eventually(t, func() bool {
			_, subtrees, err = ba.GetMiningCandidate(t.Context())

			return err == nil && len(subtrees) > 0
		}, 30*time.Second, 50*time.Millisecond, "the candidate carries the pool once the reset ended")
		require.Equal(t, []chainhash.Hash{unmined, child}, candidateTxHashes(subtrees), "the parent comes before its child")
	})

	t.Run("Start hands the load over", func(t *testing.T) {
		idx := laneWindowIndex(t, 880, nil)
		real := laneReloadIndexView

		ba, store := setupLaneWindowReload(t, false, idx, 905, laneWindowIDs(880, 905))
		installLaneWindowIndex(t, idx, real)
		ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		ba.SetSkipWaitForPendingBlocks(true)
		laneRestartViewWait = time.Minute

		store.add(t, chainhash.HashH([]byte("window-parent")), 1, lane.Pack(1, 30), false, nil)

		require.NoError(t, ba.Start(t.Context()))
		t.Cleanup(func() { ba.subtreeProcessor.Stop(context.Background()) })
		require.Nil(t, store.window.Wants, "the window is not read")
	})

	t.Run("any other failed load", func(t *testing.T) {
		idx := laneWindowIndex(t, 900, nil)
		real := laneReloadIndexView

		ba, _ := setupLaneWindowReload(t, false, idx, 1020, laneWindowIDs(900, 1010))
		installLaneWindowIndex(t, idx, real)
		ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		laneRestartViewWait = 50 * time.Millisecond

		require.ErrorContains(t, ba.loadUnminedAtStart(t.Context()), "failed to load un-mined transactions")
	})
}

// A chain no higher than the retention has no cap, so the window is every record, judged by the rows
// of every block from genesis, which the lane index holds on such a chain.
func TestLaneWindowReloadOnAShortChain(t *testing.T) {
	// At 8 nothing has folded; at 120 the blocks up to 20, block 5 among them, are in the floors.
	for _, tip := range []uint32{8, 120} {
		t.Run(fmt.Sprint(tip), func(t *testing.T) {
			idx := lane.NewIndex(lanetest.Depth)

			// Genesis is a block of only its coinbase, with no row from before the coinbase lane.
			require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: laneWindowBlockID(0), Height: 0, Hash: laneTestHash(0), TxCount: 1}, nil))

			for h := uint32(1); h <= tip; h++ {
				require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: laneWindowBlockID(h), Height: h, Hash: laneTestHash(h), Parent: laneTestHash(h - 1)},
					laneWindowRows(t, h, map[uint32]map[uint8][]uint64{5: {1: {20}}})))
			}

			require.NoError(t, idx.SetTip(laneTestHash(tip)))

			real := laneReloadIndexView

			ba, store := setupLaneWindowReload(t, false, idx, tip, laneWindowIDs(0, tip))
			installLaneWindowIndex(t, idx, real)
			ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			ba.settings.UtxoStore.UnminedTxRetention = 144

			// All of this chain is within the retention of a rule change, where the era keeps out every record
			// in no block, so run with no era: an unknown network clears it.
			params := *ba.settings.ChainCfgParams
			params.Name = "no-era"
			ba.settings.ChainCfgParams = &params
			ba.subtreeProcessor.SetTxEra(tip + 1)

			p := chainhash.HashH([]byte("window-parent"))
			unmined := store.add(t, p, 1, lane.Pack(1, 30), false, nil)
			mined := store.add(t, p, 2, lane.Pack(1, 20), false, nil)

			require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))
			require.Zero(t, store.window.FromHeight, "no cap: the window is every record")

			pool := ba.subtreeProcessor.GetCurrentTxMap()
			require.True(t, pool.Exists(unmined))
			require.False(t, pool.Exists(mined))
		})
	}
}

// A reset that validates inputs locks a capped record whose parents could not be read, and a child of
// a capped parent: the cap's position check runs before validation, which would leave them out unlocked.
func TestLaneWindowReloadLocksCappedBeforeValidating(t *testing.T) {
	idx := laneWindowIndex(t, 900, nil)
	ba, store := setupLaneWindowReload(t, false, idx, 1005, laneWindowIDs(900, 1005))

	capSkip := store.add(t, chainhash.HashH([]byte("window-parent")), 1, lane.Pack(2, 600), false, func(r *utxo.LaneWindowRecord) {
		r.Tx.Skip, r.Tx.TxInpoints = true, nil
	})

	// A child of a capped parent the store does not hold, judged by the position it carries.
	child := store.add(t, chainhash.HashH([]byte("capped-parent")), 2, lane.Pack(1, 40), false, func(r *utxo.LaneWindowRecord) {
		r.ParentLanePositions = []uint64{lane.Pack(2, 400)}
	})

	require.NoError(t, ba.loadUnminedTransactions(t.Context(), true, true))

	for _, h := range []chainhash.Hash{capSkip, child} {
		require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(h))
		require.True(t, laneWindowLocked(t, store, h))
	}
}

// A reload that cannot judge what it reads fails, to be retried, rather than load a mined record
// or lose an unmined one.
func TestLaneWindowReloadFails(t *testing.T) {
	full := map[uint32]map[uint8][]uint64{1003: {1: {20}}}

	// rowless is an index of blocks 900 to 1010 with no rows for block missing, its mined step unfinished.
	rowless := func(missing uint32) func(*testing.T) *lane.Index {
		return func(t *testing.T) *lane.Index {
			idx := lane.NewIndex(lanetest.Depth)
			for h := uint32(900); h <= 1010; h++ {
				var rows []lane.MapRow
				if h != missing {
					rows = laneWindowRows(t, h, nil)
				}

				require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: laneWindowBlockID(h), Height: h, Hash: laneTestHash(h), Parent: laneTestHash(h - 1), RowsPending: h == missing}, rows))
			}

			require.NoError(t, idx.SetTip(laneTestHash(1010)))

			return idx
		}
	}

	for _, tc := range []struct {
		name string
		// index builds the lane index; height and ids are the target's.
		index  func(t *testing.T) *lane.Index
		height uint32
		ids    []uint32
		add    func(t *testing.T, s *laneWindowStore)
		noView bool
		noRead bool
		// checkWait, when set, is laneReloadChainCheckWait, and the load must end well inside it.
		checkWait time.Duration
		// onBestChain answers the chain check, for the target the index does not hold; nil is on the best chain.
		onBestChain func(ctx context.Context) (bool, error)
		// capErr fails the cap read at lanes, where the cap only counts.
		capErr error
		// edit changes the block assembler's settings.
		edit func(ba *BlockAssembler)
		want string
	}{
		{
			name:   "a record with no lane position",
			index:  func(t *testing.T) *lane.Index { return laneWindowIndex(t, 900, full) },
			height: 1005,
			add: func(t *testing.T, s *laneWindowStore) {
				s.add(t, chainhash.HashH([]byte("p")), 1, lane.Pack(1, 30), false, func(r *utxo.LaneWindowRecord) { r.LanePosition = lane.None })
			},
			want: "no valid lane position",
		},
		{
			name:   "a record missing a parent's lane position",
			index:  func(t *testing.T) *lane.Index { return laneWindowIndex(t, 900, full) },
			height: 1005,
			add: func(t *testing.T, s *laneWindowStore) {
				s.add(t, chainhash.HashH([]byte("p")), 1, lane.Pack(1, 30), false, func(r *utxo.LaneWindowRecord) { r.ParentLanePositions = nil })
			},
			want: "carries 0 lane positions for its 1 parents",
		},
		{
			name:   "a record with an invalid parent lane position",
			index:  func(t *testing.T) *lane.Index { return laneWindowIndex(t, 900, full) },
			height: 1005,
			add: func(t *testing.T, s *laneWindowStore) {
				s.add(t, chainhash.HashH([]byte("p")), 1, lane.Pack(1, 30), false, func(r *utxo.LaneWindowRecord) { r.ParentLanePositions = []uint64{lane.None} })
			},
			want: "carries 1 lane positions for its 1 parents",
		},
		{
			// A reset to block 905, below the index's floor anchor at 910: the blocks the floor folded
			// have no rows the reload may use on that chain, so it does not read.
			name:   "a reset older than the floor anchor",
			index:  func(t *testing.T) *lane.Index { return laneWindowIndex(t, 880, full) },
			height: 905,
			ids:    laneWindowIDs(880, 905),
			noRead: true,
			want:   "cannot be judged against the lane index's floor anchor at 910",
		},
		{
			name:   "a record the window returned without what the reload loads",
			index:  func(t *testing.T) *lane.Index { return laneWindowIndex(t, 900, full) },
			height: 1005,
			add: func(t *testing.T, s *laneWindowStore) {
				s.add(t, chainhash.HashH([]byte("p")), 1, lane.Pack(1, 30), false, func(r *utxo.LaneWindowRecord) { r.Tx = nil })
			},
			want: "without the record the reload loads",
		},
		{
			name:   "a record the reload would load that came without its parents",
			index:  func(t *testing.T) *lane.Index { return laneWindowIndex(t, 900, full) },
			height: 1005,
			add: func(t *testing.T, s *laneWindowStore) {
				s.add(t, chainhash.HashH([]byte("p")), 1, lane.Pack(1, 30), false, func(r *utxo.LaneWindowRecord) { r.Tx.TxInpoints = nil })
			},
			want: "came without its parents",
		},

		{
			name:   "a cap block without rows",
			index:  rowless(1000),
			height: 1005,
			noRead: true,
			want:   "holds no rows of 1 of the 11 blocks it needs",
		},
		{
			// The window holds records mined below the cap too, so a block down to the lane depth
			// without rows would leave one it mined reading as waiting.
			name:   "a block below the cap without rows",
			index:  rowless(920),
			height: 1005,
			noRead: true,
			edit:   func(ba *BlockAssembler) { ba.settings.GlobalBlockHeightRetention = lanetest.Depth },
			want:   "holds no rows of 1 of the 95 blocks it needs (all from 911",
		},
		{
			// Folded into floors that never got its positions, so a record it mined reads as waiting.
			name:   "a folded block whose rows are still due",
			index:  rowless(905),
			height: 1005,
			noRead: true,
			want:   "holds no rows of 1 of the 12 blocks it needs",
		},
		{
			// The cap acts at lanes, so a cap that cannot be read fails the reload before the window.
			name:   "a cap read that fails at lanes",
			index:  func(t *testing.T) *lane.Index { return laneWindowIndex(t, 900, full) },
			height: 1005,
			capErr: errors.NewServiceError("blockchain unavailable"),
			noRead: true,
			want:   "reading the running cap",
		},
		{
			name:   "an index that does not hold the target",
			index:  func(t *testing.T) *lane.Index { return laneWindowIndex(t, 900, full) },
			height: 1005,
			noView: true,
			noRead: true,
			want:   "did not reach the reload target",
		},
		{
			// A failed question never ends the wait: the target is still waited for.
			name:        "an index that does not hold the target, and a chain check that errors",
			index:       func(t *testing.T) *lane.Index { return laneWindowIndex(t, 900, full) },
			height:      1005,
			noView:      true,
			noRead:      true,
			onBestChain: func(context.Context) (bool, error) { return false, errors.NewServiceError("blockchain unavailable") },
			want:        "did not reach the reload target",
		},
		{
			name:   "an index that does not hold the target, and a chain check that never answers",
			index:  func(t *testing.T) *lane.Index { return laneWindowIndex(t, 900, full) },
			height: 1005,
			noView: true,
			noRead: true,
			onBestChain: func(ctx context.Context) (bool, error) {
				<-ctx.Done()

				return false, ctx.Err()
			},
			// Each question is cut off by the wait's end, not by its own bound.
			checkWait: time.Minute,
			want:      "did not reach the reload target",
		},
	} {
		for _, diskSort := range []bool{false, true} {
			t.Run(tc.name+map[bool]string{false: "/in memory", true: "/disk sort"}[diskSort], func(t *testing.T) {
				idx := tc.index(t)

				ids := tc.ids
				if ids == nil {
					ids = laneWindowIDs(900, tc.height)
				}

				ba, store := setupLaneWindowReload(t, diskSort, idx, tc.height, ids)
				if tc.noView {
					laneReloadIndexView = func(uint32, map[uint32]bool) *lane.ChainView { return nil }
				}

				if tc.onBestChain != nil {
					laneWindowChain(ba, tc.onBestChain)
				}

				if tc.capErr != nil {
					client := ba.blockchainClient.(laneWindowClient)
					client.capErr = tc.capErr
					ba.blockchainClient = client
					ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
				}

				if tc.add != nil {
					tc.add(t, store)
				}

				if tc.edit != nil {
					if diskSort {
						t.Skip("the disk-sorted load runs only with the parent check off")
					}

					tc.edit(ba)
				}

				if tc.checkWait != 0 {
					laneReloadChainCheckWait = tc.checkWait
				}

				start := time.Now()
				err := ba.loadUnminedTransactions(t.Context(), false)
				require.ErrorContains(t, err, tc.want)

				if tc.checkWait != 0 {
					require.Less(t, time.Since(start), 10*time.Second, "the wait's end cuts the question off")
				}

				if tc.noRead {
					require.Nil(t, store.window.Wants, "the window is not read")
				}
			})
		}
	}
}

// The rows a reload waits for reach down to the lane depth, stop above a floor anchor that answers for
// the blocks below it, even when the cap is lower, and never start above the target.
func TestLaneRowsFrom(t *testing.T) {
	viewFrom := func(low uint32) *lane.ChainView {
		ids := map[uint32]bool{}
		for _, id := range laneWindowIDs(low, 1010) {
			ids[id] = true
		}

		return laneWindowIndex(t, 900, nil).Snapshot().ViewOfIDs(ids)
	}

	// The floor anchor is block 910.
	anchored, fork := viewFrom(900), viewFrom(915)

	for _, tc := range []struct {
		name                string
		view                *lane.ChainView
		capFrom, target     uint32
		depth, wantRowsFrom uint32
	}{
		{"the lane depth", anchored, 995, 1005, 20, 985},
		{"the floor anchor above the lane depth", anchored, 995, 1005, 288, 911},
		{"a cap below the floor anchor", anchored, 905, 1005, 288, 911},
		{"the target at the floor anchor", anchored, 900, 910, 288, 910},
		{"a cap below the lane depth", anchored, 950, 1005, 20, 950},
		{"floors the chain does not hold", fork, 995, 1005, 288, 717},
		{"a chain shorter than the lane depth", fork, 60, 100, 288, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.wantRowsFrom, laneRowsFrom(tc.view, tc.capFrom, tc.target, tc.depth))
		})
	}
}

// An index built from stored floors never loads the blocks well below its anchor, so a reload whose
// cap starts below it takes the floors' word for them instead of waiting for rows that never come.
func TestLaneWindowReloadWithACapBelowTheFloorAnchor(t *testing.T) {
	for _, tc := range []struct {
		name               string
		target, scanHeight uint32
	}{
		{"a target above the anchor", 1005, 905},
		{"a target at the anchor", 910, 900},
	} {
		t.Run(tc.name, func(t *testing.T) {
			idx := laneWindowIndex(t, 909, nil) // blocks 909 to 1010, the floor anchor at 910
			ba, store := setupLaneWindowReload(t, false, idx, tc.target, laneWindowIDs(900, tc.target))
			ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			ba.settings.GlobalBlockHeightRetention = 288
			ba.blockchainClient.(laneWindowClient).cap.ScanHeight = tc.scanHeight

			waiting := store.add(t, chainhash.HashH([]byte("window-parent")), 1, lane.Pack(1, 30), false, nil)

			require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))
			require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(waiting))
		})
	}
}

// A store that cannot read the lane window fails the reload at rows; it never falls back to the
// unmined_since scan.
func TestLaneWindowReloadNeedsAWindowStore(t *testing.T) {
	ba, sqlStore, cleanup := setupDiskSortTest(t)
	defer cleanup()

	ba.settings.BlockAssembly.UnminedTxDiskSortEnabled = false
	ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationRows
	ba.utxoStore = sqlStore

	require.ErrorContains(t, ba.loadUnminedTransactions(t.Context(), false), "cannot read")
}

// At lanes the input check lists from the lane window, so it checks a transaction whose marker was
// cleared at shadow and that no row takes. It locks and unlocks nothing.
func TestLaneWindowInputCheckFromTheStores(t *testing.T) {
	if testing.Short() {
		t.Skip("needs Postgres and Aerospike containers")
	}

	initPrometheusMetrics()

	for _, tc := range []struct {
		name  string
		store func(t *testing.T) laneTestStore
	}{
		{"utxoset", newLaneUtxosetCopyStore},
		{"aerospike", newLaneAerospikeStore},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := tc.store(t)
			capTime := time.Now().Add(-time.Hour)

			// Every record spends a parent the store has no record of, so its inputs are invalid.
			var records []chainhash.Hash

			create := func(seed uint32, pos uint64, opts ...utxo.CreateOption) chainhash.Hash {
				tx := laneTestTx(t, seed)
				opts = append(opts, utxo.WithCreateOnly(), utxo.WithLanePosition(pos), utxo.WithParentLanePositions([]uint64{laneWindowParentPos}))

				_, _, err := store.SpendAndCreate(t.Context(), tx, 1000, opts...)
				require.NoError(t, err)

				records = append(records, *tx.TxIDChainHash())

				return *tx.TxIDChainHash()
			}

			// Its marker is cleared as a block at shadow clears it, and no row takes it.
			cleared := create(1, lane.Pack(1, 50))
			require.NoError(t, store.MarkTransactionsOnLongestChain(t.Context(), []chainhash.Hash{cleared}, true))
			require.Zero(t, laneWindowUnminedSince(t, store, cleared))

			mined := create(2, lane.Pack(1, 61), utxo.WithLocked(true)) // block 1004 took it
			create(3, lane.Pack(1, 2))                                  // block 902 took it, folded into the floor
			loser := create(4, lane.Pack(1, 40))                        // a double-spend's loser
			_, _, err := store.SetConflicting(t.Context(), []chainhash.Hash{loser}, true)
			require.NoError(t, err)

			ba, _, cleanup := setupDiskSortTest(t)
			t.Cleanup(cleanup)

			ba.utxoStore = store
			ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			ba.settings.UtxoStore.UnminedTxRetention = 10
			ba.blockchainClient = laneWindowClient{ClientI: ba.blockchainClient, ids: laneWindowIDs(900, 1005), tip: 1005, cap: &lane.Cap{
				Time: capTime, ScanHeight: 995, Grants: []lane.CapGrant{{Lane: 1, First: 15, HandedAt: capTime.Add(-time.Hour)}, {Lane: 2, First: 1_000, HandedAt: capTime.Add(-time.Hour)}},
			}}

			header, _ := ba.CurrentBlock()
			ba.setBestBlockHeader(header, 1005)

			// The check judges by the chain ending at the best block's hash, so the index holds that hash.
			takes := map[uint32]map[uint8][]uint64{902: {1: {2}, 2: {1}}, 1004: {1: {61}}}
			idx := lane.NewIndex(lanetest.Depth)

			for h := uint32(900); h <= 1005; h++ {
				hash := laneTestHash(h)
				if h == 1005 {
					hash = *header.Hash()
				}

				require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: laneWindowBlockID(h), Height: h, Hash: hash, Parent: laneTestHash(h - 1)}, laneWindowRows(t, h, takes)))
			}

			require.NoError(t, idx.SetTip(*header.Hash()))
			installLaneWindowIndex(t, idx, laneReloadIndexView)
			shortLaneWindowWait(t)

			server := &BlockAssembly{blockAssembler: ba, logger: ba.logger, stats: gocore.NewStat("test")}

			check := func(invalid int) {
				t.Helper()

				locked := make([]bool, len(records))
				for i, hash := range records {
					locked[i] = laneWindowLocked(t, store, hash)
				}

				_, err := server.CheckBlockAssemblyValidateInputs(t.Context(), &blockassembly_api.EmptyMessage{})
				require.ErrorContains(t, err, fmt.Sprintf("found %d unmined transactions with invalid inputs", invalid))

				for i, hash := range records {
					require.Equal(t, locked[i], laneWindowLocked(t, store, hash), "the check changed the lock of %s", hash)
				}
			}

			check(1)

			// Below its lane's cap grant and waiting: the check still checks it.
			create(5, lane.Pack(2, 500))
			check(2)

			require.True(t, laneWindowLocked(t, store, mined), "a mined record read locked stays locked")
		})
	}
}

// The reload at rows from each store's own window read: what the window holds is judged as above,
// an old parent rows call mined is repaired, and an old waiting parent loads with its child.
func TestLaneWindowReloadFromTheStores(t *testing.T) {
	if testing.Short() {
		t.Skip("needs Postgres and Aerospike containers")
	}

	for _, tc := range []struct {
		name  string
		store func(t *testing.T) laneTestStore
	}{
		{"utxoset", newLaneUtxosetCopyStore},
		{"aerospike", newLaneAerospikeStore},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := tc.store(t)

			create := func(seed uint32, height uint32, pos uint64, opts ...utxo.CreateOption) *bt.Tx {
				tx := laneTestTx(t, seed)
				opts = append(opts, utxo.WithCreateOnly(), utxo.WithLanePosition(pos), utxo.WithParentLanePositions([]uint64{laneWindowParentPos}))

				_, _, err := store.SpendAndCreate(t.Context(), tx, height, opts...)
				require.NoError(t, err)

				return tx
			}

			// Before the window: an old parent block 1003 took.
			p := create(1, 900, lane.Pack(1, 20))
			// Created below the scan height at positions the cap grant does not cap, and still waiting.
			waiting := create(8, 900, lane.Pack(1, 32))
			untouched := create(9, 900, lane.Pack(1, 33))

			capTime := time.Now().Add(time.Second)

			time.Sleep(2 * time.Second)

			lost := create(3, 1000, lane.Pack(1, 30), utxo.WithLocked(true)) // a lost handoff: loaded, unlocked
			mined := create(4, 1000, lane.Pack(1, 61))                       // block 1004 took it
			idle := create(5, 1000, lane.Pack(2, 500))                       // an idle grant older than the cap
			loser := create(6, 1000, lane.Pack(1, 40))                       // a double-spend's loser
			child := laneTestChild(t, p)
			_, _, err := store.SpendAndCreate(t.Context(), child, 1000, utxo.WithLanePosition(lane.Pack(1, 45)), utxo.WithParentLanePositions([]uint64{lane.Pack(1, 20)}))
			require.NoError(t, err)

			waitingChild := laneTestChild(t, waiting)
			_, _, err = store.SpendAndCreate(t.Context(), waitingChild, 1000, utxo.WithLanePosition(lane.Pack(1, 46)), utxo.WithParentLanePositions([]uint64{lane.Pack(1, 32)}))
			require.NoError(t, err)

			_, _, err = store.SetConflicting(t.Context(), []chainhash.Hash{*loser.TxIDChainHash()}, true)
			require.NoError(t, err)

			idx := laneWindowIndex(t, 900, map[uint32]map[uint8][]uint64{1003: {1: {20}}, 1004: {1: {61}}})

			ba, _, cleanup := setupDiskSortTest(t)
			t.Cleanup(cleanup)

			ba.utxoStore = store
			ba.settings.BlockAssembly.UnminedTxDiskSortEnabled = false
			// Off, so a child whose waiting parent the window missed would load, and be mined, alone.
			ba.settings.BlockAssembly.OnRestartValidateParentChain = false
			ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationRows
			ba.settings.UtxoStore.UnminedTxRetention = 10
			ba.blockchainClient = laneWindowClient{ClientI: ba.blockchainClient, ids: laneWindowIDs(900, 1005), tip: 1005, cap: &lane.Cap{
				Time: capTime, ScanHeight: 995, Grants: []lane.CapGrant{{Lane: 1, First: 15, HandedAt: capTime.Add(-time.Hour)}, {Lane: 2, First: 1_000, HandedAt: capTime.Add(-time.Hour)}},
			}}

			header, _ := ba.CurrentBlock()
			ba.setBestBlockHeader(header, 1005)

			view := laneReloadIndexView
			laneReloadIndexView = func(_ uint32, ids map[uint32]bool) *lane.ChainView { return idx.Snapshot().ViewOfIDs(ids) }

			t.Cleanup(func() { laneReloadIndexView = view })

			require.NoError(t, ba.loadUnminedTransactions(t.Context(), false))

			pool := ba.subtreeProcessor.GetCurrentTxMap()
			require.True(t, pool.Exists(*lost.TxIDChainHash()))
			require.True(t, pool.Exists(*child.TxIDChainHash()))
			require.True(t, pool.Exists(*waitingChild.TxIDChainHash()))
			require.True(t, pool.Exists(*waiting.TxIDChainHash()), "a child is never loaded without its waiting parent")
			require.True(t, pool.Exists(*untouched.TxIDChainHash()), "a waiting record its cap grant does not cap is loaded, however old")

			for _, tx := range []*bt.Tx{p, mined, idle, loser} {
				require.False(t, pool.Exists(*tx.TxIDChainHash()), "%s is not loaded", tx.TxIDChainHash())
			}

			require.False(t, laneWindowLocked(t, store, *lost.TxIDChainHash()), "a lost handoff is unlocked")
			require.True(t, laneWindowLocked(t, store, *idle.TxIDChainHash()), "a capped record is locked")

			require.Zero(t, laneWindowUnminedSince(t, store, *p.TxIDChainHash()), "the old parent rows call mined is repaired")

			// A record stored without its parent's lane position fails the next reload.
			_, _, err = store.SpendAndCreate(t.Context(), laneTestTx(t, 7), 1000, utxo.WithCreateOnly(), utxo.WithLanePosition(lane.Pack(1, 50)))
			require.NoError(t, err)
			require.ErrorContains(t, ba.loadUnminedTransactions(t.Context(), false), "carries 0 lane positions for its 1 parents")
		})
	}
}

// openLaneAerospikeStores opens one Aerospike container and a store on it at each of steps, and
// closes each store before the container goes.
func openLaneAerospikeStores(t *testing.T, steps ...settings.LaneMigration) []*utxoaerospike.Store {
	t.Helper()

	storeURL := laneAerospikeURL(t)

	stores := make([]*utxoaerospike.Store, 0, len(steps))
	for _, step := range steps {
		tSettings := test.CreateBaseTestSettings(t)
		tSettings.UtxoStore.LaneMigration = step

		store := openLaneAerospikeStore(t, tSettings, storeURL)
		require.NoError(t, store.SetBlockHeight(1005))
		t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

		stores = append(stores, store)
	}

	return stores
}

// forkBlockClient also gives the height of block id, which is off the chain.
type forkBlockClient struct {
	laneWindowClient
	id, height uint32
}

func (client forkBlockClient) GetBlockByID(ctx context.Context, id uint64) (*model.Block, error) {
	if id == uint64(client.id) {
		return &model.Block{Height: client.height}, nil
	}

	return client.laneWindowClient.GetBlockByID(ctx, id)
}

// A restart at lanes loads a record mined before the switch and then reorged off, as it loads one
// never mined. It leaves out what its chain took, and unlocks such a record that reads locked.
func TestLaneWindowReloadAtLanesAfterTheSwitch(t *testing.T) {
	if testing.Short() {
		t.Skip("needs an Aerospike container")
	}

	for _, tc := range []struct {
		name                   string
		diskSort, checkParents bool
	}{{name: "in memory, checking parents", checkParents: true}, {name: "disk sort", diskSort: true}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			capTime := time.Now().Add(-time.Minute)
			stores := openLaneAerospikeStores(t, settings.LaneMigrationShadow, settings.LaneMigrationLanes)
			shadow, lanes := stores[0], stores[1]

			// Block 2004 is a child of block 1003 that a reorg left.
			forkID := uint32(2004)
			parentPos := lane.Pack(1, 16)
			minedAtLanesPos, minedBeforePos := lane.Pack(1, 20), lane.Pack(1, 30)
			reorgedPos, unminedPos, lockedPos := lane.Pack(1, 40), lane.Pack(1, 50), lane.Pack(1, 60)

			idx := laneWindowIndex(t, 900, map[uint32]map[uint8][]uint64{
				1002: {1: {16}}, 1003: {1: {20, 30}}, 1004: {1: {60}}, forkID: {1: {40}},
			}, lane.IndexBlock{ID: forkID, Height: 1004, Hash: laneTestHash(forkID), Parent: laneTestHash(1003)})

			// Each record's parent is not stored: a row takes its position.
			create := func(store *utxoaerospike.Store, seed uint32, pos uint64) chainhash.Hash {
				tx := laneTestTx(t, seed)
				_, _, err := store.SpendAndCreate(ctx, tx, 1000, utxo.WithCreateOnly(), utxo.WithLanePosition(pos),
					utxo.WithParentLanePositions([]uint64{parentPos}))
				require.NoError(t, err)

				return *tx.TxIDChainHash()
			}
			mine := func(hash chainhash.Hash, blockID, height uint32) {
				_, err := shadow.SetMinedMulti(ctx, []*chainhash.Hash{&hash}, utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: height, OnLongestChain: true})
				require.NoError(t, err)
			}

			minedBefore := create(shadow, 2, minedBeforePos)
			mine(minedBefore, laneWindowBlockID(1003), 1003)

			reorged := create(shadow, 3, reorgedPos)
			mine(reorged, forkID, 1004)
			require.NoError(t, lanes.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{reorged}, false))

			minedAtLanes := create(lanes, 1, minedAtLanesPos)
			unmined := create(lanes, 4, unminedPos)

			// The store's cap lock, on a record a block of the chain has taken.
			lockedAsMined := create(lanes, 5, lockedPos)
			locked, _, err := lanes.LockUnmined(ctx, []chainhash.Hash{lockedAsMined})
			require.NoError(t, err)
			require.Equal(t, []chainhash.Hash{lockedAsMined}, locked)

			onChain := map[uint32]bool{}
			for _, id := range laneWindowIDs(900, 1005) {
				onChain[id] = true
			}

			view := idx.Snapshot().ViewOfIDs(onChain)

			forkChain := map[uint32]bool{forkID: true}
			for _, id := range laneWindowIDs(900, 1003) {
				forkChain[id] = true
			}

			require.True(t, idx.Snapshot().ViewOfIDs(forkChain).Lookup(reorgedPos).Mined, "the fork's row takes the reorged record")

			for _, record := range []struct {
				name        string
				hash        chainhash.Hash
				pos         uint64
				blockIDs    []uint32
				unminedMark bool
				locked      bool
				rowTakes    bool
			}{
				{name: "mined at lanes", hash: minedAtLanes, pos: minedAtLanesPos, unminedMark: true, rowTakes: true},
				{name: "mined before the switch", hash: minedBefore, pos: minedBeforePos, blockIDs: []uint32{laneWindowBlockID(1003)}, rowTakes: true},
				{name: "reorged off", hash: reorged, pos: reorgedPos, blockIDs: []uint32{forkID}},
				{name: "never mined", hash: unmined, pos: unminedPos, unminedMark: true},
				{name: "locked as mined", hash: lockedAsMined, pos: lockedPos, unminedMark: true, locked: true, rowTakes: true},
			} {
				meta, err := lanes.Get(ctx, &record.hash, fields.BlockIDs, fields.UnminedSince, fields.Locked, fields.LanePosition)
				require.NoError(t, err)
				require.ElementsMatch(t, record.blockIDs, meta.BlockIDs, record.name)
				require.Equal(t, record.unminedMark, meta.UnminedSince != 0, record.name)
				require.Equal(t, record.locked, meta.Locked, record.name)
				require.Equal(t, record.pos, meta.LanePosition, record.name)
				require.Equal(t, record.rowTakes, view.Lookup(record.pos).Mined, record.name)
			}

			ba, _ := setupLaneWindowReload(t, tc.diskSort, idx, 1005, laneWindowIDs(900, 1005))
			ba.utxoStore = lanes
			ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			ba.settings.BlockAssembly.OnRestartValidateParentChain = tc.checkParents
			ba.settings.BlockAssembly.OnRestartRemoveInvalidParentChainTxs = tc.checkParents
			client := ba.blockchainClient.(laneWindowClient)
			client.cap.Time = capTime
			// The reload's era filter dates the reorged record by the block that mined it.
			ba.blockchainClient = forkBlockClient{laneWindowClient: client, id: forkID, height: 1004}

			require.NoError(t, ba.loadUnminedAtStart(ctx))
			require.False(t, ba.unminedReloadPending.Load(), "the start loaded the pool itself")

			pool := ba.subtreeProcessor.GetCurrentTxMap()
			require.False(t, pool.Exists(minedAtLanes), "mined at lanes")
			require.False(t, pool.Exists(minedBefore), "mined before the switch")
			require.False(t, pool.Exists(lockedAsMined), "locked as mined")
			require.False(t, laneWindowLocked(t, lanes, lockedAsMined), "the load unlocks it")
			require.True(t, pool.Exists(unmined), "never mined")
			require.True(t, pool.Exists(reorged), "reorged off")
			require.Equal(t, 2, pool.Length())
		})
	}
}

// blockLandsAtLockStore runs land before its first LockUnmined.
type blockLandsAtLockStore struct {
	*utxoaerospike.Store
	land   func()
	locked []chainhash.Hash
}

func (store *blockLandsAtLockStore) LockUnmined(ctx context.Context, hashes []chainhash.Hash) ([]chainhash.Hash, []chainhash.Hash, error) {
	if store.land != nil {
		store.land()
		store.land = nil
	}

	locked, forkMined, err := store.Store.LockUnmined(ctx, hashes)
	store.locked = append(store.locked, locked...)

	return locked, forkMined, err
}

// The reload's cap lock lands after the rows of the block that mines the record. Block assembly's
// move onto that block unlocks it, and leaves locked a capped record the block does not mine.
func TestLaneWindowReloadAtLanesTheMoveUnlocksACappedRecordItsBlockMined(t *testing.T) {
	if testing.Short() {
		t.Skip("needs an Aerospike container")
	}

	ctx := t.Context()
	lanes := openLaneAerospikeStores(t, settings.LaneMigrationLanes)[0]

	parentPos := lane.Pack(1, 16)
	minedPos, cappedPos := lane.Pack(2, 500), lane.Pack(2, 600)

	create := func(seed uint32, pos uint64) chainhash.Hash {
		tx := laneTestTx(t, seed)
		_, _, err := lanes.SpendAndCreate(ctx, tx, 1000, utxo.WithCreateOnly(), utxo.WithLanePosition(pos),
			utxo.WithParentLanePositions([]uint64{parentPos}))
		require.NoError(t, err)

		return *tx.TxIDChainHash()
	}

	mined := create(1, minedPos)
	capped := create(2, cappedPos)

	idx := lane.NewIndex(lanetest.Depth)
	realView := laneReloadIndexView
	store := &blockLandsAtLockStore{Store: lanes}

	ba, _ := setupLaneWindowReload(t, false, idx, 1005, laneWindowIDs(900, 1005))
	installLaneWindowIndex(t, idx, realView)
	ba.utxoStore = store
	ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

	// The index's block 1005 is block assembly's current block, which the next block builds on.
	header, _ := ba.CurrentBlock()
	takes := map[uint32]map[uint8][]uint64{1002: {1: {16}}, 1006: {2: {500}}}

	for height := uint32(900); height <= 1005; height++ {
		hash := laneTestHash(height)
		if height == 1005 {
			hash = *header.Hash()
		}

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: laneWindowBlockID(height), Height: height, Hash: hash, Parent: laneTestHash(height - 1)},
			laneWindowRows(t, height, takes)))
	}

	require.NoError(t, idx.SetTip(*header.Hash()))

	nextHeader := &model.BlockHeader{Version: 1, HashPrevBlock: header.Hash(), HashMerkleRoot: &chainhash.Hash{}, Nonce: 1006}
	store.land = func() {
		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: laneWindowBlockID(1006), Height: 1006, Hash: *nextHeader.Hash(), Parent: *header.Hash()},
			laneWindowRows(t, 1006, takes)))
		require.NoError(t, idx.SetTip(*nextHeader.Hash()))
	}

	blobStore := memory.New()
	newSubtrees := make(chan subtreeprocessor.NewSubtreeRequest, 100)

	go func() {
		for request := range newSubtrees {
			if request.ErrChan != nil {
				request.ErrChan <- nil
			}
		}
	}()

	processor, err := subtreeprocessor.NewSubtreeProcessor(context.Background(), ulogger.TestLogger{}, ba.settings, blobStore, ba.blockchainClient, store, newSubtrees)
	require.NoError(t, err)
	processor.InitCurrentBlockHeader(header)
	processor.Start(context.Background())
	t.Cleanup(func() {
		processor.Stop(context.Background())
		close(newSubtrees)
	})

	ba.subtreeProcessor.Stop(ctx)
	ba.subtreeProcessor = processor

	require.NoError(t, ba.loadUnminedAtStart(ctx))

	require.Nil(t, store.land, "the block landed at the reload's lock")
	require.ElementsMatch(t, []chainhash.Hash{mined, capped}, store.locked)
	require.True(t, laneWindowLocked(t, lanes, mined))
	require.True(t, laneWindowLocked(t, lanes, capped))
	require.False(t, processor.GetCurrentTxMap().Exists(mined))

	require.NoError(t, processor.MoveForwardBlock(&model.Block{
		Height:     1006,
		ID:         laneWindowBlockID(1006),
		Header:     nextHeader,
		CoinbaseTx: coinbaseTxForHeader(t, nextHeader),
		Subtrees:   []*chainhash.Hash{seedSubtree(t, &baTestItems{blobStore: blobStore}, mined)},
	}))

	// The unlock runs on the processor's goroutine after the move returns.
	require.Eventually(t, func() bool { return !laneWindowLocked(t, lanes, mined) }, 10*time.Second, 50*time.Millisecond,
		"the move onto the block that mined it unlocks it")
	require.False(t, processor.GetCurrentTxMap().Exists(mined))
	require.True(t, laneWindowLocked(t, lanes, capped), "the block does not mine it")
}

// laneStoreCapClient is laneWindowClient with the cap read from a blockchain store's own leases.
type laneStoreCapClient struct {
	laneWindowClient
	store blockchain_store.Store
}

func (c laneStoreCapClient) LaneCap(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error) {
	return c.store.LaneCap(ctx, target, height)
}

// A reload at lanes on Aerospike, under the cap of real leases, loads every waiting transaction its
// lane's cap grant does not cap, however long ago it was written, and no child without its parent.
func TestLaneWindowReloadUnderARealCap(t *testing.T) {
	if testing.Short() {
		t.Skip("needs an Aerospike container")
	}

	for _, check := range []bool{true, false} {
		t.Run(fmt.Sprintf("parent check %v", check), func(t *testing.T) {
			ctx := t.Context()
			store := newLaneAerospikeStore(t)

			bcURL, err := url.Parse("sqlitememory://")
			require.NoError(t, err)

			bc, err := blockchain_store.NewStore(ulogger.TestLogger{}, bcURL, laneShadowSettings(t))
			require.NoError(t, err)

			t.Cleanup(func() { _ = bc.Close(context.Background()) })

			withDB, ok := bc.(interface{ GetDB() *usql.DB })
			require.True(t, ok)

			sqlExec := func(query string, args ...any) {
				_, execErr := withDB.GetDB().ExecContext(ctx, query, args...)
				require.NoError(t, execErr)
			}
			sqlTime := func(at time.Time) string { return at.UTC().Format("2006-01-02 15:04:05.000") }

			target := storeLaneTestChain(t, bc, 100, time.Now().Add(time.Hour))

			open := func(holder string) (lane.LeaseID, lane.Grant) {
				id, g, _, openErr := bc.OpenLaneLease(ctx, blockchainoptions.LaneLeaseOpen{Holder: holder, Height: 49, GrantMin: 10, CloseAfter: time.Minute})
				require.NoError(t, openErr)

				return id, g
			}

			// A process that is gone before the cap time, and the one still running.
			goneID, gone := open("gone@test")
			id, g := open("validator@test")
			last := g.Last

			renew := func(height uint32) {
				next, granted, _, closed, renewErr := bc.RenewLaneLease(ctx, blockchainoptions.LaneLeaseRenew{Lease: id, Lane: g.Lane, WantGrant: true, GrantMin: 10, Height: height, CurrentLast: last})
				require.NoError(t, renewErr)
				require.True(t, granted)
				require.False(t, closed)

				last = next.Last
			}
			renew(49)
			renew(49)

			// Well apart from the records' update times, which the Aerospike server's clock stamps.
			handedAt := time.Now().Add(-10 * time.Second).Truncate(time.Second)
			sqlExec(`UPDATE lane_handout SET handed_at = $1 WHERE lane = $2`, sqlTime(handedAt), int(g.Lane))
			sqlExec(`UPDATE lane_handout SET handed_at = $1 WHERE lane = $2`, sqlTime(handedAt.Add(-2*time.Hour)), int(gone.Lane))

			// at is the live lane's position n places into its first grant of 10.
			at := func(n uint64) uint64 { return lane.Pack(g.Lane, g.First+n) }
			put := func(tx *bt.Tx, height uint32, pos, parent uint64) *bt.Tx {
				_, _, putErr := store.SpendAndCreate(ctx, tx, height, utxo.WithLanePosition(pos), utxo.WithParentLanePositions([]uint64{parent}))
				require.NoError(t, putErr)

				return tx
			}
			spend := func(parent *bt.Tx, vout uint32) *bt.Tx {
				tx := bt.NewTx()
				require.NoError(t, tx.From(parent.TxID(), vout, parent.Outputs[vout].LockingScript.String(), parent.Outputs[vout].Satoshis))
				require.NoError(t, tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", parent.Outputs[vout].Satoshis/2))

				return tx
			}

			// Block 40 took root, whose outputs the transactions below spend.
			root := laneTestTx(t, 400)
			for range 8 {
				require.NoError(t, root.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 100_000))
			}

			_, _, err = store.SpendAndCreate(ctx, root, 40, utxo.WithCreateOnly(), utxo.WithLanePosition(at(1)), utxo.WithParentLanePositions([]uint64{laneWindowParentPos}))
			require.NoError(t, err)

			// Before the cap time. The lane's cap grant is its second, so position 4 is capped.
			capped := put(spend(root, 2), 50, at(4), at(1))
			untouched := put(spend(root, 3), 50, at(14), at(1))
			parent := put(spend(root, 4), 50, at(15), at(1))

			// More outputs than one Aerospike record holds, so a spend of output 200 writes another
			// record and leaves the main one's update time.
			big := spend(root, 5)
			for range 299 {
				require.NoError(t, big.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 100))
			}

			put(big, 50, at(16), at(1))

			// Written after the live lane's cap grant was handed out, so inside the window.
			abandoned := put(spend(root, 6), 50, lane.Pack(gone.Lane, gone.First), at(1))

			_, err = bc.ReleaseLaneLease(ctx, blockchainoptions.LaneLeaseRelease{Lease: goneID, Lane: gone.Lane, LastTaken: gone.First, Handover: true})
			require.NoError(t, err)

			capTime := time.Now().Add(time.Second)
			sqlExec(`UPDATE blocks SET inserted_at = $1`, sqlTime(capTime))
			time.Sleep(time.Until(capTime) + time.Second)

			renew(95)

			fresh := put(spend(root, 7), 55, at(24), at(1))
			child := put(spend(parent, 0), 55, at(25), at(15))
			bigChild := put(spend(big, 200), 55, at(26), at(16))

			// The spend of output 200 left big's main record as old as the untouched one's; the spend of
			// parent's output 0 wrote parent again.
			lastUpdate, ok := utxo.As[utxo.LaneLastUpdateReader](store)
			require.True(t, ok)

			for name, old := range map[string]struct {
				tx     *bt.Tx
				before bool
			}{"untouched": {untouched, true}, "big": {big, true}, "parent": {parent, false}} {
				at, lutErr := lastUpdate.LaneLastUpdate(ctx, *old.tx.TxIDChainHash())
				require.NoError(t, lutErr)
				require.Equal(t, old.before, at.Before(capTime), "%s was last updated at %s, cap time %s", name, at, capTime)
			}

			c, err := bc.LaneCap(ctx, target, 60)
			require.NoError(t, err)

			caps := laneCapGrants(c)
			require.Len(t, caps, 2)
			require.Equal(t, g.First+10, caps[g.Lane].First)
			require.Equal(t, gone.First+1, caps[gone.Lane].First, "a lane whose only lease closed before the cap time is capped whole")
			require.True(t, caps[gone.Lane].HandedAt.IsZero(), "it gives the window no start: %s", caps[gone.Lane].HandedAt)
			require.True(t, handedAt.Equal(laneWindowStart(c)), "the window starts at the live lane's cap grant, %s, not %s", handedAt, laneWindowStart(c))

			idx := lane.NewIndex(lanetest.Depth)
			for h := uint32(1); h <= 100; h++ {
				require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: laneWindowBlockID(h), Height: h, Hash: laneTestHash(h), Parent: laneTestHash(h - 1)},
					laneWindowRows(t, h, map[uint32]map[uint8][]uint64{40: {g.Lane: {g.First + 1}}})))
			}

			require.NoError(t, idx.SetTip(laneTestHash(100)))

			ba, _, cleanup := setupDiskSortTest(t)
			t.Cleanup(cleanup)

			ba.utxoStore = store
			ba.settings.BlockAssembly.UnminedTxDiskSortEnabled = false
			ba.settings.BlockAssembly.OnRestartValidateParentChain = check
			ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
			ba.settings.UtxoStore.UnminedTxRetention = 40
			ba.blockchainClient = laneStoreCapClient{laneWindowClient: laneWindowClient{ClientI: ba.blockchainClient, ids: laneWindowIDs(1, 100)}, store: bc}

			header, _, err := bc.GetBlockHeader(ctx, target)
			require.NoError(t, err)
			ba.setBestBlockHeader(header, 100)

			view := laneReloadIndexView
			laneReloadIndexView = func(_ uint32, ids map[uint32]bool) *lane.ChainView { return idx.Snapshot().ViewOfIDs(ids) }

			t.Cleanup(func() { laneReloadIndexView = view })

			for reload := 1; reload <= 2; reload++ {
				require.NoError(t, ba.loadUnminedTransactions(ctx, false))

				pool := ba.subtreeProcessor.GetCurrentTxMap()

				for name, tx := range map[string]*bt.Tx{"untouched": untouched, "parent": parent, "child": child, "big": big, "bigChild": bigChild, "fresh": fresh} {
					require.True(t, pool.Exists(*tx.TxIDChainHash()), "reload %d: %s is loaded", reload, name)
				}

				for name, tx := range map[string]*bt.Tx{"root": root, "capped": capped, "abandoned": abandoned} {
					require.False(t, pool.Exists(*tx.TxIDChainHash()), "reload %d: %s is not loaded", reload, name)
				}

				require.True(t, laneWindowLocked(t, store, *capped.TxIDChainHash()), "a capped record is locked")
				require.True(t, laneWindowLocked(t, store, *abandoned.TxIDChainHash()), "a record of the abandoned lane is capped, so locked")
			}
		})
	}
}

// At lanes the reload dates a record for the transaction era by its lane position: a fork block that took
// it, else the side of the next rule change it was handed out on, from one grant read. Just past the
// last rule change no grant dates it, so only such a fork block admits it.
func TestLaneWindowReloadDatesTheEraByLanePosition(t *testing.T) {
	const target = 1005

	granted := func(grants []lane.CapGrant, unknown ...uint8) func() (*lane.Cap, error) {
		return func() (*lane.Cap, error) { return &lane.Cap{Grants: grants, Unknown: unknown}, nil }
	}
	noBlock := func() (*lane.Cap, error) { return nil, errors.NewNotFoundError("no block is stored that high") }

	// the next block is 1006, and regtest's next rule change above these activations is at 1251
	for _, era := range []struct {
		name      string
		chronicle uint32
		reads     map[uint32]func() (*lane.Cap, error)
		in, out   []uint64
		// ids is the target's chain, 900 to the target when nil; extra and takes add to the index
		ids   []uint32
		extra []lane.IndexBlock
		takes map[uint32]map[uint8][]uint64
		// rowless blocks are in the index before any of their rows has arrived
		rowless []lane.IndexBlock
		// window: the tip is within the retention of the era's lower bound, so no grant is read
		window bool
		// spill keeps the rows with holes out of memory, behind a cache that starts empty
		spill   bool
		wantErr string
	}{
		{
			name: "activation below the tip", chronicle: 1003, window: true,
			reads: map[uint32]func() (*lane.Cap, error){
				1003: granted([]lane.CapGrant{{Lane: 1, First: 90}, {Lane: 4, First: 10}}, 3),
				1250: noBlock,
			},
			// 300: a fork block at 1004 took it. 400: a fork block at 1002. Lane 3 is unknown.
			in:  []uint64{lane.Pack(1, 300)},
			out: []uint64{lane.Pack(1, 200), lane.Pack(1, 199), lane.Pack(2, 2_000), lane.Pack(3, 2_000), lane.Pack(1, 400), lane.Pack(4, 2_000)},
		},
		{
			name: "activation above the tip, a block past it stored", chronicle: 1008,
			reads: map[uint32]func() (*lane.Cap, error){1007: granted([]lane.CapGrant{{Lane: 1, First: 100}}, 3)},
			in:    []uint64{lane.Pack(1, 99), lane.Pack(1, 400)},
			out:   []uint64{lane.Pack(1, 100), lane.Pack(2, 2_000)},
		},
		{
			name: "activation above the tip, no block past it", chronicle: 1008,
			reads: map[uint32]func() (*lane.Cap, error){1007: noBlock},
			in:    []uint64{lane.Pack(1, 100), lane.Pack(2, 2_000), lane.Pack(3, 5)},
		},
		{
			// the activation is the next block, so nothing was handed out after a block at it
			name: "activation at the next block", chronicle: 1006, window: true,
			reads: map[uint32]func() (*lane.Cap, error){1006: noBlock},
			out:   []uint64{lane.Pack(1, 200), lane.Pack(1, 300), lane.Pack(2, 2_000)},
		},
		{
			name: "activation past the retention", chronicle: 990,
			reads: map[uint32]func() (*lane.Cap, error){1250: noBlock},
			in:    []uint64{lane.Pack(1, 199), lane.Pack(2, 2_000), lane.Pack(1, 400)},
		},
		{
			name: "a record in an unknown lane, activation above the tip", chronicle: 1008,
			reads:   map[uint32]func() (*lane.Cap, error){1007: granted([]lane.CapGrant{{Lane: 1, First: 100}}, 3)},
			out:     []uint64{lane.Pack(3, 5)},
			wantErr: "lane 3",
		},
		{
			// The target's branch leaves the index's main chain at 1002. What only the main block at
			// 1004 took is dated by that block: it is not on the target's chain.
			name: "the index's main chain is another branch", chronicle: 1003, window: true,
			reads: map[uint32]func() (*lane.Cap, error){1003: granted([]lane.CapGrant{{Lane: 1, First: 90}}), 1250: noBlock},
			ids:   append(laneWindowIDs(900, 1002), 3003, 3004, 3005),
			extra: []lane.IndexBlock{
				{ID: 3003, Height: 1003, Hash: laneTestHash(3003), Parent: laneTestHash(1002)},
				{ID: 3004, Height: 1004, Hash: laneTestHash(3004), Parent: laneTestHash(3003)},
				{ID: 3005, Height: 1005, Hash: laneTestHash(3005), Parent: laneTestHash(3004)},
			},
			takes: map[uint32]map[uint8][]uint64{1004: {4: {500}}},
			in:    []uint64{lane.Pack(4, 500)},
			out:   []uint64{lane.Pack(1, 200), lane.Pack(1, 199), lane.Pack(2, 2_000)},
		},
		{
			// a fork block's row is out of memory, as every spilled row is after a restart
			name: "a fork row is read back", chronicle: 1003, window: true,
			reads: map[uint32]func() (*lane.Cap, error){1003: granted([]lane.CapGrant{{Lane: 1, First: 90}}), 1250: noBlock},
			takes: map[uint32]map[uint8][]uint64{2004: {1: {150, 152}}},
			spill: true,
			in:    []uint64{lane.Pack(1, 152)},
			out:   []uint64{lane.Pack(1, 200), lane.Pack(1, 199)},
		},
		{
			// nothing waits for its rows: an invalid block's never arrive
			name: "a fork block with no rows yet", chronicle: 1003, window: true,
			reads:   map[uint32]func() (*lane.Cap, error){1003: granted([]lane.CapGrant{{Lane: 1, First: 90}}), 1250: noBlock},
			rowless: []lane.IndexBlock{{ID: 2005, Height: 1004, Hash: laneTestHash(2005), Parent: laneTestHash(1003), TxCount: 2}},
			out:     []uint64{lane.Pack(1, 250)},
		},
	} {
		for _, diskSort := range []bool{false, true} {
			for _, failRead := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s, disk sort %t, failed read %t", era.name, diskSort, failRead), func(t *testing.T) {
					takes := map[uint32]map[uint8][]uint64{2002: {1: {400}}, 2004: {1: {300}}}
					maps.Copy(takes, era.takes)

					newIndex := lane.NewIndex(lanetest.Depth)
					if era.spill {
						newIndex = lane.NewIndexWithOverflow(lanetest.Depth, lane.NewOverflow(0, func(_ context.Context, id uint32) ([]lane.MapRow, error) {
							// a main-chain block's ID is above its height (laneWindowBlockID), an extra block's is its own
							if id >= laneWindowBlockID(0) {
								id -= laneWindowBlockID(0)
							}

							return laneWindowRows(t, id, takes), nil
						}, time.Second))
					}

					extra := append([]lane.IndexBlock{
						{ID: 2002, Height: 1002, Hash: laneTestHash(2002), Parent: laneTestHash(1001)},
						{ID: 2004, Height: 1004, Hash: laneTestHash(2004), Parent: laneTestHash(1003)},
					}, era.extra...)
					idx := fillLaneWindowIndex(t, newIndex, 900, takes, extra...)

					for _, b := range era.rowless {
						require.NoError(t, idx.AddBlock(b, nil))
					}

					require.NoError(t, idx.SetTip(laneTestHash(1010)))

					ids := era.ids
					if ids == nil {
						ids = laneWindowIDs(900, target)
					}

					ba, store := setupLaneWindowReload(t, diskSort, idx, target, ids)
					ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

					params := *ba.settings.ChainCfgParams
					params.GenesisActivationHeight, params.ChronicleActivationHeight = 100, era.chronicle
					ba.settings.ChainCfgParams = &params
					ba.subtreeProcessor.SetTxEra(target + 1)

					reads := &atomic.Int32{}
					client := ba.blockchainClient.(laneWindowClient)
					client.eraReads = reads
					client.era = map[uint32]func() (*lane.Cap, error){}

					for height, read := range era.reads {
						if failRead {
							read = func() (*lane.Cap, error) { return nil, errors.NewStorageError("read failed") }
						}

						client.era[height] = read
					}

					ba.blockchainClient = client

					var in, out []chainhash.Hash

					for i, pos := range append(append([]uint64{}, era.in...), era.out...) {
						hash := store.add(t, chainhash.HashH([]byte("era-parent")), uint64(i)+1, pos, false, func(r *utxo.LaneWindowRecord) { r.Tx.UnminedSince = 0 })
						if i < len(era.in) {
							in = append(in, hash)
						} else {
							out = append(out, hash)
						}
					}

					err := ba.loadUnminedTransactions(t.Context(), false)
					if failRead && !era.window {
						require.ErrorContains(t, err, "read failed")

						return
					}

					if era.wantErr != "" {
						require.ErrorContains(t, err, era.wantErr)

						return
					}

					require.NoError(t, err)

					pool := ba.subtreeProcessor.GetCurrentTxMap()

					for i, h := range in {
						require.True(t, pool.Exists(h), "position %d is under the next block's rules", era.in[i])
					}

					for i, h := range out {
						require.False(t, pool.Exists(h), "position %d is kept out", era.out[i])
					}

					wantReads := int32(len(era.reads)) //nolint:gosec // two at most
					if era.window {
						wantReads = 0
					}

					require.Equal(t, wantReads, reads.Load(), "one read a bound, however many records, and none in the window")
				})
			}
		}
	}

	t.Run("no view of the target's chain", func(t *testing.T) {
		idx := laneWindowIndex(t, 900, nil)
		ba, _ := setupLaneWindowReload(t, false, idx, target, laneWindowIDs(900, target))
		ba.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		ba.subtreeProcessor.SetTxEra(target + 1)

		_, err := ba.reloadValidatedHeights(t.Context(), []*utxo.UnminedTransaction{
			{Node: &subtree.Node{Hash: chainhash.HashH([]byte("no-view"))}, LanePosition: lane.Pack(1, 5)},
		}, map[uint32]uint32{}, nil)
		require.ErrorContains(t, err, "lane index cannot read")
	})
}
