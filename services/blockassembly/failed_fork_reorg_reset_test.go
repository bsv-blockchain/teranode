package blockassembly

import (
	"bytes"
	"context"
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
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	blob_memory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	utxostoresql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// locatorFailingClient fails the next GetBlockLocator call once armed. One pass
// of moveToBlock calls getReorgBlocks up to three times (moveToBlock, handleReorg,
// then the reset), so the test arms it after the first two have run, from inside
// the reorg, and the call it fails is the reset's.
type locatorFailingClient struct {
	blockchain.ClientI

	failNext atomic.Bool
}

func (c *locatorFailingClient) GetBlockLocator(ctx context.Context, blockHeaderHash *chainhash.Hash, blockHeaderHeight uint32) ([]*chainhash.Hash, error) {
	if c.failNext.CompareAndSwap(true, false) {
		return nil, errors.NewServiceError("injected GetBlockLocator failure")
	}

	return c.ClientI.GetBlockLocator(ctx, blockHeaderHash, blockHeaderHeight)
}

// failedForkReorgBA is a block assembler on tip A (parent P), whose subtree
// processor reads real subtrees from a blob store and real records from a
// sqlitememory UTXO store. a1 is mined in A. The winning branch is F (f1) then
// F2. A2 and A3 extend the losing side from A.
type failedForkReorgBA struct {
	ba     *BlockAssembler
	stp    *subtreeprocessor.SubtreeProcessor
	client *locatorFailingClient
	utxo   utxo.Store
	blob   *blob_memory.Memory

	parent, tipA, forkF, forkF2, childA2, childA3 *model.BlockHeader

	a1Parent, a1, f1 *bt.Tx

	fSubtreeKey   *chainhash.Hash
	fSubtreeBytes []byte

	hook atomic.Pointer[func()]

	// onRequest, when set, takes each subtree store request before it is answered.
	onRequest atomic.Pointer[func(req subtreeprocessor.NewSubtreeRequest)]

	// atLanes: the txs A's subtree holds, a1 first, and for each tx the lane position the subtree
	// positions files hold and the other one its record holds.
	aSubtreeKey      *chainhash.Hash
	inA              []*bt.Tx
	positionOf       map[chainhash.Hash]uint64
	recordPositionOf map[chainhash.Hash]uint64
}

// atLanes puts the fixture at utxostore_laneMigration lanes with
// blockassembly_storeTxInpointsForSubtreeMeta off and block assembly's subtrees 4 nodes long. Each
// record has a lane position, A holds moreInA more txs beside a1, and a reset can reload. fastPath
// is blockassembly_reorgFastPath. newStore, when set, is the UTXO store in place of sqlitememory.
type atLanes struct {
	moreInA  int
	fastPath bool
	newStore func(t *testing.T) laneTestStore
}

// newTestTx builds a record-ready transaction, distinct per tag.
func newTestTx(t *testing.T, tag byte) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	// the Aerospike store takes an extended tx only
	in := &bt.Input{PreviousTxOutIndex: uint32(tag), PreviousTxSatoshis: 5000000000, PreviousTxScript: bscript.NewFromBytes([]byte{0x51}), SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{})}
	require.NoError(t, in.PreviousTxIDAdd(&chainhash.Hash{tag}))
	tx.Inputs = []*bt.Input{in}
	tx.Outputs = []*bt.Output{{Satoshis: 1000, LockingScript: bscript.NewFromBytes([]byte{0x76, 0xa9, 0x14, tag, 0x00, 0x00, 0x00, 0x00, 0x88, 0xac})}}

	return tx
}

// newTestChild builds a transaction spending output 0 of parent.
func newTestChild(t *testing.T, parent *bt.Tx, tag byte) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	in := &bt.Input{PreviousTxOutIndex: 0, PreviousTxSatoshis: parent.Outputs[0].Satoshis, PreviousTxScript: parent.Outputs[0].LockingScript, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{})}
	require.NoError(t, in.PreviousTxIDAdd(parent.TxIDChainHash()))
	tx.Inputs = []*bt.Input{in}
	tx.Outputs = []*bt.Output{{Satoshis: 900, LockingScript: bscript.NewFromBytes([]byte{0x76, 0xa9, 0x14, tag, 0x00, 0x00, 0x00, 0x00, 0x88, 0xac})}}

	return tx
}

// newTestCoinbase returns a coinbase transaction unique to tag.
func newTestCoinbase(t *testing.T, tag byte) *bt.Tx {
	t.Helper()

	cb, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
	require.NoError(t, err)

	cb.Inputs[0].UnlockingScript = bscript.NewFromBytes([]byte{0x03, tag, 0x01, 0x01})

	return cb
}

// storeLanePositions stores the lane positions file of the subtree of txs that storeSubtreeWithMeta
// stored under key, its parents' positions taken from positionOf too.
func storeLanePositions(t *testing.T, blob *blob_memory.Memory, key *chainhash.Hash, positionOf map[chainhash.Hash]uint64, txs ...*bt.Tx) {
	t.Helper()

	stored, err := blob.Get(t.Context(), key[:], fileformat.FileTypeSubtree)
	require.NoError(t, err)

	st, err := subtreepkg.NewSubtreeFromBytes(stored)
	require.NoError(t, err)

	positions := make([]uint64, 0, 1+len(txs))
	positions = append(positions, lane.None)

	var parents []uint64

	counts := make([]int, 0, 1+len(txs))
	counts = append(counts, 0)

	for _, tx := range txs {
		positions = append(positions, positionOf[*tx.TxIDChainHash()])

		inpoints, err := subtreepkg.NewTxInpointsFromTx(tx)
		require.NoError(t, err)

		for _, parent := range inpoints.ParentTxHashes {
			parents = append(parents, fileParentPosition(positionOf, parent))
		}

		counts = append(counts, len(inpoints.ParentTxHashes))
	}

	data, err := lane.EncodeSubtreeLanes(st, positions, parents, func(node int) int { return counts[node] })
	require.NoError(t, err)
	require.NoError(t, blob.Set(t.Context(), key[:], fileformat.FileTypeSubtreeLanePositions, data))
}

// fileParentPosition is the position the fixture's subtree files hold for parent.
func fileParentPosition(positionOf map[chainhash.Hash]uint64, parent chainhash.Hash) uint64 {
	if position, ok := positionOf[parent]; ok {
		return position
	}

	return lane.Pack(7, 1_000_000)
}

// storeSubtreeWithMeta stores a subtree of the given transactions, and its meta,
// under the subtree's root hash.
func storeSubtreeWithMeta(t *testing.T, blob *blob_memory.Memory, txs ...*bt.Tx) *chainhash.Hash {
	t.Helper()

	st, err := subtreepkg.NewTreeByLeafCount(64)
	require.NoError(t, err)
	require.NoError(t, st.AddCoinbaseNode())

	for _, tx := range txs {
		require.NoError(t, st.AddSubtreeNode(subtreepkg.Node{Hash: *tx.TxIDChainHash(), Fee: 100, SizeInBytes: uint64(tx.Size())}))
	}

	stBytes, err := st.Serialize()
	require.NoError(t, err)

	key := st.RootHash()
	require.NoError(t, blob.Set(t.Context(), key[:], fileformat.FileTypeSubtree, stBytes))

	// Node 0 is the coinbase placeholder, which has no parents. Every tx after it
	// takes its parents from its inputs: the meta reader rejects a zero parent
	// count on an ordinary transaction, and the move-back of A would then fail
	// before the fork reorg reaches the forward step these tests break.
	meta := subtreepkg.NewSubtreeMeta(st)
	require.NoError(t, meta.SetTxInpoints(0, subtreepkg.NewTxInpoints()))

	for _, tx := range txs {
		require.NoError(t, meta.SetTxInpointsFromTx(tx))
	}

	metaBytes, err := meta.Serialize()
	require.NoError(t, err)
	require.NoError(t, blob.Set(t.Context(), key[:], fileformat.FileTypeSubtreeMeta, metaBytes))

	return key
}

func newFailedForkReorgBA(t *testing.T, lanes ...atLanes) *failedForkReorgBA {
	t.Helper()

	initPrometheusMetrics()

	ctx := t.Context()
	logger := ulogger.NewErrorTestLogger(t)
	tSettings := createTestSettings(t)

	if len(lanes) > 0 {
		tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
		tSettings.BlockAssembly.StoreTxInpointsForSubtreeMeta = false
		tSettings.BlockAssembly.InitialMerkleItemsPerSubtree = 4
		tSettings.BlockAssembly.UseDynamicSubtreeSize = false
		tSettings.BlockAssembly.ReorgFastPath = lanes[0].fastPath
	}

	var (
		utxoStore utxo.Store
		sqlStore  bool
	)

	if len(lanes) > 0 && lanes[0].newStore != nil {
		utxoStore = lanes[0].newStore(t)
	} else {
		utxoStoreURL, err := url.Parse("sqlitememory:///test")
		require.NoError(t, err)

		store, err := utxostoresql.New(ctx, logger, tSettings, utxoStoreURL)
		require.NoError(t, err)
		t.Cleanup(func() { _ = store.Close(context.Background()) })

		utxoStore, sqlStore = store, true
	}

	storeURL, err := url.Parse("sqlitememory://")
	require.NoError(t, err)

	blockchainStore, err := blockchainstore.NewStore(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)

	localClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, blockchainStore, nil, nil)
	require.NoError(t, err)

	f := &failedForkReorgBA{
		client: &locatorFailingClient{ClientI: localClient},
		utxo:   utxoStore,
		blob:   blob_memory.New(),
		f1:     newTestTx(t, 0xf1),
	}

	// a1 spends a mined parent, so the reload's input check can accept it. a1
	// and f1 have records and are mined: a1 in A, f1 in F.
	a1Parent := newTestTx(t, 0x50)
	f.a1Parent = a1Parent
	f.a1 = newTestChild(t, a1Parent, 0xa1)

	f.inA = []*bt.Tx{f.a1}
	f.positionOf = make(map[chainhash.Hash]uint64)
	f.recordPositionOf = make(map[chainhash.Hash]uint64)

	// positioned is what a create takes at lanes: the next lane position. positionOf gets another, in
	// lane 7, so a position read from a subtree's file is told from one read from the record.
	positioned := func(tx *bt.Tx, opts ...utxo.CreateOption) []utxo.CreateOption {
		if len(lanes) == 0 {
			return opts
		}

		n := uint64(len(f.positionOf) + 1)
		f.positionOf[*tx.TxIDChainHash()] = lane.Pack(7, n)
		f.recordPositionOf[*tx.TxIDChainHash()] = lane.Pack(3, n)

		return append(opts, utxo.WithLanePosition(f.recordPositionOf[*tx.TxIDChainHash()]))
	}

	parents := []*bt.Tx{a1Parent}

	if len(lanes) > 0 {
		for i := range lanes[0].moreInA {
			parent := newTestTx(t, byte(0x60+i))
			parents = append(parents, parent)
			f.inA = append(f.inA, newTestChild(t, parent, byte(0xb0+i)))
		}
	}

	for _, tx := range append(slices.Clone(parents), f.f1) {
		_, _, err = utxoStore.SpendAndCreate(ctx, tx, 0, positioned(tx, utxo.WithCreateOnly())...)
		require.NoError(t, err)
	}

	for _, tx := range f.inA {
		_, _, err = utxoStore.SpendAndCreate(ctx, tx, 2, positioned(tx)...)
		require.NoError(t, err)
	}

	aSubtreeKey := storeSubtreeWithMeta(t, f.blob, f.inA...)
	f.aSubtreeKey = aSubtreeKey
	f.fSubtreeKey = storeSubtreeWithMeta(t, f.blob, f.f1)

	if len(lanes) > 0 {
		storeLanePositions(t, f.blob, aSubtreeKey, f.positionOf, f.inA...)
		storeLanePositions(t, f.blob, f.fSubtreeKey, f.positionOf, f.f1)
	}

	f.fSubtreeBytes, err = f.blob.Get(ctx, f.fSubtreeKey[:], fileformat.FileTypeSubtree)
	require.NoError(t, err)

	header := func(prev *model.BlockHeader, nonce uint32) *model.BlockHeader {
		return &model.BlockHeader{Version: 1, HashPrevBlock: prev.Hash(), HashMerkleRoot: &chainhash.Hash{}, Timestamp: 1700000000 + nonce, Nonce: nonce, Bits: *bits}
	}

	f.parent = blockHeader1
	f.tipA = header(f.parent, 7101)
	f.forkF = header(f.parent, 7201)
	f.forkF2 = header(f.forkF, 7202)
	f.childA2 = header(f.tipA, 7102)
	f.childA3 = header(f.childA2, 7103)

	addBlock := func(h *model.BlockHeader, tag byte, txCount uint64, subtrees ...*chainhash.Hash) {
		require.NoError(t, localClient.AddBlock(ctx, &model.Block{
			Header:           h,
			CoinbaseTx:       newTestCoinbase(t, tag),
			TransactionCount: txCount,
			Subtrees:         subtrees,
		}, "", blockchainoptions.WithMinedSet(true)))
	}

	addBlock(f.parent, 0x01, 1)
	addBlock(f.tipA, 0x02, uint64(len(f.inA)+1), aSubtreeKey)
	addBlock(f.forkF, 0x03, 2, f.fSubtreeKey)
	addBlock(f.forkF2, 0x04, 1)
	addBlock(f.childA2, 0x05, 1)
	addBlock(f.childA3, 0x06, 1)

	// The parent is mined in P, a1 in A and f1 in F.
	type minedTx struct {
		tx    *bt.Tx
		block *model.BlockHeader
	}

	minedTxs := make([]minedTx, 0, 1+len(parents)+len(f.inA))
	minedTxs = append(minedTxs, minedTx{f.f1, f.forkF})

	for _, tx := range parents {
		minedTxs = append(minedTxs, minedTx{tx, f.parent})
	}

	for _, tx := range f.inA {
		minedTxs = append(minedTxs, minedTx{tx, f.tipA})
	}

	for _, mined := range minedTxs {
		_, meta, err := localClient.GetBlockHeader(ctx, mined.block.Hash())
		require.NoError(t, err)

		_, err = utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{mined.tx.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: meta.ID, BlockHeight: meta.Height, OnLongestChain: true})
		require.NoError(t, err)
	}

	if len(lanes) > 0 {
		takes := map[*model.BlockHeader][]*bt.Tx{f.parent: parents, f.tipA: f.inA, f.forkF: {f.f1}}
		f.installLaneRows(t, localClient, takes, blockHeader1.HashPrevBlock, f.parent, f.tipA, f.forkF, f.forkF2)

		if sqlStore {
			f.utxo = &forkLaneWindow{Store: utxoStore, f: f, txs: append(append(slices.Clone(parents), f.inA...), f.f1)}
		}
	}

	newSubtreeChan := make(chan subtreeprocessor.NewSubtreeRequest, 100)

	f.ba, err = NewBlockAssembler(ctx, ulogger.TestLogger{}, tSettings, gocore.NewStat("test"), f.utxo, f.blob, f.client, newSubtreeChan)
	require.NoError(t, err)

	var ok bool
	f.stp, ok = f.ba.subtreeProcessor.(*subtreeprocessor.SubtreeProcessor)
	require.True(t, ok)

	// Cleanups run last in, first out, so the processor stops before its
	// channel closes and the drain goroutine below ends.
	t.Cleanup(func() { close(newSubtreeChan) })
	t.Cleanup(func() { f.stp.Stop(context.Background()) })

	go func() {
		for req := range newSubtreeChan {
			if fn := f.onRequest.Load(); fn != nil {
				(*fn)(req)
			}

			if req.ErrChan != nil {
				req.ErrChan <- nil
			}
		}
	}()

	f.ba.setBestBlockHeader(f.tipA, 2)
	f.stp.InitCurrentBlockHeader(f.tipA)

	// Fires once, on the first forward step of the fork reorg: the one where the
	// processor's header is already the moved-back block's parent.
	f.stp.SetProgressHook(func() {
		if !f.stp.GetCurrentBlockHeader().Hash().IsEqual(f.parent.Hash()) {
			return
		}

		if fn := f.hook.Swap(nil); fn != nil {
			(*fn)()
		}
	})

	f.stp.Start(ctx)

	return f
}

// installLaneRows installs a lane index of the genesis block and blocks, each with its coinbase's
// row and a row taking the record position of each tx takes names for it.
func (f *failedForkReorgBA) installLaneRows(t *testing.T, client blockchain.ClientI, takes map[*model.BlockHeader][]*bt.Tx, genesis *chainhash.Hash, blocks ...*model.BlockHeader) {
	t.Helper()

	lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, &settings.Settings{}, nil) })

	idx := lane.NewIndex(lanetest.Depth)

	add := func(hash, parent *chainhash.Hash, taken []*bt.Tx) {
		_, meta, err := client.GetBlockHeader(t.Context(), hash)
		require.NoError(t, err)

		rows, err := lane.BuildMapRows(lane.CoinbaseLane, roaring64.BitmapOf(uint64(meta.Height)+1))
		require.NoError(t, err)

		if len(taken) > 0 {
			positions := roaring64.New()

			for _, tx := range taken {
				_, position := lane.Unpack(f.recordPositionOf[*tx.TxIDChainHash()])
				positions.Add(position)
			}

			more, err := lane.BuildMapRows(3, positions)
			require.NoError(t, err)

			rows = append(rows, more...)
		}

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: meta.ID, Height: meta.Height, Hash: *hash, Parent: *parent}, rows))
	}

	add(genesis, &chainhash.Hash{}, nil)

	for _, header := range blocks {
		add(header.Hash(), header.HashPrevBlock, takes[header])
	}

	require.NoError(t, idx.SetTip(*blocks[len(blocks)-1].Hash()))

	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
}

// forkLaneWindow is the SQL store with a lane window of the fixture's txs, which the reload of a
// reset at lanes reads and the SQL store does not have.
type forkLaneWindow struct {
	utxo.Store

	f   *failedForkReorgBA
	txs []*bt.Tx
}

// Unwrap lets utxo.As reach the SQL store's optional methods.
func (s *forkLaneWindow) Unwrap() utxo.Store { return s.Store }

func (s *forkLaneWindow) ReadLaneWindow(ctx context.Context, w utxo.LaneWindow, fn func([]utxo.LaneWindowRecord) error) (utxo.LaneWindowStats, error) {
	records := make([]utxo.LaneWindowRecord, 0, len(s.txs))

	for i, tx := range s.txs {
		hash := *tx.TxIDChainHash()

		data, err := s.Store.Get(ctx, &hash, fields.UnminedSince)
		if err != nil {
			return utxo.LaneWindowStats{}, err
		}

		inpoints, err := subtreepkg.NewTxInpointsFromTx(tx)
		if err != nil {
			return utxo.LaneWindowStats{}, err
		}

		position := s.f.recordPositionOf[hash]
		rec := utxo.LaneWindowRecord{Hash: hash, LanePosition: position, CreatedAt: int64(i), Tx: &utxo.UnminedTransaction{
			Node:         &subtreepkg.Node{Hash: hash, Fee: 100, SizeInBytes: uint64(tx.Size())},
			TxInpoints:   &inpoints,
			CreatedAt:    i,
			UnminedSince: int(data.UnminedSince),
			LanePosition: position,
		}}

		for _, parent := range inpoints.ParentTxHashes {
			at, ok := s.f.recordPositionOf[parent]
			if !ok {
				at = lane.Pack(3, 1_000_000)
			}

			rec.ParentLanePositions = append(rec.ParentLanePositions, at)
		}

		if w.Wants != nil {
			var want bool

			want, rec.Answer = w.Wants(position)
			rec.Asked = true

			if !want {
				rec.Tx.TxInpoints = nil
			}
		}

		records = append(records, rec)
	}

	return utxo.LaneWindowStats{Records: uint64(len(records))}, fn(records)
}

func (f *failedForkReorgBA) meta(t *testing.T, h *model.BlockHeader) *model.BlockHeaderMeta {
	t.Helper()

	_, meta, err := f.client.GetBlockHeader(t.Context(), h.Hash())
	require.NoError(t, err)

	return meta
}

func (f *failedForkReorgBA) assemblyHas(t *testing.T, tx *bt.Tx) bool {
	t.Helper()

	for _, h := range f.stp.GetTransactionHashes(t.Context()) {
		if h.Equal(*tx.TxIDChainHash()) {
			return true
		}
	}

	return false
}

// failForkReorgThenItsReset runs one pass of moveToBlock to F2. The fork reorg
// from A fails at F's first forward step, after A has moved back, and the reset
// handleReorg falls back to fails at getReorgBlocks, before the subtree
// processor. Block assembly is left on A with the rolled-back processor state.
func (f *failedForkReorgBA) failForkReorgThenItsReset(t *testing.T) {
	t.Helper()

	f.hook.Store(func() *func() {
		fn := func() {
			require.NoError(t, f.blob.Del(context.Background(), f.fSubtreeKey[:], fileformat.FileTypeSubtree))
			f.client.failNext.Store(true)
		}

		return &fn
	}())

	err := f.ba.moveToBlock(t.Context(), f.forkF2, f.meta(t, f.forkF2))
	require.ErrorContains(t, err, "[Reset] error getting reorg blocks", "the reset must fail before it reaches the subtree processor")
	require.False(t, f.client.failNext.Load(), "the injected failure was consumed by the reset")

	tip, _ := f.ba.CurrentBlock()
	require.Equal(t, f.tipA.Hash(), tip.Hash(), "block assembly stays on A")
	require.Equal(t, f.tipA.Hash(), f.stp.GetCurrentBlockHeader().Hash(), "the processor rolled back to A")

	require.NoError(t, f.blob.Set(context.Background(), f.fSubtreeKey[:], fileformat.FileTypeSubtree, f.fSubtreeBytes, options.WithAllowOverwrite(true)))
}

// The next pass after a failed fork reorg and a failed reset retried the reorg
// on the rolled-back state, which dropped a1 from block assembly and never
// marked it unmined. It now resets, and a1 is back in block assembly.
func TestFailedForkReorgAndReset_NextPassResetsAndKeepsTheMovedBackTx(t *testing.T) {
	f := newFailedForkReorgBA(t)
	f.failForkReorgThenItsReset(t)

	err := f.ba.moveToBlock(t.Context(), f.forkF2, f.meta(t, f.forkF2))
	require.ErrorIs(t, err, errors.ErrBlockAssemblyReset, "the next pass resets instead of reorging the rolled-back state")

	tip, _ := f.ba.CurrentBlock()
	require.Equal(t, f.forkF2.Hash(), tip.Hash())
	require.Equal(t, f.forkF2.Hash(), f.stp.GetCurrentBlockHeader().Hash())

	require.True(t, f.assemblyHas(t, f.a1), "a1 is back in block assembly once A is off the chain")
	require.False(t, f.assemblyHas(t, f.f1), "f1 is mined by F")
	require.NotZero(t, unminedSinceOfTx(t, f.utxo, f.a1), "a1 is marked unmined")
	require.NoError(t, f.stp.CheckSubtreeProcessor())
}

// After the failed fork reorg the chain goes back to the losing side, so the
// next pass is a plain move forward to A's child A2. The processor refuses it,
// and block assembly must reset rather than be refused on every pass.
func TestFailedForkReorgAndReset_MoveForwardToTheLosingSideResets(t *testing.T) {
	f := newFailedForkReorgBA(t)
	f.failForkReorgThenItsReset(t)

	err := f.ba.moveToBlock(t.Context(), f.childA2, f.meta(t, f.childA2))
	require.ErrorIs(t, err, errors.ErrBlockAssemblyReset, "a refused move forward must lead to a reset")

	tip, _ := f.ba.CurrentBlock()
	require.Equal(t, f.childA2.Hash(), tip.Hash())
	require.Equal(t, f.childA2.Hash(), f.stp.GetCurrentBlockHeader().Hash())

	// a1 is mined in A, which is on the chain again, so it is rightly not in
	// block assembly. The reset left subtrees and map in agreement.
	require.False(t, f.assemblyHas(t, f.a1))
	require.NoError(t, f.stp.CheckSubtreeProcessor())

	require.NoError(t, f.ba.moveToBlock(t.Context(), f.childA3, f.meta(t, f.childA3)), "after the reset, block assembly moves forward again")
	require.Equal(t, f.childA3.Hash(), f.stp.GetCurrentBlockHeader().Hash())
}

// The reset after a refused move forward reloads the unmined transactions with
// their inputs checked, as handleReorg's reset after a failed reorg does. d1 is
// an unmined double spend of a1's input, and a1 is mined in A, which is on the
// chain again, so the reload must leave d1 out of block assembly.
func TestFailedForkReorgAndReset_ResetAfterARefusalChecksTheReloadedInputs(t *testing.T) {
	f := newFailedForkReorgBA(t)
	f.failForkReorgThenItsReset(t)

	d1 := newTestChild(t, f.a1Parent, 0xd1)
	_, _, err := f.utxo.SpendAndCreate(t.Context(), d1, 2, utxo.WithCreateOnly())
	require.NoError(t, err)
	require.NotZero(t, unminedSinceOfTx(t, f.utxo, d1), "precondition: d1 is unmined, so the reload reads it")

	err = f.ba.moveToBlock(t.Context(), f.childA2, f.meta(t, f.childA2))
	require.ErrorIs(t, err, errors.ErrBlockAssemblyReset, "a refused move forward must lead to a reset")
	require.Equal(t, f.childA2.Hash(), f.stp.GetCurrentBlockHeader().Hash())

	require.False(t, f.assemblyHas(t, d1), "the reload checks inputs and leaves out d1, which spends an output a1 already spends")
	require.NoError(t, f.stp.CheckSubtreeProcessor())
}

// A reset after a refused move forward can itself fail. When it fails before
// the processor's tx map rotation, as here in getReorgBlocks, block assembly
// stays on A, the processor keeps refusing, and the next pass resets again
// rather than stalling. A reset that fails after the rotation has already
// cleared the refusal.
func TestFailedForkReorgAndReset_FailedResetAfterARefusalIsRetriedNextPass(t *testing.T) {
	f := newFailedForkReorgBA(t)
	f.failForkReorgThenItsReset(t)

	// The move forward makes no getReorgBlocks call before MoveForwardBlock, so
	// the armed failure is consumed by the reset after the refusal.
	f.client.failNext.Store(true)

	err := f.ba.moveToBlock(t.Context(), f.childA2, f.meta(t, f.childA2))
	require.ErrorContains(t, err, "error resetting after the subtree processor refused to move")
	require.ErrorContains(t, err, "[Reset] error getting reorg blocks")
	require.False(t, f.client.failNext.Load(), "the injected failure was consumed by the reset")

	tip, _ := f.ba.CurrentBlock()
	require.Equal(t, f.tipA.Hash(), tip.Hash(), "block assembly stays on A")
	require.Equal(t, f.tipA.Hash(), f.stp.GetCurrentBlockHeader().Hash())

	err = f.ba.moveToBlock(t.Context(), f.childA2, f.meta(t, f.childA2))
	require.ErrorIs(t, err, errors.ErrBlockAssemblyReset, "the next pass is refused again and resets")

	tip, _ = f.ba.CurrentBlock()
	require.Equal(t, f.childA2.Hash(), tip.Hash())
	require.Equal(t, f.childA2.Hash(), f.stp.GetCurrentBlockHeader().Hash())
	require.NoError(t, f.stp.CheckSubtreeProcessor())
}

// The same as the move forward, but two blocks ahead on the losing side, so the
// next pass is a forward-only catch-up, which returns its failure without a
// reset of its own.
func TestFailedForkReorgAndReset_CatchUpOnTheLosingSideResets(t *testing.T) {
	f := newFailedForkReorgBA(t)
	f.failForkReorgThenItsReset(t)

	err := f.ba.moveToBlock(t.Context(), f.childA3, f.meta(t, f.childA3))
	require.ErrorIs(t, err, errors.ErrBlockAssemblyReset, "a refused catch-up must lead to a reset")

	tip, _ := f.ba.CurrentBlock()
	require.Equal(t, f.childA3.Hash(), tip.Hash())
	require.Equal(t, f.childA3.Hash(), f.stp.GetCurrentBlockHeader().Hash())
	require.NoError(t, f.stp.CheckSubtreeProcessor())
}

func unminedSinceOfTx(t *testing.T, store utxo.Store, tx *bt.Tx) uint32 {
	t.Helper()

	data, err := store.Get(t.Context(), tx.TxIDChainHash())
	require.NoError(t, err)

	return data.UnminedSince
}

// requireResetRecoveredA requires block assembly on F2 with A's txs back and f1 left out.
func requireResetRecoveredA(t *testing.T, f *failedForkReorgBA) {
	t.Helper()

	tip, _ := f.ba.CurrentBlock()
	require.Equal(t, f.forkF2.Hash(), tip.Hash())
	require.Equal(t, f.forkF2.Hash(), f.stp.GetCurrentBlockHeader().Hash())

	for _, tx := range f.inA {
		require.True(t, f.assemblyHas(t, tx), "tx %s of A is in block assembly", tx.TxID())
	}

	require.False(t, f.assemblyHas(t, f.f1), "f1 is mined by F")
	require.NoError(t, f.stp.CheckSubtreeProcessor())
}

// At utxostore_laneMigration lanes a positions or meta file of the moved-back block that cannot be
// used fails the fork reorg, and handleReorg's reset recovers the pool without it, every time the
// reorg is made.
func TestForkReorgAtLanes_AFaultySubtreeFileEndsInAResetThatRecoversThePool(t *testing.T) {
	positionsType, metaType := fileformat.FileTypeSubtreeLanePositions, fileformat.FileTypeSubtreeMeta

	for _, file := range []struct {
		name     string
		fileType fileformat.FileType
	}{{lane.ReorgFilePositions, positionsType}, {lane.ReorgFileMeta, metaType}} {
		for _, fault := range []struct {
			name   string
			reason string
			apply  func(t *testing.T, f *failedForkReorgBA, fileType fileformat.FileType)
		}{
			{"missing", lane.ReorgFileMissing, func(t *testing.T, f *failedForkReorgBA, fileType fileformat.FileType) {
				require.NoError(t, f.blob.Del(t.Context(), f.aSubtreeKey[:], fileType))
			}},
			{"damaged", lane.ReorgFileDamaged, func(t *testing.T, f *failedForkReorgBA, fileType fileformat.FileType) {
				data, err := f.blob.Get(t.Context(), f.aSubtreeKey[:], fileType)
				require.NoError(t, err)

				data = slices.Clone(data)
				if fileType == metaType {
					data = data[:len(data)-5] // the meta has no checksum
				} else {
					data[len(data)/2] ^= 0x01
				}

				require.NoError(t, f.blob.Set(t.Context(), f.aSubtreeKey[:], fileType, data, options.WithAllowOverwrite(true)))
			}},
			{"another subtree's file", lane.ReorgFileDamaged, func(t *testing.T, f *failedForkReorgBA, fileType fileformat.FileType) {
				data, err := f.blob.Get(t.Context(), f.fSubtreeKey[:], fileType)
				require.NoError(t, err)
				require.NoError(t, f.blob.Set(t.Context(), f.aSubtreeKey[:], fileType, data, options.WithAllowOverwrite(true)))
			}},
		} {
			t.Run(file.name+", "+fault.name, func(t *testing.T) {
				f := newFailedForkReorgBA(t, atLanes{})
				fault.apply(t, f, file.fileType)

				before := reorgFileFailures(t, file.name, fault.reason)

				err := f.ba.moveToBlock(t.Context(), f.forkF2, f.meta(t, f.forkF2))
				require.ErrorIs(t, err, errors.ErrBlockAssemblyReset, "the reorg fails and block assembly resets")
				require.Equal(t, before+1, reorgFileFailures(t, file.name, fault.reason))
				requireResetRecoveredA(t, f)

				// back to A and reorg again, with the fault still there
				require.NoError(t, f.ba.moveToBlock(t.Context(), f.tipA, f.meta(t, f.tipA)))

				err = f.ba.moveToBlock(t.Context(), f.forkF2, f.meta(t, f.forkF2))
				require.ErrorIs(t, err, errors.ErrBlockAssemblyReset)
				require.Equal(t, before+2, reorgFileFailures(t, file.name, fault.reason))
				requireResetRecoveredA(t, f)
			})
		}
	}
}

// fastPathApplied reads teranode_subtreeprocessor_reorg_fast_path_applied_total.
func fastPathApplied(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() == "teranode_subtreeprocessor_reorg_fast_path_applied_total" {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}

	require.FailNow(t, "the fast path counter is not registered")

	return 0
}

// At lanes the subtrees block assembly seals, before a fork reorg and again from the txs it returns,
// hold each tx's and its parents' positions, which the next reorg reads and block validation judges
// a peer's block of those subtrees by.
func TestForkReorgAtLanes_StoresTheRebuiltSubtreesWithEachTxsPosition(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fast  bool
		store func(t *testing.T) laneTestStore
	}{
		{"slow path", false, nil},
		{"fast path", true, nil},
		{"utxoset, slow path", false, newLaneUtxosetCopyStore},
		{"utxoset, fast path", true, newLaneUtxosetCopyStore},
		{"aerospike, slow path", false, newLaneAerospikeStore},
		{"aerospike, fast path", true, newLaneAerospikeStore},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.store != nil && testing.Short() {
				t.Skip("needs Postgres and Aerospike containers")
			}

			f := newFailedForkReorgBA(t, atLanes{moreInA: 6, fastPath: tc.fast, newStore: tc.store})

			server, _ := setupServerWithSettings(t, func(s *settings.Settings) {
				s.UtxoStore.LaneMigration = settings.LaneMigrationLanes
				s.BlockAssembly.StoreTxInpointsForSubtreeMeta = false
			})
			server.subtreeStore = f.blob
			retries := make(chan *subtreeRetrySend, 100)
			sealed := make(chan chainhash.Hash, 100)

			store := func(req subtreeprocessor.NewSubtreeRequest) {
				root := *req.Subtree.RootHash()
				if _, done, err := server.storeSubtreeData(context.Background(), req, retries); err == nil {
					<-done
					sealed <- root
				}
			}
			f.onRequest.Store(&store)

			// three txs with mined parents fill the first subtree with the coinbase placeholder
			late := f.addPooledTxs(t, 3)

			var first chainhash.Hash

			select {
			case first = <-sealed:
			case <-time.After(10 * time.Second):
				t.Fatal("block assembly sealed no subtree")
			}

			// the fast path declines a winning block with no subtrees, as F2 is, so its row stops at F
			target, want := f.forkF2, 0.0
			if tc.fast {
				target, want = f.forkF, 1
			}

			applied := fastPathApplied(t)

			require.NoError(t, f.ba.moveToBlock(t.Context(), target, f.meta(t, target)))

			require.Equal(t, want, fastPathApplied(t)-applied, "fork reorgs applied by the fast path")

			chained := f.stp.GetChainedSubtrees()
			require.NotEmpty(t, chained)

			stored := 0

			for _, st := range chained {
				require.NotEqual(t, *f.aSubtreeKey, *st.RootHash(), "not the file the fixture wrote")

				var data []byte

				require.Eventually(t, func() bool {
					var err error

					data, err = f.blob.Get(t.Context(), st.RootHash()[:], fileformat.FileTypeSubtreeLanePositions)

					return err == nil
				}, 10*time.Second, 10*time.Millisecond, "the positions file of subtree %s", st.RootHash())

				positions, err := lane.SubtreeOwnPositionsFor(data, st)
				require.NoError(t, err)

				var meta *subtreepkg.Meta

				require.Eventually(t, func() bool {
					metaData, err := f.blob.Get(t.Context(), st.RootHash()[:], fileformat.FileTypeSubtreeMeta)
					if err != nil {
						return false
					}

					meta, err = subtreepkg.NewSubtreeMetaFromBytes(st, metaData)

					return err == nil
				}, 10*time.Second, 10*time.Millisecond, "the meta of subtree %s", st.RootHash())

				parents, err := lane.ReadSubtreeParentPositions(bytes.NewReader(data), st, func(node int) int { return len(meta.TxInpoints[node].ParentTxHashes) })
				require.NoError(t, err)

				for i, node := range st.Nodes {
					if node.Hash.Equal(subtreepkg.CoinbasePlaceholderHashValue) {
						continue
					}

					require.Equal(t, f.positionOf[node.Hash], positions[i], "tx %s", node.Hash)

					var wantParents []uint64
					for _, parent := range meta.TxInpoints[i].ParentTxHashes {
						wantParents = append(wantParents, fileParentPosition(f.positionOf, parent))
					}

					require.Equal(t, wantParents, parents.Of(i), "the parents of tx %s", node.Hash)

					stored++
				}
			}

			require.GreaterOrEqual(t, stored, 3)

			rebuilt := make([]chainhash.Hash, len(chained))
			for i, st := range chained {
				rebuilt[i] = *st.RootHash()
			}

			judges := f.laneReaderOfFilePositions(t, late)
			f.requireLanesBlockValid(t, judges, f.tipA, []chainhash.Hash{first})
			f.requireLanesBlockValid(t, judges, f.forkF2, rebuilt)
		})
	}
}

// addPooledTxs gives block assembly count unmined txs at its tip, each spending a parent mined in P,
// and returns their parents.
func (f *failedForkReorgBA) addPooledTxs(t *testing.T, count int) []*bt.Tx {
	t.Helper()

	ctx := t.Context()

	_, parentBlock, err := f.client.GetBlockHeader(ctx, f.parent.Hash())
	require.NoError(t, err)

	parents := make([]*bt.Tx, 0, count)
	nodes := make([]subtreepkg.Node, 0, count)
	inpoints := make([]*subtreepkg.TxInpoints, 0, count)
	positions := make([]lane.TxPositions, 0, count)
	validated := make([]uint32, 0, count)

	// create stores a record at the next lane position, with the files' position for it in lane 7.
	create := func(tx *bt.Tx, height uint32, opts ...utxo.CreateOption) {
		n := uint64(len(f.positionOf) + 1)
		f.positionOf[*tx.TxIDChainHash()] = lane.Pack(7, n)
		f.recordPositionOf[*tx.TxIDChainHash()] = lane.Pack(3, n)

		_, _, err := f.utxo.SpendAndCreate(ctx, tx, height, append(opts, utxo.WithLanePosition(f.recordPositionOf[*tx.TxIDChainHash()]))...)
		require.NoError(t, err)
	}

	for i := range count {
		parent := newTestTx(t, byte(0x30+i))
		create(parent, 0, utxo.WithCreateOnly())

		_, err := f.utxo.SetMinedMulti(ctx, []*chainhash.Hash{parent.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: parentBlock.ID, BlockHeight: parentBlock.Height, OnLongestChain: true})
		require.NoError(t, err)

		child := newTestChild(t, parent, byte(0xc0+i))
		create(child, 2)

		childInpoints, err := subtreepkg.NewTxInpointsFromTx(child)
		require.NoError(t, err)

		parents = append(parents, parent)
		nodes = append(nodes, subtreepkg.Node{Hash: *child.TxIDChainHash(), Fee: 1, SizeInBytes: uint64(child.Size())}) //nolint:gosec // a test tx
		inpoints = append(inpoints, &childInpoints)
		positions = append(positions, lane.TxPositions{Own: f.positionOf[*child.TxIDChainHash()], Parents: []uint64{f.positionOf[*parent.TxIDChainHash()]}})
		validated = append(validated, 2)
	}

	require.Equal(t, subtreeprocessor.Admitted, f.ba.AddPositionedTxBatchBounded(nodes, inpoints, false, validated, positions))

	return parents
}

// laneReaderOfFilePositions is a lane index that holds what the subtree files say: P took the
// positions of the parents block assembly's txs spend, and A took those of its own txs.
func (f *failedForkReorgBA) laneReaderOfFilePositions(t *testing.T, pooledParents []*bt.Tx) *lanereader.Reader {
	t.Helper()

	idx := lane.NewIndex(lanetest.Depth)

	add := func(hash, parent *chainhash.Hash, taken ...*bt.Tx) {
		_, meta, err := f.client.GetBlockHeader(t.Context(), hash)
		require.NoError(t, err)

		rows, err := lane.BuildMapRows(lane.CoinbaseLane, roaring64.BitmapOf(uint64(meta.Height)+1))
		require.NoError(t, err)

		if len(taken) > 0 {
			positions := roaring64.New()

			for _, tx := range taken {
				_, position := lane.Unpack(f.positionOf[*tx.TxIDChainHash()])
				positions.Add(position)
			}

			more, err := lane.BuildMapRows(7, positions)
			require.NoError(t, err)

			rows = append(rows, more...)
		}

		require.NoError(t, idx.AddBlock(lane.IndexBlock{ID: meta.ID, Height: meta.Height, Hash: *hash, Parent: *parent}, rows))
	}

	// the parents the fixture's txs in A spend are mined in P too
	minedInP := append([]*bt.Tx{f.a1Parent}, pooledParents...)
	for i := range f.inA[1:] {
		minedInP = append(minedInP, newTestTx(t, byte(0x60+i)))
	}

	genesis := blockHeader1.HashPrevBlock
	add(genesis, &chainhash.Hash{})
	add(f.parent.Hash(), genesis, minedInP...)
	add(f.tipA.Hash(), f.parent.Hash(), f.inA...)
	add(f.forkF.Hash(), f.parent.Hash(), f.f1)
	add(f.forkF2.Hash(), f.forkF.Hash())
	require.NoError(t, idx.SetTip(*f.forkF2.Hash()))

	return lanereader.InstallIndex(ulogger.TestLogger{}, idx)
}

// requireLanesBlockValid validates a peer's block on prev that holds the stored subtrees: every
// parent outside it is judged by the position its file holds, and no record is read.
func (f *failedForkReorgBA) requireLanesBlockValid(t *testing.T, reader *lanereader.Reader, prev *model.BlockHeader, subtrees []chainhash.Hash) {
	t.Helper()

	coinbase := newTestCoinbase(t, 0x77)
	leaves := []chainhash.Hash{}
	hashes := make([]*chainhash.Hash, len(subtrees))

	for i := range subtrees {
		hashes[i] = &subtrees[i]

		data, err := f.blob.Get(t.Context(), subtrees[i][:], fileformat.FileTypeSubtree)
		require.NoError(t, err)

		st, err := subtreepkg.NewSubtreeFromBytes(data)
		require.NoError(t, err)

		for _, node := range st.Nodes {
			leaves = append(leaves, node.Hash)
		}
	}

	require.Equal(t, subtreepkg.CoinbasePlaceholderHashValue, leaves[0])
	leaves[0] = *coinbase.TxIDChainHash()

	root, err := subtreepkg.NewIncompleteTreeByLeafCount(len(leaves))
	require.NoError(t, err)

	for _, leaf := range leaves {
		require.NoError(t, root.AddNode(leaf, 0, 0))
	}

	easy, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	header := &model.BlockHeader{Version: 1, HashPrevBlock: prev.Hash(), HashMerkleRoot: root.RootHash(), Timestamp: prev.Timestamp + 600, Bits: *easy}
	for {
		if ok, _, _ := header.HasMetTargetDifficulty(); ok {
			break
		}

		header.Nonce++
	}

	block, err := model.NewBlock(header, coinbase, hashes, uint64(len(leaves)), 1000, 3, 0)
	require.NoError(t, err)

	judge := &filePositionJudge{LaneParentJudge: reader.ParentJudge(t.Context(), *prev.Hash())}
	store := &readRefusingStore{Store: f.utxo}

	ok, err := block.Valid(model.ContextWithLaneParentJudge(t.Context(), judge), ulogger.TestLogger{}, f.blob, store,
		txmap.NewSyncedMap[chainhash.Hash, []uint32](), []*model.BlockHeader{}, []uint32{}, f.ba.settings, nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.Zero(t, store.reads.Load(), "no record is read")
	require.Len(t, judge.asked, len(leaves)-1, "each tx has one parent outside the block")

	for parent, position := range judge.asked {
		require.Equal(t, f.positionOf[parent], position, "parent %s", parent)
	}
}

// filePositionJudge records the position each parent was judged by.
type filePositionJudge struct {
	model.LaneParentJudge
	mu    sync.Mutex
	asked map[chainhash.Hash]uint64
}

func (j *filePositionJudge) JudgeParent(hash chainhash.Hash, position uint64) model.LaneParentVerdict {
	j.mu.Lock()
	defer j.mu.Unlock()

	if j.asked == nil {
		j.asked = make(map[chainhash.Hash]uint64)
	}

	j.asked[hash] = position

	return j.LaneParentJudge.JudgeParent(hash, position)
}

// readRefusingStore counts and refuses record reads.
type readRefusingStore struct {
	utxo.Store
	reads atomic.Int64
}

func (s *readRefusingStore) refused() error {
	s.reads.Add(1)

	return errors.NewStorageError("no record is to be read")
}

func (s *readRefusingStore) Get(context.Context, *chainhash.Hash, ...fields.FieldName) (*meta.Data, error) {
	return nil, s.refused()
}

func (s *readRefusingStore) GetMeta(context.Context, *chainhash.Hash, *meta.Data) error {
	return s.refused()
}

func (s *readRefusingStore) BatchDecorate(context.Context, []*utxo.UnresolvedMetaData, ...fields.FieldName) error {
	return s.refused()
}
