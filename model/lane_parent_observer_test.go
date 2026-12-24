package model

import (
	"context"
	"io"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// fieldsRecordingStore answers Get with data and records the fields each Get asked for.
type fieldsRecordingStore struct {
	utxo.Store
	data  *meta.Data
	asked [][]fields.FieldName
}

func (s *fieldsRecordingStore) Get(_ context.Context, _ *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	s.asked = append(s.asked, f)

	d := *s.data

	return &d, nil
}

type observedParent struct {
	hash     chainhash.Hash
	pos      uint64
	blockIDs []uint32
	coinbase bool
}

type recordingObserver struct {
	mu   sync.Mutex
	seen []observedParent
}

func (o *recordingObserver) ObserveParent(h chainhash.Hash, pos uint64, blockIDs []uint32, coinbase bool) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.seen = append(o.seen, observedParent{h, pos, append([]uint32(nil), blockIDs...), coinbase})
}

// Without an observer, the state at off, the parent check reads only the block IDs, as before
// lanes; with one it also reads the lane position in the same Get and tells the observer.
func TestParentCheckReadsTheLanePositionOnlyForTheLanesShadow(t *testing.T) {
	parent := missingParentTx{parentTxHash: chainhash.Hash{7}, txHash: chainhash.Hash{8}}

	store := &fieldsRecordingStore{data: &meta.Data{BlockIDs: []uint32{5}, LanePosition: 42}}

	_, err := getParentTxMetaBlockIDs(context.Background(), store, parent, nil)
	require.NoError(t, err)
	require.Equal(t, [][]fields.FieldName{{fields.BlockIDs}}, store.asked)

	observer := &recordingObserver{}
	store.asked = nil

	_, err = getParentTxMetaBlockIDs(context.Background(), store, parent, observer)
	require.NoError(t, err)
	require.Equal(t, [][]fields.FieldName{{fields.BlockIDs, fields.LanePosition, fields.IsCoinbase}}, store.asked)
	require.Equal(t, []observedParent{{parent.parentTxHash, 42, []uint32{5}, false}}, observer.seen)

	// A coinbase parent is told as one, from the same read.
	store.data.IsCoinbase = true
	observer.seen = nil

	_, err = getParentTxMetaBlockIDs(context.Background(), store, parent, observer)
	require.NoError(t, err)
	require.Equal(t, []observedParent{{parent.parentTxHash, 42, []uint32{5}, true}}, observer.seen)
}

// A parent with no mined block is still told to the observer before the check reports it
// incomplete: today's answer, not mined, is compared too.
func TestParentCheckTellsTheObserverOfAnUnminedParent(t *testing.T) {
	parent := missingParentTx{parentTxHash: chainhash.Hash{7}, txHash: chainhash.Hash{8}}
	store := &fieldsRecordingStore{data: &meta.Data{LanePosition: 42}}
	observer := &recordingObserver{}

	_, err := getParentTxMetaBlockIDs(context.Background(), store, parent, observer)
	require.ErrorIs(t, err, errors.ErrBlockIncomplete)
	require.Equal(t, []observedParent{{parent.parentTxHash, 42, nil, false}}, observer.seen)
}

// checkParentExistsOnChain takes the observer from its context.
func TestCheckParentExistsOnChainTakesTheObserverFromItsContext(t *testing.T) {
	parent := missingParentTx{parentTxHash: chainhash.Hash{7}, txHash: chainhash.Hash{8}}
	store := &fieldsRecordingStore{data: &meta.Data{BlockIDs: []uint32{5}, LanePosition: 42}}
	observer := &recordingObserver{}

	ctx := ContextWithLaneParentObserver(context.Background(), observer)
	require.Equal(t, context.Background(), ContextWithLaneParentObserver(context.Background(), nil))

	b := &Block{Header: &BlockHeader{}}

	_, err := b.checkParentExistsOnChain(ctx, ulogger.TestLogger{}, store, parent, map[uint32]struct{}{5: {}})
	require.NoError(t, err)
	require.Len(t, observer.seen, 1)
}

// failingGetStore fails every Get.
type failingGetStore struct{ utxo.Store }

func (failingGetStore) Get(context.Context, *chainhash.Hash, ...fields.FieldName) (*meta.Data, error) {
	return nil, errors.NewStorageError("store down")
}

// A failed parent read is not told to the observer, and the check's error is the same with it.
func TestParentCheckDoesNotTellTheObserverOfAFailedRead(t *testing.T) {
	parent := missingParentTx{parentTxHash: chainhash.Hash{7}, txHash: chainhash.Hash{8}}
	observer := &recordingObserver{}

	_, errWith := getParentTxMetaBlockIDs(context.Background(), failingGetStore{}, parent, observer)
	_, errWithout := getParentTxMetaBlockIDs(context.Background(), failingGetStore{}, parent, nil)

	require.Error(t, errWith)
	require.Equal(t, errWithout.Error(), errWith.Error())
	require.Empty(t, observer.seen)
}

// The observer never changes the check's verdict: a parent mined in a block outside the recent
// ancestors is handed back for the deeper check, the same with or without it.
func TestParentCheckVerdictIsTheSameWithTheObserver(t *testing.T) {
	parent := missingParentTx{parentTxHash: chainhash.Hash{7}, txHash: chainhash.Hash{8}}
	store := &fieldsRecordingStore{data: &meta.Data{BlockIDs: []uint32{40}, LanePosition: 42}}
	b := &Block{Header: newTestBlockHeader(t)}
	recent := map[uint32]struct{}{90: {}, 91: {}}

	without, errWithout := b.checkParentExistsOnChainObserved(context.Background(), ulogger.TestLogger{}, store, parent, recent, nil)
	with, errWith := b.checkParentExistsOnChainObserved(context.Background(), ulogger.TestLogger{}, store, parent, recent, &recordingObserver{})

	require.NoError(t, errWithout)
	require.NoError(t, errWith)
	require.Equal(t, []uint32{40}, without)
	require.Equal(t, without, with)
}

// scriptedJudge answers a parent with the verdict set for its position, mined when none is set,
// and records what it was asked.
type scriptedJudge struct {
	mu       sync.Mutex
	verdicts map[uint64]LaneParentVerdict
	asked    []observedParent
}

func (j *scriptedJudge) JudgeParent(h chainhash.Hash, pos uint64) LaneParentVerdict {
	j.mu.Lock()
	defer j.mu.Unlock()

	j.asked = append(j.asked, observedParent{hash: h, pos: pos})

	if v, ok := j.verdicts[pos]; ok {
		return v
	}

	return LaneParentVerdict{Mined: true}
}

// parentReadStore records every parent record read and answers it as mined on the chain.
type parentReadStore struct {
	*nullstore.NullStore
	mu    sync.Mutex
	reads []chainhash.Hash
}

func (s *parentReadStore) record(h chainhash.Hash) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.reads = append(s.reads, h)
}

func (s *parentReadStore) Get(_ context.Context, h *chainhash.Hash, _ ...fields.FieldName) (*meta.Data, error) {
	s.record(*h)

	return &meta.Data{BlockIDs: []uint32{minedParentBlockID}}, nil
}

func (s *parentReadStore) GetMeta(_ context.Context, h *chainhash.Hash, data *meta.Data) error {
	s.record(*h)
	data.BlockIDs = []uint32{minedParentBlockID}

	return nil
}

func (s *parentReadStore) BatchDecorate(_ context.Context, items []*utxo.UnresolvedMetaData, _ ...fields.FieldName) error {
	for _, item := range items {
		s.record(item.Hash)
		item.Data = &meta.Data{BlockIDs: []uint32{minedParentBlockID}}
	}

	return nil
}

// lanesBlock is a block of three subtrees of four transactions, with each subtree, its meta and
// its lane positions file in a blob store.
type lanesBlock struct {
	block     *Block
	blobs     *blobmemory.Memory
	subtrees  []*subtreepkg.Subtree
	positions map[chainhash.Hash]uint64
	outside   []chainhash.Hash // the parents outside the block, outside[i] spent once each
}

// lanesFile says how a subtree's positions file differs from the one its writers store.
type lanesFile struct {
	extraParent bool // node 1 is given one parent more than the meta lists
}

func lanesOutside(n byte) chainhash.Hash { return chainhash.Hash{0xe0, n} }

// lanesBlockTxs are the parents of each node of each subtree. A transaction is {0x70, n}, numbered
// in block order from 1, so a parent {0x70, n} is in the block.
func lanesBlockTxs() [][][]chainhash.Hash {
	in := func(n byte) chainhash.Hash { return chainhash.Hash{0x70, n} }

	return [][][]chainhash.Hash{
		{ // coinbase, one outside, none, two outside around one in the block
			nil, {lanesOutside(1)}, {in(1)}, {lanesOutside(2), in(1), lanesOutside(3)},
		},
		{
			{lanesOutside(4)}, {in(3)}, {lanesOutside(5), lanesOutside(6)}, {in(6)},
		},
		{ // no outside parent
			{in(7)}, {in(8)}, {in(9)}, {in(10)},
		},
	}
}

func newLanesBlock(t *testing.T, positions map[chainhash.Hash]uint64) *lanesBlock {
	t.Helper()

	lb := &lanesBlock{blobs: blobmemory.New(), positions: map[chainhash.Hash]uint64{}}

	for n := byte(1); n <= 6; n++ {
		lb.positions[lanesOutside(n)] = lane.Pack(5, uint64(n))
		lb.outside = append(lb.outside, lanesOutside(n))
	}

	for h, p := range positions {
		lb.positions[h] = p
	}

	coinbase, err := bt.NewTxFromString(CoinbaseHex)
	require.NoError(t, err)

	leaves := []chainhash.Hash{*coinbase.TxIDChainHash()}
	hashes := make([]*chainhash.Hash, 0, len(lanesBlockTxs()))
	n, vout := byte(0), uint32(0)

	for sIdx, nodes := range lanesBlockTxs() {
		st, err := subtreepkg.NewTreeByLeafCount(4)
		require.NoError(t, err)

		for snIdx := range nodes {
			if sIdx == 0 && snIdx == 0 {
				require.NoError(t, st.AddCoinbaseNode())

				continue
			}

			n++
			hash := chainhash.Hash{0x70, n}
			lb.positions[hash] = lane.Pack(3, uint64(n))
			leaves = append(leaves, hash)
			require.NoError(t, st.AddNode(hash, 0, 100))
		}

		stMeta := subtreepkg.NewSubtreeMeta(st)

		for snIdx, parents := range nodes {
			if parents == nil {
				continue
			}

			inputs := make([]*bt.Input, len(parents))
			for i := range parents {
				vout++
				inputs[i] = &bt.Input{PreviousTxOutIndex: vout}
				require.NoError(t, inputs[i].PreviousTxIDAdd(&parents[i]))
			}

			inpoints, err := subtreepkg.NewTxInpointsFromInputs(inputs)
			require.NoError(t, err)
			require.NoError(t, stMeta.SetTxInpoints(snIdx, inpoints))
		}

		lb.subtrees = append(lb.subtrees, st)
		hashes = append(hashes, st.RootHash())
		storeSubtree(t, lb.blobs, st)
		storeSubtreeMeta(t, lb.blobs, st, stMeta)
		lb.storePositions(t, st.RootHash(), lb.encodePositions(t, sIdx, lanesFile{}))
	}

	root := canonicalBlockMerkleRoot(leaves)

	lb.block, err = NewBlock(minedHeader(t, &root), coinbase, hashes, uint64(len(leaves)), 123, 100, 0)
	require.NoError(t, err)

	return lb
}

// encodePositions is the positions file of subtree sIdx, as block assembly and subtree validation
// encode it, changed as how says.
func (lb *lanesBlock) encodePositions(t *testing.T, sIdx int, how lanesFile) []byte {
	t.Helper()

	st := lb.subtrees[sIdx]
	own := make([]uint64, st.Length())

	for i, node := range st.Nodes {
		if node.Hash != subtreepkg.CoinbasePlaceholderHashValue {
			own[i] = lb.positions[node.Hash]
		}
	}

	var parents []uint64

	counts := make([]int, len(own))

	for snIdx, nodeParents := range lanesBlockTxs()[sIdx] {
		for _, parent := range nodeParents {
			parents = append(parents, lb.positions[parent])
			counts[snIdx]++
		}

		if how.extraParent && snIdx == 1 {
			parents = append(parents, lane.Pack(5, 99))
			counts[snIdx]++
		}
	}

	data, err := lane.EncodeSubtreeLanes(st, own, parents, func(node int) int { return counts[node] })
	require.NoError(t, err)

	return data
}

func (lb *lanesBlock) removePositions(t *testing.T, sIdx int) {
	t.Helper()

	require.NoError(t, lb.blobs.Del(context.Background(), lb.subtrees[sIdx].RootHash()[:], fileformat.FileTypeSubtreeLanePositions))
}

func (lb *lanesBlock) storePositions(t *testing.T, hash *chainhash.Hash, data []byte) {
	t.Helper()

	require.NoError(t, lb.blobs.Set(context.Background(), hash[:], fileformat.FileTypeSubtreeLanePositions, data))
}

func (lb *lanesBlock) replacePositions(t *testing.T, sIdx int, data []byte) {
	t.Helper()

	lb.removePositions(t, sIdx)
	lb.storePositions(t, lb.subtrees[sIdx].RootHash(), data)
}

// valid runs block.Valid as block validation does: judge in the context, no optional skips.
func (lb *lanesBlock) valid(ctx context.Context, tSettings *settings.Settings, store SubtreeStore, utxoStore utxo.Store,
	judge LaneParentJudge, regenerator SubtreeMetaRegeneratorI) (bool, *txmap.SyncedMap[chainhash.Hash, []uint32], error) {
	old := txmap.NewSyncedMap[chainhash.Hash, []uint32]()
	ok, err := lb.block.Valid(ContextWithLaneParentJudge(ctx, judge), ulogger.TestLogger{}, store, utxoStore, old,
		[]*BlockHeader{}, []uint32{minedParentBlockID}, tSettings, regenerator)

	return ok, old, err
}

func lanesTestSettings(t *testing.T, migration settings.LaneMigration, checkpointHeight int32) *settings.Settings {
	t.Helper()

	tSettings := newSkipTestSettings(t, false, checkpointHeight)
	tSettings.UtxoStore.LaneMigration = migration

	return tSettings
}

func parentsOnNoBlock(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() == "teranode_lane_parent_on_no_block_total" {
			return family.GetMetric()[0].GetCounter().GetValue()
		}
	}

	return 0
}

// At lanes each parent outside the block is judged by the position the subtree's positions file
// holds for it, and no parent record is read. At off and shadow the records are read as before.
func TestBlockValidJudgesOutsideParentsFromThePositionsFile(t *testing.T) {
	standIn := lane.Pack(lane.BackfillLane, lane.BackfillSlotSentinel)
	third := lanesOutside(3)

	tests := []struct {
		name       string
		migration  settings.LaneMigration
		positions  map[chainhash.Hash]uint64
		verdict    *LaneParentVerdict // of the third outside parent
		noFiles    bool
		confirmed  bool
		checkpoint int32
		wantErr    error
		unjudged   bool
		wantOld    []uint32
		wantAsked  int // outside parents asked of the judge, -1 when that depends on the order of the subtrees
		wantReads  bool
	}{
		{name: "mined on the chain", wantAsked: 6},
		{name: "taken only off the chain", verdict: &LaneParentVerdict{OffChain: true, OffChainBlockID: 40}, wantOld: []uint32{40}, wantAsked: 6},
		{name: "on no block", verdict: &LaneParentVerdict{}, wantErr: errors.ErrBlockIncomplete, wantAsked: -1},
		{name: "the index cannot place it", verdict: &LaneParentVerdict{Unjudged: "not_loaded"}, wantErr: errors.ErrServiceError, unjudged: true, wantAsked: -1},
		{name: "the conversion's stand-in position", positions: map[chainhash.Hash]uint64{third: standIn}, wantErr: errors.ErrServiceError, unjudged: true, wantAsked: -1},
		{name: "quick validated, no positions files", noFiles: true, confirmed: true, checkpoint: 2000},
		{name: "no positions files, not confirmed on the checkpoint's chain", noFiles: true, checkpoint: 2000, wantErr: errors.ErrServiceError, unjudged: true},
		{name: "no positions files, above the checkpoint", noFiles: true, confirmed: true, checkpoint: 99, wantErr: errors.ErrServiceError, unjudged: true},
		{name: "at off the records are read", migration: settings.LaneMigrationOff, noFiles: true, wantReads: true},
		{name: "at shadow the records are read", migration: settings.LaneMigrationShadow, noFiles: true, wantReads: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lb := newLanesBlock(t, tt.positions)
			lb.block.SetCheckpointConfirmedAncestor(tt.confirmed)

			if tt.noFiles {
				for sIdx := range lb.subtrees {
					lb.removePositions(t, sIdx)
				}
			}

			judge := &scriptedJudge{verdicts: map[uint64]LaneParentVerdict{}}
			if tt.verdict != nil {
				judge.verdicts[lb.positions[third]] = *tt.verdict
			}

			migration := tt.migration
			if migration == "" {
				migration = settings.LaneMigrationLanes
			}

			store := &parentReadStore{}
			before := parentsOnNoBlock(t)

			// block validation puts a judge in the context at lanes only
			var inContext LaneParentJudge
			if migration == settings.LaneMigrationLanes {
				inContext = judge
			}

			ok, old, err := lb.valid(context.Background(), lanesTestSettings(t, migration, tt.checkpoint), lb.blobs, store, inContext, nil)

			if tt.wantReads {
				require.ElementsMatch(t, lb.outside, store.reads)
				require.Empty(t, judge.asked)
			} else {
				require.Empty(t, store.reads, "no parent record is read at lanes")
			}

			if tt.wantAsked >= 0 && !tt.wantReads {
				require.Len(t, judge.asked, tt.wantAsked)
			}

			for _, asked := range judge.asked {
				require.Equal(t, lb.positions[asked.hash], asked.pos, "each outside parent is judged by its own position")
				require.Contains(t, lb.outside, asked.hash)
				require.NotEqual(t, standIn, asked.pos, "the stand-in position is never asked")
			}

			if tt.wantOld != nil {
				got, found := old.Get(third)
				require.True(t, found)
				require.Equal(t, tt.wantOld, got)
			}

			require.Equal(t, len(tt.wantOld), old.Length(), "only a parent taken off the chain is kept for the deeper check")

			counted := parentsOnNoBlock(t) - before

			if tt.wantErr == nil {
				require.NoError(t, err)
				require.True(t, ok)
				require.Zero(t, counted)

				return
			}

			require.False(t, ok)
			require.ErrorIs(t, err, tt.wantErr)
			require.NotErrorIs(t, err, errors.ErrBlockInvalid)
			require.Equal(t, tt.unjudged, IsLaneParentUnjudged(err))

			missing, isMissing := MissingParentFrom(err)
			require.Equal(t, tt.wantErr == errors.ErrBlockIncomplete, isMissing)

			if isMissing {
				require.True(t, missing.ParentUnmined)
				require.Equal(t, third, missing.ParentTxHash)
				require.Equal(t, float64(1), counted)
			} else {
				require.Zero(t, counted)
			}
		})
	}

	t.Run("no judge in the context", func(t *testing.T) {
		lb := newLanesBlock(t, nil)
		store := &parentReadStore{}

		ok, _, err := lb.valid(context.Background(), lanesTestSettings(t, settings.LaneMigrationLanes, 0), lb.blobs, store, nil, nil)
		require.False(t, ok)
		require.ErrorIs(t, err, errors.ErrServiceError)
		require.Empty(t, store.reads)
	})

	// With no subtree store the body is not bound to its header, so the checkpoint skip does not apply.
	t.Run("no judge and no subtree store, below the checkpoint on its chain", func(t *testing.T) {
		lb := newLanesBlock(t, nil)
		lb.block.SubtreeSlices = lb.subtrees
		lb.block.SetCheckpointConfirmedAncestor(true)

		ok, _, err := lb.valid(context.Background(), lanesTestSettings(t, settings.LaneMigrationLanes, 2000), nil, &parentReadStore{}, nil, nil)
		require.False(t, ok)
		require.ErrorIs(t, err, errors.ErrServiceError)
		require.ErrorContains(t, err, "no lane parent judge")
	})
}

// faultPositionsStore fails the read of a positions file with err, after calling onRead.
type faultPositionsStore struct {
	*blobmemory.Memory
	onRead func()
	err    error
}

func (s faultPositionsStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	if fileType == fileformat.FileTypeSubtreeLanePositions {
		if s.onRead != nil {
			s.onRead()
		}

		return nil, s.err
	}

	return s.Memory.GetIoReader(ctx, key, fileType, opts...)
}

// A positions file that cannot give a subtree's parents says nothing about the block: the error is
// retried, and is never a verdict on the block or on a parent.
func TestBlockValidRetriesASubtreeWithoutItsParentPositions(t *testing.T) {
	tests := []struct {
		name    string
		subtree int
		damage  func(t *testing.T, lb *lanesBlock)
		readErr error
	}{
		{name: "missing", damage: func(t *testing.T, lb *lanesBlock) { lb.removePositions(t, 0) }},
		{name: "missing for a subtree with no outside parent", subtree: 2, damage: func(t *testing.T, lb *lanesBlock) { lb.removePositions(t, 2) }},
		{name: "truncated", damage: func(t *testing.T, lb *lanesBlock) {
			data := lb.encodePositions(t, 0, lanesFile{})
			lb.replacePositions(t, 0, data[:len(data)-7])
		}},
		{name: "one byte changed", damage: func(t *testing.T, lb *lanesBlock) {
			data := lb.encodePositions(t, 0, lanesFile{})
			data[len(data)-5] ^= 0x01
			lb.replacePositions(t, 0, data)
		}},
		{name: "another subtree's", damage: func(t *testing.T, lb *lanesBlock) {
			lb.replacePositions(t, 0, lb.encodePositions(t, 1, lanesFile{}))
		}},
		{name: "a total that is not the meta's", damage: func(t *testing.T, lb *lanesBlock) {
			lb.replacePositions(t, 0, lb.encodePositions(t, 0, lanesFile{extraParent: true}))
		}},
		{name: "a damaged blob header", subtree: -1, readErr: errors.NewStorageError("bad header", errors.NewBlobCorruptError("magic does not match"))},
		{name: "not found in the store", subtree: -1, readErr: errors.ErrNotFound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lb := newLanesBlock(t, nil)

			var subtreeStore SubtreeStore = lb.blobs
			if tt.readErr != nil {
				subtreeStore = faultPositionsStore{Memory: lb.blobs, err: tt.readErr}
			} else {
				tt.damage(t, lb)
			}

			store := &parentReadStore{}
			ok, _, err := lb.valid(context.Background(), lanesTestSettings(t, settings.LaneMigrationLanes, 0), subtreeStore, store, &scriptedJudge{}, nil)

			require.False(t, ok)
			require.ErrorIs(t, err, errors.ErrServiceError)
			require.True(t, IsLaneParentUnjudged(err))

			for _, kind := range []*errors.Error{errors.ErrBlockInvalid, errors.ErrBlockIncomplete, errors.ErrBlockCorrupt, errors.ErrTxNotFound, errors.ErrTxMissingParent, errors.ErrBlobCorrupt, errors.ErrStorageError, errors.ErrProcessing} {
				require.NotErrorIs(t, err, kind)
			}

			require.Contains(t, err.Error(), lb.block.Hash().String())

			if tt.subtree >= 0 {
				require.Contains(t, err.Error(), lb.subtrees[tt.subtree].RootHash().String())
			}

			require.Empty(t, store.reads)
		})
	}

	t.Run("a cancelled context stays cancelled", func(t *testing.T) {
		lb := newLanesBlock(t, nil)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		subtreeStore := faultPositionsStore{Memory: lb.blobs, onRead: cancel, err: context.Canceled}

		ok, _, err := lb.valid(ctx, lanesTestSettings(t, settings.LaneMigrationLanes, 0), subtreeStore, &parentReadStore{}, &scriptedJudge{}, nil)

		require.False(t, ok)
		require.ErrorIs(t, err, errors.ErrContextCanceled)
		require.False(t, IsLaneParentUnjudged(err))
	})

	// Our own sealed subtree, its meta file gone and no transaction data to rebuild it from.
	t.Run("meta missing and not to be rebuilt", func(t *testing.T) {
		lb := newLanesBlock(t, nil)
		require.NoError(t, lb.blobs.Del(context.Background(), lb.subtrees[0].RootHash()[:], fileformat.FileTypeSubtreeMeta))

		regenerator := NewSubtreeMetaRegenerator(ulogger.TestLogger{}, lb.blobs, nil, func() uint32 { return 100 }, 288, 0)
		store := &parentReadStore{}

		ok, _, err := lb.valid(context.Background(), lanesTestSettings(t, settings.LaneMigrationLanes, 0), lb.blobs, store, &scriptedJudge{}, regenerator)

		require.False(t, ok)
		require.ErrorContains(t, err, "subtree meta")
		require.NotErrorIs(t, err, errors.ErrBlockInvalid)
		require.NotErrorIs(t, err, errors.ErrBlockIncomplete)
		require.Empty(t, store.reads)
	})
}
