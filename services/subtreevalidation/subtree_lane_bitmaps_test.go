package subtreevalidation

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobfile "github.com/bsv-blockchain/teranode/stores/blob/file"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/txmetacache"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/kafka"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
)

// recordingStore records the file type and delete-at height of every Set, in order, and can be
// told to refuse one file type.
type recordingStore struct {
	blob.Store

	mu     sync.Mutex
	writes []recordedWrite
	refuse fileformat.FileType
	// slow is a file type whose write takes slowFor longer.
	slow    fileformat.FileType
	slowFor time.Duration
}

type recordedWrite struct {
	fileType fileformat.FileType
	dah      uint32
}

// Set records each write once it has completed, in the order writes complete.
func (s *recordingStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...bloboptions.FileOption) error {
	if fileType == s.refuse {
		return errors.NewStorageError("refused for the test")
	}

	if fileType == s.slow {
		time.Sleep(s.slowFor)
	}

	err := s.Store.Set(ctx, key, fileType, value, opts...)

	s.mu.Lock()
	s.writes = append(s.writes, recordedWrite{fileType: fileType, dah: bloboptions.NewFileOptions(opts...).DAH})
	s.mu.Unlock()

	return err
}

func laneBitmapsSubtree(t *testing.T) (*subtreepkg.Subtree, *subtreepkg.Meta) {
	t.Helper()

	st, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, st.AddNode(chainhash.HashH([]byte{0x01}), 1, 100))
	require.NoError(t, st.AddNode(chainhash.HashH([]byte{0x02}), 1, 100))

	m := subtreepkg.NewSubtreeMeta(st)
	for i := range st.Nodes {
		parent := chainhash.HashH([]byte{byte(i), 0xbb})
		require.NoError(t, m.SetTxInpoints(i, subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{parent}, []uint32{1, 0})))
	}

	return st, m
}

// The lane bitmaps are written beside the meta and before the subtree file, with the same expiry,
// so a stored subtree always has them and the meta never waits for them; with no bitmaps, as at
// utxostore_laneMigration off, nothing extra is written.
func TestStoreSubtreeFiles_WritesLaneBitmapsBeforeTheSubtree(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name      string
		bitmaps   *lane.SubtreeBitmaps
		positions []uint64
		slow      fileformat.FileType
		want      []fileformat.FileType
	}{
		{name: "off", want: []fileformat.FileType{fileformat.FileTypeSubtreeMeta, fileformat.FileTypeSubtree}},
		// The bitmaps write is held back, so it finishes after the meta, which does not wait for
		// it, and before the subtree, which does.
		{name: "shadow", bitmaps: &lane.SubtreeBitmaps{}, slow: fileformat.FileTypeSubtreeLaneBitmaps,
			want: []fileformat.FileType{fileformat.FileTypeSubtreeMeta, fileformat.FileTypeSubtreeLaneBitmaps, fileformat.FileTypeSubtree}},
		// The positions write is held back the same way.
		{name: "lane positions", positions: []uint64{lane.Pack(7, 1), lane.Pack(7, 2)}, slow: fileformat.FileTypeSubtreeLanePositions,
			want: []fileformat.FileType{fileformat.FileTypeSubtreeMeta, fileformat.FileTypeSubtreeLanePositions, fileformat.FileTypeSubtree}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, m := laneBitmapsSubtree(t)
			root := st.RootHash()

			store := &recordingStore{Store: blobmemory.New(), slow: tc.slow, slowFor: 100 * time.Millisecond}

			utxoStore := &utxo.MockUtxostore{}
			utxoStore.On("GetBlockHeight").Return(uint32(100)).Maybe()

			server := &Server{logger: ulogger.TestLogger{}, settings: test.CreateBaseTestSettings(t), subtreeStore: store, utxoStore: utxoStore}

			var bitmaps *lane.SubtreeBitmaps
			if tc.bitmaps != nil {
				bitmaps = &lane.SubtreeBitmaps{SubtreeHash: *root, Lanes: lane.LaneBitmaps{7: bitmapOfPositions(1, 2)}}
			}

			require.NoError(t, server.storeSubtreeFiles(ctx, gocore.NewStat("test"), root, st, m, bitmaps, tc.positions, noParents(tc.positions)))

			types := make([]fileformat.FileType, 0, len(store.writes))
			for _, w := range store.writes {
				types = append(types, w.fileType)
				require.Equal(t, store.writes[0].dah, w.dah, "every file of the subtree has one expiry")
			}

			require.Equal(t, tc.want, types)

			if bitmaps != nil {
				data, err := store.Get(ctx, root[:], fileformat.FileTypeSubtreeLaneBitmaps)
				require.NoError(t, err)

				got, err := lane.DecodeSubtreeBitmaps(data)
				require.NoError(t, err)
				require.Equal(t, *root, got.SubtreeHash)
				require.Equal(t, []uint64{1, 2}, got.Lanes[7].ToArray())
			}

			if tc.positions != nil {
				data, err := store.Get(ctx, root[:], fileformat.FileTypeSubtreeLanePositions)
				require.NoError(t, err)

				got, err := lane.SubtreeOwnPositionsFor(data, st)
				require.NoError(t, err)
				require.Equal(t, tc.positions, got)
			}
		})
	}
}

// A call that fails on its meta write returns only once the lane file write beside it has
// finished, so no write outlives the call.
func TestStoreSubtreeFiles_WaitsForTheLaneFilesOnAnEarlyReturn(t *testing.T) {
	for _, slow := range []fileformat.FileType{fileformat.FileTypeSubtreeLaneBitmaps, fileformat.FileTypeSubtreeLanePositions} {
		t.Run(slow.String(), func(t *testing.T) {
			st, m := laneBitmapsSubtree(t)
			root := st.RootHash()

			store := &recordingStore{Store: blobmemory.New(), refuse: fileformat.FileTypeSubtreeMeta, slow: slow, slowFor: 100 * time.Millisecond}

			utxoStore := &utxo.MockUtxostore{}
			utxoStore.On("GetBlockHeight").Return(uint32(100)).Maybe()

			server := &Server{logger: ulogger.TestLogger{}, settings: test.CreateBaseTestSettings(t), subtreeStore: store, utxoStore: utxoStore}

			var (
				bitmaps   *lane.SubtreeBitmaps
				positions []uint64
			)

			if slow == fileformat.FileTypeSubtreeLaneBitmaps {
				bitmaps = &lane.SubtreeBitmaps{SubtreeHash: *root, Lanes: lane.LaneBitmaps{7: bitmapOfPositions(1)}}
			} else {
				positions = []uint64{lane.Pack(7, 1), lane.Pack(7, 2)}
			}

			require.Error(t, server.storeSubtreeFiles(context.Background(), gocore.NewStat("test"), root, st, m, bitmaps, positions, noParents(positions)))

			store.mu.Lock()
			defer store.mu.Unlock()

			require.Len(t, store.writes, 1, "the lane file write had finished when the call returned")
			require.Equal(t, slow, store.writes[0].fileType)
		})
	}
}

// A positions or meta file the store refuses fails the call, as positions that cannot be encoded
// do, so the subtree is not stored without them. Each counts once, and none below lanes.
func TestStoreSubtreeFiles_ALanePositionsFailureStopsTheSubtree(t *testing.T) {
	for _, tc := range []struct {
		name          string
		refuse        fileformat.FileType
		positions     []uint64
		file          string
		reason        string
		wantErr       error
		wantCounted   float64
		wantPositions bool // the positions file is in the store afterwards
	}{
		{"the store refuses it", fileformat.FileTypeSubtreeLanePositions, []uint64{lane.Pack(7, 1), lane.Pack(7, 2)}, lane.ReorgFilePositions, lane.ReorgFileWriteFailed, errors.ErrStorageError, 1, false},
		{"the store refuses the meta", fileformat.FileTypeSubtreeMeta, []uint64{lane.Pack(7, 1), lane.Pack(7, 2)}, lane.ReorgFileMeta, lane.ReorgFileWriteFailed, errors.ErrStorageError, 1, true},
		{"the store refuses the meta below lanes", fileformat.FileTypeSubtreeMeta, nil, lane.ReorgFileMeta, lane.ReorgFileWriteFailed, errors.ErrStorageError, 0, false},
		{"a later node has no position", "", []uint64{lane.Pack(7, 1), 0}, lane.ReorgFilePositions, lane.ReorgFileBuildFailed, errors.ErrProcessing, 1, false},
		{"a first node that is not the placeholder has no position", "", []uint64{0, lane.Pack(7, 2)}, lane.ReorgFilePositions, lane.ReorgFileBuildFailed, errors.ErrProcessing, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()

			st, m := laneBitmapsSubtree(t)
			root := st.RootHash()

			store := &recordingStore{Store: blobmemory.New(), refuse: tc.refuse}
			server := &Server{logger: ulogger.TestLogger{}, settings: test.CreateBaseTestSettings(t), subtreeStore: store, utxoStore: laneHeightUtxoStore(t, 100)}

			before := laneReorgFileFailures(t, tc.file, tc.reason)

			err := server.storeSubtreeFiles(ctx, gocore.NewStat("test"), root, st, m, nil, tc.positions, noParents(tc.positions))
			require.ErrorIs(t, err, tc.wantErr)
			require.False(t, errors.Is(err, errors.ErrSubtreeInvalid), "the peer is not blamed")

			exists, err := store.Exists(ctx, root[:], fileformat.FileTypeSubtree)
			require.NoError(t, err)
			require.False(t, exists, "the subtree is not stored without the file")

			exists, err = store.Exists(ctx, root[:], fileformat.FileTypeSubtreeLanePositions)
			require.NoError(t, err)
			require.Equal(t, tc.wantPositions, exists)

			require.Equal(t, before+tc.wantCounted, laneReorgFileFailures(t, tc.file, tc.reason))
		})
	}
}

// laneReorgFileFailures reads teranode_lane_reorg_file_failures_total.
func laneReorgFileFailures(t *testing.T, file, reason string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != "teranode_lane_reorg_file_failures_total" {
			continue
		}

		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["file"] == file && labels["reason"] == reason {
				return m.GetCounter().GetValue()
			}
		}
	}

	return 0
}

// A lane bitmaps file already there, from an earlier validation of the same subtree, is kept.
func TestStoreSubtreeFiles_KeepsLaneBitmapsAlreadyThere(t *testing.T) {
	ctx := context.Background()

	st, m := laneBitmapsSubtree(t)
	root := st.RootHash()

	store := blobmemory.New()

	earlier, err := lane.EncodeSubtreeBitmaps(lane.SubtreeBitmaps{SubtreeHash: *root, Lanes: lane.LaneBitmaps{7: bitmapOfPositions(1)}})
	require.NoError(t, err)
	require.NoError(t, store.Set(ctx, root[:], fileformat.FileTypeSubtreeLaneBitmaps, earlier))

	utxoStore := &utxo.MockUtxostore{}
	utxoStore.On("GetBlockHeight").Return(uint32(100)).Maybe()

	server := &Server{logger: ulogger.TestLogger{}, settings: test.CreateBaseTestSettings(t), subtreeStore: store, utxoStore: utxoStore}

	bitmaps := &lane.SubtreeBitmaps{SubtreeHash: *root, Lanes: lane.LaneBitmaps{9: bitmapOfPositions(5)}}

	writeFailed := laneMissingBitmaps(t, lane.MissingBitmapsWriteFailed)

	require.NoError(t, server.storeSubtreeFiles(ctx, gocore.NewStat("test"), root, st, m, bitmaps, nil, nil))

	got, err := store.Get(ctx, root[:], fileformat.FileTypeSubtreeLaneBitmaps)
	require.NoError(t, err)
	require.Equal(t, earlier, got)
	require.Equal(t, writeFailed, laneMissingBitmaps(t, lane.MissingBitmapsWriteFailed), "a file already there is not a failed write")
}

// laneMissingBitmaps reads teranode_lane_missing_bitmaps_total for reason.
func laneMissingBitmaps(t *testing.T, reason string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != "teranode_lane_missing_bitmaps_total" {
			continue
		}

		for _, m := range f.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			// subtree validation counts under a peer's block
			if labels["reason"] == reason && labels["block"] == lane.BlockPeer {
				return m.GetCounter().GetValue()
			}
		}
	}

	return 0
}

// At shadow a store read asks for each transaction's own lane position and puts it in the
// subtree's metadata; at off it asks for no position.
func TestProcessTxMetaUsingStore_ReadsTheLanePositionAtShadow(t *testing.T) {
	for _, mode := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationShadow} {
		t.Run(string(mode), func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.LaneMigration = mode

			hashes := []chainhash.Hash{{0x01}, {0x02}}

			var asked []fields.FieldName

			store := &utxo.MockUtxostore{}
			store.On("BatchDecorate", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				items := args.Get(1).([]*utxo.UnresolvedMetaData)
				for _, f := range args[2:] {
					asked = append(asked, f.([]fields.FieldName)...)
				}

				for _, it := range items {
					it.Data = &meta.Data{Fee: 1, SizeInBytes: 1, LanePosition: lane.Pack(4, uint64(it.Idx)+1)} //nolint:gosec // a test index
				}
			}).Return(nil)

			server := &Server{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: store}

			txMetaSlice := make([]metaSliceItem, len(hashes))
			missed, err := server.processTxMetaUsingStore(context.Background(), hashes, txMetaSlice, nil, nil, true, false, true)
			require.NoError(t, err)
			require.Zero(t, missed)

			if mode == settings.LaneMigrationOff {
				require.NotContains(t, asked, fields.LanePosition)
				return
			}

			require.Contains(t, asked, fields.LanePosition)
			require.Equal(t, lane.Pack(4, 1), txMetaSlice[0].lanePosition)
			require.Equal(t, lane.Pack(4, 2), txMetaSlice[1].lanePosition)
		})
	}
}

// With subtreevalidation_batch_missing_transactions off, each transaction is read on its own. At
// shadow that read is a one-transaction BatchDecorate asking for GetMeta's fields and the lane
// position, which GetMeta does not read; through the txmeta cache it fills the cache as the
// batched read does. It keeps GetMeta's coinbase flag, which makes a subtree listing a coinbase
// invalid. At off it is GetMeta as before.
func TestProcessTxMetaUsingStore_ReadsTheLanePositionOneByOneAtShadow(t *testing.T) {
	for _, mode := range []settings.LaneMigration{settings.LaneMigrationOff, settings.LaneMigrationShadow} {
		t.Run(string(mode), func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.LaneMigration = mode

			hashes := []chainhash.Hash{{0x01}, {0x02}}

			var asked []fields.FieldName

			store := &utxo.MockUtxostore{}
			store.On("GetMeta", mock.Anything, mock.Anything, mock.Anything).Return(&meta.Data{Fee: 1, SizeInBytes: 1})

			var mu sync.Mutex

			store.On("BatchDecorate", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				items := args.Get(1).([]*utxo.UnresolvedMetaData)

				mu.Lock()
				defer mu.Unlock()

				require.Len(t, items, 1, "one transaction a read")

				for _, f := range args[2:] {
					asked = append(asked, f.([]fields.FieldName)...)
				}

				items[0].Data = &meta.Data{Fee: 1, SizeInBytes: 1, IsCoinbase: items[0].Hash[0] == 2, LanePosition: lane.Pack(4, uint64(items[0].Hash[0]))}
			}).Return(nil)

			server := &Server{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: store}

			txMetaSlice := make([]metaSliceItem, len(hashes))
			missed, err := server.processTxMetaUsingStore(context.Background(), hashes, txMetaSlice, nil, nil, false, false, true)
			require.NoError(t, err)
			require.Zero(t, missed)
			require.True(t, txMetaSlice[0].isSet)
			require.True(t, txMetaSlice[1].isSet)

			if mode == settings.LaneMigrationOff {
				store.AssertNotCalled(t, "BatchDecorate", mock.Anything, mock.Anything, mock.Anything)
				require.Zero(t, txMetaSlice[0].lanePosition)

				return
			}

			store.AssertNotCalled(t, "GetMeta", mock.Anything, mock.Anything, mock.Anything)
			require.Contains(t, asked, fields.LanePosition)

			for _, f := range utxo.MetaFields {
				require.Contains(t, asked, f, "everything GetMeta reads is still read")
			}

			require.False(t, txMetaSlice[0].coinbase)
			require.True(t, txMetaSlice[1].coinbase, "the coinbase flag comes through")
			require.Equal(t, lane.Pack(4, 1), txMetaSlice[0].lanePosition)
			require.Equal(t, lane.Pack(4, 2), txMetaSlice[1].lanePosition)
		})
	}
}

// At shadow a one-by-one read that finds nothing, by the store's error, a per-transaction error or
// no data, fails the read as GetMeta's error does at off, and sets nothing.
func TestProcessTxMetaUsingStore_OneByOneReadFailsWhenTheStoreFindsNothingAtShadow(t *testing.T) {
	for name, tc := range map[string]struct {
		returns error
		item    error
		want    error
	}{
		"the store's error":       {returns: errors.NewInvalidArgumentError("store refused"), want: errors.ErrInvalidArgument},
		"a per-transaction error": {item: errors.NewProcessingError("bad record"), want: errors.ErrProcessing},
		"no data":                 {want: errors.ErrTxNotFound},
	} {
		t.Run(name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

			store := &utxo.MockUtxostore{}
			store.On("BatchDecorate", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
				args.Get(1).([]*utxo.UnresolvedMetaData)[0].Err = tc.item
			}).Return(tc.returns)

			server := &Server{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: store}

			txMetaSlice := make([]metaSliceItem, 1)
			_, readErr := server.processTxMetaUsingStore(context.Background(), []chainhash.Hash{{0x01}}, txMetaSlice, nil, nil, false, false, true)
			require.ErrorIs(t, readErr, tc.want, "the store's own reason comes back")
			require.False(t, txMetaSlice[0].isSet)
		})
	}
}

// A one-by-one read the store fails transiently is retried with a fresh request, so what the failed
// attempt left on its item cannot fail the retry that found the transaction.
func TestProcessTxMetaUsingStore_OneByOneReadRetriesWithAFreshRequest(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	tSettings.BlockValidation.ProcessTxMetaUsingStoreRetries = 2

	calls := 0

	store := &utxo.MockUtxostore{}
	store.On("BatchDecorate", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		item := args.Get(1).([]*utxo.UnresolvedMetaData)[0]

		calls++
		if calls == 1 {
			item.Err = errors.NewServiceUnavailableError("busy")
			return
		}

		item.Data = &meta.Data{Fee: 1, SizeInBytes: 1, LanePosition: lane.Pack(4, 9)}
	}).Return(nil)

	server := &Server{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: store}

	txMetaSlice := make([]metaSliceItem, 1)
	_, err := server.processTxMetaUsingStore(context.Background(), []chainhash.Hash{{0x01}}, txMetaSlice, nil, nil, false, false, true)
	require.NoError(t, err)
	require.Equal(t, 2, calls, "the transient failure was retried")
	require.Equal(t, lane.Pack(4, 9), txMetaSlice[0].lanePosition)
}

// Through the txmeta cache, the shadow one-by-one read fills the cache as GetMeta did, now with the
// own lane position, so the transaction is read from the cache next time. The shared field set it
// builds its fields from is left as it was.
func TestProcessTxMetaUsingStore_OneByOneReadFillsTheCacheAtShadow(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	metaFields := append([]fields.FieldName(nil), utxo.MetaFields...)

	store := &utxo.MockUtxostore{}
	store.On("BatchDecorate", mock.Anything, mock.Anything, mock.Anything).Run(func(args mock.Arguments) {
		args.Get(1).([]*utxo.UnresolvedMetaData)[0].Data = &meta.Data{
			Fee:          1,
			SizeInBytes:  1,
			TxInpoints:   subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{{0x09}}, []uint32{1, 0}),
			LanePosition: lane.Pack(4, 1),
		}
	}).Return(nil)

	cache, err := txmetacache.NewTxMetaCache(context.Background(), tSettings, ulogger.TestLogger{}, store, txmetacache.Unallocated)
	require.NoError(t, err)

	server := &Server{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: cache}

	hashes := []chainhash.Hash{{0x01}}
	txMetaSlice := make([]metaSliceItem, len(hashes))

	_, err = server.processTxMetaUsingStore(context.Background(), hashes, txMetaSlice, nil, nil, false, false, false)
	require.NoError(t, err)
	require.Equal(t, lane.Pack(4, 1), txMetaSlice[0].lanePosition)

	out, found := make([]txmetacache.CachedMeta, 1), make([]bool, 1)
	_, err = cache.(*txmetacache.TxMetaCache).GetMetaCachedInto(context.Background(), hashes, nil, out, found)
	require.NoError(t, err)
	require.True(t, found[0], "the read filled the cache")
	require.Equal(t, lane.Pack(4, 1), out[0].LanePosition, "with the own position")

	require.Equal(t, metaFields, utxo.MetaFields, "utxo.MetaFields is shared and left as it was")
}

// A transaction in neither the cache nor the store is validated here, and the position its create
// returns goes into the subtree's metadata, so the subtree's lane bitmaps hold it.
func TestBlessMissingTransactions_KeepsThePositionTheCreateReturns(t *testing.T) {
	server, _, txs, _ := newUnlockFailureServer(t, true, 0)
	server.validatorClient = &positionValidator{Interface: server.validatorClient, position: lane.Pack(8, 14)}

	missing := []missingTx{{tx: txs[1], idx: 0}}
	txMetaSlice := make([]metaSliceItem, len(missing))

	require.NoError(t, server.blessMissingTransactions(context.Background(), chainhash.Hash{}, missing, "", "", txMetaSlice, 2, map[uint32]bool{}, nil, true))
	require.True(t, txMetaSlice[0].isSet)
	require.Equal(t, lane.Pack(8, 14), txMetaSlice[0].lanePosition)
}

// At shadow subtree validation fills the lane position of metadata that came back without one,
// GetMeta's, from the store; a record that has its position, or lanes off, needs no read, and a
// failure to read it leaves it at zero without an error, because the position is only measured.
// Under strict lane input a read that gives no position, or fails, is an error.
func TestFillLanePosition(t *testing.T) {
	for _, tc := range []struct {
		name    string
		mode    settings.LaneMigration
		has     uint64
		getErr  error
		getNone bool
		strict  bool
		wantErr bool
		want    uint64
		reads   bool
	}{
		{name: "shadow", mode: settings.LaneMigrationShadow, want: lane.Pack(8, 14), reads: true},
		{name: "shadow, the position already there", mode: settings.LaneMigrationShadow, has: lane.Pack(3, 7), want: lane.Pack(3, 7)},
		{name: "shadow, the position not read", mode: settings.LaneMigrationShadow, getErr: errors.NewStorageError("down"), reads: true},
		{name: "shadow, the store returns no record and no error", mode: settings.LaneMigrationShadow, getNone: true, reads: true},
		{name: "off", mode: settings.LaneMigrationOff},
		{name: "strict", mode: settings.LaneMigrationShadow, strict: true, want: lane.Pack(8, 14), reads: true},
		{name: "strict, the position already there", mode: settings.LaneMigrationShadow, strict: true, has: lane.Pack(3, 7), want: lane.Pack(3, 7)},
		{name: "strict, the position not read", mode: settings.LaneMigrationShadow, strict: true, getErr: errors.NewStorageError("down"), reads: true, wantErr: true},
		{name: "strict, the store returns no record and no error", mode: settings.LaneMigrationShadow, strict: true, getNone: true, reads: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.UtxoStore.LaneMigration = tc.mode
			tSettings.UtxoStore.SetLaneConversionFinished(tc.strict)

			store := &utxo.MockUtxostore{}

			switch {
			case tc.getErr != nil, tc.getNone:
				store.On("Get", mock.Anything, mock.Anything, []fields.FieldName{fields.LanePosition}).Return(nil, tc.getErr)
			default:
				store.On("Get", mock.Anything, mock.Anything, []fields.FieldName{fields.LanePosition}).Return(&meta.Data{LanePosition: lane.Pack(8, 14)}, nil)
			}

			server := &Server{logger: ulogger.TestLogger{}, settings: tSettings, utxoStore: store}

			md := &meta.Data{Fee: 1, LanePosition: tc.has}
			err := server.fillLanePosition(context.Background(), &chainhash.Hash{0x01}, md)

			switch {
			case tc.wantErr && tc.getErr != nil:
				require.ErrorIs(t, err, tc.getErr, "the store's own error stays in the chain")
			case tc.wantErr:
				require.Error(t, err)
			default:
				require.NoError(t, err)
			}

			require.Equal(t, tc.want, md.LanePosition)

			if !tc.reads {
				store.AssertNotCalled(t, "Get", mock.Anything, mock.Anything, mock.Anything)
			}
		})
	}
}

// A transaction subtree validation validates itself keeps the position its record holds even when
// the validator's answer has none, as an older remote validator's or the SQL store's create gives:
// at shadow it is read from the store before it goes into the subtree's metadata.
func TestBlessMissingTransactions_FillsThePositionTheAnswerLacks(t *testing.T) {
	server, _, txs, _ := newUnlockFailureServer(t, true, 0)
	server.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	server.validatorClient = &positionValidator{Interface: server.validatorClient, position: lane.None}
	server.utxoStore = &lanePositionStore{Store: server.utxoStore, position: lane.Pack(8, 21)}

	missing := []missingTx{{tx: txs[1], idx: 0}}
	txMetaSlice := make([]metaSliceItem, len(missing))

	require.NoError(t, server.blessMissingTransactions(context.Background(), chainhash.Hash{}, missing, "", "", txMetaSlice, 2, map[uint32]bool{}, nil, true))
	require.Equal(t, lane.Pack(8, 21), txMetaSlice[0].lanePosition)
}

// lanePositionStore answers a read that names only fields.LanePosition with position, as a store
// holding the record's position does; every other call goes through.
type lanePositionStore struct {
	utxo.Store
	position uint64
}

func (s *lanePositionStore) Get(ctx context.Context, hash *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	if len(f) == 1 && f[0] == fields.LanePosition {
		return &meta.Data{LanePosition: s.position}, nil
	}

	return s.Store.Get(ctx, hash, f...)
}

// positionValidator validates as its validator does and gives the created record position, as a
// validator at shadow on utxoset or Aerospike does, in process or over gRPC (the validate response
// carries the position beside the metadata; services/validator's client tests pin that).
type positionValidator struct {
	validator.Interface
	position uint64
}

func (p *positionValidator) ValidateWithOptions(ctx context.Context, tx *bt.Tx, height uint32, opts *validator.Options) (*meta.Data, error) {
	md, err := p.Interface.ValidateWithOptions(ctx, tx, height, opts)
	if md != nil {
		md.LanePosition = p.position
	}

	return md, err
}

// A lane bitmaps file the store refuses fails the call, as a refused meta write does, so the
// subtree is not stored and its next validation writes both. Bitmaps that cannot be encoded are a
// lane fault, so at shadow the subtree is stored without the file. Each counts as one write_failed.
func TestStoreSubtreeFiles_ALaneBitmapsFailureStopsTheSubtreeOnlyWhenTheStoreRefusesIt(t *testing.T) {
	for _, tc := range []struct {
		name        string
		refuse      fileformat.FileType
		lanes       lane.LaneBitmaps
		wantStopped bool
	}{
		{"the store refuses it", fileformat.FileTypeSubtreeLaneBitmaps, lane.LaneBitmaps{7: bitmapOfPositions(1)}, true},
		{"it cannot be encoded", "", lane.LaneBitmaps{7: roaring64.New()}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()

			st, m := laneBitmapsSubtree(t)
			root := st.RootHash()

			store := &recordingStore{Store: blobmemory.New(), refuse: tc.refuse}
			server := &Server{logger: ulogger.TestLogger{}, settings: test.CreateBaseTestSettings(t), subtreeStore: store, utxoStore: laneHeightUtxoStore(t, 100)}

			writeFailed := laneMissingBitmaps(t, lane.MissingBitmapsWriteFailed)

			err := server.storeSubtreeFiles(ctx, gocore.NewStat("test"), root, st, m, &lane.SubtreeBitmaps{SubtreeHash: *root, Lanes: tc.lanes}, nil, nil)
			if tc.wantStopped {
				require.ErrorIs(t, err, errors.ErrStorageError)
			} else {
				require.NoError(t, err)
			}

			exists, err := store.Exists(ctx, root[:], fileformat.FileTypeSubtree)
			require.NoError(t, err)
			require.Equal(t, !tc.wantStopped, exists, "the subtree is stored only when the file could not be encoded")

			exists, err = store.Exists(ctx, root[:], fileformat.FileTypeSubtreeLaneBitmaps)
			require.NoError(t, err)
			require.False(t, exists)

			require.Equal(t, writeFailed+1, laneMissingBitmaps(t, lane.MissingBitmapsWriteFailed), "the failed write is counted as one")
		})
	}
}

// laneHeightUtxoStore is the package's real sqlitememory UTXO store, at block height.
func laneHeightUtxoStore(t *testing.T, height uint32) utxo.Store {
	t.Helper()

	store := newSQLUtxoStore(t, t.Context(), test.CreateBaseTestSettings(t))
	require.NoError(t, store.SetBlockHeight(height))

	return store
}

// restartingScheduler schedules blob deletions in a blockchain store on a real Postgres, as the
// blockchain service does. At the first lane bitmaps file schedule, once the subtree's meta has
// been scheduled, it restarts the database: it stops the container and starts it again after
// downFor, so the bitmaps write fails mid-subtree and the subtree file comes after the restart.
type restartingScheduler struct {
	store   *blockchainsql.SQL
	restart func()
	downFor time.Duration

	metaScheduled chan struct{}
	metaOnce      sync.Once
	restartOnce   sync.Once
	restarted     chan struct{}
}

func (s *restartingScheduler) ScheduleBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType storetypes.BlobStoreType, deleteAtHeight uint32) (int64, bool, error) {
	if fileType == string(fileformat.FileTypeSubtreeLaneBitmaps) {
		select {
		case <-s.metaScheduled:
			s.restartOnce.Do(s.restart)
		case <-ctx.Done():
		case <-time.After(30 * time.Second): // the meta was never scheduled: fail on the assertions, not hang
		}
	}

	id, err := s.store.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{BlobKey: blobKey, FileType: fileType, StoreType: int32(storeType), DeleteAtHeight: deleteAtHeight})
	if err != nil {
		// as the blockchain service answers it
		return 0, false, errors.NewStorageError("failed to schedule deletion", err)
	}

	if fileType == string(fileformat.FileTypeSubtreeMeta) {
		s.metaOnce.Do(func() { close(s.metaScheduled) })
	}

	return id, true, nil
}

func (s *restartingScheduler) CancelBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType storetypes.BlobStoreType) (bool, error) {
	if err := s.store.CancelBlobDeletion(ctx, blobKey, fileType, int32(storeType)); err != nil {
		return false, err
	}

	return true, nil
}

// startRestartablePostgres starts a Postgres container of this test's own, on a fixed host port so
// its address survives a stop and start. The shared test container cannot be restarted.
func startRestartablePostgres(t *testing.T) (testcontainers.Container, string) {
	t.Helper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())

	pg, err := tcpostgres.Run(t.Context(), "postgres:16-alpine",
		tcpostgres.WithDatabase("lanes"),
		tcpostgres.WithUsername("postgres"),
		tcpostgres.WithPassword("password"),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.PortBindings = network.PortMap{
				network.MustParsePort("5432/tcp"): []network.PortBinding{{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: fmt.Sprintf("%d", port)}},
			}
		}),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").WithOccurrence(2).WithStartupTimeout(60*time.Second),
			wait.ForListeningPort("5432/tcp"),
		),
	)
	test.SkipIfContainerUnavailable(t, err)
	require.NoError(t, err)

	t.Cleanup(func() { _ = pg.Terminate(context.Background()) })

	return pg, fmt.Sprintf("postgres://postgres:password@127.0.0.1:%d/lanes?sslmode=disable", port)
}

// A Postgres restart while a peer's subtree is stored, after its meta file and during its lane
// bitmaps file, fails the subtree; the next validation stores it with the file, and its lane rows
// read back from the file hold every member.
func TestStoreSubtreeFiles_ADatabaseRestartMidSubtreeFailsItUntilTheNextValidation(t *testing.T) {
	ctx := t.Context()

	pg, dsn := startRestartablePostgres(t)

	dbURL, err := url.Parse(dsn)
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)

	chainStore, err := blockchainsql.New(ulogger.TestLogger{}, dbURL, tSettings)
	require.NoError(t, err)

	scheduler := &restartingScheduler{store: chainStore, downFor: 3 * time.Second, metaScheduled: make(chan struct{}), restarted: make(chan struct{})}
	scheduler.restart = func() {
		stopTimeout := 10 * time.Second
		if err := pg.Stop(context.Background(), &stopTimeout); err != nil {
			t.Errorf("stopping postgres: %v", err)
		}

		go func() {
			defer close(scheduler.restarted)

			time.Sleep(scheduler.downFor)

			if err := pg.Start(context.Background()); err != nil {
				t.Errorf("restarting postgres: %v", err)
			}
		}()
	}

	storeURL, err := url.Parse("file://" + t.TempDir())
	require.NoError(t, err)

	subtreeStore, err := blobfile.New(ulogger.TestLogger{}, storeURL, bloboptions.WithBlobDeletionScheduler(scheduler))
	require.NoError(t, err)

	server := &Server{logger: ulogger.TestLogger{}, settings: tSettings, subtreeStore: subtreeStore, utxoStore: laneHeightUtxoStore(t, 100)}

	st, m := laneBitmapsSubtree(t)
	root := st.RootHash()
	dah := 100 + tSettings.GetSubtreeValidationBlockHeightRetention()

	bitmaps := &lane.SubtreeBitmaps{SubtreeHash: *root, Lanes: lane.LaneBitmaps{7: bitmapOfPositions(1, 2)}}

	writeFailed := laneMissingBitmaps(t, lane.MissingBitmapsWriteFailed)

	// the bitmaps write fails while the database is down, so the subtree is not stored
	err = server.storeSubtreeFiles(ctx, gocore.NewStat("test"), root, st, m, bitmaps, nil, nil)
	require.ErrorIs(t, err, errors.ErrStorageError)
	require.Equal(t, writeFailed+1, laneMissingBitmaps(t, lane.MissingBitmapsWriteFailed))

	exists, err := subtreeStore.Exists(ctx, root[:], fileformat.FileTypeSubtree)
	require.NoError(t, err)
	require.False(t, exists, "the subtree is not stored without its lane bitmaps file")

	select {
	case <-scheduler.restarted:
	case <-time.After(2 * time.Minute):
		t.Fatal("postgres was never restarted")
	}

	// A later validation, once the database is back, stores both. One that meets a connection
	// the restart broke fails as the first did, and is followed by another, as in service.
	for attempt := 1; ; attempt++ {
		if err = server.storeSubtreeFiles(ctx, gocore.NewStat("test"), root, st, m, bitmaps, nil, nil); err == nil || attempt == 5 {
			break
		}

		time.Sleep(time.Second)
	}

	require.NoError(t, err)

	for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtreeMeta, fileformat.FileTypeSubtreeLaneBitmaps, fileformat.FileTypeSubtree} {
		exists, err := subtreeStore.Exists(ctx, root[:], fileType)
		require.NoError(t, err)
		require.True(t, exists, "%s is stored", fileType)
	}

	pending, err := chainStore.GetPendingBlobDeletions(ctx, dah, 10)
	require.NoError(t, err)

	scheduled := map[string]uint32{}
	for _, d := range pending {
		scheduled[d.FileType] = d.DeleteAtHeight
	}

	require.Equal(t, dah, scheduled[string(fileformat.FileTypeSubtreeLaneBitmaps)], "the file's deletion is scheduled with the subtree's")
	require.Equal(t, dah, scheduled[string(fileformat.FileTypeSubtree)])

	data, err := subtreeStore.Get(ctx, root[:], fileformat.FileTypeSubtreeLaneBitmaps)
	require.NoError(t, err)

	decoded, err := lane.DecodeSubtreeBitmaps(data)
	require.NoError(t, err)

	rows, err := lane.BuildBlockRows([]lane.LaneBitmaps{decoded.Lanes})
	require.NoError(t, err)
	require.Equal(t, uint64(2), rows.Members, "the rows hold both members")
}

// At shadow ValidateSubtreeInternal puts each member's own lane position, from the txmeta cache,
// into the subtree's lane bitmaps, in any order, and leaves out and counts a member whose position
// is unknown, here one read from a store that keeps no positions. At off it writes no lane bitmaps.
func TestValidateSubtreeInternal_BuildsLaneBitmapsAtShadow(t *testing.T) {
	cases := []struct {
		name string
		mode settings.LaneMigration
		// positions are the cached members' positions; a member not listed is read from the store.
		positions map[*bt.Tx]uint64
		want      map[uint8][]uint64
		// holes is the rows' holes per lane.
		holes        map[uint8]uint64
		unpositioned float64
		// wantFile is the lane positions file, nil for none.
		wantFile []uint64
	}{
		{name: "off", mode: settings.LaneMigrationOff, positions: map[*bt.Tx]uint64{tx1: lane.Pack(7, 10), tx2: lane.Pack(7, 12), tx3: lane.Pack(3, 1)}},
		{name: "shadow", mode: settings.LaneMigrationShadow, positions: map[*bt.Tx]uint64{tx1: lane.Pack(7, 10), tx2: lane.Pack(7, 12), tx3: lane.Pack(3, 1)},
			want: map[uint8][]uint64{7: {10, 12}, 3: {1}}, holes: map[uint8]uint64{3: 0, 7: 1}, unpositioned: 1},
		{name: "shadow, positions that interleave lanes and run backwards", mode: settings.LaneMigrationShadow,
			positions: map[*bt.Tx]uint64{tx1: lane.Pack(9, 40), tx2: lane.Pack(3, 20), tx3: lane.Pack(7, 12), tx4: lane.Pack(9, 37)},
			want:      map[uint8][]uint64{9: {37, 40}, 3: {20}, 7: {12}}, holes: map[uint8]uint64{3: 0, 7: 0, 9: 2}},
		{name: "lanes", mode: settings.LaneMigrationLanes,
			positions: map[*bt.Tx]uint64{tx1: lane.Pack(9, 40), tx2: lane.Pack(3, 20), tx3: lane.Pack(7, 12), tx4: lane.Pack(9, 37)},
			want:      map[uint8][]uint64{9: {37, 40}, 3: {20}, 7: {12}}, holes: map[uint8]uint64{3: 0, 7: 0, 9: 2},
			wantFile: []uint64{0, lane.Pack(9, 40), lane.Pack(3, 20), lane.Pack(7, 12), lane.Pack(9, 37)}},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			InitPrometheusMetrics()

			utxoStore, validatorClient, txStore, subtreeStore, blockchainClient, deferFunc := setup(t)
			defer deferFunc()

			for _, tx := range []*bt.Tx{tx1, tx2, tx3, tx4} {
				_, _, err := utxoStore.SpendAndCreate(context.Background(), tx, 0, utxo.WithCreateOnly())
				require.NoError(t, err)
			}

			tSettings := test.CreateBaseTestSettings(t)
			tSettings.SubtreeValidation.TxMetaCacheEnabled = true
			tSettings.UtxoStore.LaneMigration = c.mode

			nilConsumer := &kafka.KafkaConsumerGroup{}

			server, err := New(context.Background(), ulogger.TestLogger{}, tSettings, subtreeStore, txStore, utxoStore, validatorClient, blockchainClient, nilConsumer, nilConsumer, nil, nil)
			require.NoError(t, err)

			cache, ok := server.utxoStore.(*txmetacache.TxMetaCache)
			require.True(t, ok)

			for tx, position := range c.positions {
				inpoints, err := subtreepkg.NewTxInpointsFromTx(tx)
				require.NoError(t, err)

				md := &meta.Data{Fee: 1, SizeInBytes: 1, TxInpoints: inpoints, LanePosition: position}

				// At lanes an entry also holds its parents' positions.
				if c.mode == settings.LaneMigrationLanes {
					for range inpoints.ParentTxHashes {
						md.ParentLanePositions = append(md.ParentLanePositions, lane.Pack(1, 1))
					}
				}

				require.NoError(t, cache.SetCache(tx.TxIDChainHash(), md))
			}

			// A block's first subtree: the coinbase placeholder, which has no position yet and is
			// neither in the bitmaps nor counted, then the four transactions.
			st, err := subtreepkg.NewTreeByLeafCount(8)
			require.NoError(t, err)
			require.NoError(t, st.AddCoinbaseNode())

			for _, h := range []*chainhash.Hash{hash1, hash2, hash3, hash4} {
				require.NoError(t, st.AddNode(*h, 1, 0))
			}

			unpositioned := laneTxsWithoutPosition(t)

			_, err = server.ValidateSubtreeInternal(context.Background(), ValidateSubtree{
				SubtreeHash: *st.RootHash(),
				BaseURL:     "http://localhost:8000",
				TxHashes:    []chainhash.Hash{*subtreepkg.CoinbasePlaceholderHash, *hash1, *hash2, *hash3, *hash4},
				FromBlock:   true,
			}, chaincfg.GenesisActivationHeight, nil, nil)
			require.NoError(t, err)

			positionsData, err := subtreeStore.Get(context.Background(), st.RootHash()[:], fileformat.FileTypeSubtreeLanePositions)
			if c.wantFile == nil {
				require.ErrorIs(t, err, errors.ErrNotFound, "no positions file below lanes")
			} else {
				require.NoError(t, err)

				positions, err := lane.SubtreeOwnPositionsFor(positionsData, st)
				require.NoError(t, err)
				require.Equal(t, c.wantFile, positions, "the members' positions in node order")
			}

			data, err := subtreeStore.Get(context.Background(), st.RootHash()[:], fileformat.FileTypeSubtreeLaneBitmaps)

			if c.mode == settings.LaneMigrationOff {
				require.ErrorIs(t, err, errors.ErrNotFound, "nothing is written at off")
				require.Equal(t, unpositioned, laneTxsWithoutPosition(t), "nothing is counted at off")

				return
			}

			require.NoError(t, err)

			got, err := lane.DecodeSubtreeBitmaps(data)
			require.NoError(t, err)
			require.Equal(t, *st.RootHash(), got.SubtreeHash, "the file names its own subtree")

			lanes := map[uint8][]uint64{}
			for l, bm := range got.Lanes {
				lanes[l] = bm.ToArray()
			}

			require.Equal(t, c.want, lanes)
			require.Equal(t, unpositioned+c.unpositioned, laneTxsWithoutPosition(t))

			rows, err := lane.BuildBlockRows([]lane.LaneBitmaps{got.Lanes})
			require.NoError(t, err)

			holes := map[uint8]uint64{}
			for _, s := range rows.Lanes {
				for _, h := range s.Holes {
					holes[s.Lane] += h
				}
			}

			require.Equal(t, c.holes, holes, "the rows count the holes between the members")
		})
	}
}

// A transaction whose own position is known but one of whose parents has none, as on mainnet for a
// spend of an output created before lane positions were on, reaches the cache through an
// own-position txmeta entry and lands in the subtree's lane bitmaps. Through a plain ADD entry,
// which the validator sent for it before WireActionADDOwn, the cache has no position, so the
// subtree's bitmaps leave it out and count it, and its block's rows come up short.
func TestValidateSubtreeInternal_AnOwnPositionEntryReachesTheLaneBitmaps(t *testing.T) {
	for _, tc := range []struct {
		name   string
		action byte
		want   []uint64
	}{
		{name: "own-position entry", action: txmetacache.WireActionADDOwn, want: []uint64{10, 14}},
		{name: "plain entry", action: txmetacache.WireActionADD, want: []uint64{10}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			InitPrometheusMetrics()

			utxoStore, validatorClient, txStore, subtreeStore, blockchainClient, deferFunc := setup(t)
			defer deferFunc()

			for _, tx := range []*bt.Tx{tx1, tx2} {
				_, _, err := utxoStore.SpendAndCreate(context.Background(), tx, 0, utxo.WithCreateOnly())
				require.NoError(t, err)
			}

			tSettings := test.CreateBaseTestSettings(t)
			tSettings.SubtreeValidation.TxMetaCacheEnabled = true
			tSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow

			nilConsumer := &kafka.KafkaConsumerGroup{}

			server, err := New(context.Background(), ulogger.TestLogger{}, tSettings, subtreeStore, txStore, utxoStore, validatorClient, blockchainClient, nilConsumer, nilConsumer, nil, nil)
			require.NoError(t, err)

			// tx1 arrives in the lane encoding, tx2 in the entry under test, both as the validator
			// sends them.
			first, err := subtreepkg.NewTxInpointsFromTx(tx1)
			require.NoError(t, err)

			laneContent, err := (&meta.Data{Fee: 1, SizeInBytes: 1, TxInpoints: first, LanePosition: lane.Pack(8, 10)}).LaneMetaBytesInto(nil, []uint64{lane.Pack(8, 1)})
			require.NoError(t, err)

			second, err := subtreepkg.NewTxInpointsFromTx(tx2)
			require.NoError(t, err)

			d := &meta.Data{Fee: 1, SizeInBytes: 1, TxInpoints: second, LanePosition: lane.Pack(8, 14)}

			content, err := d.CacheBytes()
			require.NoError(t, err)

			if tc.action == txmetacache.WireActionADD {
				content, err = d.MetaBytes()
				require.NoError(t, err)
			}

			require.NoError(t, server.txmetaHandler(context.Background(), txmetaMessage(false,
				txmetaEntry{hash: *hash1, action: txmetacache.WireActionADDLane, content: laneContent},
				txmetaEntry{hash: *hash2, action: tc.action, content: content},
			)))

			st, err := subtreepkg.NewTreeByLeafCount(4)
			require.NoError(t, err)

			for _, h := range []*chainhash.Hash{hash1, hash2} {
				require.NoError(t, st.AddNode(*h, 1, 0))
			}

			unpositioned := laneTxsWithoutPosition(t)

			_, err = server.ValidateSubtreeInternal(context.Background(), ValidateSubtree{
				SubtreeHash: *st.RootHash(),
				BaseURL:     "http://localhost:8000",
				TxHashes:    []chainhash.Hash{*hash1, *hash2},
				FromBlock:   true,
			}, chaincfg.GenesisActivationHeight, nil, nil)
			require.NoError(t, err)

			data, err := subtreeStore.Get(context.Background(), st.RootHash()[:], fileformat.FileTypeSubtreeLaneBitmaps)
			require.NoError(t, err)

			got, err := lane.DecodeSubtreeBitmaps(data)
			require.NoError(t, err)
			require.Equal(t, tc.want, got.Lanes[8].ToArray())
			require.Equal(t, unpositioned+float64(2-len(tc.want)), laneTxsWithoutPosition(t))
		})
	}
}

func bitmapOfPositions(positions ...uint64) *roaring64.Bitmap {
	bm := roaring64.New()
	bm.AddMany(positions)

	return bm
}

// laneTxsWithoutPosition reads the transactions this service has left out of lane bitmaps.
func laneTxsWithoutPosition(t *testing.T) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, f := range families {
		if f.GetName() != "teranode_lane_txs_without_position_total" {
			continue
		}

		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "service" && l.GetValue() == laneBitmapsService {
					return m.GetCounter().GetValue()
				}
			}
		}
	}

	return 0
}

// noParents gives each of positions' nodes no parents, nil for nil.
func noParents(positions []uint64) [][]uint64 {
	if positions == nil {
		return nil
	}

	return make([][]uint64, len(positions))
}

// parentLaneStore records the metadata reads made of its store, and answers a batched read with
// stub's metadata for the transactions it holds.
type parentLaneStore struct {
	utxo.Store

	stub map[chainhash.Hash]*meta.Data

	mu    sync.Mutex
	reads []string
}

func (s *parentLaneStore) record(call string, f []fields.FieldName) {
	names := make([]string, 0, len(f))

	for _, name := range f {
		if name == fields.LanePosition || name == fields.ParentLanePositions {
			names = append(names, string(name))
		}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.reads = append(s.reads, call+"("+strings.Join(names, ",")+")")
}

func (s *parentLaneStore) Get(ctx context.Context, hash *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	s.record("Get", f)

	return s.Store.Get(ctx, hash, f...)
}

func (s *parentLaneStore) GetMeta(ctx context.Context, hash *chainhash.Hash, md *meta.Data) error {
	s.record("GetMeta", nil)

	return s.Store.GetMeta(ctx, hash, md)
}

func (s *parentLaneStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, f ...fields.FieldName) error {
	s.record("BatchDecorate", f)

	if err := s.Store.BatchDecorate(ctx, items, f...); err != nil {
		return err
	}

	for _, item := range items {
		if md, ok := s.stub[item.Hash]; ok {
			item.Data, item.Err = md, nil
		}
	}

	return nil
}

func (s *parentLaneStore) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()

	reads := s.reads
	s.reads = nil

	return reads
}

// parentPositionValidator validates as its validator does and gives the answer the positions a
// validator at lanes gives, its own and its parents', for the transactions it holds.
type parentPositionValidator struct {
	validator.Interface

	sql     *utxosql.Store
	own     map[chainhash.Hash]uint64
	parents map[chainhash.Hash][]uint64
}

func (p *parentPositionValidator) ValidateWithOptions(ctx context.Context, tx *bt.Tx, height uint32, opts *validator.Options) (*meta.Data, error) {
	md, err := p.Interface.ValidateWithOptions(ctx, tx, height, opts)
	if md != nil {
		md.LanePosition = p.own[*tx.TxIDChainHash()]
		md.ParentLanePositions = p.parents[*tx.TxIDChainHash()]

		// The record the validator created holds its own position.
		if _, updateErr := p.sql.RawDB().ExecContext(ctx, "UPDATE transactions SET lane_position = $1 WHERE hash = $2",
			lane.ToSigned(md.LanePosition), tx.TxIDChainHash()[:]); updateErr != nil {
			return nil, updateErr
		}
	}

	return md, err
}

// The places a transaction's metadata can come from when subtree validation builds a subtree.
const (
	fromCache     = "cache"
	fromStore     = "store"
	fromValidator = "validator"
)

// parentLaneFixture is a subtree of a coinbase placeholder and three transactions, at lanes: a
// spends one outside parent, b two (one of them twice) and c spends a, which is in the subtree.
type parentLaneFixture struct {
	server  *Server
	store   *parentLaneStore
	sql     *utxosql.Store
	cache   *txmetacache.TxMetaCache
	blobs   blob.Store
	outside []*bt.Tx
	txs     []*bt.Tx
	st      *subtreepkg.Subtree
	own     []uint64
	parents [][]uint64
	answers *parentPositionValidator
}

func spendingTx(t *testing.T, outputs int, from ...*bt.UTXO) *bt.Tx {
	t.Helper()

	script, err := bscript.NewFromHexString("76a914000000000000000000000000000000000000000088ac")
	require.NoError(t, err)

	tx := bt.NewTx()

	for _, u := range from {
		u.LockingScript = script
		u.Satoshis = 10_000

		require.NoError(t, tx.FromUTXOs(u))
	}

	for _, input := range tx.Inputs {
		input.UnlockingScript = &bscript.Script{0x51}
	}

	for range outputs {
		tx.AddOutput(&bt.Output{Satoshis: 1_000, LockingScript: script})
	}

	return tx
}

func output(tx *bt.Tx, vout uint32) *bt.UTXO {
	return &bt.UTXO{TxIDHash: tx.TxIDChainHash(), Vout: vout}
}

func newParentLaneFixture(t *testing.T, batched bool, mode ...settings.LaneMigration) *parentLaneFixture {
	t.Helper()

	InitPrometheusMetrics()

	utxoStore, validatorClient, txStore, subtreeStore, blockchainClient, deferFunc := setup(t)
	t.Cleanup(deferFunc)

	sqlStore, ok := utxoStore.(*utxosql.Store)
	require.True(t, ok)

	f := &parentLaneFixture{store: &parentLaneStore{Store: utxoStore}, sql: sqlStore, blobs: subtreeStore}

	for i := range 3 {
		funding := chainhash.HashH([]byte{byte(i)})
		f.outside = append(f.outside, spendingTx(t, 2, &bt.UTXO{TxIDHash: &funding}))
	}

	a := spendingTx(t, 1, output(f.outside[0], 0))
	b := spendingTx(t, 1, output(f.outside[1], 0), output(f.outside[2], 0), output(f.outside[1], 1))
	f.txs = []*bt.Tx{a, b, spendingTx(t, 1, output(a, 0))}

	f.own = []uint64{lane.None, lane.Pack(9, 40), lane.Pack(3, 20), lane.Pack(7, 12)}
	outside := []uint64{lane.Pack(1, 5), lane.Pack(2, 6), lane.Pack(2, 7)}
	f.parents = [][]uint64{nil, {outside[0]}, {outside[1], outside[2]}, {f.own[1]}}

	f.answers = &parentPositionValidator{Interface: validatorClient, sql: sqlStore, own: map[chainhash.Hash]uint64{}, parents: map[chainhash.Hash][]uint64{}}

	for i, tx := range f.outside {
		f.create(t, tx)
		f.setOwn(t, tx, outside[i])
	}

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.SubtreeValidation.TxMetaCacheEnabled = true
	tSettings.SubtreeValidation.BatchMissingTransactions = batched
	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationLanes
	if len(mode) > 0 {
		tSettings.UtxoStore.LaneMigration = mode[0]
	}

	nilConsumer := &kafka.KafkaConsumerGroup{}

	server, err := New(context.Background(), ulogger.TestLogger{}, tSettings, subtreeStore, txStore, f.store, f.answers, blockchainClient, nilConsumer, nilConsumer, nil, nil)
	require.NoError(t, err)

	f.server = server
	f.cache, ok = server.utxoStore.(*txmetacache.TxMetaCache)
	require.True(t, ok)

	f.st, err = subtreepkg.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, f.st.AddCoinbaseNode())

	for _, tx := range f.txs {
		require.NoError(t, f.st.AddNode(*tx.TxIDChainHash(), 1, 0))
	}

	data := subtreepkg.NewSubtreeData(f.st)
	for i, tx := range f.txs {
		require.NoError(t, data.AddTx(tx, i+1))
	}

	dataBytes, err := data.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(context.Background(), f.st.RootHash()[:], fileformat.FileTypeSubtreeData, dataBytes))

	return f
}

func (f *parentLaneFixture) create(t *testing.T, tx *bt.Tx, opts ...utxo.CreateOption) {
	t.Helper()

	_, _, err := f.sql.SpendAndCreate(context.Background(), tx, 0, append(opts, utxo.WithCreateOnly())...)
	require.NoError(t, err)
}

func (f *parentLaneFixture) set(t *testing.T, column string, tx *bt.Tx, value any) {
	t.Helper()

	res, err := f.sql.RawDB().ExecContext(context.Background(),
		"UPDATE transactions SET "+column+" = $1 WHERE hash = $2", value, tx.TxIDChainHash()[:])
	require.NoError(t, err)

	n, err := res.RowsAffected()
	require.NoError(t, err)
	require.EqualValues(t, 1, n)
}

func (f *parentLaneFixture) setOwn(t *testing.T, tx *bt.Tx, position uint64) {
	t.Helper()

	f.set(t, "lane_position", tx, lane.ToSigned(position))
}

// setCopy writes a record's copy of its parents' positions: no create of the SQL store does.
func (f *parentLaneFixture) setCopy(t *testing.T, tx *bt.Tx, positions []uint64) {
	t.Helper()

	f.set(t, "parent_lane_positions", tx, lane.AppendPositions(nil, positions))
}

// give puts transaction i where validation will find it.
func (f *parentLaneFixture) give(t *testing.T, i int, source string, opts ...utxo.CreateOption) {
	t.Helper()

	tx, own, parents := f.txs[i], f.own[i+1], f.parents[i+1]

	switch source {
	case fromCache:
		inpoints, err := subtreepkg.NewTxInpointsFromTx(tx)
		require.NoError(t, err)
		require.NoError(t, f.cache.SetCache(tx.TxIDChainHash(), &meta.Data{Fee: 1, SizeInBytes: 1, TxInpoints: inpoints, LanePosition: own, ParentLanePositions: parents}))
	case fromStore:
		f.create(t, tx, opts...)
		f.setOwn(t, tx, own)
		f.setCopy(t, tx, parents)
	case fromValidator:
		f.answers.own[*tx.TxIDChainHash()] = own
		f.answers.parents[*tx.TxIDChainHash()] = parents
	}
}

func (f *parentLaneFixture) validate() error {
	hashes := make([]chainhash.Hash, 1, 1+len(f.txs))
	hashes[0] = *subtreepkg.CoinbasePlaceholderHash

	for _, tx := range f.txs {
		hashes = append(hashes, *tx.TxIDChainHash())
	}

	_, err := f.server.ValidateSubtreeInternal(context.Background(), ValidateSubtree{
		SubtreeHash: *f.st.RootHash(),
		BaseURL:     "http://localhost:8000",
		TxHashes:    hashes,
		FromBlock:   true,
	}, chaincfg.GenesisActivationHeight, nil, nil,
		validator.WithSkipPolicyChecks(true), validator.WithCandidateParentMedianTime(uint32(time.Now().Unix())))

	return err
}

// requireNoFiles checks that neither the subtree nor its positions file is stored.
func (f *parentLaneFixture) requireNoFiles(t *testing.T) {
	t.Helper()

	for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeLanePositions} {
		exists, err := f.blobs.Exists(context.Background(), f.st.RootHash()[:], fileType)
		require.NoError(t, err)
		require.False(t, exists, "%s is not stored", fileType)
	}
}

func (f *parentLaneFixture) requireFile(t *testing.T) {
	t.Helper()

	data, err := f.blobs.Get(context.Background(), f.st.RootHash()[:], fileformat.FileTypeSubtreeLanePositions)
	require.NoError(t, err)

	own, err := lane.SubtreeOwnPositionsFor(data, f.st)
	require.NoError(t, err)
	require.Equal(t, f.own, own, "each node's own position, in node order")

	parents, err := lane.ReadSubtreeParentPositions(bytes.NewReader(data), f.st, func(node int) int { return len(f.parents[node]) })
	require.NoError(t, err)

	for node := range f.parents {
		require.Equal(t, f.parents[node], parents.Of(node), "node %d's parents' positions", node)
	}
}

// At lanes the subtree's positions file holds each node's parents' positions wherever the node's
// metadata came from, with no read of the store beyond the ones that find the metadata.
func TestValidateSubtreeInternal_WritesParentLanePositions(t *testing.T) {
	decorate := "BatchDecorate(" + string(fields.LanePosition) + "," + string(fields.ParentLanePositions) + ")"

	for _, tc := range []struct {
		name    string
		sources [3]string
		batched bool
		reads   []string
	}{
		{name: "from the cache", sources: [3]string{fromCache, fromCache, fromCache}, batched: true},
		{name: "from a batched store read", sources: [3]string{fromStore, fromStore, fromStore}, batched: true, reads: []string{decorate}},
		{name: "from one-by-one store reads", sources: [3]string{fromStore, fromStore, fromStore}, reads: []string{decorate, decorate, decorate}},
		{name: "from the validator's answer", sources: [3]string{fromValidator, fromValidator, fromValidator}, batched: true, reads: []string{decorate}},
		{name: "a mix", sources: [3]string{fromCache, fromStore, fromValidator}, batched: true, reads: []string{decorate}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newParentLaneFixture(t, tc.batched)

			for i, source := range tc.sources {
				f.give(t, i, source)
			}

			f.store.take()
			require.NoError(t, f.validate())
			require.Equal(t, tc.reads, f.store.take())
			f.requireFile(t)
		})
	}

	// Below lanes the same reads name no parents' positions, and there is no file.
	lanePosition := "BatchDecorate(" + string(fields.LanePosition) + ")"

	for _, tc := range []struct {
		name    string
		mode    settings.LaneMigration
		batched bool
		reads   []string
	}{
		{"shadow, batched", settings.LaneMigrationShadow, true, []string{lanePosition}},
		{"shadow, one by one", settings.LaneMigrationShadow, false, []string{lanePosition, lanePosition, lanePosition}},
		{"off, batched", settings.LaneMigrationOff, true, []string{"BatchDecorate()"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newParentLaneFixture(t, tc.batched, tc.mode)

			for i := range f.txs {
				f.give(t, i, fromStore)
			}

			f.store.take()
			require.NoError(t, f.validate())
			require.Equal(t, tc.reads, f.store.take())

			exists, err := f.blobs.Exists(context.Background(), f.st.RootHash()[:], fileformat.FileTypeSubtreeLanePositions)
			require.NoError(t, err)
			require.False(t, exists)
		})
	}
}

// A node without a valid position for each parent stops the subtree from being stored, with an
// error that is retried and not the peer's, and the next validation stores it once they are there.
func TestValidateSubtreeInternal_AMissingParentLanePositionStoresNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		// bad is b's copy, nil for none; b has two parents.
		bad []uint64
	}{
		{name: "no copy"},
		{name: "a copy one short", bad: []uint64{lane.Pack(2, 6)}},
		{name: "a copy with a zero", bad: []uint64{lane.Pack(2, 6), lane.None}},
	} {
		for _, source := range []string{fromStore, fromValidator} {
			t.Run(source+", "+tc.name, func(t *testing.T) {
				f := newParentLaneFixture(t, true)
				good := f.parents[2]

				// From the validator the record does not exist, so it is validated again; from the
				// store it does, and the copy is what changes.
				f.give(t, 0, source)
				f.give(t, 1, source)
				f.give(t, 2, source)

				if source == fromStore {
					f.set(t, "parent_lane_positions", f.txs[1], lane.AppendPositions(nil, tc.bad))
				} else {
					f.answers.parents[*f.txs[1].TxIDChainHash()] = tc.bad
				}

				refused := lane.StrictRefusals("subtreevalidation", lane.StrictStoreRead, lane.StrictReasonParentMissing)

				err := f.validate()
				require.ErrorIs(t, err, errors.ErrProcessing)
				require.False(t, errors.Is(err, errors.ErrSubtreeInvalid))
				require.False(t, errors.Is(err, errors.ErrTxInvalid))
				f.requireNoFiles(t)
				require.Greater(t, lane.StrictRefusals("subtreevalidation", lane.StrictStoreRead, lane.StrictReasonParentMissing), refused)

				// The validator's create left the records, with no copy.
				if source == fromValidator {
					f.setCopy(t, f.txs[0], f.parents[1])
					f.setCopy(t, f.txs[2], f.parents[3])
				}

				f.setCopy(t, f.txs[1], good)

				require.NoError(t, f.validate())
				f.requireFile(t)
			})
		}
	}
}

// A transaction with more parents than one Aerospike record bin holds is read whole in the same
// batched read as any other, and refused like any other when the read gives no list.
func TestValidateSubtreeInternal_ATransactionWithVeryManyParents(t *testing.T) {
	const count = 200_000

	hashes := make([]chainhash.Hash, count)
	positions := make([]uint64, count)

	for i := range count {
		hashes[i] = chainhash.HashH([]byte{byte(i), byte(i >> 8), byte(i >> 16)})
		positions[i] = lane.Pack(2, uint64(i+1))
	}

	for _, tc := range []struct {
		name    string
		copy    []uint64
		wantErr bool
	}{
		{name: "the whole list", copy: positions},
		{name: "no list", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newParentLaneFixture(t, true)

			for i := range f.txs {
				f.give(t, i, fromStore)
			}

			// one output of each parent, in the packed form: a count and then the vouts
			vouts := make([]uint32, 2*count)
			for i := range count {
				vouts[2*i] = 1
			}

			inpoints := subtreepkg.NewTxInpointsFromPacked(hashes, vouts)

			f.store.stub = map[chainhash.Hash]*meta.Data{
				*f.txs[1].TxIDChainHash(): {Fee: 1, SizeInBytes: 1, TxInpoints: inpoints, LanePosition: f.own[2], ParentLanePositions: tc.copy},
			}
			f.parents[2] = tc.copy
			f.store.take()

			err := f.validate()
			require.Equal(t, []string{
				"BatchDecorate(" + string(fields.LanePosition) + "," + string(fields.ParentLanePositions) + ")",
			}, f.store.take())

			if tc.wantErr {
				require.ErrorIs(t, err, errors.ErrProcessing)
				f.requireNoFiles(t)

				return
			}

			require.NoError(t, err)
			f.requireFile(t)
		})
	}
}

// A conflicting transaction's copy can be out of date, its parent deleted and created again since:
// the block path takes the positions the parents' records hold now, and keeps the copy's for a
// parent whose record gives none.
func TestValidateSubtreeInternal_AConflictingTxTakesItsParentsCurrentPositions(t *testing.T) {
	// b spends outside[1] and outside[2].
	for _, tc := range []struct {
		name string
		// stale is b's copy, given its parents' current positions.
		stale func(current []uint64) []uint64
		// unpositioned says outside[1]'s record has no position.
		unpositioned bool
		wantErr      bool
	}{
		{name: "a parent created again", stale: func(current []uint64) []uint64 { return []uint64{lane.Pack(2, 99), current[1]} }},
		{name: "no copy", stale: func([]uint64) []uint64 { return nil }},
		{name: "a parent without a position, held by the copy", stale: func(current []uint64) []uint64 { return current }, unpositioned: true},
		{name: "a parent without a position and no copy", stale: func([]uint64) []uint64 { return nil }, unpositioned: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newParentLaneFixture(t, true)

			f.give(t, 0, fromStore)
			f.give(t, 1, fromStore, utxo.WithConflicting(true))
			f.give(t, 2, fromStore)
			f.setCopy(t, f.txs[1], tc.stale(f.parents[2]))

			if tc.unpositioned {
				f.set(t, "lane_position", f.outside[1], nil)
			}

			err := f.validate()
			if tc.wantErr {
				require.ErrorIs(t, err, errors.ErrProcessing)
				f.requireNoFiles(t)

				return
			}

			require.NoError(t, err)
			f.requireFile(t)
		})
	}
}

// A parent read that lists another number of parents than the transaction's metadata, or none,
// leaves its positions as they are.
func TestTakeParentPositions(t *testing.T) {
	held := []uint64{lane.Pack(1, 1), lane.Pack(1, 2)}

	for _, tc := range []struct {
		name string
		read []uint64
		want []uint64
	}{
		{"no read, as below lanes", nil, held},
		{"a read for one parent too few", []uint64{lane.Pack(2, 1)}, held},
		{"a read with a gap", []uint64{lane.Pack(2, 1), lane.None}, []uint64{lane.Pack(2, 1), lane.Pack(1, 2)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			item := metaSliceItem{
				txInpoints:      subtreepkg.NewTxInpointsFromPacked([]chainhash.Hash{{1}, {2}}, []uint32{1, 0, 1, 0}),
				parentPositions: newParentPositions(slices.Clone(held)),
			}

			takeParentPositions(&item, tc.read)
			require.Equal(t, tc.want, item.parents())
		})
	}
}
