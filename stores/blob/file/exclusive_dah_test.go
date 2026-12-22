package file_test

import (
	"bytes"
	"context"
	"io"
	"net/url"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/stores/blob/file"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// sqlDeletionScheduler schedules blob deletions in a real blockchain store, whose upsert keeps
// the last delete-at-height written for a blob, as the blockchain service does.
type sqlDeletionScheduler struct {
	store *blockchainsql.SQL
}

func (s sqlDeletionScheduler) ScheduleBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType, dah uint32) (int64, bool, error) {
	id, err := s.store.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{BlobKey: key, FileType: fileType, StoreType: int32(storeType), DeleteAtHeight: dah})

	return id, err == nil, err
}

func (s sqlDeletionScheduler) CancelBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType) (bool, error) {
	return true, s.store.CancelBlobDeletion(ctx, key, fileType, int32(storeType))
}

func (s sqlDeletionScheduler) ScheduleBlobDeletionKeepingLater(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType, dah uint32) (int64, bool, error) {
	id, err := s.store.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{BlobKey: key, FileType: fileType, StoreType: int32(storeType), DeleteAtHeight: dah, KeepLater: true})

	return id, err == nil, err
}

func (s sqlDeletionScheduler) ExtendBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType, dah uint32) (bool, error) {
	return s.store.ExtendBlobDeletion(ctx, key, fileType, int32(storeType), dah)
}

func exclusiveDAHStores(t *testing.T) (*file.File, *blockchainsql.SQL) {
	t.Helper()

	sqlURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	bc, err := blockchainsql.New(ulogger.TestLogger{}, sqlURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, bc.Close(context.Background())) })

	blobURL, err := url.Parse("file://" + t.TempDir())
	require.NoError(t, err)

	f, err := file.New(ulogger.TestLogger{}, blobURL, options.WithBlobDeletionScheduler(sqlDeletionScheduler{store: bc}))
	require.NoError(t, err)

	return f, bc
}

func scheduledFor(t *testing.T, bc *blockchainsql.SQL, key []byte) []uint32 {
	t.Helper()

	all, _, err := bc.ListScheduledBlobDeletions(context.Background(), &blockchainsql.ListFilters{Limit: 100})
	require.NoError(t, err)

	var heights []uint32

	for _, d := range all {
		if bytes.Equal(d.BlobKey, key) {
			heights = append(heights, d.DeleteAtHeight)
		}
	}

	return heights
}

// The legacy subtree writer publishes each subtree file exclusively, and a second copy of a
// block deliberately loses that publish. The loser used to schedule its delete-at-height before
// the publish, and the scheduler's upsert is last-writer-wins, so a refused copy put a deletion
// back on a file the block persister had kept with SetDAH(0) (review of 2026-10-12). Only the
// writer whose publish succeeds now schedules one.
func TestAWriterThatLosesAnExclusivePublishSchedulesNoDeletion(t *testing.T) {
	ctx := context.Background()

	commit := func(f *file.File, key []byte, payload string, dah uint32) error {
		p, err := f.NewPendingFile(ctx, fileformat.FileTypeTesting)
		require.NoError(t, err)

		_, err = p.Write([]byte(payload))
		require.NoError(t, err)

		return p.Commit(ctx, key, options.WithDeleteAt(dah), options.WithExclusivePublish())
	}

	setFromReader := func(f *file.File, key []byte, payload string, dah uint32) error {
		return f.SetFromReader(ctx, key, fileformat.FileTypeTesting, io.NopCloser(bytes.NewReader([]byte(payload))), options.WithDeleteAt(dah), options.WithExclusivePublish())
	}

	for name, write := range map[string]func(*file.File, []byte, string, uint32) error{
		"pending file commit": commit,
		"set from reader":     setFromReader,
	} {
		t.Run(name, func(t *testing.T) {
			f, bc := exclusiveDAHStores(t)
			key := []byte("subtree-root-0000000000000000001")

			require.NoError(t, write(f, key, "first", 100))
			require.Equal(t, []uint32{100}, scheduledFor(t, bc, key), "the winner's deletion is scheduled")

			// The block persister keeps the file.
			require.NoError(t, f.SetDAH(ctx, key, fileformat.FileTypeTesting, 0))
			require.Empty(t, scheduledFor(t, bc, key))

			err := write(f, key, "second", 200)
			require.True(t, errors.Is(err, errors.ErrBlobAlreadyExists), "got %v", err)

			require.Empty(t, scheduledFor(t, bc, key), "the refused copy must not schedule a deletion over the kept file")

			got, err := f.Get(ctx, key, fileformat.FileTypeTesting)
			require.NoError(t, err)
			require.Equal(t, []byte("first"), got)
		})
	}
}

// A plain write, without an exclusive publish, still schedules its delete-at-height as before.
func TestAPlainWriteStillSchedulesItsDeletion(t *testing.T) {
	ctx := context.Background()
	f, bc := exclusiveDAHStores(t)
	key := []byte("plain-key-00000000000000000000001")

	require.NoError(t, f.Set(ctx, key, fileformat.FileTypeTesting, []byte("x"), options.WithDeleteAt(300)))
	require.Equal(t, []uint32{300}, scheduledFor(t, bc, key))

	subtreeKey := []byte("new-subtree-without-a-deletion-row")
	require.NoError(t, f.Set(ctx, subtreeKey, fileformat.FileTypeSubtree, []byte("x"),
		options.WithAllowOverwrite(true), options.WithDeleteAt(300)))
	require.Equal(t, []uint32{300}, scheduledFor(t, bc, subtreeKey))
}

// An extend-only SetDAH is how setMined keeps the subtree files of a block it failed to mark. It
// must only move a scheduled deletion later: a file the block persister made permanent with
// SetDAH(0) keeps no deletion, and a later height another writer set is kept.
func TestExtendOnlySetDAHNeverUndoesPermanent(t *testing.T) {
	for _, tt := range []struct {
		name      string
		permanent bool
		laterDAH  uint32
		extendTo  uint32
		want      []uint32
	}{
		{name: "a scheduled deletion is moved later", extendTo: 600, want: []uint32{600}},
		{name: "an extension to height 0 does not make the file permanent", extendTo: 0, want: []uint32{100}},
		{name: "a later deletion is kept", laterDAH: 900, extendTo: 600, want: []uint32{900}},
		{name: "a permanent file stays permanent", permanent: true, extendTo: 600},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			f, bc := exclusiveDAHStores(t)
			key := []byte("subtree-of-a-failed-block")

			require.NoError(t, f.Set(ctx, key, fileformat.FileTypeSubtree, []byte("subtree"), options.WithDeleteAt(100)))

			if tt.permanent {
				require.NoError(t, f.SetDAH(ctx, key, fileformat.FileTypeSubtree, 0))
			}

			if tt.laterDAH != 0 {
				require.NoError(t, f.SetDAH(ctx, key, fileformat.FileTypeSubtree, tt.laterDAH))
			}

			require.NoError(t, f.SetDAH(ctx, key, fileformat.FileTypeSubtree, tt.extendTo, options.WithExtendOnly()))
			require.Equal(t, tt.want, scheduledFor(t, bc, key))
		})
	}

	t.Run("a missing file is not found", func(t *testing.T) {
		f, _ := exclusiveDAHStores(t)

		err := f.SetDAH(context.Background(), []byte("gone"), fileformat.FileTypeSubtree, 600, options.WithExtendOnly())
		require.ErrorIs(t, err, errors.ErrNotFound)
	})
}

// A subtree write can resume after a failed setMined attempt or a queued block extends the same
// subtree's deletion. An overwrite or a rejected duplicate must keep the later deletion height.
func TestDelayedSubtreeOverwriteKeepsFailedBlockExtension(t *testing.T) {
	for _, tt := range []struct {
		name           string
		fileType       fileformat.FileType
		allowOverwrite bool
	}{
		{name: string(fileformat.FileTypeSubtree), fileType: fileformat.FileTypeSubtree, allowOverwrite: true},
		{name: string(fileformat.FileTypeSubtreeToCheck), fileType: fileformat.FileTypeSubtreeToCheck, allowOverwrite: true},
		{name: string(fileformat.FileTypeSubtreeData), fileType: fileformat.FileTypeSubtreeData, allowOverwrite: true},
		{name: string(fileformat.FileTypeSubtreeLaneBitmaps), fileType: fileformat.FileTypeSubtreeLaneBitmaps, allowOverwrite: true},
		{name: string(fileformat.FileTypeSubtreeLanePositions), fileType: fileformat.FileTypeSubtreeLanePositions, allowOverwrite: true},
		{name: string(fileformat.FileTypeSubtreeConflicting), fileType: fileformat.FileTypeSubtreeConflicting, allowOverwrite: true},
		{name: string(fileformat.FileTypeLaneProof), fileType: fileformat.FileTypeLaneProof, allowOverwrite: true},
		{name: "duplicate subtree to check without overwrite", fileType: fileformat.FileTypeSubtreeToCheck},
		{name: "duplicate subtree meta without overwrite", fileType: fileformat.FileTypeSubtreeMeta},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			f, bc := exclusiveDAHStores(t)
			key := []byte("subtree-of-a-delayed-quick-validation")

			// Quick validation decided the file was missing before legacy published it.
			exists, err := f.Exists(ctx, key, tt.fileType)
			require.NoError(t, err)
			require.False(t, exists)
			require.NoError(t, f.Set(ctx, key, tt.fileType, []byte("legacy"),
				options.WithDeleteAt(100), options.WithExclusivePublish()))
			require.NoError(t, f.SetDAH(ctx, key, tt.fileType, 500, options.WithExtendOnly()))
			if tt.allowOverwrite {
				require.NoError(t, f.Set(ctx, key, tt.fileType, []byte("quick"),
					options.WithAllowOverwrite(true), options.WithDeleteAt(100)))
			} else {
				err = f.Set(ctx, key, tt.fileType, []byte("quick"), options.WithDeleteAt(100))
				require.ErrorIs(t, err, errors.ErrBlobAlreadyExists)
			}

			require.Equal(t, []uint32{500}, scheduledFor(t, bc, key))
			got, err := f.Get(ctx, key, tt.fileType)
			require.NoError(t, err)
			if tt.allowOverwrite {
				require.Equal(t, []byte("quick"), got)
			} else {
				require.Equal(t, []byte("legacy"), got)
			}
		})
	}
}

// A subtree write that has scheduled its deletion before the block persister makes the file
// permanent, and publishes after, must not leave a deletion: the SetDAH(0) is the later decision.
// A write still before its schedule call can insert one after the promotion, as on main.
func TestSubtreeWriteSpanningPromotionLeavesFilePermanent(t *testing.T) {
	ctx := context.Background()
	f, bc := exclusiveDAHStores(t)
	key := []byte("subtree-promoted-during-a-write")

	body, feed := io.Pipe()
	done := make(chan error, 1)

	go func() {
		done <- f.SetFromReader(ctx, key, fileformat.FileTypeSubtree, body,
			options.WithAllowOverwrite(true), options.WithDeleteAt(100))
	}()

	// The delayed write is reading its body, so it is past its start.
	_, err := feed.Write([]byte("delayed"))
	require.NoError(t, err)

	// Another writer publishes the subtree, and the persister makes it permanent.
	require.NoError(t, f.Set(ctx, key, fileformat.FileTypeSubtree, []byte("winner"),
		options.WithDeleteAt(100), options.WithExclusivePublish()))
	require.NoError(t, f.SetDAH(ctx, key, fileformat.FileTypeSubtree, 0))

	require.NoError(t, feed.Close())

	require.NoError(t, <-done)
	require.Empty(t, scheduledFor(t, bc, key), "the permanent file keeps no deletion")
}
