// Package deletesafety checks the rule every delete-at height must keep: a stored file's deletion
// is never due before its last reader is done. After a pruner pass it asserts that no file a
// waiting reader still needs is gone, and that no file on disk lacks a deletion row, so nothing
// leaves a file the pruner will never remove.
//
// The store is a real file blob store whose deletions are scheduled in a sqlitememory blockchain
// store, as the blockchain service schedules them. A pass is the pruner package's own worker when
// the caller sets one with SetPass; otherwise it is a stand-in that makes the worker's calls on the
// same rows: take the rows due, delete each file found, and count a missing file as one failed
// attempt, so a row is dropped on its maxRetries-th miss.
//
// Only tests import this package.
package deletesafety

import (
	"bytes"
	"context"
	"encoding/hex"
	"io"
	"io/fs"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobfile "github.com/bsv-blockchain/teranode/stores/blob/file"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// StoreType is the store type the harness's file store schedules its deletions under.
const StoreType = storetypes.SUBTREESTORE

// DefaultMaxRetries is the pruner's default pruner_blobDeletionMaxRetries.
const DefaultMaxRetries = 3

// Blob names one stored file.
type Blob struct {
	Key      []byte
	FileType fileformat.FileType
}

func (b Blob) String() string {
	return reverseHex(b.Key) + "." + b.FileType.String()
}

// Harness is a file blob store, its deletion rows and a pruner pass over them.
type Harness struct {
	// Store is the file store. A write to it runs the passes armed by PruneDuringNextWrite.
	Store blob.Store
	// Inner is the file store without the write hook, for a pruner that deletes from it.
	Inner blob.Store
	// Deletions holds the deletion rows.
	Deletions *blockchainsql.SQL
	// MaxRetries is how many passes a stand-in pass lets a missing file's row survive.
	MaxRetries int

	dir string
	t   testing.TB

	mu        sync.Mutex
	pass      func(height uint32)
	needed    []Blob
	permanent map[string]bool
	armed     *armedPasses
}

type armedPasses struct {
	fileType fileformat.FileType
	passes   int
	height   uint32
}

// New returns a harness over a new file store in a temporary directory.
func New(t testing.TB, logger ulogger.Logger, tSettings *settings.Settings) *Harness {
	t.Helper()

	sqlURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	deletions, err := blockchainsql.New(logger, sqlURL, tSettings)
	require.NoError(t, err)
	t.Cleanup(func() { _ = deletions.Close(context.Background()) })

	dir := t.TempDir()

	blobURL, err := url.Parse("file://" + dir)
	require.NoError(t, err)

	inner, err := blobfile.New(logger, blobURL, options.WithBlobDeletionScheduler(scheduler{deletions}), options.WithStoreType(StoreType))
	require.NoError(t, err)

	h := &Harness{Inner: inner, Deletions: deletions, MaxRetries: DefaultMaxRetries, dir: dir, t: t, permanent: map[string]bool{}}
	h.Store = &hookedStore{Store: inner, h: h}
	h.pass = h.standInPass

	return h
}

// SetPass replaces the stand-in pass, for a test that runs the pruner's own worker.
func (h *Harness) SetPass(pass func(height uint32)) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.pass = pass
}

// Need records files a waiting reader still needs.
func (h *Harness) Need(key []byte, fileTypes ...fileformat.FileType) {
	h.mu.Lock()
	defer h.mu.Unlock()

	for _, fileType := range fileTypes {
		h.needed = append(h.needed, Blob{Key: bytes.Clone(key), FileType: fileType})
	}
}

// Permanent records a file written with no delete-at height on purpose, which has no row.
func (h *Harness) Permanent(key []byte, fileType fileformat.FileType) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.permanent[Blob{Key: key, FileType: fileType}.String()] = true
}

// Prune runs one pass that deletes what is due at height.
func (h *Harness) Prune(height uint32) {
	h.mu.Lock()
	pass := h.pass
	h.mu.Unlock()

	pass(height)
}

// PruneDuringNextWrite runs passes passes at height inside the next write of fileType, after the
// store scheduled its deletion and before it publishes the file, as a pass running beside a slow
// write does.
func (h *Harness) PruneDuringNextWrite(fileType fileformat.FileType, passes int, height uint32) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.armed = &armedPasses{fileType: fileType, passes: passes, height: height}
}

// RequireSafe asserts the rule: every needed file is still there, and every file on disk has a
// deletion row unless it was recorded as permanent.
func (h *Harness) RequireSafe(t testing.TB) {
	t.Helper()

	ctx := context.Background()

	h.mu.Lock()
	needed := slices.Clone(h.needed)
	permanent := make(map[string]bool, len(h.permanent))

	for name := range h.permanent {
		permanent[name] = true
	}
	h.mu.Unlock()

	for _, b := range needed {
		exists, err := h.Inner.Exists(ctx, b.Key, b.FileType)
		require.NoError(t, err)
		require.Truef(t, exists, "pruner removed %s while a block still needs it", b)
	}

	rows, _, err := h.Deletions.ListScheduledBlobDeletions(ctx, &blockchainsql.ListFilters{Limit: 1_000_000})
	require.NoError(t, err)

	scheduled := make(map[string]bool, len(rows))
	for _, row := range rows {
		scheduled[Blob{Key: row.BlobKey, FileType: fileformat.FileType(row.FileType)}.String()] = true
	}

	for _, name := range h.filesOnDisk(t) {
		require.Truef(t, scheduled[name] || permanent[name], "%s is on disk with no deletion row", name)
	}
}

// filesOnDisk names every file in the store's directory as Blob.String does. A checksum sidecar is
// left out; an unfinished write's temp file keeps its own name, which no row can match.
func (h *Harness) filesOnDisk(t testing.TB) []string {
	t.Helper()

	var names []string

	require.NoError(t, filepath.WalkDir(h.dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}

		if entry.IsDir() || strings.HasSuffix(entry.Name(), ".sha256") {
			return nil
		}

		names = append(names, entry.Name())

		return nil
	}))

	return names
}

// standInPass makes the pruner worker's calls for one pass at height: each due row is tried once,
// a file found is deleted and its row completed, and a missing file or a failed delete uses one
// attempt.
func (h *Harness) standInPass(height uint32) {
	ctx := context.Background()

	// A pass can run inside a write on another goroutine, so it reports with Errorf.
	rows, err := h.Deletions.AcquireBlobDeletionBatch(ctx, height, 1_000_000, 300, nil)
	if err != nil {
		h.t.Errorf("stand-in pruner pass at height %d: acquire: %v", height, err)
		return
	}

	var completed, failed []int64

	for _, row := range rows {
		key, fileType := row.BlobKey, fileformat.FileType(row.FileType)

		exists, err := h.Inner.Exists(ctx, key, fileType)

		switch {
		case err != nil || !exists:
			failed = append(failed, row.ID)
		case h.Inner.Del(ctx, key, fileType) != nil:
			failed = append(failed, row.ID)
		default:
			completed = append(completed, row.ID)
		}
	}

	if _, _, err := h.Deletions.CompleteBlobDeletions(ctx, completed, failed, h.MaxRetries); err != nil {
		h.t.Errorf("stand-in pruner pass at height %d: complete: %v", height, err)
	}
}

// fire takes the passes armed for a write of fileType, if any, and runs them.
func (h *Harness) fire(fileType fileformat.FileType) {
	h.mu.Lock()
	armed := h.armed

	if armed == nil || armed.fileType != fileType {
		h.mu.Unlock()
		return
	}

	h.armed = nil
	h.mu.Unlock()

	for range armed.passes {
		h.Prune(armed.height)
	}
}

// hookedStore runs the armed passes once a write has started reading its body, which the file
// store does after it scheduled the deletion and before it publishes the file.
type hookedStore struct {
	blob.Store
	h *Harness
}

func (s *hookedStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	return s.SetFromReader(ctx, key, fileType, io.NopCloser(bytes.NewReader(value)), opts...)
}

func (s *hookedStore) SetFromReader(ctx context.Context, key []byte, fileType fileformat.FileType, reader io.ReadCloser, opts ...options.FileOption) error {
	return s.Store.SetFromReader(ctx, key, fileType, &hookedReader{ReadCloser: reader, fire: func() { s.h.fire(fileType) }}, opts...)
}

type hookedReader struct {
	io.ReadCloser
	fire  func()
	fired bool
}

func (r *hookedReader) Read(p []byte) (int, error) {
	if !r.fired {
		r.fired = true
		r.fire()
	}

	return r.ReadCloser.Read(p)
}

// scheduler schedules deletions in the SQL store as the blockchain service does, keeping a later
// deletion when asked to and extending without inserting.
type scheduler struct {
	store *blockchainsql.SQL
}

func (s scheduler) ScheduleBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType, dah uint32) (int64, bool, error) {
	id, err := s.store.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{BlobKey: key, FileType: fileType, StoreType: int32(storeType), DeleteAtHeight: dah})

	return id, err == nil, err
}

func (s scheduler) ScheduleBlobDeletionKeepingLater(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType, dah uint32) (int64, bool, error) {
	id, err := s.store.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{BlobKey: key, FileType: fileType, StoreType: int32(storeType), DeleteAtHeight: dah, KeepLater: true})

	return id, err == nil, err
}

func (s scheduler) CancelBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType) (bool, error) {
	return true, s.store.CancelBlobDeletion(ctx, key, fileType, int32(storeType))
}

func (s scheduler) ExtendBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType, dah uint32) (bool, error) {
	return s.store.ExtendBlobDeletion(ctx, key, fileType, int32(storeType), dah)
}

// reverseHex is a key as the file store names it: its bytes reversed, in hex.
func reverseHex(key []byte) string {
	reversed := bytes.Clone(key)
	for i, j := 0, len(reversed)-1; i < j; i, j = i+1, j-1 {
		reversed[i], reversed[j] = reversed[j], reversed[i]
	}

	return hex.EncodeToString(reversed)
}
