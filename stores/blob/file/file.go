// Package file provides a filesystem-based implementation of the blob.Store interface.
// Package file implements a file-based blob storage backend for the blob.Store interface.
//
// The file-based blob store provides persistent storage of blobs on the local filesystem,
// with support for advanced features such as:
//   - Delete-At-Height (DAH) for automatic cleanup of expired blobs
//   - Optional checksumming for data integrity verification
//   - Streaming read/write operations for memory-efficient handling of large blobs
//   - Fallback to alternative storage locations (persistent subdirectory, longterm store)
//   - Concurrent access management via semaphores
//   - Optional header/footer support for blob metadata
//
// The implementation organizes blobs in a directory structure based on the first few bytes
// of the blob key, which helps distribute files across the filesystem and improves lookup
// performance. It also supports integration with a longterm storage backend for archival
// purposes.
//
// This store is designed for production use in blockchain applications where reliability,
// performance, and automatic cleanup of expired data are important requirements.
package file

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"hash"
	"io"
	"io/fs"
	"math"
	"math/big"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/pkg/urlutil"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/debugflags"
	"github.com/bsv-blockchain/teranode/util/fdlimit"
	"github.com/ordishs/gocore"
	"golang.org/x/sync/semaphore"
)

const checksumExtension = ".sha256"

// fsyncMode controls how aggressively the file store flushes data to stable storage
// during atomic publication. Set via the `fsyncMode` URL parameter.
//
//   - fsyncModeFull (default): fsync the temp file, then fsync the parent directory
//     after rename. Correct on ext4/xfs/btrfs even across a crash; required for the
//     atomic-publication guarantee on those filesystems.
//   - fsyncModeData: fsync the temp file only; skip the parent-directory fsync. Final
//     file content is durable but the directory entry of the freshly renamed name can
//     be lost across a crash on Linux. Useful on filesystems where directory fsync is
//     expensive or unsupported (notably NFS-backed paths) while still preserving the
//     content of already-published files.
//   - fsyncModeNone: skip both fsyncs. The rename remains atomic from the perspective
//     of concurrent readers, but neither the file content nor its directory entry is
//     guaranteed durable across a crash. Operators who choose this opt out of crash
//     safety in exchange for throughput; only appropriate when the host filesystem
//     provides its own durability guarantees or when the data is regenerable.
type fsyncMode uint8

const (
	fsyncModeFull fsyncMode = iota
	fsyncModeData
	fsyncModeNone
)

func parseFsyncMode(s string) (fsyncMode, error) {
	switch strings.ToLower(s) {
	case "", "full":
		return fsyncModeFull, nil
	case "data":
		return fsyncModeData, nil
	case "none":
		return fsyncModeNone, nil
	default:
		return fsyncModeFull, errors.NewConfigurationError("[File] invalid fsyncMode %q (must be full|data|none)", s)
	}
}

// parseChecksum interprets the `checksum` URL parameter. An absent parameter leaves
// checksumming enabled, so a store URL that does not mention it behaves exactly as it
// always has. A value that is neither boolean-true nor boolean-false is a configuration
// error rather than a silently ignored typo, mirroring parseFsyncMode.
//
// The truthy and falsy spellings are accepted broadly on purpose. Nothing read this
// parameter until it was implemented, so any value anywhere was inert; a store URL outside
// this repository carrying checksum=yes or checksum=on would otherwise turn a previously
// harmless string into a node that does not start.
func parseChecksum(s string) (bool, error) {
	switch strings.ToLower(s) {
	case "", "true", "1", "yes", "on", "enabled":
		return true, nil
	case "false", "0", "no", "off", "disabled":
		return false, nil
	default:
		return true, errors.NewConfigurationError("[File] invalid checksum %q (must be true|false, or one of 1|0|yes|no|on|off|enabled|disabled)", s)
	}
}

// onlyWriter hides any ReadFrom method on the wrapped writer. io.CopyBuffer discards the
// caller's buffer when dst implements io.ReaderFrom, and *os.File does; for the sources this
// store actually sees (a bytes.Reader or an io.Pipe, both behind an io.TeeReader) ReadFrom has
// no kernel fast path to offer and merely falls back to its own 32 KiB buffer. Hiding it keeps
// the configured buffer in force.
type onlyWriter struct{ io.Writer }

const copyBufferSize = 1 << 20 // 1 MiB

// copyBufPool keeps the copy buffers alive between blob writes. The pool is not an
// optimisation: at the blob write rates this store sustains, allocating a megabyte per
// write would trade copy time for garbage-collection time and lose.
//
// What it costs. One buffer is checked out per streaming write (copyWithPooledBuffer); Set
// checks out none, because an in-memory payload goes down the memReader arm of writeBody.
// Streaming writes are bounded by writeSemaphore, which is process-global across every file
// store instance and is sized at the applied write concurrency. Checked-out copy-buffer
// memory is therefore roughly the applied write concurrency times copyBufferSize: at the
// default write limit of 256 that is 256 MiB. That figure is the default-limit example, not
// a ceiling — the limit is configurable and validated only into [MinSemaphoreLimit,
// MaxSemaphoreLimit]. Retained memory is a different quantity: a sync.Pool is neither a cap
// nor a guaranteed floor, and buffers nobody is using are dropped by the collector. Before
// pooling, each concurrent write instead held a transient 32 KiB genericReadFrom buffer.
//
// The 1 MiB size matches the subtree path, whose own pooled reader is 1 MiB. Note that for
// the per-record writes the utxo-persister path issues, the pipe writer's own buffer bounds
// each PipeReader.Read, so most of a 1 MiB copy buffer goes unused on that path.
var copyBufPool = sync.Pool{
	New: func() any { b := make([]byte, copyBufferSize); return &b },
}

func copyWithPooledBuffer(dst *os.File, src io.Reader) (int64, error) {
	bufp := copyBufPool.Get().(*[]byte)
	defer copyBufPool.Put(bufp)

	return io.CopyBuffer(onlyWriter{dst}, src, *bufp)
}

// memReader carries an in-memory payload from Set into SetFromReader so the body can be
// hashed and written in one shot instead of running a chunked copy loop over it.
type memReader struct {
	*bytes.Reader
	buf []byte
}

func (memReader) Close() error { return nil }

// File implements the blob.Store interface using the local filesystem for storage.
// It provides a robust, persistent blob storage solution with features like automatic
// cleanup of expired blobs, data integrity verification, and efficient handling of
// large blobs through streaming operations.
//
// The File store organizes blobs in a directory structure based on the first few bytes
// of the blob key to distribute files across the filesystem and improve lookup performance.
// It supports concurrent access through semaphores and can integrate with a longterm
// storage backend for archival purposes.
//
// Configuration options include:
//   - Root directory path for blob storage
//   - Optional persistent subdirectory for important blobs
//   - Checksumming for data integrity verification
//   - Header/footer support for blob metadata
//   - Delete-At-Height (DAH) for automatic cleanup of expired blobs
//   - Integration with longterm storage backend
type File struct {
	// path is the base directory path where blob files are stored
	path string
	// logger provides structured logging for file operations and errors
	logger ulogger.Logger
	// options contains default options for blob operations
	options *options.Options
	// currentBlockHeight tracks the current blockchain height for DAH processing
	currentBlockHeight atomic.Uint32
	// persistSubDir is an optional subdirectory for organization within the base path
	persistSubDir string
	// longtermClient is an optional secondary storage backend for hybrid storage models
	longtermClient longtermStore
	// blobDeletionScheduler is used to schedule blob deletions via blockchain service
	blobDeletionScheduler options.BlobDeletionScheduler
	// storeType identifies which blob store this is
	storeType storetypes.BlobStoreType
	// fsyncMode controls fsync behaviour during atomic publication; see fsyncMode docs.
	fsyncMode fsyncMode
	// checksum controls whether a blob's payload is digested and published as a
	// "<filename>.sha256" sidecar. Set via the `checksum` URL parameter; default true.
	//
	// With it disabled the store neither hashes the payload nor publishes the sidecar, which
	// removes a full-payload SHA-256 and a second create/write/fsync/rename/dir-fsync cycle
	// from every write. Nothing in this repository reads a sidecar back, and no read path
	// verifies one, so disabling it is a write-cost decision rather than an integrity one.
	//
	// Switching the flag on an existing store directory has these semantics:
	//
	//   - true -> false, key rewritten: the sidecar left by the earlier write is removed
	//     best-effort as part of the new publication, so it cannot survive describing content
	//     that is gone.
	//   - true -> false, key not rewritten: the sidecar persists and still matches the content
	//     present.
	//   - false -> true: the sidecar is regenerated on the next write to that key only. Keys
	//     that are not rewritten have none; there is no backfill.
	//   - Del removes the sidecar either way, and treats an absent one as success.
	checksum bool
}

func (s *File) debugEnabled() bool {
	if !debugflags.FileEnabled() || s == nil || s.logger == nil {
		return false
	}

	return s.logger.LogLevel() <= int(gocore.DEBUG)
}

func (s *File) debugf(format string, args ...interface{}) {
	if !s.debugEnabled() {
		return
	}

	s.logger.Debugf(format, args...)
}

func formatKeyHex(key []byte) string {
	return util.ReverseAndHexEncodeSlice(key)
}

// longtermStore defines the interface for a secondary storage backend that can be used
// in conjunction with the file store for a hybrid storage model. This allows blobs to be
// retrieved from a secondary location if not found in the primary file storage, enabling
// tiered storage architectures with different retention policies and access patterns.
type longtermStore interface {
	// Get retrieves a blob from the longterm store
	Get(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) ([]byte, error)
	// GetIoReader provides streaming access to a blob in the longterm store
	GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error)
	// Exists checks if a blob exists in the longterm store
	Exists(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (bool, error)
}

// semaphoreReadCloser wraps an io.ReadCloser and releases the read semaphore when closed.
// This ensures the read permit is held for the entire duration of the read operation,
// not just during file open, making read behavior consistent with write behavior where
// the write permit is held for the entire streaming write operation.
type semaphoreReadCloser struct {
	io.ReadCloser
	once sync.Once
}

// Seek delegates to the wrapped reader when it implements io.Seeker. This is
// the case for the local-store path (*os.File) which is what openFileWithFallback
// returns from its primary success paths. Without this method the wrapper's
// static type is io.ReadCloser - so callers like the HTTP range-request handler
// that do dataReader.(io.Seeker) would fail the type assertion and report
// "Store does not support seeking" even though the underlying file is Seekable.
// Falls back to an error for non-seekable wrapped readers.
func (r *semaphoreReadCloser) Seek(offset int64, whence int) (int64, error) {
	if seeker, ok := r.ReadCloser.(io.Seeker); ok {
		return seeker.Seek(offset, whence)
	}
	return 0, errors.NewProcessingError("[File] underlying reader does not implement io.Seeker")
}

func (r *semaphoreReadCloser) Close() error {
	defer r.once.Do(releaseReadPermit)
	// Always release the semaphore permit exactly once, even if close fails.
	// The permit represents the right to have an open file, and once we attempt
	// to close (regardless of success), we're done with that file operation.
	// Using sync.Once ensures idempotent Close() calls don't double-release.
	return r.ReadCloser.Close()
}

// Semaphore configuration constants
const (
	defaultReadLimit  = 768 // 75% of original 1024 total
	defaultWriteLimit = 256 // 25% of original 1024 total
	MinSemaphoreLimit = 1
	MaxSemaphoreLimit = 256_000
)

// GLOBAL SEMAPHORE DESIGN - ULIMIT PROTECTION AND RACE CONDITION MITIGATION:
//
// These global semaphore variables control concurrency for ALL file store instances to
// protect against Linux ulimit (open file descriptor) exhaustion. Each file operation
// (os.Open, os.Create, os.Stat, etc.) consumes a file descriptor, and exceeding the
// system limit causes "too many open files" errors that can crash the node.
//
// This design choice has important implications:
//
// 1. ULIMIT PROTECTION:
//    The semaphores limit concurrent file operations to prevent exceeding the system's
//    open file descriptor limit (ulimit -n). Total capacity (readLimit + writeLimit)
//    should be well under the system limit to account for other file descriptors
//    (network sockets, log files, etc.). Default: 768 + 256 = 1024.
//    ALL file operations MUST be protected by semaphores, including those in background
//    cleanup goroutines, to ensure ulimit protection is comprehensive.
//
// 2. INITIALIZATION REQUIREMENT:
//    InitSemaphores() MUST be called in main() before ANY file store operations begin.
//    The function uses sync.Once to ensure one-time initialization. Calling it after
//    file operations have started may result in some operations using stale references
//    due to Go's memory model not guaranteeing atomicity of variable replacement.
//
// 3. RACE CONDITION RISK:
//    Replacing global variables (as InitSemaphores does) while other goroutines read
//    them creates a data race. This is mitigated by:
//    - Calling InitSemaphores exactly once during startup (sync.Once protection)
//    - Calling it before any file operations that use the semaphores
//    - Not testing the initialization function in the same suite as code using it
//
// 4. SEPARATE READ/WRITE SEMAPHORES:
//    Using separate semaphores prevents deadlocks where write operations holding the
//    write semaphore are blocked waiting for pipe data, while the operations that
//    would provide that data (ProcessSubtree reads) cannot acquire read slots because
//    they're exhausted. The 768/256 split maintains the original 1024 total capacity
//    while providing independent resource pools for reads vs writes.

// readSemaphore is a global weighted semaphore for controlling concurrent read operations.
// It limits the total number of concurrent read file operations (Get, Exists, etc.) to
// prevent file descriptor exhaustion. Uses golang.org/x/sync/semaphore.Weighted
// for context-aware blocking with proper timeout support. Default: 768 slots.
var readSemaphore *semaphore.Weighted

// writeSemaphore is a global weighted semaphore for controlling concurrent write operations.
// It limits the total number of concurrent write file operations (Set, Del, etc.) to
// prevent file descriptor exhaustion. Separate from readSemaphore to prevent read/write
// deadlocks where writes block on pipe data while reads wait for semaphore slots.
// Default: 256 slots.
var writeSemaphore *semaphore.Weighted

// semaphoreInitOnce ensures InitSemaphores is called exactly once in production.
var semaphoreInitOnce sync.Once

func init() {
	// Initialize with default values. These will only be replaced by InitSemaphores
	// if it's called, and sync.Once ensures thread-safe one-time initialization.
	// Total capacity (768 + 256 = 1024) matches the original single semaphore limit
	// to maintain the same system performance characteristics.
	readSemaphore = semaphore.NewWeighted(defaultReadLimit)
	writeSemaphore = semaphore.NewWeighted(defaultWriteLimit)
}

// InitSemaphores initializes the read and write semaphores with configured limits.
//
// PURPOSE: ULIMIT PROTECTION
// These semaphores protect against Linux ulimit (open file descriptor) exhaustion by
// limiting concurrent file operations. Each file operation consumes a file descriptor,
// and exceeding the system limit (ulimit -n) causes "too many open files" errors that
// can crash the node. The semaphores ensure total concurrent file operations never
// exceed the configured limits.
//
// CRITICAL USAGE REQUIREMENTS:
//  1. MUST be called in main() before creating any file store instances
//  2. MUST be called before any goroutines that perform file operations are started
//  3. Uses sync.Once to ensure one-time execution (subsequent calls are no-ops)
//  4. Replaces global variables - NOT safe to call after file operations begin
//
// RACE CONDITION WARNING:
// This function replaces global variables. Due to Go's memory model, there is no
// way to atomically replace a variable that other goroutines are reading without
// using atomic.Value (which requires changing all semaphore access patterns). Therefore,
// this function MUST be called during startup before any file operations begin. Calling
// it after file operations have started creates a data race where goroutines may read the
// variable while it's being written.
//
// CAPACITY PLANNING:
// Set readLimit + writeLimit well under your system's ulimit to account for other file
// descriptors (network sockets, log files, database connections). Check your ulimit with:
//
//	ulimit -n           # soft limit
//	ulimit -Hn          # hard limit
//
// Monitor actual usage: lsof -p <pid> | wc -l
// Default: 768 + 256 = 1024 (safe for systems with ulimit >= 4096)
//
// VALIDATION:
// The function validates limits and returns an error if they're out of acceptable bounds.
// Valid range: MinSemaphoreLimit to MaxSemaphoreLimit for both read and write limits.
//
// OPEN-FILE LIMIT:
// A semaphore cannot bound what the operating system allows, so when useSystemLimits
// is set the concurrency is scaled down proportionally to fit the descriptors
// fdlimit.Budget reports as spare. The returned Limits are the values actually in
// force. Platforms with no RLIMIT_NOFILE are left alone. See util/fdlimit.
//
// Parameters:
//   - readLimit: Maximum concurrent read operations (MinSemaphoreLimit..MaxSemaphoreLimit)
//   - writeLimit: Maximum concurrent write operations (MinSemaphoreLimit..MaxSemaphoreLimit)
//   - useSystemLimits: Reduce the concurrency to fit the open-file limit when it does not
//     fit. False keeps the configured values regardless, accepting the risk of EMFILE.
//
// Returns:
//   - Limits: the concurrency actually in force, and whether it was clamped
//   - error: Configuration error if limits are invalid, nil otherwise
//
// Example usage in main():
//
//	func main() {
//	    settings := settings.NewSettings()
//	    applied, err := file.InitSemaphores(
//	        settings.Block.FileStoreReadConcurrency,
//	        settings.Block.FileStoreWriteConcurrency,
//	        settings.Block.FileStoreUseSystemLimits,
//	    )
//	    if err != nil {
//	        panic(fmt.Sprintf("Failed to initialize file store semaphores: %v", err))
//	    }
//	    // ... continue with service initialization
//	}
func InitSemaphores(readLimit, writeLimit int, useSystemLimits bool) (Limits, error) {
	var initErr error

	semaphoreInitOnce.Do(func() {
		// Validate read limit
		if readLimit < MinSemaphoreLimit || readLimit > MaxSemaphoreLimit {
			initErr = errors.NewConfigurationError("invalid read limit %d: must be between %d and %d",
				readLimit, MinSemaphoreLimit, MaxSemaphoreLimit)
			return
		}

		// Validate write limit
		if writeLimit < MinSemaphoreLimit || writeLimit > MaxSemaphoreLimit {
			initErr = errors.NewConfigurationError("invalid write limit %d: must be between %d and %d",
				writeLimit, MinSemaphoreLimit, MaxSemaphoreLimit)
			return
		}

		// The semaphores bound how many file operations run at once, but they
		// cannot bound what the OS allows, so fit them under the descriptors it
		// actually leaves us rather than refusing to start (issue 1431).
		//
		// Clamping, not refusing, is the important choice. The semaphores are a
		// ceiling on concurrent operations, not a reservation — a descriptor is
		// held only for one operation — so a node whose ceiling exceeds the
		// limit still runs fine at any realistic load. Refusing to start it
		// would convert a bounded, already-handled condition (an operation
		// waits, then returns ServiceUnavailable) into total unavailability
		// from boot, on hosts that ran indefinitely before.
		budget, limitErr := fdlimit.Budget()

		applied = resolveConcurrency(readLimit, writeLimit, useSystemLimits, budget, limitErr)

		// Create new semaphores with the limits actually in force
		readSemaphore = semaphore.NewWeighted(int64(applied.Read))
		writeSemaphore = semaphore.NewWeighted(int64(applied.Write))
	})

	return applied, initErr
}

// acquireReadPermit acquires a single read permit with a timeout.
// This prevents goroutines from blocking indefinitely if the semaphore is full.
func acquireReadPermit(ctx context.Context) error {
	// Create a context with 25 second timeout
	acquireCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()

	if err := readSemaphore.Acquire(acquireCtx, 1); err != nil {
		if errors.Is(err, context.Canceled) {
			// Context was canceled, propagate the cancellation
			return errors.NewContextCanceledError("[File] read operation canceled while waiting for semaphore permit", err)
		} else if errors.Is(err, context.DeadlineExceeded) {
			return errors.NewServiceUnavailableError("[File] read operation timed out waiting for semaphore permit")
		}

		return errors.NewProcessingError("[File] failed to acquire read permit", err)
	}

	return nil
}

// releaseReadPermit releases a single read permit.
func releaseReadPermit() {
	readSemaphore.Release(1)
}

// acquireWritePermit acquires a single write permit with a timeout.
// This prevents goroutines from blocking indefinitely if the semaphore is full.
func acquireWritePermit(ctx context.Context) error {
	// Create a context with 25 second timeout
	acquireCtx, cancel := context.WithTimeout(ctx, 25*time.Second)
	defer cancel()

	if err := writeSemaphore.Acquire(acquireCtx, 1); err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return errors.NewServiceUnavailableError("[File] write operation timed out waiting for semaphore permit")
		}

		return errors.NewStorageError("[File] failed to acquire write permit", err)
	}

	return nil
}

// releaseWritePermit releases a single write permit.
func releaseWritePermit() {
	writeSemaphore.Release(1)
}

// New creates a new filesystem-based blob store with the specified configuration.
// The store is configured via URL parameters in the storeURL, which can specify options
// such as the base directory path, headers, footers, checksumming, and DAH cleaning intervals.
//
// The storeURL format follows the pattern: file:///path/to/storage/directory?param1=value1&param2=value2
// Supported URL parameters include:
//   - header: Custom header to prepend to blobs (can be hex-encoded or plain text)
//   - eofmarker: Custom footer marker to append to blobs (can be hex-encoded or plain text)
//   - checksum: "true" (the default when the parameter is absent) digests every blob and
//     publishes a "<filename>.sha256" sidecar beside it. "false" skips both the digest and
//     the sidecar, and removes any sidecar an earlier write left behind. "1"/"yes"/"on"/
//     "enabled" and "0"/"no"/"off"/"disabled" are accepted as the respective synonyms; any
//     other value is a configuration error. See the checksum field on File for the
//     mode-transition semantics.
//   - fsyncMode: "full" (the default when the parameter is absent), "data" or "none". Controls
//     how much of the atomic publication is flushed to stable storage; see the fsyncMode docs.
//
// Parameters:
//   - logger: Logger instance for recording operations and errors
//   - storeURL: URL containing the store configuration and path
//   - opts: Additional store configuration options
//
// Returns:
//   - *File: The configured file store instance
//   - error: Any error that occurred during initialization
func New(logger ulogger.Logger, storeURL *url.URL, opts ...options.StoreOption) (*File, error) {
	if storeURL == nil {
		return nil, errors.NewConfigurationError("storeURL is nil")
	}

	return newStore(logger, storeURL, opts...)
}

func newStore(logger ulogger.Logger, storeURL *url.URL, opts ...options.StoreOption) (*File, error) {
	logger = logger.New("file")

	if storeURL == nil {
		return nil, errors.NewConfigurationError("storeURL is nil")
	}

	var path string
	if storeURL.Host == "." {
		path = strings.TrimPrefix(storeURL.Path, "/") // relative path
	} else {
		path = storeURL.Path // absolute path
	}

	// An empty path would resolve to the working directory below, and MkdirAll accepts that
	// without complaint, so a misconfigured URL such as "file://./" or "file:" would quietly put
	// blobs wherever the process started. Reject it instead.
	if path == "" {
		return nil, errors.NewConfigurationError("[File] store URL %q has no path", urlutil.Redact(storeURL))
	}

	// Resolve the base path once, here, rather than on every read and write. ConstructFilename
	// checks each filename it builds against the base, and with a relative base that check went
	// through filepath.Abs and so os.Getwd, which stats "." and $PWD on every call: 11% of
	// teranode CPU in a 30 s profile of a mainnet sync. An absolute base also pins the store to
	// the directory it was created in, whatever the process later does to its working directory.
	path, err := filepath.Abs(path)
	if err != nil {
		return nil, errors.NewStorageError("[File] failed to resolve directory", err)
	}

	// create the path if necessary
	if err := os.MkdirAll(path, 0755); err != nil {
		return nil, errors.NewStorageError("[File] failed to create directory", err)
	}

	storeOpts := options.NewStoreOptions(opts...)

	if hashPrefix := storeURL.Query().Get("hashPrefix"); len(hashPrefix) > 0 {
		val, err := strconv.ParseInt(hashPrefix, 10, 32)
		if err != nil {
			return nil, errors.NewStorageError("[File] failed to parse hashPrefix", err)
		}

		storeOpts.HashPrefix = int(val)
	}

	if hashSuffix := storeURL.Query().Get("hashSuffix"); len(hashSuffix) > 0 {
		val, err := strconv.ParseInt(hashSuffix, 10, 32)
		if err != nil {
			return nil, errors.NewStorageError("[File] failed to parse hashSuffix", err)
		}

		storeOpts.HashPrefix = -int(val)
	}

	// Parse disableDAH URL parameter
	// This can be set via URL (?disableDAH=true/false) or via StoreOption (WithDisableDAH(true/false))
	// URL parameter takes precedence over StoreOption (bidirectional override)
	if disableDAH := storeURL.Query().Get("disableDAH"); disableDAH != "" {
		storeOpts.DisableDAH = disableDAH == "true"
	}

	parsedFsyncMode, err := parseFsyncMode(storeURL.Query().Get("fsyncMode"))
	if err != nil {
		return nil, err
	}

	parsedChecksum, err := parseChecksum(storeURL.Query().Get("checksum"))
	if err != nil {
		return nil, err
	}

	if len(storeOpts.SubDirectory) > 0 {
		if err := os.MkdirAll(filepath.Join(path, storeOpts.SubDirectory), 0755); err != nil {
			return nil, errors.NewStorageError("[File] failed to create sub directory", err)
		}
	}

	fileStore := &File{
		path:                  path,
		logger:                logger,
		options:               storeOpts,
		persistSubDir:         storeOpts.PersistSubDir,
		blobDeletionScheduler: storeOpts.BlobDeletionScheduler,
		storeType:             storeOpts.StoreType,
		fsyncMode:             parsedFsyncMode,
		checksum:              parsedChecksum,
	}

	// Say out loud what the default retention state is. With BlockHeightRetention
	// unset (the default) a Put without an explicit delete-at-height is permanent:
	// the global retention setting does not reach files written through this store,
	// and only writers that pass their own DAH get scheduled deletion. Permanent-
	// by-default may be exactly what an archive wants, but it should be a state an
	// operator can read at start-up, not infer from disk usage later.
	if !storeOpts.DisableDAH && storeOpts.BlockHeightRetention == 0 {
		logger.Infof("[File] store %s: no default retention is in force - writes without an explicit delete-at-height are kept forever", path)
	}

	// Check if longterm storage options are provided
	if storeOpts.PersistSubDir != "" {
		// Validate PersistSubDir doesn't contain path traversal sequences
		if strings.Contains(storeOpts.PersistSubDir, "..") {
			return nil, errors.NewInvalidArgumentError("[File] PersistSubDir contains path traversal sequence")
		}

		// Create persistent subdirectory
		if err := os.MkdirAll(filepath.Join(path, storeOpts.PersistSubDir), 0755); err != nil {
			return nil, errors.NewStorageError("[File] failed to create persist sub directory", err)
		}

		// Initialize longterm storage client if URL is provided
		if storeOpts.LongtermStoreURL != nil {
			var err error

			fileStore.longtermClient, err = newStore(logger, storeOpts.LongtermStoreURL)
			if err != nil {
				return nil, errors.NewStorageError("[File] failed to create longterm client", err)
			}
		}
	}

	if storeOpts.BlockHeightCh != nil {
		// Range exits cleanly when the producer closes the channel. The
		// previous bare `for { <-ch }` had two failure modes: if the channel
		// was never closed, this goroutine waited forever (leak per store
		// instance, which matters in tests that build many stores); and if
		// the channel was closed, the receive returns zero immediately and
		// the for-loop spins SetCurrentBlockHeight(0) at full CPU. Range
		// handles both correctly.
		go func() {
			for height := range storeOpts.BlockHeightCh {
				fileStore.SetCurrentBlockHeight(height)
			}
		}()
	}

	fileStore.sweepStaleTempFilesOnce()

	return fileStore, nil
}

func (s *File) SetCurrentBlockHeight(height uint32) {
	s.currentBlockHeight.Store(height)
}

// Health checks the health status of the file-based blob store.
// It verifies that the storage directory exists and is accessible by attempting to
// create a temporary file. This ensures that the store can perform basic read/write
// operations, which is essential for its functionality.
//
// Parameters:
//   - ctx: Context for the operation (unused in this implementation)
//   - checkLiveness: Whether to perform a more thorough liveness check (unused in this implementation)
//
// Returns:
//   - int: HTTP status code indicating health status (200 for healthy, 500 for unhealthy)
//   - string: Description of the health status ("OK" or an error message)
//   - error: Any error that occurred during the health check
func (s *File) Health(ctx context.Context, _ bool) (int, string, error) {
	s.debugf("[File] Health check start path=%s", s.path)

	if err := acquireWritePermit(ctx); err != nil {
		return http.StatusServiceUnavailable, "File Store: Write concurrency limit reached", err
	}
	defer releaseWritePermit()

	if err := acquireReadPermit(ctx); err != nil {
		return http.StatusServiceUnavailable, "File Store: Read concurrency limit reached", err
	}
	defer releaseReadPermit()

	// Check if the path exists
	if _, err := os.Stat(s.path); os.IsNotExist(err) {
		return http.StatusInternalServerError, "File Store: Path does not exist", err
	}

	// Create a temporary file to test read/write/delete permissions
	tempFile, err := os.CreateTemp(s.path, "health-check-*.tmp")
	if err != nil {
		return http.StatusInternalServerError, "File Store: Unable to create temporary file", err
	}

	tempFileName := tempFile.Name()
	defer os.Remove(tempFileName) // Ensure the temp file is removed

	// Test write permission
	testData := []byte("health check")
	if _, err := tempFile.Write(testData); err != nil {
		return http.StatusInternalServerError, "File Store: Unable to write to file", err
	}

	tempFile.Close()

	// Test read permission
	readData, err := os.ReadFile(tempFileName)
	if err != nil {
		return http.StatusInternalServerError, "File Store: Unable to read file", err
	}

	if !bytes.Equal(readData, testData) {
		return http.StatusInternalServerError, "File Store: Data integrity check failed", nil
	}

	// Test delete permission
	if err := os.Remove(tempFileName); err != nil {
		return http.StatusInternalServerError, "File Store: Unable to delete file", err
	}

	var stat syscall.Statfs_t
	if err := syscall.Statfs(s.path, &stat); err != nil {
		return http.StatusInternalServerError, "File Store: Unable to check disk space", err
	}

	availableBytes := uint64(stat.Bavail) * uint64(stat.Bsize)
	totalBytes := stat.Blocks * uint64(stat.Bsize)

	const minAvailableBytes = 1 << 30 // 1 GiB
	if availableBytes < minAvailableBytes {
		return http.StatusServiceUnavailable, fmt.Sprintf("File Store: Low disk space (%s available of %s)", humanBytes(availableBytes), humanBytes(totalBytes)),
			errors.NewStorageUnavailableError("disk space below threshold: %s available", humanBytes(availableBytes))
	}

	s.debugf("[File] Health check succeeded path=%s", s.path)
	return http.StatusOK, fmt.Sprintf("File Store: Healthy (%s available of %s)", humanBytes(availableBytes), humanBytes(totalBytes)), nil
}

func humanBytes(b uint64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}

	div, exp := uint64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}

	return fmt.Sprintf("%.1f %ciB", float64(b)/float64(div), "KMGTPE"[exp])
}

// Close performs any necessary cleanup for the file store.
// In the current implementation, this is a no-op as the file store doesn't maintain
// any resources that need explicit cleanup beyond what Go's garbage collector handles.
//
// Parameters:
//   - ctx: Context for the operation (unused in this implementation)
//
// Returns:
//   - error: Always returns nil
func (s *File) Close(_ context.Context) error {
	return nil
}

func (s *File) errorOnOverwrite(filename string, opts *options.Options) error {
	if !opts.AllowOverwrite {
		// This Stat decides nothing between two concurrent writers of one key. The write
		// semaphore the callers hold is a pool of defaultWriteLimit permits, not a mutex, so
		// both can be here at once and both find nothing. With options.WithExclusivePublish
		// the authoritative check is renameTempFile's link(2), which fails if the name exists,
		// and this is only a shortcut; without it this is the whole no-overwrite check, and of
		// two writers past it the later rename wins.
		if _, err := os.Stat(filename); err == nil {
			return errors.NewBlobAlreadyExistsError("[File][allowOverwrite] [%s] already exists in store", filename)
		}
	}

	return nil
}

func (s *File) storeRelPath(filename string) (string, error) {
	if filename == "" {
		return "", errors.NewInvalidArgumentError("file store path is empty")
	}

	rel, err := filepath.Rel(s.path, filename)
	if err != nil {
		return "", errors.NewStorageError("[File][%s] failed to calculate relative file path", filename, err)
	}

	if rel == "." || !filepath.IsLocal(rel) {
		return "", errors.NewInvalidArgumentError("[File][%s] path escapes file store root %s", filename, s.path)
	}

	return rel, nil
}

func (s *File) openStoreRoot() (*os.Root, error) {
	root, err := os.OpenRoot(s.path)
	if err != nil {
		return nil, errors.NewStorageError("[File][%s] failed to open store root", s.path, err)
	}

	return root, nil
}

func (s *File) removeStorePath(filename string) error {
	rel, err := s.storeRelPath(filename)
	if err != nil {
		return err
	}

	root, err := s.openStoreRoot()
	if err != nil {
		return err
	}
	defer root.Close()

	return root.Remove(rel)
}

// SetFromReader stores a blob in the file store from a streaming reader.
// This method is more memory-efficient than Set for large blobs as it streams data
// directly to disk without loading the entire blob into memory. It handles file creation,
// directory creation if needed, and optional checksumming based on store configuration.
//
// The method follows these steps:
// 1. Construct the target filename from the key and file type
// 2. Create any necessary parent directories
// 3. Create a temporary file for writing
// 4. Stream data from the reader to the file, applying any headers/footers
// 5. Calculate checksums if enabled
// 6. Rename the temporary file to the final filename
//
// Parameters:
//   - ctx: Context for the operation (unused in this implementation)
//   - key: The key identifying the blob
//   - fileType: The type of the file
//   - reader: Reader providing the blob data
//   - opts: Optional file options
//
// Returns:
//   - error: Any error that occurred during the operation
func (s *File) SetFromReader(ctx context.Context, key []byte, fileType fileformat.FileType, reader io.ReadCloser, opts ...options.FileOption) error {
	if err := acquireWritePermit(ctx); err != nil {
		return errors.NewStorageError("[File][SetFromReader] failed to acquire write permit", err)
	}
	defer releaseWritePermit()

	keyHex := formatKeyHex(key)
	s.debugf("[File] SetFromReader start key=%s type=%s", keyHex, fileType)

	merged := options.MergeOptions(s.options, opts)

	filename, err := s.publishFilename(key, fileType, merged, opts)
	if err != nil {
		return errors.NewStorageError("[File][SetFromReader] [%s] failed to get file name", util.ReverseAndHexEncodeSlice(key), err)
	}

	if err := s.errorOnOverwrite(filename, merged); err != nil {
		return err
	}

	file, tmpFilename, err := s.createTempSibling(filename, 0644)
	if err != nil {
		return err
	}

	// Track whether we should clean up the temp file on exit.
	// Default to true (cleanup); only set to false on success path after rename.
	cleanupTmpFile := true
	defer func() {
		if file != nil {
			if closeErr := file.Close(); closeErr != nil {
				s.logger.Warnf("[File][SetFromReader] failed to close temp file %s during cleanup: %v", tmpFilename, closeErr)
			}
		}

		if cleanupTmpFile {
			// Remove temp file on any error path to prevent incomplete files
			if removeErr := s.removeStorePath(tmpFilename); removeErr != nil && !os.IsNotExist(removeErr) {
				s.logger.Warnf("[File][SetFromReader] failed to remove temp file %s: %v", tmpFilename, removeErr)
			}
		}
	}()

	// Set up the hasher. A store with checksums disabled has none at all: the payload is
	// neither teed nor digested, and no sidecar is published.
	var hasher hash.Hash
	if s.checksum {
		hasher = sha256.New()
	}

	// Write header unless SkipHeader option is set. Write it to both the file and the hasher.
	if !merged.SkipHeader {
		header, err := fileformat.NewHeaderVersion(fileType, merged.FormatVersion)
		if err != nil {
			return errors.NewStorageError("[File][SetFromReader] [%s] no header for this format version", filename, err)
		}

		headerDst := io.Writer(file)
		if hasher != nil {
			headerDst = io.MultiWriter(file, hasher)
		}

		if err := header.Write(headerDst); err != nil {
			return errors.NewStorageError("[File][SetFromReader] [%s] failed to write header to file", filename, err)
		}
	}

	bytesWritten, err := writeBody(file, reader, hasher)
	if err != nil {
		return errors.NewStorageError("[File][SetFromReader] [%s] failed to write data to file", filename, err)
	}

	// Validate that actual data was written from the reader
	if bytesWritten == 0 {
		return errors.NewStorageError("[File][SetFromReader] [%s] reader provided zero bytes of data", filename)
	}

	if err = s.syncAndCloseTempFile(file, tmpFilename, merged.RequireDurable); err != nil {
		file = nil
		return err
	}
	file = nil

	if err = s.publish(ctx, key, fileType, tmpFilename, filename, merged, hasher); err != nil {
		return err
	}
	cleanupTmpFile = false

	s.debugf("[File] SetFromReader completed key=%s type=%s filename=%s", keyHex, fileType, filename)
	return nil
}

// publishTempFile gives a finished, synced and closed temporary file its final name and
// publishes or clears its checksum sidecar. It is the last step of every streamed write, reached
// through publish from SetFromReader and a pending file's Commit. After a nil
// return the temporary name has been given up (renamed, or unlinked after the link), so a caller
// must not remove it; after an error the caller still owns it.
func (s *File) publishTempFile(tmpFilename, filename string, merged *options.Options, hasher hash.Hash) error {
	if err := s.renameTempFile(tmpFilename, filename, merged.AllowOverwrite, merged.ExclusivePublish); err != nil {
		return err
	}

	// The blob is published; a durable write still fails if its directory entry cannot be synced.
	if merged.RequireDurable {
		if err := s.syncDirsUpToRoot(filename); err != nil {
			return errors.NewStorageError("[File][%s] published, but its directory could not be synced", filename, err)
		}
	}

	if !s.checksum {
		// A blob written while checksums were enabled leaves a sidecar behind; republishing the
		// blob without checksums would leave that sidecar describing content that no longer
		// exists. Nothing in this package can prove a sidecar is absent (errorOnOverwrite treats
		// every Stat error as "missing", and Del swallows a failed sidecar unlink), so the
		// removal is attempted unconditionally rather than predicated on any such proof.
		//
		// Best-effort: a stale sidecar is inert (nothing in this repository reads one) and must
		// not turn a successfully published blob into a failed write.
		//
		// Plain os.Remove rather than removeStorePath, because this runs on every write while
		// checksums are off and the sidecar is almost never there. os.Remove is an unlink and,
		// only if that fails, an rmdir: two syscalls on the common missing-sidecar path, against
		// removeStorePath's fresh os.OpenRoot (which fstats the descriptor), a walk of every path
		// component, the unlink and the close. What it gives up is os.Root confinement against
		// symlinked path components; validatePathWithinBase does not replace it, being Abs, Clean
		// and a prefix test with no symlink resolution, and ConstructFilename rejects ".." in
		// SubDirectory without rejecting separators there. Accepted, not disproved: no component
		// of the store's own directory tree is assumed to be an attacker-controlled symlink, since
		// planting one already requires write access to the node's data directory, and Del removes
		// this exact path with plain os.Remove under the same assumption.
		if removeErr := os.Remove(filename + checksumExtension); removeErr != nil && !os.IsNotExist(removeErr) {
			s.logger.Warnf("[File][SetFromReader] failed to remove stale checksum file for %s: %v", filename, removeErr)
		}
	}

	// Write SHA256 hash file
	if err := s.writeHashFile(hasher, filename); err != nil {
		if removeErr := s.removeStorePath(filename); removeErr != nil && !os.IsNotExist(removeErr) {
			s.logger.Warnf("[File][SetFromReader] failed to remove blob file %s after hash write error: %v", filename, removeErr)
		}

		return errors.NewStorageError("[File][SetFromReader] failed to write hash file", err)
	}

	return nil
}

// writeBody streams the blob body from reader into file, digesting it into hasher when the
// store has checksums enabled, and returns the number of body bytes written.
//
// Set hands down a memReader carrying the whole payload. That lets the body be written and
// hashed with one call each instead of running a chunked copy loop over a payload the caller
// already holds complete in memory. Every other source is copied through the shared 1 MiB
// buffer; onlyWriter is what keeps that buffer in force against io.CopyBuffer's ReaderFrom
// shortcut.
func writeBody(file *os.File, reader io.Reader, hasher hash.Hash) (int64, error) {
	if mr, ok := reader.(memReader); ok {
		if hasher != nil {
			_, _ = hasher.Write(mr.buf) // hash.Hash never reports a write error
		}

		n, err := file.Write(mr.buf)

		return int64(n), err
	}

	if hasher != nil {
		return copyWithPooledBuffer(file, io.TeeReader(reader, hasher))
	}

	// No TeeReader in the way: if the source can write itself, let it drive the copy — no
	// buffer of ours is involved. How many file.Write calls that costs is the source's
	// business, and io.WriterTo puts no bound on it.
	if wt, ok := reader.(io.WriterTo); ok {
		return wt.WriteTo(file)
	}

	return copyWithPooledBuffer(file, reader)
}

// writeHashFile publishes the "<filename>.sha256" sidecar for a completed blob.
//
// A nil hasher means the store has checksums disabled, in which case there is nothing to
// digest and nothing to publish: the function is a no-op success. Callers rely on that
// contract rather than guarding the call themselves.
func (s *File) writeHashFile(hasher hash.Hash, filename string) error {
	if hasher == nil {
		return nil
	}

	// Get the base name and extension separately
	base := filepath.Base(filename)

	// Format: "<hash>  <reversed_key>.<extension>\n"
	hashStr := fmt.Sprintf("%x  %s\n", // N.B. The 2 spaces is important for the hash to be valid
		hasher.Sum(nil),
		base)

	hashFilename := filename + checksumExtension

	// Allow overwrite for the checksum sidecar: it always corresponds to the most recent
	// blob publication, mirroring the pre-PR behaviour that used os.WriteFile.
	if err := s.writeFileAtomically(hashFilename, []byte(hashStr), 0644, true); err != nil {
		return errors.NewStorageError("[File][%s] failed to write hash file atomically", hashFilename, err)
	}

	return nil
}

// Set stores a blob in the file store.
// This method is a convenience wrapper around SetFromReader that converts the byte slice
// to a reader before delegating to SetFromReader for the actual storage operation.
//
// The reader it passes down is a memReader, which keeps the complete payload visible to
// SetFromReader so the body can be written and hashed in a single call each rather than
// through a chunked copy loop.
//
// Parameters:
//   - ctx: Context for the operation
//   - key: The key identifying the blob
//   - fileType: The type of the file
//   - value: The blob data to store
//   - opts: Optional file options
//
// Returns:
//   - error: Any error that occurred during the operation
func (s *File) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	keyHex := formatKeyHex(key)
	s.debugf("[File] Set start key=%s type=%s size=%d", keyHex, fileType, len(value))

	reader := memReader{Reader: bytes.NewReader(value), buf: value}

	err := s.SetFromReader(ctx, key, fileType, reader, opts...)
	if err == nil {
		s.debugf("[File] Set completed key=%s type=%s size=%d", keyHex, fileType, len(value))
	}

	return err
}

func (s *File) constructFilename(key []byte, fileType fileformat.FileType, opts []options.FileOption) (string, error) {
	merged := options.MergeOptions(s.options, opts)

	fileName, err := s.filenameFor(key, fileType, merged)
	if err != nil {
		return "", err
	}

	// Use background context since SetFromReader might be cancelled but we still want the
	// deletion to be scheduled. No lock is held here. A subtree file keeps a deletion already due
	// later, such as a failed setMined attempt's extension, in the same scheduler call.
	if err := s.scheduleDAH(context.Background(), key, fileType, merged, preserveSubtreeDAH(fileType, merged)); err != nil {
		return "", err
	}

	return fileName, nil
}

// filenameFor is the blob's file name, creating its sub directory if it has one. Unlike
// constructFilename it schedules no deletion.
func (s *File) filenameFor(key []byte, fileType fileformat.FileType, merged *options.Options) (string, error) {
	if merged.SubDirectory != "" {
		if err := os.MkdirAll(filepath.Join(s.path, merged.SubDirectory), 0755); err != nil {
			return "", errors.NewStorageError("[File] failed to create sub directory", err)
		}
	}

	return merged.ConstructFilename(s.path, key, fileType)
}

// scheduleDAH schedules the blob's deletion at its delete-at-height, when merged gives one, with
// ctx on the scheduler call. With preserveLater, a scheduler that can keeps a deletion already due
// later, in the same call; one that cannot replaces it, as before.
func (s *File) scheduleDAH(ctx context.Context, key []byte, fileType fileformat.FileType, merged *options.Options, preserveLater bool) error {
	// Skip DAH functionality entirely if disabled for this store
	// Lifecycle is managed externally (e.g., by Aerospike pruner)
	if merged.DisableDAH {
		return nil
	}

	dah := merged.DAH

	// If the dah is not set and the block height retention is set, set the dah to the current block height plus the block height retention
	if dah == 0 && merged.BlockHeightRetention > 0 {
		// write DAH to file
		dah = s.currentBlockHeight.Load() + merged.BlockHeightRetention
	}

	if dah > 0 {
		// Schedule deletion via blockchain service
		if s.blobDeletionScheduler == nil {
			return errors.NewConfigurationError("cannot schedule blob deletion: blob deletion scheduler not configured")
		}
		if preserveLater {
			if keeper, ok := s.blobDeletionScheduler.(options.BlobDeletionLaterKeeper); ok {
				if _, _, err := keeper.ScheduleBlobDeletionKeepingLater(ctx, key, string(fileType), s.storeType, dah); err != nil {
					return errors.NewStorageError("failed to schedule blob deletion", err)
				}

				return nil
			}
		}

		if _, _, err := s.blobDeletionScheduler.ScheduleBlobDeletion(ctx, key, string(fileType), s.storeType, dah); err != nil {
			return errors.NewStorageError("failed to schedule blob deletion", err)
		}
	}

	return nil
}

// preserveSubtreeDAH reports whether a write of this subtree file with a finite delete-at-height
// must keep a deletion already due later: the files a failed setMined attempt or a queued block
// extends.
func preserveSubtreeDAH(fileType fileformat.FileType, merged *options.Options) bool {
	if merged.DAH == 0 && merged.BlockHeightRetention == 0 {
		return false
	}

	switch fileType {
	case fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeToCheck, fileformat.FileTypeSubtreeData, fileformat.FileTypeSubtreeLaneBitmaps, fileformat.FileTypeSubtreeLanePositions,
		fileformat.FileTypeSubtreeMeta, fileformat.FileTypeSubtreeConflicting, fileformat.FileTypeLaneProof:
		return true
	default:
		return false
	}
}

// publishFilename is the name a streamed write publishes under. A plain write schedules its
// delete-at-height here, before the publish, as constructFilename always has. An exclusive
// publish (options.WithExclusivePublish) does not: publish schedules it under the blob's key
// lock, once it has found the name free, so a writer that loses the publish never replaces the
// winner's delete-at-height with its own.
func (s *File) publishFilename(key []byte, fileType fileformat.FileType, merged *options.Options, opts []options.FileOption) (string, error) {
	if merged.ExclusivePublish {
		return s.filenameFor(key, fileType, merged)
	}

	return s.constructFilename(key, fileType, opts)
}

// publish gives a finished temporary file its final name, the last step of SetFromReader and of
// a pending file's Commit, so the two publish a blob identically. A plain write's
// delete-at-height was scheduled in publishFilename, and this only publishes.
//
// An exclusive publish holds the blob's key lock (blobKeyLocks) across three steps: it checks
// the name is free, schedules the blob's delete-at-height, and publishes. SetDAH takes the same
// lock, so a promotion (SetDAH 0) cannot land between the publish and its schedule: the blob is
// never visible without its delete-at-height, and a promotion that overlaps the publish runs
// after it and wins. Scheduling after the publish, as this used to, let a promotion in that gap
// find nothing to cancel and then be overwritten (external review of e4698b219). It also meant
// a failed schedule had to remove a blob that was already visible, which another writer could
// have adopted; a failed schedule now leaves nothing published.
//
// What the lock does not cover: a plain write of the same name takes no lock, so if one
// publishes between the check and the link, the link is refused and this writer's schedule
// has replaced the plain write's. A publish that fails after its schedule (a link error other
// than the name being taken, or a checksum sidecar that cannot be written) leaves a
// delete-at-height for a blob that is not there; the next writer of the name schedules its own.
//
// The wait for the lock ends with ctx, and the schedule under the lock is bounded by
// keyLockedSchedulerTimeout, so a scheduler call that hangs holds the key, and the write permits
// of the callers waiting on it, for that long and no longer.
func (s *File) publish(ctx context.Context, key []byte, fileType fileformat.FileType, tmpFilename, filename string, merged *options.Options, hasher hash.Hash) error {
	if !merged.ExclusivePublish {
		return s.publishTempFile(tmpFilename, filename, merged, hasher)
	}

	unlock, err := blobKeyLocks.lock(ctx, filename)
	if err != nil {
		return errors.NewStorageError("[File][publish] [%s] gave up waiting for the blob's key lock", filename, err)
	}
	defer unlock()

	// Under the lock this check decides between exclusive publishers, so a writer that loses
	// schedules nothing. The link in publishTempFile stays the authority against anything
	// else that writes the name.
	if err := s.errorOnOverwrite(filename, merged); err != nil {
		return err
	}

	// Detached from ctx as the plain path's schedule is, so a cancelled write that got this far
	// still schedules before it publishes, but bounded, because the key lock is held.
	scheduleCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), keyLockedSchedulerTimeout)
	defer cancel()

	if err := s.scheduleDAH(scheduleCtx, key, fileType, merged, preserveSubtreeDAH(fileType, merged)); err != nil {
		return err
	}

	return s.publishTempFile(tmpFilename, filename, merged, hasher)
}

// SetDAH sets the Delete-At-Height (DAH) value for a blob in the file store.
// The DAH value determines at which blockchain height the blob will be automatically deleted.
// This implementation schedules or cancels deletion via the configured blob deletion scheduler;
// the pruner service owns deletion execution.
//
// If the store has DisableDAH=true, this method returns immediately without error, as DAH
// functionality is disabled for this store (lifecycle managed externally).
//
// Parameters:
//   - ctx: Context for the operation (unused in this implementation)
//   - key: The key identifying the blob
//   - fileType: The type of the file
//   - newDAH: The delete at height value
//   - opts: Optional file options
//
// Returns:
//   - error: Any error that occurred during the operation, including if the blob doesn't exist
func (s *File) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, newDAH uint32, opts ...options.FileOption) error {
	// If DAH is disabled for this store, return immediately
	// This store's lifecycle is managed externally (e.g., by Aerospike pruner)
	if s.options.DisableDAH {
		return nil
	}

	if err := acquireWritePermit(ctx); err != nil {
		return errors.NewStorageError("[File][SetDAH] failed to acquire write permit", err)
	}
	defer releaseWritePermit()

	keyHex := formatKeyHex(key)
	s.debugf("[File] SetDAH start key=%s type=%s newDAH=%d", keyHex, fileType, newDAH)

	merged := options.MergeOptions(s.options, opts)

	// An extension to height 0 would make the blob permanent, which extending never does.
	if merged.ExtendOnly && newDAH == 0 {
		return nil
	}

	fileName, err := merged.ConstructFilename(s.path, key, fileType)
	if err != nil {
		return errors.NewStorageError("[File] failed to get file name", err)
	}

	// Blob deletion scheduler is required for DAH operations
	if s.blobDeletionScheduler == nil {
		return errors.NewConfigurationError("cannot modify DAH: blob deletion scheduler not configured")
	}

	// After any exclusive publish of this blob in flight has scheduled and published, so this
	// change is the later one (see publish).
	// The wait ends with ctx: this caller holds a write permit while it waits.
	unlock, err := blobKeyLocks.lock(ctx, fileName)
	if err != nil {
		return errors.NewStorageError("[File][SetDAH] [%s] gave up waiting for the blob's key lock", fileName, err)
	}
	defer unlock()

	// Bounded while the key lock is held, so one hung scheduler call cannot pin the key.
	ctx, cancel := context.WithTimeout(ctx, keyLockedSchedulerTimeout)
	defer cancel()

	if newDAH == 0 {
		// Cancel scheduled deletion
		// CRITICAL: This must succeed to prevent data loss - if cancellation fails,
		// the blob could still be deleted even though we want to persist it forever
		if _, err := s.blobDeletionScheduler.CancelBlobDeletion(ctx, key, string(fileType), s.storeType); err != nil {
			return errors.NewStorageError("failed to cancel blob deletion (critical for DAH=0)", err)
		}

		return nil
	}

	// make sure the file exists
	if _, err = os.Stat(fileName); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return errors.ErrNotFound
		}

		return errors.NewStorageError("[File][%s] failed to get file info", fileName, err)
	}

	// Under the key lock, so a SetDAH(0) that made the blob permanent has already cancelled its
	// deletion, and the extension finds none to move.
	if merged.ExtendOnly {
		extender, ok := s.blobDeletionScheduler.(options.BlobDeletionExtender)
		if !ok {
			return errors.NewConfigurationError("cannot extend DAH: the blob deletion scheduler cannot extend a deletion")
		}

		if _, err := extender.ExtendBlobDeletion(ctx, key, string(fileType), s.storeType, newDAH); err != nil {
			return errors.NewStorageError("failed to extend blob deletion", err)
		}

		return nil
	}

	// Schedule deletion via blockchain service
	if _, _, err := s.blobDeletionScheduler.ScheduleBlobDeletion(ctx, key, string(fileType), s.storeType, newDAH); err != nil {
		return errors.NewStorageError("failed to schedule blob deletion", err)
	}

	return nil
}

// GetIoReader retrieves a blob from the file store as a streaming reader.
// This method provides memory-efficient access to blob data by returning a file handle
// that can be used to stream the data without loading it entirely into memory. It supports
// fallback to alternative storage locations if the primary file is not found.
//
// The method follows these steps:
// 1. Construct the filename from the key and file type
// 2. Attempt to open the file from the primary storage location
// 3. If not found, try alternative locations (persistent subdirectory, longterm store)
// 4. Validate the file header if headers are enabled
// 5. Return a reader for the file
//
// Parameters:
//   - ctx: Context for the operation
//   - key: The key identifying the blob
//   - fileType: The type of the file
//   - opts: Optional file options
//
// Returns:
//   - io.ReadCloser: Reader for streaming the blob data
//   - error: Any error that occurred during the operation
func (s *File) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	keyHex := formatKeyHex(key)
	s.debugf("[File] GetIoReader start key=%s type=%s", keyHex, fileType)

	merged := options.MergeOptions(s.options, opts)

	fileName, err := merged.ConstructFilename(s.path, key, fileType)
	if err != nil {
		return nil, err
	}

	f, fromLongterm, err := s.openFileWithFallback(ctx, merged, fileName, key, fileType, opts...)
	if err != nil {
		return nil, err
	}

	// A reader from the longterm client has already had its header read and checked by that
	// store, so only a file opened from local disk still starts with one. Reading again would take
	// body bytes as a header and report a healthy longterm blob as corrupt.
	if !fromLongterm {
		if err := s.validateFileHeader(f, fileName, fileType); err != nil {
			if closeErr := f.Close(); closeErr != nil {
				s.logger.Warnf("[File][GetIoReader] failed to close file after header validation error: %v", closeErr)
			}
			return nil, err
		}
	}

	s.debugf("[File] GetIoReader result key=%s type=%s filename=%s", keyHex, fileType, fileName)
	return f, nil
}

func (s *File) GetReader(ctx context.Context, key []byte, fileType fileformat.FileType) (io.ReadCloser, error) {
	return s.GetIoReader(ctx, key, fileType)
}

// validateFileHeader reads and validates the header of a file opened from local disk.
//
// A header that is short, has unknown magic or names another file type is a corrupt file, and
// the error carries a BlobCorrupt cause beside the StorageError. Writes go to a temp file that is
// renamed into place, so a reader never sees a half-written file and a retry would read the same
// bytes. Any other read failure (an I/O error from the disk) is left as a plain StorageError,
// because the file itself may be fine.
func (s *File) validateFileHeader(f io.Reader, fileName string, fileType fileformat.FileType) error {
	header := &fileformat.Header{}
	if err := header.Read(f); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, fileformat.ErrUnknownMagic) {
			return errors.NewStorageError("[File][GetIoReader] [%s] missing or invalid header", fileName,
				errors.NewBlobCorruptError("header unreadable", err))
		}

		return errors.NewStorageError("[File][GetIoReader] [%s] missing or invalid header", fileName, err)
	}

	if header.FileType() != fileType {
		return errors.NewStorageError("[File][GetIoReader] [%s] header filetype mismatch", fileName,
			errors.NewBlobCorruptError("got %s, want %s", header.FileType(), fileType))
	}

	return nil
}

// openFileWithFallback tries to open the primary file, then persistSubDir, then longtermClient if available.
// fromLongterm reports that the reader came from longtermClient, whose GetIoReader has already
// read and checked the header.
func (s *File) openFileWithFallback(ctx context.Context, merged *options.Options, fileName string, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (_ io.ReadCloser, fromLongterm bool, _ error) {
	if err := acquireReadPermit(ctx); err != nil {
		return nil, false, errors.NewStorageError("[File][openFileWithFallback] failed to acquire read permit", err)
	}

	f, err := os.Open(fileName)
	if err == nil {
		return &semaphoreReadCloser{ReadCloser: f}, false, nil
	}

	if !errors.Is(err, os.ErrNotExist) {
		releaseReadPermit()
		return nil, false, errors.NewStorageError("[File][openFileWithFallback] [%s] failed to open file", fileName, err)
	}

	// Try persistSubDir if set
	if s.persistSubDir != "" {
		persistedFilename, err := merged.ConstructFilename(filepath.Join(s.path, s.persistSubDir), key, fileType)
		if err != nil {
			releaseReadPermit()
			return nil, false, err
		}

		persistFile, err := os.Open(persistedFilename)
		if err == nil {
			return &semaphoreReadCloser{ReadCloser: persistFile}, false, nil
		}

		if !errors.Is(err, os.ErrNotExist) {
			releaseReadPermit()
			return nil, false, errors.NewStorageError("[File][openFileWithFallback] [%s] failed to open file in persist directory", persistedFilename, err)
		}
	}

	// Try longterm storage if available
	if s.longtermClient != nil {
		releaseReadPermit()

		fileReader, err := s.longtermClient.GetIoReader(ctx, key, fileType, opts...)
		if err != nil {
			// Absence must stay distinguishable from a failed read. The longterm
			// backend reports a miss as ErrNotFound (see the s3 store), not as
			// os.ErrNotExist, so testing only for the latter relabelled every
			// tiered-storage miss as a storage fault. Callers that branch on
			// absence — getExternalTransaction's outputs-only fallback in the
			// aerospike UTXO store, for one — would then treat a routine miss as
			// this node's disk being broken.
			if errors.Is(err, os.ErrNotExist) || errors.Is(err, errors.ErrNotFound) {
				return nil, false, errors.ErrNotFound
			}

			return nil, false, errors.NewStorageError("[File][openFileWithFallback] [%s] unable to open longterm storage file", fileName, err)
		}

		return fileReader, true, nil
	}

	releaseReadPermit()
	return nil, false, errors.ErrNotFound
}

// Get retrieves a blob from the file store.
// This method is a convenience wrapper around GetIoReader that reads the entire blob
// into memory and returns it as a byte slice. For large blobs, consider using GetIoReader
// directly to avoid loading the entire blob into memory at once.
//
// Parameters:
//   - ctx: Context for the operation
//   - key: The key identifying the blob
//   - fileType: The type of the file
//   - opts: Optional file options
//
// Returns:
//   - []byte: The blob data
//   - error: Any error that occurred during the operation
func (s *File) Get(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) ([]byte, error) {
	keyHex := formatKeyHex(key)
	s.debugf("[File] Get start key=%s type=%s", keyHex, fileType)

	fileReader, err := s.GetIoReader(ctx, key, fileType, opts...)
	if err != nil {
		return nil, err
	}

	defer fileReader.Close()

	// Read all bytes from the reader
	var fileData bytes.Buffer

	if _, err = io.Copy(&fileData, fileReader); err != nil {
		return nil, errors.NewStorageError("[File][Get] failed to read data from file reader", err)
	}

	data := fileData.Bytes()
	s.debugf("[File] Get result key=%s type=%s bytes=%d", keyHex, fileType, len(data))

	return data, nil
}

// Exists checks if a blob exists in the file store.
// This method attempts to find the blob file in the primary storage location,
// and if not found, checks alternative locations (persistent subdirectory, longterm store).
// It's more efficient than Get as it only checks for existence without reading the file contents.
//
// Parameters:
//   - ctx: Context for the operation
//   - key: The key identifying the blob
//   - fileType: The type of the file
//   - opts: Optional file options
//
// Returns:
//   - bool: True if the blob exists, false otherwise
//   - error: Any error that occurred during the check (other than not found errors)
func (s *File) Exists(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (bool, error) {
	if err := acquireReadPermit(ctx); err != nil {
		return false, errors.NewStorageError("[File][Exists] failed to acquire read permit", err)
	}
	defer releaseReadPermit()

	keyHex := formatKeyHex(key)
	s.debugf("[File] Exists start key=%s type=%s", keyHex, fileType)

	merged := options.MergeOptions(s.options, opts)

	fileName, err := merged.ConstructFilename(s.path, key, fileType)
	if err != nil {
		return false, err
	}

	// check whether the file exists
	fileInfo, err := os.Stat(fileName)
	if err == nil && fileInfo != nil {
		s.debugf("[File] Exists result key=%s type=%s result=true (primary)", keyHex, fileType)
		return true, nil
	}

	// Try persistSubDir if set
	if s.persistSubDir != "" {
		persistedFilename, err := merged.ConstructFilename(filepath.Join(s.path, s.persistSubDir), key, fileType)
		if err != nil {
			return false, err
		}

		fileInfo, err = os.Stat(persistedFilename)
		if err == nil && fileInfo != nil {
			s.debugf("[File] Exists result key=%s type=%s result=true (persist)", keyHex, fileType)
			return true, nil
		}
	}

	if s.longtermClient != nil {
		exists, err := s.longtermClient.Exists(ctx, key, fileType, opts...)
		if err == nil {
			s.debugf("[File] Exists result key=%s type=%s result=%t (longterm)", keyHex, fileType, exists)
		}

		return exists, err
	}

	s.debugf("[File] Exists result key=%s type=%s result=false", keyHex, fileType)
	return false, nil
}

// Del deletes a blob from the file store.
// This method removes the blob file and any associated files (such as checksum and DAH files).
// It also removes the DAH entry from the in-memory map if it exists.
//
// Parameters:
//   - ctx: Context for the operation
//   - key: The key identifying the blob to delete
//   - fileType: The type of the file
//   - opts: Optional file options
//
// Returns:
//   - error: Any error that occurred during deletion, or nil if the blob was successfully deleted
//     or didn't exist
func (s *File) Del(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) error {
	if err := acquireWritePermit(ctx); err != nil {
		return errors.NewStorageError("[File][Del] failed to acquire write permit", err)
	}
	defer releaseWritePermit()

	keyHex := formatKeyHex(key)
	s.debugf("[File] Del start key=%s type=%s", keyHex, fileType)

	merged := options.MergeOptions(s.options, opts)

	fileName, err := merged.ConstructFilename(s.path, key, fileType)
	if err != nil {
		s.logger.Debugf("[FILE_DEL] Failed to construct filename: key=%s type=%s error=%v", keyHex, fileType, err)
		return err
	}

	s.logger.Debugf("[File] Del constructed filename: key=%s type=%s file=%s", keyHex, fileType, fileName)
	s.logger.Debugf("[FILE_DEL] Attempting deletion: base_path=%s key=%s file=%s", s.path, keyHex, fileName)

	// remove checksum file, if exists
	checksumFile := fileName + checksumExtension
	if err := os.Remove(checksumFile); err == nil {
		s.logger.Debugf("[FILE_DEL] Deleted checksum file: %s", checksumFile)
	}

	if err = os.Remove(fileName); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			// If the file does not exist, consider it deleted
			s.logger.Debugf("[FILE_DEL] File not found (already deleted): %s - treating as success", fileName)
			s.debugf("[File] Del skipped key=%s type=%s reason=file_missing", keyHex, fileType)
			return nil
		}

		s.logger.Debugf("[FILE_DEL] Failed to remove file: %s error=%v", fileName, err)
		return errors.NewStorageError("[File][Del] [%s] failed to remove file", fileName, err)
	}

	// Do NOT attempt to remove the hash prefix directory here. The "remove if
	// empty" check races with concurrent writes into the same prefix dir:
	//
	//   1. Goroutine A (Del):   removes the last file in "44/", then rmdir "44".
	//   2. Goroutine B (Write): OpenFile("44/.tmp", O_CREATE|O_EXCL) → ENOENT.
	//
	// The write path only retries on EEXIST, so ENOENT propagates as a hard
	// failure. Observed on mainnet legacy catchup where the pruner deletes
	// expired subtree files concurrently with the next block's subtree-meta
	// write into the same hex-prefix directory.
	//
	// Empty prefix dirs are cheap (one inode each, 256 possible two-char
	// prefixes) and will get re-populated as soon as another file lands in
	// that bucket, so leaving them is free.

	s.logger.Debugf("[FILE_DEL] Successfully deleted file: %s", fileName)
	s.debugf("[File] Del completed key=%s type=%s", keyHex, fileType)
	return nil
}

// createTempSibling creates a new temporary file in the same directory as filename.
//
// The same-directory constraint is intentional. POSIX rename is atomic only when the
// source and destination are on the same filesystem, so callers that intend to publish
// data with renameTempFile must first write to a sibling of the final path. The temp
// filename includes the final basename, a cryptographically random suffix, and ".tmp";
// this keeps operational debugging straightforward while avoiding collisions between
// concurrent writers for the same blob.
//
// The file is opened with O_EXCL so an existing temp path is never truncated. Random
// collisions are retried a small fixed number of times. Any non-collision creation
// failure is returned immediately because it usually indicates a real storage problem
// such as permissions, a missing directory, or an exhausted filesystem.
//
// The caller owns the returned file descriptor and must close it. On any failure after
// this function returns successfully, the caller is also responsible for removing the
// returned temporary filename.
func (s *File) createTempSibling(filename string, perm os.FileMode) (*os.File, string, error) {
	const maxAttempts = 10

	finalRel, err := s.storeRelPath(filename)
	if err != nil {
		return nil, "", err
	}

	root, err := s.openStoreRoot()
	if err != nil {
		return nil, "", err
	}
	defer root.Close()

	dir := filepath.Dir(finalRel)
	base := filepath.Base(finalRel)

	for i := 0; i < maxAttempts; i++ {
		randNum, err := rand.Int(rand.Reader, big.NewInt(math.MaxInt64))
		if err != nil {
			return nil, "", errors.NewStorageError("[File][%s] failed to generate temporary filename", filename, err)
		}

		tmpRel := filepath.Join(dir, fmt.Sprintf(".%s.%d.tmp", base, randNum))
		//nolint:gosec // Blob store files intentionally preserve the existing 0644 file mode.
		file, err := root.OpenFile(tmpRel, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
		if err == nil {
			return file, filepath.Join(s.path, tmpRel), nil
		}

		if os.IsExist(err) {
			continue
		}

		return nil, "", errors.NewStorageError("[File][%s] failed to create temporary file", filename, err)
	}

	return nil, "", errors.NewStorageError("[File][%s] failed to create unique temporary file after %d attempts", filename, maxAttempts)
}

// syncAndCloseTempFile flushes a temporary file's contents to stable storage and closes it.
//
// This helper is used immediately before publishing a temp file with renameTempFile.
// Syncing before rename prevents the final filename from becoming visible while the
// data still only exists in userspace or kernel buffers. That does not make the whole
// operation fully crash-proof by itself: the directory entry created by the later rename
// has its own durability boundary, handled best-effort by syncParentDirBestEffort.
//
// durable (options.WithRequireDurable) syncs the file whatever the fsyncMode.
//
// Close errors are treated as write failures. Some filesystems report delayed write
// errors on close, so a caller must not publish the temp file if this function returns
// an error. If Sync fails, this function still attempts to close the descriptor and logs
// a close failure without replacing the original sync error.
func (s *File) syncAndCloseTempFile(file *os.File, tmpFilename string, durable bool) error {
	if s.fsyncMode != fsyncModeNone || durable {
		if err := syncToDisk(file); err != nil {
			if closeErr := file.Close(); closeErr != nil {
				s.logger.Warnf("[File][%s] failed to close temporary file after sync error: %v", tmpFilename, closeErr)
			}

			return errors.NewStorageError("[File][%s] failed to sync temporary file", tmpFilename, err)
		}
	}

	if err := file.Close(); err != nil {
		return errors.NewStorageError("[File][%s] failed to close temporary file", tmpFilename, err)
	}

	return nil
}

// syncParentDirBestEffort attempts to persist the directory entry for filename.
//
// On ext4, xfs, and btrfs — the dominant production Linux filesystems — this directory
// sync is correctness-critical for crash safety, not a "nice to have". After os.Rename
// succeeds, readers will observe the final filename atomically, but the directory entry
// is held in cache until the parent directory itself is synced. A crash between rename
// and the next checkpoint can therefore lose the freshly published file's name even when
// the file's data has been fsynced. Removing this call regresses crash safety on those
// filesystems; future maintainers should not delete it under the assumption that "best
// effort" implies optional. The same holds for the exclusive publish in renameTempFile,
// which is link then unlink: both change only directory entries, so both need this sync.
//
// The "best-effort" framing applies only to failure handling: directory sync is not
// supported uniformly across platforms (notably some Windows and network-attached
// filesystems), so a failure to open or sync the parent directory is logged at debug
// level rather than turning an already-successful rename into a failed blob write.
// Where the platform supports it, this call is a correctness step and must run.
func (s *File) syncParentDirBestEffort(filename string) {
	if s.fsyncMode != fsyncModeFull {
		return
	}

	if err := s.syncParentDir(filename); err != nil {
		s.debugf("[File][%s] %v", filename, err)
	}
}

// syncToDisk syncs a temporary file, or a directory for a write with options.WithRequireDurable.
// A test replaces it to see the syncs and make one fail.
var syncToDisk = func(f *os.File) error { return f.Sync() }

// syncParentDir syncs the directory holding filename and returns any failure.

func (s *File) syncParentDir(filename string) error {
	rel, err := s.storeRelPath(filename)
	if err != nil {
		return errors.NewStorageError("failed to calculate parent directory for sync", err)
	}

	root, err := s.openStoreRoot()
	if err != nil {
		return errors.NewStorageError("failed to open store root for parent sync", err)
	}
	defer root.Close()

	dir, err := root.Open(filepath.Dir(rel))
	if err != nil {
		return errors.NewStorageError("failed to open parent directory for sync", err)
	}
	defer dir.Close()

	if err := syncToDisk(dir); err != nil {
		return errors.NewStorageError("failed to sync parent directory", err)
	}

	return nil
}

// syncDirsUpToRoot syncs the directory holding filename and each directory above it up to and
// including the store root, so a directory the write created is itself on disk.
func (s *File) syncDirsUpToRoot(filename string) error {
	rel, err := s.storeRelPath(filename)
	if err != nil {
		return errors.NewStorageError("failed to calculate parent directory for sync", err)
	}

	root, err := s.openStoreRoot()
	if err != nil {
		return errors.NewStorageError("failed to open store root for parent sync", err)
	}
	defer root.Close()

	for dirRel := filepath.Dir(rel); ; dirRel = filepath.Dir(dirRel) {
		dir, err := root.Open(dirRel)
		if err != nil {
			return errors.NewStorageError("failed to open directory %s for sync", dirRel, err)
		}

		syncErr := syncToDisk(dir)
		_ = dir.Close()

		if syncErr != nil {
			return errors.NewStorageError("failed to sync directory %s", dirRel, syncErr)
		}

		if dirRel == "." {
			return nil
		}
	}
}

// renameTempFile publishes a completed temp file at its final filename.
//
// The temp file is on the same filesystem as filename: createTempSibling puts it in the
// final name's own directory, and a PendingFile's temp sits in the zero-key prefix directory
// of the same store tree. Either way the final name appears in one step, so a reader sees
// the previous complete file or the new complete file, never a partial one.
//
// Which step depends on allowOverwrite and exclusive:
//
//   - allowOverwrite=false and exclusive=true (options.WithExclusivePublish): the
//     no-overwrite contract is enforced here, by link(2). Linking the temp file to its final
//     name fails with EEXIST if that name exists, atomically; that is POSIX, tested here on
//     APFS (the dev Macs) and not yet run on ext4 (the Hetzner nodes). The refusal is
//     returned as ErrBlobAlreadyExists, and the temp name is then unlinked. Of two writers
//     that both passed errorOnOverwrite's Stat, exactly one is told it created the blob,
//     which is what the legacy subtree writer's DeleteAll relies on (services/legacy/netsync/
//     subtree_writer.go), the only caller that asks for it. The blob's delete-at-height is
//     scheduled just before this, under the blob's key lock and only once the name was found
//     free (publish), so the writer that is refused never schedules one over the winner's.
//   - otherwise: rename(2). On POSIX (Linux, macOS, *BSD) rename atomically replaces an
//     existing regular file, so the "destination exists" branch below is unreachable there
//     and the no-overwrite contract rests on SetFromReader's earlier call to
//     errorOnOverwrite, with a TOCTOU window in which two writers can both pass that check
//     and the later rename wins. On Windows and some non-POSIX targets rename can fail when
//     the destination exists: with allowOverwrite the destination is removed and the rename
//     retried; without it the error is normalized to ErrBlobAlreadyExists.
//
// The cost of link then unlink: a crash between the two leaves a ".tmp" sibling that is a
// second hard link to the published blob. Del and delete-at-height free the name, not the
// inode, until that sibling is removed; the block park sweeps its dot-prefixed files at
// Start (block_park.go), the subtree store has no such sweep yet. This was chosen over
// renameat2(RENAME_NOREPLACE) on Linux plus renameatx_np(RENAME_EXCL) on macOS so one code
// path is tested identically on the dev Macs and the Hetzner nodes.
//
// A filesystem without hard links (FAT, some FUSE and network mounts) refuses link(2) with
// EPERM or ENOTSUP. An exclusive publish there falls back to the rename path, and warns
// once per process that publishes there are not exclusive. The fallback stays until hard
// links are confirmed on the Hetzner containers' data directory and on the Docker Desktop
// bind mounts the Mac docker contexts use; neither has been checked yet.
//
// On success this helper also attempts to sync the parent directory so the newly published
// name is more likely to survive a crash. That directory sync is correctness-critical on
// ext4/xfs/btrfs and best-effort everywhere else; see syncParentDirBestEffort.
func (s *File) renameTempFile(tmpFilename, filename string, allowOverwrite, exclusive bool) error {
	tmpRel, err := s.storeRelPath(tmpFilename)
	if err != nil {
		return err
	}

	finalRel, err := s.storeRelPath(filename)
	if err != nil {
		return err
	}

	root, err := s.openStoreRoot()
	if err != nil {
		return err
	}
	defer root.Close()

	if !allowOverwrite && exclusive {
		switch err := root.Link(tmpRel, finalRel); {
		case err == nil:
			if removeErr := root.Remove(tmpRel); removeErr != nil && !os.IsNotExist(removeErr) {
				s.logger.Warnf("[File][%s] published but failed to remove temporary name %s, which is now a second link to the blob: %v", filename, tmpFilename, removeErr)
			}

			s.syncParentDirBestEffort(filename)

			return nil

		case errors.Is(err, fs.ErrExist):
			if info, statErr := root.Stat(finalRel); statErr == nil && info.IsDir() {
				return errors.NewStorageError("[File][%s] a directory occupies the blob's name", filename, err)
			}

			return errors.NewBlobAlreadyExistsError("[File][%s] already exists in store", filename)

		case hardLinksUnsupported(err):
			linkUnsupportedWarning.Do(func() {
				s.logger.Warnf("[File][%s] filesystem refused a hard link (%v); publishing by rename instead, so two writers of one blob are not detected on this store", s.path, err)
			})

		default:
			return errors.NewStorageError("[File][%s] failed to publish temporary file %s", filename, tmpFilename, err)
		}
	}

	if err := root.Rename(tmpRel, finalRel); err != nil {
		if fileInfo, statErr := root.Stat(finalRel); statErr == nil && !fileInfo.IsDir() {
			// Reached only where rename refuses to replace an existing name. On Linux and
			// macOS rename replaces it silently.
			if !allowOverwrite {
				return errors.NewBlobAlreadyExistsError("[File][%s] already exists in store", filename)
			}

			// Non-POSIX path: rename refused to replace an existing destination but the caller
			// asked for overwrite semantics. Remove the destination and retry.
			if removeErr := root.Remove(finalRel); removeErr != nil {
				return errors.NewStorageError("[File][%s] failed to remove existing file before overwrite", filename, removeErr)
			}

			if retryErr := root.Rename(tmpRel, finalRel); retryErr != nil {
				return errors.NewStorageError("[File][%s] failed to rename temporary file %s after overwrite cleanup", filename, tmpFilename, retryErr)
			}

			s.syncParentDirBestEffort(filename)
			return nil
		}

		return errors.NewStorageError("[File][%s] failed to rename temporary file %s", filename, tmpFilename, err)
	}

	s.syncParentDirBestEffort(filename)
	return nil
}

// linkUnsupportedWarning limits the hard-link fallback warning to once per process; the
// filesystem does not change under a running store.
var linkUnsupportedWarning sync.Once

// hardLinksUnsupported reports whether a link(2) failure means the filesystem has no hard
// links at all, which is EPERM on Linux (link(2): "the filesystem ... does not support the
// creation of hard links") and ENOTSUP or EOPNOTSUPP elsewhere. On Linux the last two are one
// errno. EEXIST is never one of these: it is the refusal the no-overwrite publish wants.
func hardLinksUnsupported(err error) bool {
	return errors.Is(err, syscall.EPERM) || errors.Is(err, syscall.ENOTSUP) || errors.Is(err, syscall.EOPNOTSUPP)
}

// writeFileAtomically writes a small sidecar file via temp-file publication.
//
// This is used for metadata sidecars such as checksum files, where the complete payload is
// already available in memory. It mirrors the blob publication sequence used by
// SetFromReader: create a sibling temp file, write the full payload, sync and close it,
// then rename it into place. The final filename is not created or replaced until all data
// has been written successfully.
//
// The helper owns cleanup for the temp path. Any error before a successful rename leaves
// cleanupTmpFile set and the deferred cleanup removes the temp file. After a successful
// rename, cleanup is disabled because tmpFilename no longer exists. The file descriptor is
// also closed during cleanup if an early return happens before syncAndCloseTempFile takes
// ownership of closing it.
//
// Callers should use this only for bounded in-memory data. Large blob bodies should continue
// to use SetFromReader so they can be streamed without loading the full content into memory.
//
// allowOverwrite is forwarded to renameTempFile; see that function for the cross-platform
// behaviour when the final filename already exists.
func (s *File) writeFileAtomically(filename string, data []byte, perm os.FileMode, allowOverwrite bool) error {
	file, tmpFilename, err := s.createTempSibling(filename, perm)
	if err != nil {
		return err
	}

	cleanupTmpFile := true
	defer func() {
		if file != nil {
			if closeErr := file.Close(); closeErr != nil {
				s.logger.Warnf("[File][%s] failed to close temporary file during cleanup: %v", tmpFilename, closeErr)
			}
		}

		if cleanupTmpFile {
			if removeErr := s.removeStorePath(tmpFilename); removeErr != nil && !os.IsNotExist(removeErr) {
				s.logger.Warnf("[File][%s] failed to remove temporary file: %v", tmpFilename, removeErr)
			}
		}
	}()

	if _, err = file.Write(data); err != nil {
		return errors.NewStorageError("[File][%s] failed to write temporary file", filename, err)
	}

	if err = s.syncAndCloseTempFile(file, tmpFilename, false); err != nil {
		file = nil
		return err
	}
	file = nil

	if err = s.renameTempFile(tmpFilename, filename, allowOverwrite, false); err != nil {
		return err
	}
	cleanupTmpFile = false

	return nil
}

// Limits reports the file-operation concurrency actually in force, and whether
// it was clamped below the configured values to fit the operating system's
// open-file limit (issue 1431).
type Limits struct {
	Read    int
	Write   int
	Clamped bool
}

// applied is what InitSemaphores settled on, kept so a repeat call reports the
// same answer as the first. It starts at the package defaults because those are
// what the semaphores created in init() enforce until InitSemaphores runs — and
// it may never run, in tests and in binaries other than the daemon.
var applied = Limits{Read: defaultReadLimit, Write: defaultWriteLimit}

// resolveConcurrency decides the concurrency actually to use, scaling both
// limits down proportionally when the descriptor budget is short of what they
// ask for, and keeping at least one of each so the store stays usable however
// small the budget. It is separate from InitSemaphores only so the decision can
// be tested: InitSemaphores is guarded by a sync.Once and runs once per process.
//
// Whether to reduce the configured concurrency is the operator's call, via
// useSystemLimits. Left on (the default) it means "adjust concurrency to respect
// system limits", which is exactly this clamp. Turned off it means "use the
// explicit values regardless of system limits", so the configured numbers stand
// and the risk of EMFILE is accepted — both halves of what that setting
// documents. A non-nil limitErr means the platform exposes no limit to read
// (Windows), so there is nothing to fit under.
//
// The floor wins over the budget in exactly one case: a budget of one still
// yields one read and one write, borrowing a descriptor from the reserve
// fdlimit holds back. Every other budget is met exactly, with the truncation
// remainder going to writes.
func resolveConcurrency(readLimit, writeLimit int, useSystemLimits bool, budget uint64, limitErr error) Limits {
	total := readLimit + writeLimit

	//nolint:gosec // both limits are validated into [1, MaxSemaphoreLimit] before this call
	if !useSystemLimits || limitErr != nil || budget >= uint64(total) {
		return Limits{Read: readLimit, Write: writeLimit}
	}

	available := int(budget) //nolint:gosec // budget < total on this path, and total is an int

	// The product is formed in int64 because int is 32 bits on a 32-bit target,
	// where MaxSemaphoreLimit against a budget of a few tens of thousands would
	// overflow it and hand back a negative — a WIDER concurrency than the
	// budget, the exact failure this exists to prevent. The quotient is at most
	// available, so narrowing back is safe.
	read := max(int(int64(readLimit)*int64(available)/int64(total)), MinSemaphoreLimit)
	write := max(available-read, MinSemaphoreLimit)

	return Limits{Read: read, Write: write, Clamped: true}
}
