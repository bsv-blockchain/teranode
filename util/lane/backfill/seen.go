package backfill

import (
	"os"
	"sync"
	"sync/atomic"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/vfs"
)

// diskSeenBatch is how many additions a DiskSeen holds in its batch before writing them on. It
// keeps a batch well under half the memtable, so pebble applies it to the memtable rather than
// flushing it as a table of its own.
const diskSeenBatch = 1 << 16

// ScratchCacheMiB is the block cache, in MiB, of each pebble database the conversion opens unless
// told otherwise, so a numbering's memory does not grow with the store.
const ScratchCacheMiB = 64

// scratchCompactions is how many compactions a scratch database that looks up keys may run at once.
const scratchCompactions = 4

// scratchMemTable is the memtable size of a scratch database that looks up keys, and scratchMemTables
// how many memtables a database holds at once while no iterator is open: pebble's limit before it
// stalls writes, plus one it keeps for reuse. They are pebble's memory, outside the Go heap when it
// is built with cgo and inside it when not, so it counts against GOMEMLIMIT. The index's memtable is
// larger, so its tables are few, and its set is 3 * indexMemTable, 768 MiB. An open iterator keeps
// the memtables it started with until it closes, so beside Resolve's iterators the index can hold up
// to twice that. Pebble reserves each memtable's size from the block cache, so openScratchDB adds
// scratchMemTables times the memtable to the cache it is asked for; without it a 64 MiB cache holds
// no block at all.
const (
	scratchMemTable  = 64 << 20
	scratchMemTables = 3
)

// DiskSeen is a Seen kept in a pebble database of its own, for a numbering whose transactions do
// not fit in memory. It keeps no log: a crash loses it, and each Number needs an empty one anyway.
type DiskSeen struct {
	db      *scratchDB
	batch   *pebble.Batch
	pending int
}

// maxSeenCacheMiB is the largest block cache, 1 TiB, a DiskSeen accepts.
const maxSeenCacheMiB = 1 << 20

// CheckSeenCacheMiB refuses a DiskSeen block cache below 1 MiB or above 1 TiB.
func CheckSeenCacheMiB(cacheMiB int) error {
	if cacheMiB < 1 || cacheMiB > maxSeenCacheMiB {
		return errors.NewInvalidArgumentError("the placed transactions' cache must be 1 to %d MiB, got %d", maxSeenCacheMiB, cacheMiB)
	}

	return nil
}

// OpenDiskSeen creates an empty DiskSeen in dir, which must not exist, with a block cache of
// cacheMiB MiB. Close removes dir.
func OpenDiskSeen(dir string, cacheMiB int) (*DiskSeen, error) {
	if err := CheckSeenCacheMiB(cacheMiB); err != nil {
		return nil, err
	}

	db, err := openScratchDB(dir, nil, int64(cacheMiB)<<20, scratchShape{memTable: scratchMemTable})
	if err != nil {
		return nil, err
	}

	return &DiskSeen{db: db, batch: db.NewIndexedBatch()}, nil
}

// Add implements Seen.
func (s *DiskSeen) Add(txid chainhash.Hash) (bool, error) {
	if err := s.db.failed(); err != nil {
		return false, err
	}

	_, closer, err := s.batch.Get(txid[:])

	switch {
	case err == nil:
		_ = closer.Close()
		return true, nil
	case !errors.Is(err, pebble.ErrNotFound):
		return false, errors.NewStorageError("could not read the placed transactions", err)
	}

	if err = s.batch.Set(txid[:], nil, nil); err != nil {
		return false, errors.NewStorageError("could not record a placed transaction", err)
	}

	if s.pending++; s.pending >= diskSeenBatch {
		if err = s.db.commit(s.batch); err != nil {
			return false, errors.NewStorageError("could not record the placed transactions", err)
		}

		s.batch, s.pending = s.db.NewIndexedBatch(), 0
	}

	return false, nil
}

// Close closes the database and removes its directory.
func (s *DiskSeen) Close() error {
	// After a background error a commit may still hold the batch.
	if s.db.failed() == nil {
		_ = s.batch.Close()
	}

	return s.db.close()
}

// scratchFS is the file system of the scratch databases; nil is the operating system's. Tests set it
// to inject disk errors.
var scratchFS vfs.FS

// scratchDB is a pebble database openScratchDB created. It keeps the first error of pebble's
// background work, such as a flush or a compaction that fails on a full volume. Pebble retries a
// failed flush without end, and once the memtables it holds reach the limit every write waits with
// no way to cancel it. commit returns that error instead, even to a write already waiting.
type scratchDB struct {
	*pebble.DB
	dir     string
	fault   atomic.Pointer[error]
	faulted chan struct{}
	once    sync.Once
	// abandoned is set when commit leaves a write waiting in the stall. That write holds pebble's
	// commit lock, so closing the database would wait for it without end.
	abandoned atomic.Bool
}

// failed returns the first background error, or nil.
func (d *scratchDB) failed() error {
	if err := d.fault.Load(); err != nil {
		return errors.NewStorageError("the scratch database %s could not write to disk", d.dir, *err)
	}

	return nil
}

// commit writes a batch, or returns the first background error. A commit that waits in pebble's
// write stall when that error comes is left waiting, and keeps the batch: after an error the owner
// of the batch does not use or close it again.
func (d *scratchDB) commit(b *pebble.Batch) error {
	if err := d.failed(); err != nil {
		return err
	}

	done := make(chan error, 1)

	go func() { done <- b.Commit(pebble.NoSync) }()

	select {
	case err := <-done:
		return err
	case <-d.faulted:
		d.abandoned.Store(true)
		return d.failed()
	}
}

// scratchShape is how a scratch database is used.
type scratchShape struct {
	// memTable is the size of the memtable.
	memTable int64
	// bulk is set for a database that is written in bulk and only read back in key order, with no
	// lookup by key: it runs no compaction, which only rewrites data, and has no Bloom filter.
	bulk bool
}

// openScratchDB creates a pebble database in dir, which must not exist, for data the conversion
// rebuilds on every run: it keeps no write-ahead log and never syncs, and its block cache is
// bounded. Unless the shape is bulk, every level has a Bloom filter, so a lookup of a missing key
// rarely reads a block, and compactions keep the tables a lookup checks few.
func openScratchDB(dir string, merger *pebble.Merger, cacheBytes int64, shape scratchShape) (*scratchDB, error) {
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		return nil, errors.NewProcessingError("%s already exists; the conversion builds its scratch data in a new directory", dir)
	}

	cache := pebble.NewCache(cacheBytes + scratchMemTables*shape.memTable)
	defer cache.Unref()

	opts := &pebble.Options{
		Cache: cache, DisableWAL: true, MemTableSize: uint64(shape.memTable), MemTableStopWritesThreshold: scratchMemTables - 1,
		Merger: merger, Logger: quietLogger{},
	}

	if shape.bulk {
		// Level 0 limits so high that a write never waits on the number of level 0 tables.
		opts.DisableAutomaticCompactions = true
		opts.L0CompactionThreshold, opts.L0StopWritesThreshold, opts.L0CompactionFileThreshold = 1<<20, 1<<20, 1<<30
	} else {
		// Up to four compactions at once, against pebble's default of one: a lookup checks every
		// level 0 table, so a backlog there slows every Add.
		opts.CompactionConcurrencyRange = func() (int, int) { return 1, scratchCompactions }
		for i := range opts.Levels {
			opts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
		}
	}

	// Nothing in the directory has to survive a crash: it must not exist when opened, is removed on
	// close, and no run reads another run's scratch data. A block that was lost still fails its checksum.
	opts.FS = unsyncedFS{FS: vfs.Default}
	if scratchFS != nil {
		opts.FS = unsyncedFS{FS: scratchFS}
	}

	d := &scratchDB{dir: dir, faulted: make(chan struct{})}

	opts.EventListener = &pebble.EventListener{BackgroundError: func(err error) {
		if d.fault.CompareAndSwap(nil, &err) {
			quietLogger{}.Errorf("scratch database %s: %v", dir, err)
			d.once.Do(func() { close(d.faulted) })
		}
	}}

	db, err := pebble.Open(dir, opts)
	if err != nil {
		return nil, errors.NewStorageError("could not create the scratch database %s", dir, err)
	}

	d.DB = db

	return d, nil
}

// unsyncedFS is a file system whose created files and directory handles ignore every sync. A
// database on it still writes, so a full volume still fails the write.
type unsyncedFS struct{ vfs.FS }

func (fs unsyncedFS) Create(name string, category vfs.DiskWriteCategory) (vfs.File, error) {
	return unsynced(fs.FS.Create(name, category))
}

func (fs unsyncedFS) ReuseForWrite(oldname, newname string, category vfs.DiskWriteCategory) (vfs.File, error) {
	return unsynced(fs.FS.ReuseForWrite(oldname, newname, category))
}

func (fs unsyncedFS) OpenDir(name string) (vfs.File, error) {
	return unsynced(fs.FS.OpenDir(name))
}

// Unwrap returns the file system underneath, as vfs.Root expects of a wrapper.
func (fs unsyncedFS) Unwrap() vfs.FS { return fs.FS }

func unsynced(f vfs.File, err error) (vfs.File, error) {
	if err != nil {
		return nil, err
	}

	return unsyncedFile{File: f}, nil
}

type unsyncedFile struct{ vfs.File }

func (unsyncedFile) Sync() error { return nil }

func (unsyncedFile) SyncData() error { return nil }

func (unsyncedFile) SyncTo(int64) (bool, error) { return false, nil }

// quietLogger drops pebble's routine lines, such as one per database opened, and passes on its
// errors.
type quietLogger struct{}

func (quietLogger) Infof(string, ...interface{}) {}

func (quietLogger) Errorf(format string, args ...interface{}) {
	pebble.DefaultLogger.Errorf(format, args...)
}

func (quietLogger) Fatalf(format string, args ...interface{}) {
	pebble.DefaultLogger.Fatalf(format, args...)
}

// close closes the database and removes its directory. After a background error it reports that
// error, and still removes the directory. A database with a write left waiting is not closed: the
// process is ending with the error, and its files go with the directory.
func (d *scratchDB) close() error {
	failed := d.failed()

	if !d.abandoned.Load() {
		if err := d.Close(); err != nil && failed == nil {
			failed = errors.NewStorageError("could not close the scratch database %s", d.dir, err)
		}
	}

	if err := os.RemoveAll(d.dir); err != nil {
		return errors.NewStorageError("could not remove the scratch database %s", d.dir, err)
	}

	return failed
}
