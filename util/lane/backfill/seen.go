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

// scratchCompactions is how many compactions a scratch database may run at once.
const scratchCompactions = 4

// scratchMemTable is the size of a scratch database's memtable, and scratchMemTables how many it
// holds at once while no iterator is open: pebble's limit before it stalls writes, plus one it keeps
// for reuse. Pebble reserves each memtable's size from the block cache, so openScratchDB adds that
// much to the cache it is asked for; without it a 64 MiB cache holds no block at all. An open
// iterator keeps the memtables it started with reserved after they flush, so while one runs beside
// writes (the index's Resolve) blocks can get less than the size asked for.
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

	db, err := openScratchDB(dir, nil, int64(cacheMiB)<<20)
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

// openScratchDB creates a pebble database in dir, which must not exist, for data the conversion
// rebuilds on every run: it keeps no write-ahead log, its block cache is bounded, and every level
// has a Bloom filter, so a lookup of a missing key rarely reads a block.
func openScratchDB(dir string, merger *pebble.Merger, cacheBytes int64) (*scratchDB, error) {
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		return nil, errors.NewProcessingError("%s already exists; the conversion builds its scratch data in a new directory", dir)
	}

	cache := pebble.NewCache(cacheBytes + scratchMemTables*scratchMemTable)
	defer cache.Unref()

	opts := &pebble.Options{
		Cache: cache, DisableWAL: true, MemTableSize: scratchMemTable, MemTableStopWritesThreshold: scratchMemTables - 1,
		Merger: merger, Logger: quietLogger{},
	}
	// Up to four compactions at once, against pebble's default of one: a lookup checks every
	// level 0 table, so a backlog there slows every Add.
	opts.CompactionConcurrencyRange = func() (int, int) { return 1, scratchCompactions }
	for i := range opts.Levels {
		opts.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
	}

	if scratchFS != nil {
		opts.FS = scratchFS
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
