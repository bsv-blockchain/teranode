package file

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// staleTempAge is how old a leftover temp file must be before the sweep at store open removes
// it. Several processes can share one store directory (the k8s operator mounts one volume into
// every service pod), so a temp younger than this may be another process's live write. Most
// writes finish in seconds, and a streamed body's file changes each time 1 MiB is written out.
// The age is only an inactivity test: a live write that has not touched its temp for an hour,
// because its source or disk stalled, is removed too. Removing that temp fails the write's
// publish; it never publishes a wrong file.
const staleTempAge = time.Hour

// tempFileName matches the names createTempSibling gives in-progress writes:
// ".<final name>.<random digits>.tmp". Nothing else in a store has this shape; the health
// check's "health-check-*.tmp" has no leading dot.
var tempFileName = regexp.MustCompile(`^\..+\.[0-9]+\.tmp$`)

var (
	prometheusBlobStoreStaleTempFilesRemoved = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "teranode", Subsystem: "blob", Name: "file_stale_temp_files_removed_total",
		Help: "Leftover temp files of interrupted writes removed by the file blob store's sweep at open",
	})
	prometheusBlobStoreStaleTempBytesRemoved = promauto.NewCounter(prometheus.CounterOpts{
		Namespace: "teranode", Subsystem: "blob", Name: "file_stale_temp_bytes_removed_total",
		Help: "Bytes of leftover temp files removed by the file blob store's sweep at open",
	})
)

// sweptStorePaths records the store directories this process has already swept, so the many
// File instances one process opens on the same directory sweep it once.
var sweptStorePaths sync.Map

// sweepStaleTempFilesOnce starts the sweep of path in the background, the first time this
// process opens a store there.
func (s *File) sweepStaleTempFilesOnce() {
	if _, swept := sweptStorePaths.LoadOrStore(s.path, struct{}{}); swept {
		return
	}

	go s.sweepStaleTempFiles(time.Now().Add(-staleTempAge))
}

// sweepStaleTempFiles removes temp files whose modification time is before cutoff. A write that
// fails cleans up its own temp, so most of these are left by an OOM, a kill or a crash, or by the
// crash window in renameTempFile, where the temp is a second link to a published blob and removing
// it frees only that name. A live write inactive since cutoff is removed too, and its publish fails.
func (s *File) sweepStaleTempFiles(cutoff time.Time) (files int, bytes int64) {
	start := time.Now()

	var walkErrors int

	var firstWalkErr error

	_ = filepath.WalkDir(s.path, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			// A directory we cannot read: note it, skip it, keep going.
			walkErrors++
			if firstWalkErr == nil {
				firstWalkErr = err
			}

			return nil
		}

		if entry.IsDir() || !tempFileName.MatchString(entry.Name()) {
			return nil
		}

		info, err := entry.Info()
		if err != nil {
			// Gone since the directory was read: nothing to do. Anything else is reported below.
			if !os.IsNotExist(err) {
				walkErrors++
				if firstWalkErr == nil {
					firstWalkErr = err
				}
			}

			return nil
		}

		if !info.ModTime().Before(cutoff) {
			return nil
		}

		if err := os.Remove(path); err != nil {
			if !os.IsNotExist(err) {
				s.logger.Warnf("[File] store %s: failed to remove leftover temp file %s: %v", s.path, path, err)
			}

			return nil
		}

		files++
		bytes += info.Size()

		return nil
	})
	if walkErrors > 0 {
		// Let the next store opened on this directory in this process try again.
		sweptStorePaths.Delete(s.path)

		s.logger.Warnf("[File] store %s: leftover temp file sweep could not read %d entries, first: %v", s.path, walkErrors, firstWalkErr)
	}

	if files > 0 {
		prometheusBlobStoreStaleTempFilesRemoved.Add(float64(files))
		prometheusBlobStoreStaleTempBytesRemoved.Add(float64(bytes))

		s.logger.Infof("[File] store %s: removed %d leftover temp files of interrupted writes (%d bytes), took %s",
			s.path, files, bytes, time.Since(start).Round(time.Millisecond))
	}

	return files, bytes
}
