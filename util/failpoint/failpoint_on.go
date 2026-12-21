//go:build failpoints

package failpoint

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// holdPoll is how often a held point checks whether its hold file is gone.
const holdPoll = 200 * time.Millisecond

var (
	mu       sync.RWMutex
	loadOnce sync.Once
	armed    = map[string]struct{}{}
	fileDir  string
)

func load() {
	loadOnce.Do(func() {
		mu.Lock()
		defer mu.Unlock()

		for _, name := range strings.Split(os.Getenv(EnvVar), ",") {
			if name = strings.TrimSpace(name); name != "" {
				armed[name] = struct{}{}
			}
		}

		fileDir = os.Getenv(DirEnvVar)
	})
}

// Enable arms the named failpoint in-process.
func Enable(name string) {
	load()
	mu.Lock()
	armed[name] = struct{}{}
	mu.Unlock()
}

// Disable disarms the named failpoint in-process.
func Disable(name string) {
	load()
	mu.Lock()
	delete(armed, name)
	mu.Unlock()
}

// Inject terminates the process with exit code 1 if the named failpoint is armed, by name or by a
// file in the failpoint directory. A file arms it once: it is removed before the process exits.
func Inject(name string) {
	load()
	mu.RLock()
	_, ok := armed[name]
	dir := fileDir
	mu.RUnlock()

	if !ok && dir != "" {
		ok = os.Remove(filepath.Join(dir, FileName(name))) == nil
	}

	if !ok {
		return
	}

	_, _ = fmt.Fprintf(os.Stderr, "%s%s\n", HitMarker, name)

	os.Exit(1)
}

// Hold blocks while the file FileName(name)+HoldSuffix exists in the failpoint directory, and
// returns at once without one. It never crashes the process: it lets a test stop one goroutine
// at a seam while the rest of the process runs on.
func Hold(name string) {
	load()
	mu.RLock()
	dir := fileDir
	mu.RUnlock()

	if dir == "" {
		return
	}

	file := filepath.Join(dir, FileName(name)+HoldSuffix)
	if _, err := os.Stat(file); err != nil {
		return
	}

	_, _ = fmt.Fprintf(os.Stderr, "%s%s\n", HoldMarker, name)

	for {
		time.Sleep(holdPoll)

		if _, err := os.Stat(file); err != nil {
			return
		}
	}
}

// Fails reports whether the error point is failing: whether the file FileName(name)+FailSuffix
// exists in the failpoint directory. The caller returns an error of its own when it is.
func Fails(name string) bool {
	load()
	mu.RLock()
	dir := fileDir
	mu.RUnlock()

	if dir == "" {
		return false
	}

	_, err := os.Stat(filepath.Join(dir, FileName(name)+FailSuffix))

	return err == nil
}
