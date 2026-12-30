//go:build !race

package seeder

// raceEnabled reports whether the race detector is on; it slows the byte-by-byte search for a record
// start so much that a test of it at the real 64 MiB size skips under it.
const raceEnabled = false
