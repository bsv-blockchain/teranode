//go:build !failpoints

package failpoint

// Inject is a no-op in builds without the "failpoints" tag.
func Inject(string) {}

// Hold is a no-op in builds without the "failpoints" tag.
func Hold(string) {}

// Fails always reports false in builds without the "failpoints" tag.
func Fails(string) bool { return false }
