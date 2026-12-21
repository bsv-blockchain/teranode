//go:build failpoints

package failpoint

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// helperEnv selects the failpoint the re-executed test binary injects.
const helperEnv = "FAILPOINT_TEST_HELPER_INJECT"

// TestHelperProcess is run as a subprocess by the tests below. It injects the
// failpoint named in helperEnv and exits 0 if the process survives.
func TestHelperProcess(t *testing.T) {
	name := os.Getenv(helperEnv)
	if name == "" {
		t.Skip("helper process only")
	}

	Inject(name)
	os.Exit(0)
}

func runHelper(t *testing.T, armedEnv, inject string, extraEnv ...string) (int, string) {
	t.Helper()

	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperProcess$") //nolint:gosec // re-executes this test binary
	cmd.Env = append(append(os.Environ(), EnvVar+"="+armedEnv, helperEnv+"="+inject), extraEnv...)

	out, err := cmd.CombinedOutput()
	require.NotNil(t, cmd.ProcessState, "helper did not run: %v", err)

	return cmd.ProcessState.ExitCode(), string(out)
}

func TestInjectArmedExits(t *testing.T) {
	code, out := runHelper(t, "other, "+UTXOSpendBeforeCreate, UTXOSpendBeforeCreate)

	require.Equal(t, 1, code)
	require.Contains(t, out, HitMarker+UTXOSpendBeforeCreate)
}

func TestInjectUnarmedReturns(t *testing.T) {
	code, out := runHelper(t, BlockAssemblyPersistBeforeAddBlock, UTXOSpendBeforeCreate)

	require.Equal(t, 0, code, out)
	require.NotContains(t, out, HitMarker)
}

// A file in the failpoint directory arms its point once: the point removes it as it fires, so the
// restarted process runs on, and a file for another point arms nothing.
func TestInjectArmedByFileFiresOnce(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, FileName(BlockAssemblyConflictBeforeAck))
	require.NoError(t, os.WriteFile(file, nil, 0o600))

	code, out := runHelper(t, "", UTXOConflictIntentBegun, DirEnvVar+"="+dir)
	require.Equal(t, 0, code, out)
	require.FileExists(t, file)

	code, out = runHelper(t, "", BlockAssemblyConflictBeforeAck, DirEnvVar+"="+dir)
	require.Equal(t, 1, code)
	require.Contains(t, out, HitMarker+BlockAssemblyConflictBeforeAck)
	require.NoFileExists(t, file)

	code, out = runHelper(t, "", BlockAssemblyConflictBeforeAck, DirEnvVar+"="+dir)
	require.Equal(t, 0, code, out)
}

// A hold point waits while its hold file exists and returns once the file is removed, without
// exiting the process.
func TestHoldWaitsForItsFile(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(DirEnvVar, dir)

	mu.Lock()
	fileDir = dir
	mu.Unlock()

	t.Cleanup(func() {
		mu.Lock()
		fileDir = ""
		mu.Unlock()
	})

	Hold(BlockAssemblyHoldBlockAnnouncement) // no file: returns at once

	file := filepath.Join(dir, FileName(BlockAssemblyHoldBlockAnnouncement)+HoldSuffix)
	require.NoError(t, os.WriteFile(file, nil, 0o600))

	done := make(chan struct{})

	go func() {
		Hold(BlockAssemblyHoldBlockAnnouncement)
		close(done)
	}()

	select {
	case <-done:
		t.Fatal("Hold returned while its file exists")
	case <-time.After(3 * holdPoll):
	}

	require.NoError(t, os.Remove(file))

	select {
	case <-done:
	case <-time.After(10 * holdPoll):
		t.Fatal("Hold did not return after its file was removed")
	}
}

// An error point fails while its fail file exists, and only then.
func TestFailsWhileItsFileExists(t *testing.T) {
	dir := t.TempDir()

	mu.Lock()
	fileDir = dir
	mu.Unlock()

	t.Cleanup(func() {
		mu.Lock()
		fileDir = ""
		mu.Unlock()
	})

	require.False(t, Fails(BlockAssemblySubtreeStoreWrite))

	file := filepath.Join(dir, FileName(BlockAssemblySubtreeStoreWrite)+FailSuffix)
	require.NoError(t, os.WriteFile(file, nil, 0o600))
	require.True(t, Fails(BlockAssemblySubtreeStoreWrite))
	require.True(t, Fails(BlockAssemblySubtreeStoreWrite), "it keeps failing until the file is removed")

	require.NoError(t, os.Remove(file))
	require.False(t, Fails(BlockAssemblySubtreeStoreWrite))
}

func TestEnableDisable(t *testing.T) {
	const name = "test/enable-disable"

	Enable(name)
	mu.RLock()
	_, ok := armed[name]
	mu.RUnlock()
	require.True(t, ok)

	Disable(name)
	Inject(name) // must not exit
}
