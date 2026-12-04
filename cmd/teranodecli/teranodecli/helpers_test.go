package teranodecli

import (
	"os"
	"os/exec"
	"strings"
)

// cliChildArgsEnv carries the arguments runCLIChild hands to Start in the child process.
const cliChildArgsEnv = "TERANODE_CLI_CHILD_ARGS"

// runCLIChild runs Start with args in a copy of this test binary, through the test named testName, which
// calls startCLIChild first, since Start can exit. It returns the child's output and exit error.
func runCLIChild(testName string, args ...string) (string, error) {
	cmd := exec.Command(os.Args[0], "-test.run=^"+testName+"$") //nolint:gosec // re-runs this test binary
	cmd.Env = append(os.Environ(), cliChildArgsEnv+"="+strings.Join(args, " "))

	out, err := cmd.CombinedOutput()

	return string(out), err
}

// startCLIChild runs Start with runCLIChild's arguments when this process is its child, and reports
// whether it was.
func startCLIChild() bool {
	args := os.Getenv(cliChildArgsEnv)
	if args == "" {
		return false
	}

	Start(strings.Fields(args), "test", "test")

	return true
}
