package blockvalidation

import (
	"fmt"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	aerospiketest "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	testutil "github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// TestMain stops the containers the tests share, and fails the run if it cannot. CI turns off
// the testcontainers reaper, so nothing else would remove them when this process exits.
func TestMain(m *testing.M) {
	code := m.Run()

	failed := func(what string, err error) {
		fmt.Fprintf(os.Stderr, "terminate shared %s container: %v\n", what, err)

		if code == 0 {
			code = 1
		}
	}

	if err := tpostgres.TerminateSharedContainer(); err != nil {
		failed("postgres", err)
	}

	if sharedAerospike.cleanup != nil {
		if err := sharedAerospike.cleanup(); err != nil {
			failed("aerospike", err)
		}
	}

	os.Exit(code)
}

// sharedAerospike is the one Aerospike container the package's tests share, started by the first
// test that asks for it. Starting one takes seconds, a set of its own takes nothing.
var sharedAerospike struct {
	once    sync.Once
	url     *url.URL
	cleanup func() error
	err     error
	sets    atomic.Int64
}

// sharedAerospikeSet is the URL of a set on the shared Aerospike container that no other caller
// gets, named prefix and a number.
func sharedAerospikeSet(t *testing.T, prefix string) *url.URL {
	t.Helper()

	sharedAerospike.once.Do(func() {
		var raw string

		raw, sharedAerospike.cleanup, sharedAerospike.err = aerospiketest.InitAerospikeContainer()
		if sharedAerospike.err == nil {
			sharedAerospike.url, sharedAerospike.err = url.Parse(raw)
		}
	})

	testutil.SkipIfContainerUnavailable(t, sharedAerospike.err)
	require.NoError(t, sharedAerospike.err)

	u := *sharedAerospike.url
	q := u.Query()
	q.Set("set", fmt.Sprintf("%s%d", prefix, sharedAerospike.sets.Add(1)))
	u.RawQuery = q.Encode()

	return &u
}
