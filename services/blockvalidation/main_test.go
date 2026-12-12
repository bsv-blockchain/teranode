package blockvalidation

import (
	"fmt"
	"net/url"
	"os"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/bsv-blockchain/teranode/errors"
	aerospiketest "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	testutil "github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// TestMain stops the containers the tests share. CI turns off the testcontainers reaper, so
// nothing else would remove them when this process exits.
func TestMain(m *testing.M) {
	os.Exit(stopSharedContainers(m.Run(), sharedContainerStops()))
}

// terminateSharedPostgres stops the shared PostgreSQL container; a test replaces it.
var terminateSharedPostgres = tpostgres.TerminateSharedContainer

// sharedContainerStops stops each container the package's tests share.
func sharedContainerStops() []sharedContainerStop {
	return []sharedContainerStop{
		{name: "postgres", stop: func() error { return terminateSharedPostgres() }},
		{name: "aerospike", stop: func() error {
			if sharedAerospike.cleanup == nil {
				return nil
			}

			return sharedAerospike.cleanup()
		}},
	}
}

type sharedContainerStop struct {
	name string
	stop func() error
}

// stopSharedContainers stops every container and returns the exit code for a run that ended with
// code: 1 if a passing run could not stop one, so a leaked container fails the job.
func stopSharedContainers(code int, stops []sharedContainerStop) int {
	for _, s := range stops {
		if err := s.stop(); err != nil {
			fmt.Fprintf(os.Stderr, "terminate shared %s container: %v\n", s.name, err)

			if code == 0 {
				code = 1
			}
		}
	}

	return code
}

func TestStopSharedContainers(t *testing.T) {
	t.Run("TestMain stops both shared containers", func(t *testing.T) {
		var stopped []string

		postgres, aerospike := terminateSharedPostgres, sharedAerospike.cleanup
		t.Cleanup(func() { terminateSharedPostgres, sharedAerospike.cleanup = postgres, aerospike })

		terminateSharedPostgres = func() error { stopped = append(stopped, "postgres"); return nil }
		sharedAerospike.cleanup = func() error { stopped = append(stopped, "aerospike"); return nil }

		require.Equal(t, 0, stopSharedContainers(0, sharedContainerStops()))
		require.Equal(t, []string{"postgres", "aerospike"}, stopped)
	})

	ok := func() error { return nil }
	broken := func() error { return errors.NewError("terminate failed") }

	for _, tc := range []struct {
		name      string
		code      int
		postgres  func() error
		aerospike func() error
		wantCode  int
	}{
		{name: "both stop", code: 0, postgres: ok, aerospike: ok, wantCode: 0},
		{name: "postgres fails", code: 0, postgres: broken, aerospike: ok, wantCode: 1},
		{name: "aerospike fails", code: 0, postgres: ok, aerospike: broken, wantCode: 1},
		{name: "failed run keeps its code", code: 2, postgres: broken, aerospike: broken, wantCode: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stopped []string

			stop := func(name string, fn func() error) sharedContainerStop {
				return sharedContainerStop{name: name, stop: func() error {
					stopped = append(stopped, name)
					return fn()
				}}
			}

			code := stopSharedContainers(tc.code, []sharedContainerStop{
				stop("postgres", tc.postgres), stop("aerospike", tc.aerospike),
			})
			require.Equal(t, tc.wantCode, code)
			require.Equal(t, []string{"postgres", "aerospike"}, stopped, "every container is stopped, even after one fails")
		})
	}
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
