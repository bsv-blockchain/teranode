package validator

import (
	"context"
	"fmt"
	"net/url"
	"testing"

	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	aeroTest "github.com/bsv-blockchain/testcontainers-aerospike-go"
	"github.com/stretchr/testify/require"
)

// aerospikeTestServer is an Aerospike container a test started, or the test is skipped when no
// container can run. Each store it opens uses a set of its own.
type aerospikeTestServer struct {
	host string
	port int
}

func startAerospikeTestServer(t *testing.T) aerospikeTestServer {
	t.Helper()

	ctx := context.Background()

	container, err := aeroTest.RunContainer(ctx, aeroTest.WithImage(test.AerospikeImage))
	test.SkipIfContainerUnavailable(t, err)

	t.Cleanup(func() { _ = container.Terminate(ctx) })

	host, err := container.Host(ctx)
	require.NoError(t, err)

	port, err := container.ServicePort(ctx)
	require.NoError(t, err)

	return aerospikeTestServer{host: host, port: port}
}

// store opens an Aerospike UTXO store on set, with an in-memory external store.
func (s aerospikeTestServer) store(t *testing.T, tSettings *settings.Settings, set string) *teranode_aerospike.Store {
	t.Helper()

	aeroURL, err := url.Parse(fmt.Sprintf("aerospike://%s:%d/test?set=%s&expiration=1m&externalStore=file://./data/externalStore", s.host, s.port, set))
	require.NoError(t, err)

	db, err := teranode_aerospike.New(context.Background(), ulogger.TestLogger{}, tSettings, aeroURL)
	require.NoError(t, err)

	db.SetExternalStore(memory.New())

	return db
}
