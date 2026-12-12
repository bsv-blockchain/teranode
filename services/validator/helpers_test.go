package validator

import (
	"context"
	"fmt"
	"net/url"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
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

// immatureFixture is the setup the release tests share, on a set of its own at height: three mined
// coins, one per output of an old coinbase, and a coinbase of height itself, still immature.
type immatureFixture struct {
	db         *teranode_aerospike.Store
	privateKey *bec.PrivateKey
	publicKey  *bec.PublicKey
	coins      []*bt.Tx
	immature   *bt.Tx
}

func newImmatureFixture(t *testing.T, server aerospikeTestServer, tSettings *settings.Settings, set string, height uint32) immatureFixture {
	t.Helper()

	ctx := context.Background()

	db := server.store(t, tSettings, set)
	require.NoError(t, db.SetBlockState(height, 1_000_000_000))

	privateKey, publicKey := bec.PrivateKeyFromBytes([]byte("THIS_IS_A_DETERMINISTIC_PRIVATE_KEY"))
	coinbaseTx := transactions.Create(t, transactions.WithCoinbaseData(100, "/Test miner/"), transactions.WithP2PKHOutputs(3, 10e8, publicKey))
	immature := transactions.Create(t, transactions.WithCoinbaseData(height, "/immature/"), transactions.WithP2PKHOutputs(1, 50e8, publicKey))

	coins := make([]*bt.Tx, 3)
	for i := range coins {
		coins[i] = transactions.Create(t, transactions.WithPrivateKey(privateKey), transactions.WithInput(coinbaseTx, uint32(i)), transactions.WithP2PKHOutputs(1, 5e8, publicKey)) //nolint:gosec // test data
		_, err := db.Create(ctx, coins[i], height-1)
		require.NoError(t, err)
	}

	_, _, err := db.SpendAndCreate(ctx, immature, height, utxo.WithSetCoinbase(true), utxo.WithCreateOnly())
	require.NoError(t, err)

	return immatureFixture{db: db, privateKey: privateKey, publicKey: publicKey, coins: coins, immature: immature}
}
