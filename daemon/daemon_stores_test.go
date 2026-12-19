package daemon

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/settings"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/stores/txmetacache"
	utxostore "github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	utxofactory "github.com/bsv-blockchain/teranode/stores/utxo/factory"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/nullstore"
	"github.com/bsv-blockchain/teranode/stores/utxo/pebble"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/kafka"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lane/audit"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

type txmetaCaptureProducer struct {
	recordingProducer
	starts   int
	messages []*kafka.Message
}

func (p *txmetaCaptureProducer) Start(context.Context, chan *kafka.Message) {
	p.starts++
}

func (p *txmetaCaptureProducer) TryPublish(message *kafka.Message) bool {
	p.messages = append(p.messages, message)
	return true
}

func TestGetUtxoStoreWiresCreatingConflictDeletes(t *testing.T) {
	originalStore, originalProducer, originalFinished := newMainUtxoStore, getKafkaTxmetaEvictionAsyncProducer, laneConversionFinished
	t.Cleanup(func() {
		newMainUtxoStore = originalStore
		getKafkaTxmetaEvictionAsyncProducer = originalProducer
		laneConversionFinished = originalFinished
	})

	raw := &aerospike.Store{}
	producer := &txmetaCaptureProducer{}
	laneConversionFinished = func(context.Context, *Stores, ulogger.Logger, *settings.Settings) (bool, error) {
		return false, nil
	}
	newMainUtxoStore = func(context.Context, ulogger.Logger, *settings.Settings) (utxostore.Store, error) {
		return raw, nil
	}
	getKafkaTxmetaEvictionAsyncProducer = func(context.Context, ulogger.Logger, *settings.Settings) (kafka.KafkaAsyncProducerI, error) {
		return producer, nil
	}

	stores := &Stores{}
	appSettings := &settings.Settings{}
	appSettings.UtxoStore.LaneMigration = settings.LaneMigrationOff
	store, err := stores.GetUtxoStore(context.Background(), ulogger.TestLogger{}, appSettings)
	require.NoError(t, err)
	require.Same(t, raw, store)
	require.Equal(t, 1, producer.starts)

	hash := chainhash.Hash{1}
	require.NotNil(t, raw.CreatingConflictEvictor())
	raw.CreatingConflictEvictor()([]chainhash.Hash{hash})
	require.Len(t, producer.messages, 1)
	require.Equal(t, hash[:], producer.messages[0].Key)
	require.Equal(t, txmetacache.EncodeDeleteBatch([]chainhash.Hash{hash}), producer.messages[0].Value)
}

// laneSource answers for the blockchain service: a lease on lane 9, grants of 1,000 positions.
type laneSource struct {
	high   atomic.Uint64
	opens  atomic.Int64
	holder atomic.Value // the holder named on the last open
}

func (s *laneSource) grant() lane.Grant {
	last := s.high.Add(1000)

	return lane.Grant{Lane: 9, First: last - 999, Last: last}
}

func (s *laneSource) OpenLaneLease(_ context.Context, holder string) (lane.LeaseID, lane.Grant, error) {
	s.opens.Add(1)
	s.holder.Store(holder)

	return lane.LeaseID{9}, s.grant(), nil
}

func (s *laneSource) RenewLaneLease(_ context.Context, r lane.Renewal) (lane.RenewResult, error) {
	if !r.WantGrant {
		return lane.RenewResult{}, nil
	}

	return lane.RenewResult{Granted: true, Grant: s.grant()}, nil
}

func (s *laneSource) ReleaseLaneLease(context.Context, lane.Release) (bool, error) {
	return false, nil
}

// closeCountingStore counts Close calls on the store GetUtxoStore opened.
type closeCountingStore struct {
	utxostore.Store
	closes atomic.Int64
}

// Unwrap lets utxostore.As find the real store's lane position hook.
func (s *closeCountingStore) Unwrap() utxostore.Store {
	return s.Store
}

func (s *closeCountingStore) Close(ctx context.Context) error {
	s.closes.Add(1)

	return s.Store.Close(ctx)
}

// laneStoreFixture points the two seams of GetUtxoStore at a sqlitememory store and a test lease
// source, and restores them afterwards. Those seams are package vars, so these tests do not run
// in parallel.
func laneStoreFixture(t *testing.T, name string, lanePositions bool, source func() (lane.LeaseSource, error)) (*settings.Settings, *closeCountingStore) {
	t.Helper()

	appSettings := settings.NewSettings()
	if lanePositions {
		appSettings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	}
	appSettings.DataFolder = t.TempDir()
	appSettings.ClientName = "lane-test"

	storeURL, err := url.Parse("sqlitememory:///" + name)
	require.NoError(t, err)

	inner, err := utxosql.New(context.Background(), ulogger.TestLogger{}, appSettings, storeURL)
	require.NoError(t, err)

	opened := &closeCountingStore{Store: inner}

	origStore, origSource, origFinished := newMainUtxoStore, laneLeaseSource, laneConversionFinished

	t.Cleanup(func() {
		newMainUtxoStore, laneLeaseSource, laneConversionFinished = origStore, origSource, origFinished
	})

	laneConversionFinished = func(context.Context, *Stores, ulogger.Logger, *settings.Settings) (bool, error) {
		return false, nil
	}

	newMainUtxoStore = func(context.Context, ulogger.Logger, *settings.Settings) (utxostore.Store, error) {
		return opened, nil
	}

	laneLeaseSource = func(context.Context, *Stores, ulogger.Logger, *settings.Settings) (lane.LeaseSource, error) {
		return source()
	}

	return appSettings, opened
}

// In a process that runs the blockchain service, the lane lease goes to the daemon's own blockchain
// store, so the release at shutdown needs no gRPC server, and the next lease continues the lane.
func TestLaneLeaseSourceInAProcessWithTheBlockchainService(t *testing.T) {
	appSettings := settings.NewSettings()
	appSettings.DataFolder = t.TempDir()

	storeURL, err := url.Parse("sqlitememory:///lane-source-in-process")
	require.NoError(t, err)

	appSettings.BlockChain.StoreURL = storeURL

	d := &Stores{blockchainInProcess: true}
	t.Cleanup(func() {
		if d.mainBlockchainStore != nil {
			_ = d.mainBlockchainStore.Close(context.Background())
		}
	})

	src, err := laneLeaseSource(t.Context(), d, ulogger.TestLogger{}, appSettings)
	require.NoError(t, err)
	require.NotNil(t, d.mainBlockchainStore, "the source uses the daemon's blockchain store")

	id, g, err := src.OpenLaneLease(t.Context(), "lane-test@host")
	require.NoError(t, err)

	already, err := src.ReleaseLaneLease(t.Context(), lane.Release{Lease: id, Lane: g.Lane, LastTaken: g.First + 41, Handover: true})
	require.NoError(t, err)
	require.False(t, already)

	_, next, err := src.OpenLaneLease(t.Context(), "lane-test@host")
	require.NoError(t, err)
	require.Equal(t, g.Lane, next.Lane)
	require.Equal(t, g.First+42, next.First)
}

// With the flag off nothing about lane positions runs: no lease source is asked for, and a create
// writes no position.
func TestGetUtxoStoreWithLaneMigrationOffGivesNoSource(t *testing.T) {
	appSettings, opened := laneStoreFixture(t, "lane_off", false, func() (lane.LeaseSource, error) {
		require.Fail(t, "with the flag off nothing asks for a lease source")

		return nil, nil
	})

	d := &Stores{}

	store, err := d.GetUtxoStore(context.Background(), ulogger.TestLogger{}, appSettings)
	require.NoError(t, err)
	require.Same(t, opened, store)

	root := tests.BuildMultiWorkload(t, 0xe5, 1, 1).Roots[0]

	_, _, err = store.SpendAndCreate(context.Background(), root, 900, utxostore.WithCreateOnly())
	require.NoError(t, err)

	md, err := opened.Get(context.Background(), root.TxIDChainHash(), fields.LanePosition)
	require.NoError(t, err)
	require.Equal(t, lane.None, md.LanePosition)
}

// At shadow the process's one store gets one source, and a create takes a position.
func TestGetUtxoStoreWithLaneMigrationShadowGivesTheStoreASource(t *testing.T) {
	ctx := context.Background()

	appSettings, opened := laneStoreFixture(t, "lane_on", true, func() (lane.LeaseSource, error) {
		return &laneSource{}, nil
	})

	d := &Stores{}

	store, err := d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(ctx)) })

	again, err := d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
	require.NoError(t, err)
	require.Same(t, store, again, "one store, so one allocator and one lane per process")

	root := tests.BuildMultiWorkload(t, 0xe6, 1, 1).Roots[0]

	_, _, err = store.SpendAndCreate(ctx, root, 900, utxostore.WithCreateOnly())
	require.NoError(t, err)

	md, err := opened.Get(ctx, root.TxIDChainHash(), fields.LanePosition)
	require.NoError(t, err)
	require.Equal(t, lane.Pack(9, 1), md.LanePosition)

	// The daemon owns the allocator's lease, and closes it with its other clients.
	var allocators int

	for _, client := range d.constructedClients {
		if allocator, ok := client.(*lane.Allocator); ok {
			allocators++

			require.NoError(t, allocator.Close())
		}
	}

	require.Equal(t, 1, allocators, "the allocator is retained for close, once")
}

// At shadow, a process that runs no service creating records asks for no lease source and holds no
// allocator, so it takes no lane, and a create through its store fails and writes nothing.
func TestGetUtxoStoreWithLaneMigrationShadowTakesNoLeaseInAProcessThatDoesNotCreate(t *testing.T) {
	ctx := context.Background()

	appSettings, _ := laneStoreFixture(t, "lane_no_creator", true, func() (lane.LeaseSource, error) {
		require.Fail(t, "a process that creates no records asks for no lease source")

		return nil, nil
	})

	storeURL, err := url.Parse("sqlitememory:///lane_no_creator_factory")
	require.NoError(t, err)

	appSettings.UtxoStore.UtxoStore = storeURL
	newMainUtxoStore = func(ctx context.Context, logger ulogger.Logger, s *settings.Settings) (utxostore.Store, error) {
		return utxofactory.NewStore(ctx, logger, s, "main", false)
	}

	d := &Stores{skipLaneLease: true}

	store, err := d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(ctx)) })

	root := tests.BuildMultiWorkload(t, 0xe7, 1, 1).Roots[0]

	_, _, err = store.SpendAndCreate(ctx, root, 900, utxostore.WithCreateOnly())
	require.Error(t, err, "the factory's unconfigured source refuses the position")

	_, err = store.Get(ctx, root.TxIDChainHash())
	require.Error(t, err, "no record was written")

	for _, client := range d.constructedClients {
		_, ok := client.(*lane.Allocator)
		require.False(t, ok, "no allocator is retained")
	}
}

// plainStore has only what utxo.Store promises, so it cannot take lane positions and has nothing to
// unwrap to.
type plainStore struct {
	utxostore.Store
}

func storeWithoutLanePositions(t *testing.T, name string, appSettings *settings.Settings) utxostore.Store {
	t.Helper()

	if name == "null" {
		store, err := nullstore.NewNullStore()
		require.NoError(t, err)

		return store
	}

	storeURL, err := url.Parse("pebble:///lane_no_taker")
	require.NoError(t, err)

	store, err := pebble.New(context.Background(), ulogger.TestLogger{}, appSettings, storeURL)
	require.NoError(t, err)

	return store
}

func TestGetUtxoStoreWithLaneMigrationShadowRefusesAStoreThatCannotTakeThem(t *testing.T) {
	for _, name := range []string{"null", "pebble"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			var built int

			appSettings, supported := laneStoreFixture(t, "lane_retry_"+name, true, func() (lane.LeaseSource, error) {
				built++

				return &laneSource{}, nil
			})
			t.Cleanup(func() { require.NoError(t, supported.Close(ctx)) })

			opened := &closeCountingStore{Store: storeWithoutLanePositions(t, name, appSettings)}
			t.Cleanup(func() {
				if opened.closes.Load() == 0 {
					require.NoError(t, opened.Close(ctx))
				}
			})
			newMainUtxoStore = func(context.Context, ulogger.Logger, *settings.Settings) (utxostore.Store, error) {
				return opened, nil
			}

			d := &Stores{}
			store, err := d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
			require.Error(t, err)
			require.ErrorIs(t, err, errors.ErrConfiguration)
			require.Contains(t, err.Error(), "utxostore_laneMigration=shadow")
			require.Nil(t, store)
			require.Nil(t, d.mainUtxoStore, "a refused store must not become the singleton")
			require.Nil(t, d.rawUtxoStore)
			require.Equal(t, int64(1), opened.closes.Load(), "the refused store is closed")
			require.Zero(t, built, "no lease client is built for an unsupported store")
			require.Empty(t, d.constructedClients, "no allocator is retained")

			newMainUtxoStore = func(context.Context, ulogger.Logger, *settings.Settings) (utxostore.Store, error) {
				return supported, nil
			}
			store, err = d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
			require.NoError(t, err, "a retry can open a supported store")
			require.Same(t, supported, store)
			require.Equal(t, 1, built)
			require.Len(t, d.constructedClients, 1)
			require.NoError(t, d.constructedClients[0].Close())
		})
	}
}

func TestGetUtxoStoreWithLaneMigrationOffAllowsAStoreThatCannotTakeThem(t *testing.T) {
	for _, name := range []string{"null", "pebble"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			appSettings, unused := laneStoreFixture(t, "lane_off_"+name, false, func() (lane.LeaseSource, error) {
				require.Fail(t, "migration off must not build a lease client")

				return nil, nil
			})
			t.Cleanup(func() { require.NoError(t, unused.Close(ctx)) })

			opened := &closeCountingStore{Store: storeWithoutLanePositions(t, name, appSettings)}
			t.Cleanup(func() { require.NoError(t, opened.Close(ctx)) })
			newMainUtxoStore = func(context.Context, ulogger.Logger, *settings.Settings) (utxostore.Store, error) {
				return opened, nil
			}

			d := &Stores{}
			store, err := d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
			require.NoError(t, err)
			require.Same(t, opened, store)
			require.Zero(t, opened.closes.Load(), "the accepted store remains open")
			require.Empty(t, d.constructedClients)
		})
	}
}

// A failure to get a lease source must close the store it opened and leave the singleton unset, so a retry
// starts clean rather than returning a nil store or leaking the first one.
func TestGetUtxoStoreClosesTheStoreWhenTheSourceFails(t *testing.T) {
	ctx := context.Background()

	failing := true

	appSettings, opened := laneStoreFixture(t, "lane_fail", true, func() (lane.LeaseSource, error) {
		if failing {
			return nil, errors.NewServiceError("no blockchain client")
		}

		return &laneSource{}, nil
	})

	d := &Stores{}

	store, err := d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
	require.Error(t, err)
	require.Nil(t, store)
	require.Nil(t, d.mainUtxoStore, "a failure leaves the singleton unset")
	require.Equal(t, int64(1), opened.closes.Load(), "the store just opened is closed")

	failing = false

	store, err = d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
	require.NoError(t, err, "a retry starts clean")
	require.NotNil(t, store)
}

// At shadow the process asks whether the conversion has finished and is strict only once it has; a
// failed read stops the start. At off a process that creates records asks too and refuses once the
// conversion is complete; one that takes no lease asks nothing.
func TestGetUtxoStoreDecidesStrictLaneInput(t *testing.T) {
	ctx := context.Background()

	origWait := laneStrictReadWait
	require.Equal(t, time.Minute, origWait, "the start waits a minute for the answer")
	laneStrictReadWait = 50 * time.Millisecond

	t.Cleanup(func() { laneStrictReadWait = origWait })

	tests := []struct {
		name       string
		shadow     bool
		noLease    bool
		noInput    bool
		finished   bool
		finishErr  error
		wantAsked  int
		wantStrict bool
		wantErr    bool
		hang       bool
		// silentService points the process at a blockchain service that accepts the connection
		// and never replies, so the client cannot even finish connecting.
		silentService bool
		// noChainStore runs the blockchain service in process with no blockchain store configured.
		noChainStore bool
		// inProcessRecord runs the blockchain service in process over a real store whose one
		// conversion segment is recorded complete, so the real "newest segment complete" read decides.
		inProcessRecord bool
		// remoteRecord asks a blockchain service over gRPC, through the real one-shot client factory,
		// over a real store whose conversion is recorded complete.
		remoteRecord bool
	}{
		{name: "shadow, in process, the store records the conversion complete", shadow: true, inProcessRecord: true, wantStrict: true},
		{name: "shadow, over gRPC, the store records the conversion complete", shadow: true, remoteRecord: true, wantStrict: true},
		{name: "shadow, conversion finished", shadow: true, finished: true, wantAsked: 1, wantStrict: true},
		{name: "shadow, conversion not finished", shadow: true, wantAsked: 1},
		{name: "shadow, record unreadable", shadow: true, finishErr: errors.NewServiceError("no blockchain"), wantAsked: 1, wantErr: true},
		{name: "shadow, no answer in time", shadow: true, hang: true, wantAsked: 1, wantErr: true},
		{name: "shadow, no connection in time", shadow: true, silentService: true, wantErr: true},
		{name: "shadow, in process, no blockchain store", shadow: true, noChainStore: true, wantErr: true},
		{name: "shadow, no lane lease, conversion finished", shadow: true, noLease: true, finished: true, wantAsked: 1, wantStrict: true},
		{name: "shadow, no lane input", shadow: true, noLease: true, noInput: true, finished: true},
		{name: "off, conversion finished", finished: true, wantAsked: 1, wantErr: true},
		{name: "off, conversion not finished", wantAsked: 1},
		{name: "off, no lane lease, conversion finished", noLease: true, finished: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			appSettings, opened := laneStoreFixture(t, "lane_strict_"+strings.ReplaceAll(tt.name, " ", "_"), tt.shadow, func() (lane.LeaseSource, error) {
				return &laneSource{}, nil
			})

			asked := 0

			var window time.Duration

			laneConversionFinished = func(context.Context, *Stores, ulogger.Logger, *settings.Settings) (bool, error) {
				asked++

				return tt.finished, tt.finishErr
			}

			d := &Stores{skipLaneLease: tt.noLease, skipLaneStrict: tt.noInput}

			if tt.hang {
				// The real read, through the in-process client, against a store that never answers.
				laneConversionFinished = realLaneConversionFinished
				d.blockchainInProcess = true
				d.mainBlockchainStore = &silentConversionStore{Store: conversionBlockchainStore(t, false), asked: &asked, window: &window}
			}

			if tt.silentService {
				laneConversionFinished = realLaneConversionFinished
				appSettings.BlockChain.GRPCAddress = silentListener(t)
				appSettings.BlockChain.MaxRetries = 0
			}

			if tt.noChainStore {
				laneConversionFinished = realLaneConversionFinished
				d.blockchainInProcess = true
				appSettings.BlockChain.StoreURL = nil
			}

			if tt.inProcessRecord {
				laneConversionFinished = realLaneConversionFinished
				d.blockchainInProcess = true
				d.mainBlockchainStore = conversionBlockchainStore(t, true)
			}

			var (
				clientCloses atomic.Int64
				afterClose   error
				ctxAtClose   error
			)

			if tt.remoteRecord {
				laneConversionFinished = realLaneConversionFinished

				appSettings.BlockChain.GRPCAddress = conversionBlockchainService(t, appSettings, conversionBlockchainStore(t, true))

				// The full wait, so the read's context outlives the check made inside Close.
				laneStrictReadWait = time.Minute

				t.Cleanup(func() { laneStrictReadWait = 50 * time.Millisecond })

				origClient := newLaneStrictClient
				newLaneStrictClient = func(ctx context.Context, logger ulogger.Logger, s *settings.Settings) (blockchain.ClientI, error) {
					client, err := origClient(ctx, logger, s)
					if err != nil {
						return nil, err
					}

					return &closeCountingClient{ClientI: client, closes: &clientCloses, ctx: ctx, afterClose: &afterClose, ctxAtClose: &ctxAtClose}, nil
				}

				t.Cleanup(func() { newLaneStrictClient = origClient })
			}

			started := time.Now()

			store, err := d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
			require.Equal(t, tt.wantAsked, asked)

			if tt.hang {
				require.Positive(t, window, "the read has a deadline")
				require.LessOrEqual(t, window, laneStrictReadWait, "no later than the start's wait")
			}

			if tt.silentService {
				// Unbounded, the client gives up on its own after about 30 s.
				require.Less(t, time.Since(started), laneStrictReadWait+2*time.Second, "the start gives up when the read wait runs out")
			}

			if tt.wantErr {
				// At shadow the record could not be read; at off it says the conversion is complete.
				want := errors.ErrServiceUnavailable
				if !tt.shadow {
					want = errors.ErrConfiguration
				}

				require.ErrorIs(t, err, want)
				require.Nil(t, store)
				require.Nil(t, d.mainUtxoStore, "a failure leaves the singleton unset")
				require.Equal(t, int64(1), opened.closes.Load(), "the store just opened is closed")

				return
			}

			require.NoError(t, err)

			t.Cleanup(func() { require.NoError(t, store.Close(ctx)) })

			require.Equal(t, tt.wantStrict, appSettings.UtxoStore.LaneStrict())

			if tt.remoteRecord {
				require.Equal(t, int64(1), clientCloses.Load(), "the one-shot client is closed once it has answered")

				// Checked inside Close while the read's context is live, since its end also closes it.
				require.NoError(t, ctxAtClose, "the read's context was live when the connection was checked")
				require.Error(t, afterClose, "the close shuts the client's connection")
				for _, retained := range d.constructedClients {
					_, isLaneStrict := retained.(*closeCountingClient)
					require.False(t, isLaneStrict, "and is not kept for shutdown")
				}
			}
		})
	}
}

// gatedLaneSource opens no lease until its gate closes, as a blockchain service that has not come up
// yet. It counts its opens and its closes.
type gatedLaneSource struct {
	laneSource
	gate   chan struct{}
	closes atomic.Int64
}

func (s *gatedLaneSource) OpenLaneLease(ctx context.Context, holder string) (lane.LeaseID, lane.Grant, error) {
	select {
	case <-s.gate:
		return s.laneSource.OpenLaneLease(ctx, holder)
	case <-ctx.Done():
		return lane.LeaseID{}, lane.Grant{}, ctx.Err()
	}
}

func (s *gatedLaneSource) Close() error {
	s.closes.Add(1)

	return nil
}

// shortenLaneFirstGrantWait sets how long the start waits for its first grant, until the test ends.
func shortenLaneFirstGrantWait(t *testing.T, wait time.Duration) {
	t.Helper()

	orig := laneFirstGrantWait
	laneFirstGrantWait = wait

	t.Cleanup(func() { laneFirstGrantWait = orig })
}

// GetUtxoStore at shadow returns only once the allocator holds a lease and a grant, so the first
// create waits for nothing.
func TestGetUtxoStoreWaitsForTheFirstLaneGrant(t *testing.T) {
	ctx := context.Background()

	source := &gatedLaneSource{gate: make(chan struct{})}

	appSettings, _ := laneStoreFixture(t, "lane_first_grant", true, func() (lane.LeaseSource, error) {
		return source, nil
	})

	var opened atomic.Bool

	go func() {
		time.Sleep(200 * time.Millisecond)
		opened.Store(true)
		close(source.gate)
	}()

	d := &Stores{}

	store, err := d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
	require.NoError(t, err)
	require.True(t, opened.Load(), "the store was published before the lease opened")
	require.Same(t, store, d.mainUtxoStore)
	require.Equal(t, int64(1), source.opens.Load())

	closeLaneStore(t, d, store)

	require.Len(t, d.constructedClients, 1)

	allocator, ok := d.constructedClients[0].(*lane.Allocator)
	require.True(t, ok)
	require.NoError(t, allocator.Ready(), "the allocator holds a lease")

	takeCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()

	position, err := allocator.Next(takeCtx)
	require.NoError(t, err, "a position is there at once, from the first grant")
	require.Equal(t, lane.Pack(9, 1), position)
}

// A lease source that gives no grant within laneFirstGrantWait fails the start: no store is
// published, the store just opened is closed, and the allocator closes the source.
func TestGetUtxoStoreFailsWhenTheLaneSourceGivesNoGrantInTime(t *testing.T) {
	ctx := context.Background()

	shortenLaneFirstGrantWait(t, 100*time.Millisecond)

	source := &gatedLaneSource{gate: make(chan struct{})}

	appSettings, opened := laneStoreFixture(t, "lane_no_grant", true, func() (lane.LeaseSource, error) {
		return source, nil
	})

	d := &Stores{}

	store, err := d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
	require.ErrorContains(t, err, "no lane grant within")
	require.Nil(t, store)
	require.Nil(t, d.mainUtxoStore, "a failure leaves the singleton unset")
	require.Equal(t, int64(1), opened.closes.Load(), "the store just opened is closed")
	require.Equal(t, int64(1), source.closes.Load(), "the allocator closed the lease source")
	require.Empty(t, d.constructedClients, "a failed allocator is not retained")
}

// A step this build does not implement fails before the store opens, so a node configured for a
// later step never runs a step it only half has, and utxoset never gains its column for it.
func TestGetUtxoStoreRefusesLaneMigrationRows(t *testing.T) {
	appSettings, opened := laneStoreFixture(t, "lane_rows", false, func() (lane.LeaseSource, error) {
		require.Fail(t, "a refused step asks for no lease source")

		return nil, nil
	})
	appSettings.UtxoStore.LaneMigration = settings.LaneMigrationRows

	newMainUtxoStore = func(context.Context, ulogger.Logger, *settings.Settings) (utxostore.Store, error) {
		require.Fail(t, "a refused step opens no store")

		return nil, nil
	}

	d := &Stores{}

	store, err := d.GetUtxoStore(context.Background(), ulogger.TestLogger{}, appSettings)
	require.Error(t, err)
	require.Contains(t, err.Error(), "utxostore_laneMigration=rows")
	require.Nil(t, store)
	require.Nil(t, d.mainUtxoStore)
	require.Zero(t, opened.closes.Load())
}

// Lease timings that would let two holders use one lane fail the store's open at shadow.
// The timings are checked before the lease client is built, so a misconfigured process dials
// nothing.
func TestGetUtxoStoreRefusesLeaseTimingsWhereStopIsNotBeforeClose(t *testing.T) {
	var built atomic.Int64

	appSettings, _ := laneStoreFixture(t, "lane_timings", true, func() (lane.LeaseSource, error) {
		built.Add(1)

		return &laneSource{}, nil
	})
	appSettings.BlockChain.LaneLeaseStopAfter = appSettings.BlockChain.LaneLeaseCloseAfter

	d := &Stores{}

	_, err := d.GetUtxoStore(context.Background(), ulogger.TestLogger{}, appSettings)
	require.Error(t, err)
	require.Contains(t, err.Error(), "blockchain_laneLeaseStopAfter")
	require.Zero(t, built.Load(), "no lease client is built for timings that are refused")
}

// closeLaneStore closes the allocator the daemon retained, then the store, when the test ends.
func closeLaneStore(t *testing.T, d *Stores, store utxostore.Store) {
	t.Helper()

	t.Cleanup(func() {
		for _, client := range d.constructedClients {
			if allocator, ok := client.(*lane.Allocator); ok {
				require.NoError(t, allocator.Close())
			}
		}

		require.NoError(t, store.Close(context.Background()))
	})
}

// The allocator goes to the real store, before any test wrapper. A wrapper that hides the store's
// lane position hook must not leave the store without a source.
func TestGetUtxoStoreGivesTheSourceToTheStoreBeneathAWrapper(t *testing.T) {
	ctx := context.Background()

	appSettings, opened := laneStoreFixture(t, "lane_wrapped", true, func() (lane.LeaseSource, error) {
		return &laneSource{}, nil
	})

	d := &Stores{wrappers: StoreWrappers{UtxoStore: func(inner utxostore.Store) utxostore.Store {
		return &plainStore{Store: inner}
	}}}

	store, err := d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
	require.NoError(t, err)
	closeLaneStore(t, d, store)

	root := tests.BuildMultiWorkload(t, 0xe7, 1, 1).Roots[0]

	_, _, err = store.SpendAndCreate(ctx, root, 900, utxostore.WithCreateOnly())
	require.NoError(t, err)

	md, err := opened.Get(ctx, root.TxIDChainHash(), fields.LanePosition)
	require.NoError(t, err)
	require.Equal(t, lane.Pack(9, 1), md.LanePosition)
}

// In a process that creates records the lease is open before GetUtxoStore returns, so a create
// does not open another.
func TestGetUtxoStoreTakesTheLeaseBeforeItReturns(t *testing.T) {
	ctx := context.Background()
	source := &laneSource{}

	appSettings, _ := laneStoreFixture(t, "lane_eager", true, func() (lane.LeaseSource, error) {
		return source, nil
	})

	d := &Stores{}

	store, err := d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)
	require.NoError(t, err)
	closeLaneStore(t, d, store)
	require.Equal(t, int64(1), source.opens.Load(), "no create yet, and the lease is open")

	root := tests.BuildMultiWorkload(t, 0xe8, 1, 1).Roots[0]

	_, _, err = store.SpendAndCreate(ctx, root, 900, utxostore.WithCreateOnly())
	require.NoError(t, err)
	require.Equal(t, int64(1), source.opens.Load(), "the first create opens no second lease")

	// The holder names the process and its host, so two pods with one client name stay apart in
	// lane_lease and lane_handout.
	hostname, err := os.Hostname()
	require.NoError(t, err)
	require.Equal(t, appSettings.ClientName+"@"+hostname, source.holder.Load())
}

// closingLaneSource is a lease source with a Close, as the real blockchain client has, so the daemon
// would retain it if it were wired to.
type closingLaneSource struct {
	laneSource
}

func (s *closingLaneSource) Close() error { return nil }

// The allocator runs on its lease timings, each from its own setting, and is the only client the
// daemon retains for it: the allocator closes its own lease client after the release, so a daemon
// that also closed that client would close it before the release could go out.
func TestGetUtxoStoreBuildsTheAllocatorFromItsLeaseSettings(t *testing.T) {
	appSettings, _ := laneStoreFixture(t, "lane_timings_wired", true, func() (lane.LeaseSource, error) {
		return &closingLaneSource{}, nil
	})
	appSettings.BlockChain.LaneLeaseRenewInterval = 7 * time.Second
	appSettings.BlockChain.LaneLeaseStopAfter = 11 * time.Second
	appSettings.BlockChain.LaneLeaseCloseAfter = 13 * time.Second

	d := &Stores{}

	store, err := d.GetUtxoStore(context.Background(), ulogger.TestLogger{}, appSettings)
	require.NoError(t, err)
	closeLaneStore(t, d, store)

	require.Len(t, d.constructedClients, 1, "only the allocator is retained, not its lease client")

	allocator, ok := d.constructedClients[0].(*lane.Allocator)
	require.True(t, ok)
	require.Equal(t, lane.Timings{Renew: 7 * time.Second, Stop: 11 * time.Second}, allocator.Timings())
}

// refusingReleaseSource is laneSource whose release always fails, as one sent to a blockchain
// service that has already stopped does.
type refusingReleaseSource struct {
	laneSource
}

func (s *refusingReleaseSource) ReleaseLaneLease(context.Context, lane.Release) (bool, error) {
	return false, errors.NewServiceUnavailableError("blockchain service stopped")
}

// lockedWarnRecorder keeps every warning logged through it. Unlike warnRecorder it is safe to log
// to from the allocator's own goroutine.
type lockedWarnRecorder struct {
	ulogger.TestLogger
	mu    sync.Mutex
	warns []string
}

func (l *lockedWarnRecorder) Warnf(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.warns = append(l.warns, fmt.Sprintf(format, args...))
}

func (l *lockedWarnRecorder) warnings() []string {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]string(nil), l.warns...)
}

// The allocator logs through the daemon's logger, so a release that fails at shutdown, the case of a
// process that also runs the blockchain service, is seen in the log rather than lost.
func TestGetUtxoStoreGivesTheAllocatorTheDaemonLogger(t *testing.T) {
	ctx := context.Background()

	appSettings, _ := laneStoreFixture(t, "lane_logger", true, func() (lane.LeaseSource, error) {
		return &refusingReleaseSource{}, nil
	})

	logger := &lockedWarnRecorder{}
	d := &Stores{}

	store, err := d.GetUtxoStore(ctx, logger, appSettings)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, store.Close(ctx)) })

	root := tests.BuildMultiWorkload(t, 0xe7, 1, 1).Roots[0]
	_, _, err = store.SpendAndCreate(ctx, root, 900, utxostore.WithCreateOnly())
	require.NoError(t, err)

	require.Len(t, d.constructedClients, 1)
	require.NoError(t, d.constructedClients[0].(*lane.Allocator).Close())

	require.Condition(t, func() bool {
		for _, w := range logger.warnings() {
			if strings.Contains(w, "could not release the lease on lane 9") {
				return true
			}
		}

		return false
	}, "the failed release is logged through the daemon's logger, got %q", logger.warnings())
}

// realLaneConversionFinished is laneConversionFinished before any test replaces it.
var realLaneConversionFinished = laneConversionFinished

// realRecordFreshLaneConversion is the real request to record a start from nothing.
var realRecordFreshLaneConversion = recordFreshLaneConversion

// conversionBlockchainStore opens a sqlitememory blockchain store, with one historical conversion
// segment recorded complete when converted is set.
func conversionBlockchainStore(t *testing.T, converted bool) blockchainstore.Store {
	t.Helper()

	ctx := context.Background()

	storeURL, err := url.Parse("sqlitememory:///conversion_" + strings.NewReplacer("/", "_", " ", "_", ",", "").Replace(t.Name()))
	require.NoError(t, err)

	store, err := blockchainsql.New(ulogger.TestLogger{}, storeURL, test.CreateBaseTestSettings(t))
	require.NoError(t, err)

	if !converted {
		return store
	}

	segment := lane.ConversionSegment{
		ID: 1, First: 1_000_001, PrefixLast: 1_000_003, Last: 1_000_003,
		SourceTipBlockID: 900_000, SourceTipHash: chainhash.Hash{0xEE}, ManifestDigest: chainhash.Hash{1},
	}

	require.NoError(t, store.InsertLaneConversionSegment(ctx, segment))
	require.NoError(t, store.InsertLaneConversionBlocks(ctx, 1, []lane.ConversionBlock{{Seq: 0, BlockID: 700_000, Height: 700_000, First: 1_000_001, Count: 3}}))
	require.NoError(t, store.CompleteLaneConversionSegment(ctx, 1, chainhash.Hash{1}))

	return store
}

// emptyConversionBlockchainStore is an in-memory blockchain store whose one conversion segment
// assigns no position and is recorded complete, as a store synced at shadow records.
func emptyConversionBlockchainStore(t *testing.T) blockchainstore.Store {
	t.Helper()

	store := conversionBlockchainStore(t, false)
	segment := lane.ConversionSegment{
		ID: 1, First: lane.BackfillFirstPosition, PrefixLast: lane.BackfillFirstPosition - 1, Last: lane.BackfillFirstPosition - 1,
		SourceTipBlockID: 900_000, SourceTipHash: chainhash.Hash{0xEE}, ManifestDigest: chainhash.Hash{1},
	}

	require.NoError(t, store.InsertLaneConversionSegment(context.Background(), segment))
	require.NoError(t, store.CompleteLaneConversionSegment(context.Background(), 1, chainhash.Hash{1}))

	return store
}

// Rows and lanes start only once the newest conversion segment is complete; shadow starts either
// way and is strict only after it; off starts only before it, retrying until a read succeeds, or
// when the service predates the conversion.
func TestDecideLaneStrictRefusesRowsBeforeTheConversion(t *testing.T) {
	orig, origRetry := laneConversionFinished, laneConversionReadRetry
	t.Cleanup(func() { laneConversionFinished, laneConversionReadRetry = orig, origRetry })

	laneConversionReadRetry = time.Millisecond

	tests := []struct {
		name       string
		step       settings.LaneMigration
		finished   bool
		readErr    error
		readErrs   []error // errors of the first reads, before the read answers finished or readErr
		cancelled  bool
		emptyStore bool // the real read, in process, over a store whose empty segment is complete
		wantErr    error
		wantStrict bool
		wantAsked  int // 1 when zero
	}{
		{name: "rows, conversion complete", step: settings.LaneMigrationRows, finished: true, wantStrict: true},
		{name: "rows, conversion not complete", step: settings.LaneMigrationRows, wantErr: errors.ErrConfiguration, wantAsked: 2},
		{name: "lanes, conversion not complete", step: settings.LaneMigrationLanes, wantErr: errors.ErrConfiguration, wantAsked: 2},
		{name: "rows, record unreadable", step: settings.LaneMigrationRows, readErr: errors.NewServiceError("no blockchain"), wantErr: errors.ErrServiceUnavailable},
		{name: "rows, empty segment complete in the store", step: settings.LaneMigrationRows, emptyStore: true, wantStrict: true},
		{name: "shadow, empty segment complete in the store", step: settings.LaneMigrationShadow, emptyStore: true, wantStrict: true},
		{name: "shadow, conversion not complete", step: settings.LaneMigrationShadow},
		{name: "off, conversion complete", step: settings.LaneMigrationOff, finished: true, wantErr: errors.ErrConfiguration},
		{name: "off, empty segment complete in the store", step: settings.LaneMigrationOff, emptyStore: true, wantErr: errors.ErrConfiguration},
		{name: "off, conversion not complete", step: settings.LaneMigrationOff},
		{name: "off, service down then up, conversion complete", step: settings.LaneMigrationOff, readErrs: []error{errors.NewServiceError("no blockchain"), errors.NewServiceError("no blockchain")}, finished: true, wantErr: errors.ErrConfiguration, wantAsked: 3},
		{name: "off, service down then up, conversion not complete", step: settings.LaneMigrationOff, readErrs: []error{errors.NewServiceError("no blockchain")}, wantAsked: 2},
		{name: "off, service never answers before the start is cancelled", step: settings.LaneMigrationOff, readErr: errors.NewServiceError("no blockchain"), cancelled: true, wantErr: errors.ErrServiceUnavailable},
		{name: "off, service older than the conversion", step: settings.LaneMigrationOff, readErr: &blockchain.LaneConversionUnsupportedError{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			appSettings := test.CreateBaseTestSettings(t)
			appSettings.UtxoStore.LaneMigration = tt.step

			asked := 0
			laneConversionFinished = func(context.Context, *Stores, ulogger.Logger, *settings.Settings) (bool, error) {
				asked++
				if asked <= len(tt.readErrs) {
					return false, tt.readErrs[asked-1]
				}

				return tt.finished, tt.readErr
			}

			d := &Stores{}

			if tt.emptyStore {
				laneConversionFinished = orig
				d.blockchainInProcess = true
				d.mainBlockchainStore = emptyConversionBlockchainStore(t)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			if tt.cancelled {
				cancel()
			}

			err := d.decideLaneStrict(ctx, ulogger.TestLogger{}, appSettings, nil)
			if !tt.emptyStore {
				wantAsked := max(tt.wantAsked, 1)
				require.Equal(t, wantAsked, asked, "the conversion record is read until it answers")
			}

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.wantStrict, appSettings.UtxoStore.LaneStrict())
		})
	}
}

// At rows and lanes a node starting from nothing (both stores empty) records the conversion complete at
// genesis and starts; its next start reads that record. Anything else refuses as before and records
// nothing, unless another process recorded it meanwhile; shadow records nothing.
func TestDecideLaneStrictStartsFromNothing(t *testing.T) {
	origFinished, origRecord := laneConversionFinished, recordFreshLaneConversion
	t.Cleanup(func() { laneConversionFinished, recordFreshLaneConversion = origFinished, origRecord })

	laneConversionFinished, recordFreshLaneConversion = realLaneConversionFinished, realRecordFreshLaneConversion

	tests := []struct {
		name       string
		step       settings.LaneMigration
		utxoRecord bool // the UTXO store holds one transaction
		blockAbove bool // the blockchain store holds a block above genesis
		noProber   bool // the UTXO store cannot show it holds no record
		remote     bool // the blockchain service is reached over gRPC
		probeErr   bool // the UTXO store cannot answer whether it holds a record
		// recordedByAnother: another process records the start from nothing after this one's first read.
		recordedByAnother bool
		viaGetUtxoStore   bool  // the process opens its store through GetUtxoStore
		recordErr         error // the blockchain service's answer to the record call
		rereadErr         error // the answer to the second read of the conversion record
		cancelInProbe     bool  // the start is cancelled while the UTXO store is probed
		wantStarts        bool
		wantRecorded      bool
		wantUnavailable   bool // the start fails as a store that could not answer, not a refusal
		wantReason        string
	}{
		{name: "lanes, both stores empty", step: settings.LaneMigrationLanes, wantStarts: true, wantRecorded: true},
		{name: "lanes, both stores empty, over gRPC", step: settings.LaneMigrationLanes, remote: true, wantStarts: true, wantRecorded: true},
		{name: "rows, both stores empty", step: settings.LaneMigrationRows, wantStarts: true, wantRecorded: true},
		{name: "shadow, both stores empty", step: settings.LaneMigrationShadow, wantStarts: true},
		{name: "lanes, a UTXO record", step: settings.LaneMigrationLanes, utxoRecord: true, wantReason: "the UTXO store holds records"},
		{name: "lanes, both stores empty, through GetUtxoStore", step: settings.LaneMigrationLanes, viaGetUtxoStore: true, wantStarts: true, wantRecorded: true},
		{name: "lanes, a block above genesis", step: settings.LaneMigrationLanes, blockAbove: true, wantReason: "above genesis"},
		{name: "lanes, a block above genesis, over gRPC", step: settings.LaneMigrationLanes, blockAbove: true, remote: true, wantReason: "above genesis"},
		{name: "lanes, the UTXO store cannot answer", step: settings.LaneMigrationLanes, probeErr: true, wantUnavailable: true, wantReason: "could not read whether the UTXO store holds a record"},
		{name: "lanes, another process recorded it and wrote a record", step: settings.LaneMigrationLanes, utxoRecord: true, recordedByAnother: true, wantStarts: true, wantRecorded: true},
		{name: "lanes, a blockchain service too old to record", step: settings.LaneMigrationLanes, recordErr: &blockchain.LaneConversionUnsupportedError{}, wantReason: "refused to record"},
		{name: "lanes, the blockchain store cannot record", step: settings.LaneMigrationLanes, recordErr: errors.NewStorageError("store down"), wantUnavailable: true, wantReason: "store down"},
		{name: "lanes, a UTXO record, the second read fails", step: settings.LaneMigrationLanes, utxoRecord: true, rereadErr: errors.NewServiceError("no blockchain"), wantUnavailable: true, wantReason: "historical lane conversion has finished"},
		{name: "lanes, the start cancelled during the probe", step: settings.LaneMigrationLanes, cancelInProbe: true, wantUnavailable: true, wantReason: "context canceled"},
		{name: "lanes, the UTXO store cannot answer, the start cancelled before the second read", step: settings.LaneMigrationLanes, probeErr: true, rereadErr: context.Canceled, wantUnavailable: true, wantReason: "context canceled"},
		{name: "lanes, a UTXO record, the start cancelled before the second read", step: settings.LaneMigrationLanes, utxoRecord: true, rereadErr: context.Canceled, wantUnavailable: true, wantReason: "context canceled"},
		{name: "lanes, a UTXO record and a block above genesis", step: settings.LaneMigrationLanes, utxoRecord: true, blockAbove: true, wantReason: "the UTXO store holds records"},
		{name: "lanes, a UTXO store that cannot show it is empty", step: settings.LaneMigrationLanes, noProber: true, wantReason: "cannot show"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			appSettings := test.CreateBaseTestSettings(t)
			appSettings.UtxoStore.LaneMigration = tt.step

			chain := conversionBlockchainStore(t, false)

			if tt.blockAbove {
				genesis, _, err := chain.GetBestBlockHeader(ctx)
				require.NoError(t, err)

				_, _, err = chain.StoreBlock(ctx, blockAboveGenesis(t, genesis.Hash()), "")
				require.NoError(t, err)
			}

			var (
				utxoStore utxostore.Store
				sqlStore  *utxosql.Store
				failing   *failingProber
			)

			if tt.noProber {
				null, err := nullstore.NewNullStore()
				require.NoError(t, err)

				utxoStore = null
			} else {
				storeURL, err := url.Parse("sqlitememory:///fresh_" + strings.NewReplacer(" ", "_", ",", "").Replace(t.Name()))
				require.NoError(t, err)

				sqlStore, err = utxosql.New(ctx, ulogger.TestLogger{}, appSettings, storeURL)
				require.NoError(t, err)

				t.Cleanup(func() { require.NoError(t, sqlStore.Close(ctx)) })

				if tt.utxoRecord {
					_, err = sqlStore.Create(ctx, freshStartTx(t), 0)
					require.NoError(t, err)
				}

				utxoStore = sqlStore

				if tt.probeErr {
					failing = &failingProber{Store: sqlStore}
					utxoStore = failing
				}
			}

			decideCtx, cancelDecide := context.WithCancel(ctx)
			t.Cleanup(cancelDecide)

			if tt.cancelInProbe {
				utxoStore = &cancellingProber{Store: sqlStore, cancel: cancelDecide}
			}

			reads := 0

			d := &Stores{blockchainInProcess: true, mainBlockchainStore: chain}
			if tt.remote {
				d = &Stores{}
				appSettings.BlockChain.GRPCAddress = conversionBlockchainService(t, appSettings, chain)
			}

			if tt.recordedByAnother {
				require.NoError(t, realRecordFreshLaneConversion(ctx, d, ulogger.TestLogger{}, appSettings))

				// This process read the record before the other one wrote it.
				laneConversionFinished = func(ctx context.Context, d *Stores, logger ulogger.Logger, s *settings.Settings) (bool, error) {
					reads++
					if reads == 1 {
						return false, nil
					}

					return realLaneConversionFinished(ctx, d, logger, s)
				}

				t.Cleanup(func() { laneConversionFinished = realLaneConversionFinished })
			}

			if tt.recordErr != nil {
				recordFreshLaneConversion = func(context.Context, *Stores, ulogger.Logger, *settings.Settings) error {
					return tt.recordErr
				}

				t.Cleanup(func() { recordFreshLaneConversion = realRecordFreshLaneConversion })
			}

			if tt.rereadErr != nil {
				laneConversionFinished = func(ctx context.Context, d *Stores, logger ulogger.Logger, s *settings.Settings) (bool, error) {
					reads++
					if reads == 2 {
						return false, tt.rereadErr
					}

					return realLaneConversionFinished(ctx, d, logger, s)
				}

				t.Cleanup(func() { laneConversionFinished = realLaneConversionFinished })
			}

			if tt.cancelInProbe {
				laneConversionFinished = func(ctx context.Context, d *Stores, logger ulogger.Logger, s *settings.Settings) (bool, error) {
					reads++

					return realLaneConversionFinished(ctx, d, logger, s)
				}

				t.Cleanup(func() { laneConversionFinished = realLaneConversionFinished })
			}

			decide := func() error {
				return d.decideLaneStrict(decideCtx, ulogger.TestLogger{}, appSettings, utxoStore)
			}

			if tt.viaGetUtxoStore {
				appSettings.UtxoStore.UnminedTxRetention = appSettings.GlobalBlockHeightRetention - 1

				origStore, origSource := newMainUtxoStore, laneLeaseSource
				t.Cleanup(func() { newMainUtxoStore, laneLeaseSource = origStore, origSource })

				newMainUtxoStore = func(context.Context, ulogger.Logger, *settings.Settings) (utxostore.Store, error) {
					return utxoStore, nil
				}
				laneLeaseSource = func(context.Context, *Stores, ulogger.Logger, *settings.Settings) (lane.LeaseSource, error) {
					return &laneSource{}, nil
				}

				decide = func() error {
					d.mainUtxoStore = nil
					_, err := d.GetUtxoStore(ctx, ulogger.TestLogger{}, appSettings)

					return err
				}
			}

			err := decide()

			segments, segErr := chain.LaneConversionSegments(ctx)
			require.NoError(t, segErr)

			if !tt.wantStarts {
				want := errors.ErrConfiguration
				if tt.wantUnavailable {
					want = errors.ErrServiceUnavailable
				}

				require.ErrorIs(t, err, want)
				require.ErrorContains(t, err, tt.wantReason)

				if errors.Is(tt.rereadErr, context.Canceled) {
					require.ErrorIs(t, err, context.Canceled, "a cancelled start stays a clean shutdown")
				}

				if failing != nil {
					require.True(t, failing.sawDeadline, "the probe is bounded")
					require.LessOrEqual(t, failing.left, laneStrictReadWait, "by the conversion read wait")
				}

				if tt.cancelInProbe {
					require.ErrorIs(t, err, context.Canceled)
					require.Equal(t, 1, reads, "a cancelled start does not read the record again")
				}

				require.Empty(t, segments, "nothing is recorded")

				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.step != settings.LaneMigrationShadow, appSettings.UtxoStore.LaneStrict())

			if !tt.wantRecorded {
				require.Empty(t, segments)

				return
			}

			require.Len(t, segments, 1)
			require.Equal(t, lane.BackfillFirstPosition-1, segments[0].Last, "an empty segment")

			complete, completeErr := chain.LaneConversionComplete(ctx, segments[0].ID)
			require.NoError(t, completeErr)
			require.True(t, complete)
			require.NoError(t, chain.RecordFreshLaneConversion(ctx, segments[0], audit.FreshStartDigest(segments[0])), "recorded with the fresh-start audit digest")

			// The next start reads the record, even once the node holds records.
			if !tt.utxoRecord {
				_, err = sqlStore.Create(ctx, freshStartTx(t), 0)
				require.NoError(t, err)
			}

			require.NoError(t, decide())
			require.True(t, appSettings.UtxoStore.LaneStrict())

			again, segErr := chain.LaneConversionSegments(ctx)
			require.NoError(t, segErr)
			require.Equal(t, segments, again)
		})
	}
}

// failingProber is a UTXO store that cannot answer whether it holds a record.
type failingProber struct {
	*utxosql.Store
	sawDeadline bool
	left        time.Duration // how long the probe had
}

func (f *failingProber) HoldsNoRecords(ctx context.Context) (bool, error) {
	var deadline time.Time

	deadline, f.sawDeadline = ctx.Deadline()
	f.left = time.Until(deadline)

	return false, errors.NewStorageError("no answer")
}

// cancellingProber is a UTXO store whose probe sees the start cancelled, and holds records.
type cancellingProber struct {
	*utxosql.Store
	cancel context.CancelFunc
}

func (c *cancellingProber) HoldsNoRecords(context.Context) (bool, error) {
	c.cancel()

	return false, nil
}

// blockAboveGenesis is a block at height 1 on genesis.
func blockAboveGenesis(t *testing.T, genesis *chainhash.Hash) *model.Block {
	t.Helper()

	merkleRoot, err := chainhash.NewHashFromStr("6c487efd5e078c65988f78a52f6d9438a7a9eaf1b9446f78e692e81e8d593970")
	require.NoError(t, err)

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	return &model.Block{
		Header:           &model.BlockHeader{Version: 1, Timestamp: 1729259727, HashPrevBlock: genesis, HashMerkleRoot: merkleRoot, Bits: *bits},
		Height:           1,
		CoinbaseTx:       freshStartTx(t),
		TransactionCount: 1,
		Subtrees:         []*chainhash.Hash{},
	}
}

// freshStartTx is a coinbase transaction, as a record for the UTXO store.
func freshStartTx(t *testing.T) *bt.Tx {
	t.Helper()

	tx, err := bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff17030100002f6d312d65752f29c267ffea1adb87f33b398fffffffff03ac505763000000001976a914c362d5af234dd4e1f2a1bfbcab90036d38b0aa9f88acaa505763000000001976a9143c22b6d9ba7b50b6d6e615c69d11ecb2ba3db14588acaa505763000000001976a914b7177c7deb43f3869eabc25cfd9f618215f34d5588ac00000000")
	require.NoError(t, err)

	return tx
}

// A complete conversion stops off from starting; a reopened segment lets off start and leaves shadow
// lenient; completing a segment again makes shadow strict and stops off again.
func TestDecideLaneStrictAcrossAReopen(t *testing.T) {
	orig := laneConversionFinished
	t.Cleanup(func() { laneConversionFinished = orig })

	laneConversionFinished = realLaneConversionFinished

	ctx := context.Background()
	store := emptyConversionBlockchainStore(t)
	d := &Stores{blockchainInProcess: true, mainBlockchainStore: store}

	decide := func(step settings.LaneMigration) (bool, error) {
		appSettings := test.CreateBaseTestSettings(t)
		appSettings.UtxoStore.LaneMigration = step
		err := d.decideLaneStrict(ctx, ulogger.TestLogger{}, appSettings, nil)

		return appSettings.UtxoStore.LaneStrict(), err
	}

	_, err := decide(settings.LaneMigrationOff)
	require.ErrorIs(t, err, errors.ErrConfiguration)
	require.ErrorContains(t, err, "teranode-cli convert-lane-history --reopen --manifest")

	reopened := lane.ConversionSegment{
		ID: 2, First: lane.BackfillFirstPosition, PrefixLast: lane.BackfillFirstPosition - 1, Last: lane.BackfillFirstPosition - 1,
		SourceTipBlockID: 900_001, SourceTipHash: chainhash.Hash{0xEF}, ManifestDigest: chainhash.Hash{2},
	}
	require.NoError(t, store.InsertLaneConversionSegment(ctx, reopened))

	_, err = decide(settings.LaneMigrationOff)
	require.NoError(t, err)

	strict, err := decide(settings.LaneMigrationShadow)
	require.NoError(t, err)
	require.False(t, strict)

	require.NoError(t, store.CompleteLaneConversionSegment(ctx, 2, chainhash.Hash{3}))

	strict, err = decide(settings.LaneMigrationShadow)
	require.NoError(t, err)
	require.True(t, strict)

	_, err = decide(settings.LaneMigrationOff)
	require.ErrorIs(t, err, errors.ErrConfiguration)
}

// closeCountingClient wraps a real blockchain client, counts its closes and closes the client. Right
// after it closes the client it calls it once more and keeps that call's error in afterClose, and
// the error of ctx, the context the client was built on, in ctxAtClose.
type closeCountingClient struct {
	blockchain.ClientI
	closes     *atomic.Int64
	ctx        context.Context
	afterClose *error
	ctxAtClose *error
}

func (c *closeCountingClient) Close() error {
	c.closes.Add(1)

	closer, ok := c.ClientI.(interface{ Close() error })
	if !ok {
		return nil
	}

	err := closer.Close()

	if c.afterClose != nil {
		_, *c.afterClose = c.ClientI.LaneConversionFinished(context.Background())
		*c.ctxAtClose = c.ctx.Err()
	}

	return err
}

// conversionBlockchainService serves a blockchain service over gRPC on a local port, over store, and
// returns its address.
func conversionBlockchainService(t *testing.T, appSettings *settings.Settings, store blockchainstore.Store) string {
	t.Helper()

	ctx := context.Background()

	authority, err := blockchain.New(ctx, ulogger.TestLogger{}, appSettings, store, nil, blockchain.FSMStateRUNNING.String())
	require.NoError(t, err)
	require.NoError(t, authority.Init(ctx))
	authority.SetSubscriptionManagerReadyForTesting(true)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	server := grpc.NewServer()
	blockchain_api.RegisterBlockchainAPIServer(server, authority)

	go server.Serve(lis) //nolint:errcheck // ends with Stop

	t.Cleanup(server.Stop)

	return lis.Addr().String()
}

// silentConversionStore is a blockchain store that never answers the lane conversion question,
// as a blockchain service that accepts the call and hangs.
type silentConversionStore struct {
	blockchainstore.Store
	asked *int
	// window is how long the read had left before its deadline when it was asked; 0 for no deadline.
	window *time.Duration
}

func (s *silentConversionStore) LaneConversionSegments(ctx context.Context) ([]lane.ConversionSegment, error) {
	*s.asked++

	if deadline, ok := ctx.Deadline(); ok {
		*s.window = time.Until(deadline)
	}

	<-ctx.Done()

	return nil, ctx.Err()
}

// silentListener accepts connections and never writes to them, as a blockchain service that has
// stalled, and returns its address.
func silentListener(t *testing.T) string {
	t.Helper()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var held []net.Conn

	var mu sync.Mutex

	go func() {
		for {
			conn, acceptErr := lis.Accept()
			if acceptErr != nil {
				return
			}

			mu.Lock()
			held = append(held, conn)
			mu.Unlock()
		}
	}()

	t.Cleanup(func() {
		_ = lis.Close()

		mu.Lock()
		defer mu.Unlock()

		for _, conn := range held {
			_ = conn.Close()
		}
	})

	return lis.Addr().String()
}
