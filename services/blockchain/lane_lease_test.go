package blockchain

import (
	"cmp"
	"context"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/settings"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// setLaneLeaseTimings gives hand-built settings the default lease timings, which Init checks.
func setLaneLeaseTimings(s *settings.Settings) {
	s.BlockChain.LaneLeaseRenewInterval = 30 * time.Second
	s.BlockChain.LaneLeaseStopAfter = 2 * time.Minute
	s.BlockChain.LaneLeaseCloseAfter = 3 * time.Minute
	s.BlockChain.LaneGrantDuration = 2 * time.Minute
}

// ageLaneLeases moves every lease's last renewal back by d on a SQLite blockchain store.
func ageLaneLeases(t *testing.T, store blockchain_store.Store, d time.Duration) {
	t.Helper()

	_, err := store.GetDB().Exec(`UPDATE lane_lease SET renewed_at = strftime('%Y-%m-%d %H:%M:%f', renewed_at, $1)`,
		fmt.Sprintf("-%.3f seconds", d.Seconds()))
	require.NoError(t, err)
}

func closeKind(t *testing.T, store blockchain_store.Store, id lane.LeaseID) string {
	t.Helper()

	var kind string

	err := store.GetDB().QueryRow(`SELECT kind FROM lane_close WHERE lease_id = $1`, id[:]).Scan(&kind)
	if err != nil {
		return ""
	}

	return kind
}

// TestServerLaneLeaseOpenRenewRelease covers the three handlers: the first grant's size comes from
// settings, a renewal that asks gets the next stretch above it, and a release closes the lease, so
// a later renewal is answered closed.
func TestServerLaneLeaseOpenRenewRelease(t *testing.T) {
	tc := setup(t)
	ctx := context.Background()

	tc.server.settings.BlockChain.LaneGrantMin = 500

	opens := testutil.ToFloat64(prometheusBlockchainLaneLeaseOpens)
	grants := testutil.ToFloat64(prometheusBlockchainLaneLeaseGrants.WithLabelValues("0"))
	cleans := testutil.ToFloat64(prometheusBlockchainLaneLeaseCloses.WithLabelValues("clean"))

	g, err := tc.server.OpenLaneLease(ctx, &blockchain_api.OpenLaneLeaseRequest{Holder: "validator-1"})
	require.NoError(t, err)
	require.Len(t, g.LeaseId, 16)
	require.Equal(t, uint32(0), g.Lane)
	require.Equal(t, uint64(1), g.First)
	require.Equal(t, uint64(500), g.Last)

	r, err := tc.server.RenewLaneLease(ctx, &blockchain_api.RenewLaneLeaseRequest{LeaseId: g.LeaseId, Lane: g.Lane, WantGrant: true})
	require.NoError(t, err)
	require.Equal(t, &blockchain_api.RenewLaneLeaseResponse{Granted: true, First: 501, Last: 1000}, r)

	rel, err := tc.server.ReleaseLaneLease(ctx, &blockchain_api.ReleaseLaneLeaseRequest{LeaseId: g.LeaseId, Lane: g.Lane, LastTaken: 600})
	require.NoError(t, err)
	require.False(t, rel.AlreadyClosed)

	r, err = tc.server.RenewLaneLease(ctx, &blockchain_api.RenewLaneLeaseRequest{LeaseId: g.LeaseId, Lane: g.Lane})
	require.NoError(t, err)
	require.True(t, r.Closed, "a released lease is answered closed")

	require.Equal(t, opens+1, testutil.ToFloat64(prometheusBlockchainLaneLeaseOpens))
	require.Equal(t, grants+2, testutil.ToFloat64(prometheusBlockchainLaneLeaseGrants.WithLabelValues("0")))
	require.Equal(t, cleans+1, testutil.ToFloat64(prometheusBlockchainLaneLeaseCloses.WithLabelValues("clean")))
}

// A renewal request that names current_last, sent again, gets the same grant and is not counted
// again, and one that names the new grant's last gets the next.
func TestServerRenewLaneLeaseRepeatsAGrantRequest(t *testing.T) {
	tc := setup(t)
	ctx := context.Background()

	tc.server.settings.BlockChain.LaneGrantMin = 500

	g, err := tc.server.OpenLaneLease(ctx, &blockchain_api.OpenLaneLeaseRequest{Holder: "validator-1"})
	require.NoError(t, err)

	req := &blockchain_api.RenewLaneLeaseRequest{LeaseId: g.LeaseId, Lane: g.Lane, WantGrant: true, CurrentLast: g.Last}
	grants := prometheusBlockchainLaneLeaseGrants.WithLabelValues(strconv.Itoa(int(g.Lane)))
	counted := testutil.ToFloat64(grants)

	first, err := tc.server.RenewLaneLease(ctx, req)
	require.NoError(t, err)
	require.Equal(t, &blockchain_api.RenewLaneLeaseResponse{Granted: true, First: 501, Last: 1000}, first)
	require.InDelta(t, counted+1, testutil.ToFloat64(grants), 0)

	again, err := tc.server.RenewLaneLease(ctx, req)
	require.NoError(t, err)
	require.Equal(t, first, again)
	require.InDelta(t, counted+1, testutil.ToFloat64(grants), 0, "the repeat wrote no row, so it is not counted")

	req.CurrentLast = first.Last

	next, err := tc.server.RenewLaneLease(ctx, req)
	require.NoError(t, err)
	require.Equal(t, uint64(1001), next.First)
}

// The grants counter is labelled by lane, for the open's first grant and for a renewal's grant.
func TestServerLaneLeaseCountsGrantsByLane(t *testing.T) {
	tc := setup(t)
	ctx := context.Background()

	_, err := tc.server.OpenLaneLease(ctx, &blockchain_api.OpenLaneLeaseRequest{Holder: "validator-1"})
	require.NoError(t, err)

	lane0 := testutil.ToFloat64(prometheusBlockchainLaneLeaseGrants.WithLabelValues("0"))
	lane1 := testutil.ToFloat64(prometheusBlockchainLaneLeaseGrants.WithLabelValues("1"))

	g, err := tc.server.OpenLaneLease(ctx, &blockchain_api.OpenLaneLeaseRequest{Holder: "validator-2"})
	require.NoError(t, err)
	require.Equal(t, uint32(1), g.Lane, "lane 0 is held, so the second lease takes lane 1")

	_, err = tc.server.RenewLaneLease(ctx, &blockchain_api.RenewLaneLeaseRequest{LeaseId: g.LeaseId, Lane: g.Lane, WantGrant: true})
	require.NoError(t, err)

	require.Equal(t, lane1+2, testutil.ToFloat64(prometheusBlockchainLaneLeaseGrants.WithLabelValues("1")))
	require.Equal(t, lane0, testutil.ToFloat64(prometheusBlockchainLaneLeaseGrants.WithLabelValues("0")))
}

func TestServerLaneLeaseRefusesBadRequests(t *testing.T) {
	tc := setup(t)
	ctx := context.Background()

	_, err := tc.server.OpenLaneLease(ctx, &blockchain_api.OpenLaneLeaseRequest{Holder: strings.Repeat("h", maxLaneHolderBytes+1)})
	require.True(t, errors.Is(errors.UnwrapGRPC(err), errors.ErrInvalidArgument), "got %v", err)

	// Only the seeder, which opens its lease through the store, may hold a seed's holder; the
	// refusal comes before the store hands out any grant.
	_, err = tc.server.OpenLaneLease(ctx, &blockchain_api.OpenLaneLeaseRequest{Holder: lane.SeedHolderPrefix + "host"})
	require.True(t, errors.Is(errors.UnwrapGRPC(err), errors.ErrInvalidArgument), "got %v", err)

	_, handedOut, err := tc.server.store.LaneGrantAtOrAbove(ctx, 0)
	require.NoError(t, err)
	require.False(t, handedOut)

	_, err = tc.server.RenewLaneLease(ctx, &blockchain_api.RenewLaneLeaseRequest{LeaseId: []byte{1, 2, 3}})
	require.True(t, errors.Is(errors.UnwrapGRPC(err), errors.ErrInvalidArgument), "got %v", err)

	_, err = tc.server.ReleaseLaneLease(ctx, &blockchain_api.ReleaseLaneLeaseRequest{LeaseId: make([]byte, 16), Lane: 256})
	require.True(t, errors.Is(errors.UnwrapGRPC(err), errors.ErrInvalidArgument), "got %v", err)
}

// TestClientLaneLeaseOverGRPC sends the lease calls through a real gRPC client and server.
func TestClientLaneLeaseOverGRPC(t *testing.T) {
	_, s, _ := startAuthenticatedBlockchain(t, false)
	s.BlockChain.LaneGrantMin = 100

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, err := NewClient(ctx, ulogger.NewErrorTestLogger(t), s, "lane-client")
	require.NoError(t, err)

	defer func() { require.NoError(t, client.(*Client).Close()) }()

	var src lane.LeaseSource = client

	id, g, err := src.OpenLaneLease(ctx, "holder-a")
	require.NoError(t, err)
	require.False(t, id.IsZero())
	require.Equal(t, lane.Grant{Lane: 0, First: 1, Last: 100}, g)

	res, err := src.RenewLaneLease(ctx, lane.Renewal{Lease: id, Lane: g.Lane, WantGrant: true})
	require.NoError(t, err)
	require.Equal(t, lane.RenewResult{Granted: true, Grant: lane.Grant{Lane: 0, First: 101, Last: 200}}, res)

	res, err = src.RenewLaneLease(ctx, lane.Renewal{Lease: id, Lane: g.Lane, Rate: 3})
	require.NoError(t, err)
	require.Equal(t, lane.RenewResult{Grant: lane.Grant{Lane: 0}}, res)

	already, err := src.ReleaseLaneLease(ctx, lane.Release{Lease: id, Lane: g.Lane, LastTaken: 120})
	require.NoError(t, err)
	require.False(t, already)

	already, err = src.ReleaseLaneLease(ctx, lane.Release{Lease: id, Lane: g.Lane, LastTaken: 120})
	require.NoError(t, err)
	require.True(t, already)

	id2, g2, err := src.OpenLaneLease(ctx, "holder-b")
	require.NoError(t, err)
	require.NotEqual(t, id, id2)
	require.Equal(t, lane.Grant{Lane: 1, First: 1, Last: 100}, g2, "a never-used lane comes before a closed one")

	// On a lane other than 0, so a lane dropped on the way out or back reads as a wrong lane.
	res, err = src.RenewLaneLease(ctx, lane.Renewal{Lease: id2, Lane: g2.Lane, WantGrant: true})
	require.NoError(t, err)
	require.Equal(t, lane.RenewResult{Granted: true, Grant: lane.Grant{Lane: 1, First: 101, Last: 200}}, res)

	already, err = src.ReleaseLaneLease(ctx, lane.Release{Lease: id2, Lane: g2.Lane, LastTaken: 150})
	require.NoError(t, err)
	require.False(t, already, "the lease on lane 1 closes clean")
}

func newLocalLeaseClient(t *testing.T) (*LocalClient, blockchain_store.Store) {
	t.Helper()

	// The lease close counters are registered by the service, which these tests do not build.
	initPrometheusMetrics()

	storeURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	tSettings := test.CreateBaseTestSettings(t)
	tSettings.BlockChain.LaneGrantMin = 100
	tSettings.BlockChain.LaneGrantDuration = 10 * time.Second

	store, err := blockchain_store.NewStore(ulogger.TestLogger{}, storeURL, tSettings)
	require.NoError(t, err)

	client, err := NewLocalClient(ulogger.TestLogger{}, tSettings, store, nil, nil)
	require.NoError(t, err)

	return client.(*LocalClient), store
}

// An open sweeps first, so a lease silent past the close time is closed as lapsed when the next
// process opens one, even with no blockchain service running a sweep.
func TestLocalClientLaneLeaseClosesAStaleLeaseOnOpen(t *testing.T) {
	ctx := context.Background()
	client, store := newLocalLeaseClient(t)

	idA, gA, err := client.OpenLaneLease(ctx, "holder-a")
	require.NoError(t, err)
	require.Equal(t, uint8(0), gA.Lane)

	ageLaneLeases(t, store, 10*time.Minute)

	lapsed := testutil.ToFloat64(prometheusBlockchainLaneLeaseCloses.WithLabelValues("lapsed"))
	cleans := testutil.ToFloat64(prometheusBlockchainLaneLeaseCloses.WithLabelValues("clean"))

	_, gB, err := client.OpenLaneLease(ctx, "holder-b")
	require.NoError(t, err)
	require.Equal(t, uint8(1), gB.Lane)
	require.Equal(t, "lapsed", closeKind(t, store, idA))
	require.Equal(t, lapsed+1, testutil.ToFloat64(prometheusBlockchainLaneLeaseCloses.WithLabelValues("lapsed")), "the open's lapsed close is counted")
	require.Equal(t, cleans, testutil.ToFloat64(prometheusBlockchainLaneLeaseCloses.WithLabelValues("clean")))

	res, err := client.RenewLaneLease(ctx, lane.Renewal{Lease: idA, Lane: gA.Lane})
	require.NoError(t, err)
	require.True(t, res.Closed)
}

func TestServerSweepClosesASilentLease(t *testing.T) {
	tc := setup(t)

	tc.server.settings.BlockChain.LaneLeaseCloseAfter = 50 * time.Millisecond
	tc.server.settings.BlockChain.LaneLeaseRenewInterval = 10 * time.Millisecond

	lapsed := testutil.ToFloat64(prometheusBlockchainLaneLeaseCloses.WithLabelValues("lapsed"))

	g, err := tc.server.OpenLaneLease(context.Background(), &blockchain_api.OpenLaneLeaseRequest{Holder: "validator-1"})
	require.NoError(t, err)

	var id lane.LeaseID

	copy(id[:], g.LeaseId)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go tc.server.startLaneLeaseSweep(ctx)

	require.Eventually(t, func() bool { return closeKind(t, tc.server.store, id) == "lapsed" }, time.Second, 10*time.Millisecond)
	require.Equal(t, lapsed+1, testutil.ToFloat64(prometheusBlockchainLaneLeaseCloses.WithLabelValues("lapsed")))
}

func TestServerRefusesToStartWithStopNotShorterThanClose(t *testing.T) {
	tc := setup(t)

	tSettings := *tc.server.settings
	tSettings.BlockChain.LaneLeaseStopAfter = 3 * time.Minute
	tSettings.BlockChain.LaneLeaseCloseAfter = 3 * time.Minute

	b, err := New(context.Background(), tc.logger, &tSettings, tc.server.store, nil)
	require.NoError(t, err)

	err = b.Init(context.Background())
	require.Error(t, err)
	require.Contains(t, err.Error(), "blockchain_laneLeaseStopAfter")
}

// bestHeightStore answers with a best block at a chosen height, so the height a grant records is
// not the zero a fresh store would give anyway.
type bestHeightStore struct {
	blockchain_store.Store
	height uint32
}

func (s *bestHeightStore) GetBestBlockHeader(context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return nil, &model.BlockHeaderMeta{Height: s.height}, nil
}

// Each grant's hand-out row records the best block's height at the time, on open and on renewal.
func TestServerLaneLeaseRecordsTheBestBlockHeight(t *testing.T) {
	tc := setup(t)

	store := tc.server.store
	tc.server.store = &bestHeightStore{Store: store, height: 812_345}

	g, err := tc.server.OpenLaneLease(context.Background(), &blockchain_api.OpenLaneLeaseRequest{Holder: "validator-1"})
	require.NoError(t, err)

	tc.server.store = &bestHeightStore{Store: store, height: 812_346}

	r, err := tc.server.RenewLaneLease(context.Background(), &blockchain_api.RenewLaneLeaseRequest{LeaseId: g.LeaseId, Lane: g.Lane, WantGrant: true})
	require.NoError(t, err)

	for first, want := range map[uint64]int64{g.First: 812_345, r.First: 812_346} {
		var height int64

		require.NoError(t, store.GetDB().QueryRow(`SELECT height FROM lane_handout WHERE lane = $1 AND first = $2`,
			int(g.Lane), lane.ToSigned(first)).Scan(&height))
		require.Equal(t, want, height)
	}
}

// switchable is a lease source that a test can take down, as a blockchain service restart does.
type switchable struct {
	lane.LeaseSource
	down atomic.Bool
}

func (s *switchable) OpenLaneLease(ctx context.Context, holder string) (lane.LeaseID, lane.Grant, error) {
	if s.down.Load() {
		return lane.LeaseID{}, lane.Grant{}, errors.NewServiceUnavailableError("blockchain service restarting")
	}

	return s.LeaseSource.OpenLaneLease(ctx, holder)
}

func (s *switchable) RenewLaneLease(ctx context.Context, r lane.Renewal) (lane.RenewResult, error) {
	if s.down.Load() {
		return lane.RenewResult{}, errors.NewServiceUnavailableError("blockchain service restarting")
	}

	return s.LeaseSource.RenewLaneLease(ctx, r)
}

func (s *switchable) ReleaseLaneLease(ctx context.Context, r lane.Release) (bool, error) {
	return s.LeaseSource.ReleaseLaneLease(ctx, r)
}

// TestLanePositionsSurviveABlockchainRestart takes the blockchain service away and builds a new one
// over the same store, while an allocator keeps taking positions. There is no startup renewal: an
// outage shorter than the stop costs nothing, and a longer one closes the lease, after which the
// allocator opens a new one. Either way no position is given out twice.
func TestLanePositionsSurviveABlockchainRestart(t *testing.T) {
	timings := lane.Timings{Renew: 20 * time.Millisecond, Stop: 300 * time.Millisecond}

	run := func(t *testing.T, outage time.Duration) (taken []uint64, failures int, store blockchain_store.Store) {
		t.Helper()

		tc := setup(t)
		tc.server.settings.BlockChain.LaneGrantMin = 1_000_000
		tc.server.settings.BlockChain.LaneLeaseRenewInterval = timings.Renew
		tc.server.settings.BlockChain.LaneLeaseStopAfter = timings.Stop
		tc.server.settings.BlockChain.LaneLeaseCloseAfter = 450 * time.Millisecond

		client, err := NewLocalClient(tc.logger, tc.server.settings, tc.server.store, nil, nil)
		require.NoError(t, err)

		src := &switchable{LeaseSource: client}
		a := lane.NewAllocator(src, "validator-1", timings, nil)
		t.Cleanup(func() { _ = a.Close() })

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		go tc.server.startLaneLeaseSweep(ctx)

		take := func(d time.Duration) {
			for end := time.Now().Add(d); time.Now().Before(end); {
				tctx, tcancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
				v, err := a.Next(tctx)

				tcancel()

				if err != nil {
					failures++
					continue
				}

				taken = append(taken, v)
			}
		}

		take(100 * time.Millisecond)

		// The service goes away; a new one is built over the same store and starts sweeping.
		src.down.Store(true)

		restarted, err := New(context.Background(), tc.logger, tc.server.settings, tc.server.store, nil)
		require.NoError(t, err)
		require.NoError(t, restarted.Init(context.Background()))

		go restarted.startLaneLeaseSweep(ctx)

		take(outage)
		src.down.Store(false)

		failures = 0 // only failures after the service is back count

		take(time.Second)

		return taken, failures, tc.server.store
	}

	requireUnique := func(t *testing.T, taken []uint64) {
		t.Helper()

		seen := make(map[uint64]bool, len(taken))
		for _, v := range taken {
			require.False(t, seen[v], "position %d given out twice", v)
			seen[v] = true
		}
	}

	t.Run("an outage shorter than the stop keeps the lease", func(t *testing.T) {
		taken, failures, store := run(t, 150*time.Millisecond)
		requireUnique(t, taken)

		var closes int
		require.NoError(t, store.GetDB().QueryRow(`SELECT COUNT(*) FROM lane_close`).Scan(&closes))
		require.Zero(t, closes, "no lease closed")
		require.LessOrEqual(t, failures, 2, "creates resume once the service is back")
	})

	t.Run("an outage longer than the close opens a new lease", func(t *testing.T) {
		taken, _, store := run(t, 800*time.Millisecond)
		requireUnique(t, taken)

		var closes int
		require.NoError(t, store.GetDB().QueryRow(`SELECT COUNT(*) FROM lane_close WHERE kind = 'lapsed'`).Scan(&closes))
		require.Equal(t, 1, closes, "the silent lease lapsed")

		var leases int
		require.NoError(t, store.GetDB().QueryRow(`SELECT COUNT(*) FROM lane_lease WHERE closed_at IS NULL`).Scan(&leases))
		require.Equal(t, 1, leases, "the allocator holds a new lease")
	})
}

// swappable sends every lease call to the store behind current, which a test can replace, as a
// failover to a database that lost its newest rows does.
type swappable struct {
	current atomic.Pointer[LocalClient]
}

func (s *swappable) OpenLaneLease(ctx context.Context, holder string) (lane.LeaseID, lane.Grant, error) {
	return s.current.Load().OpenLaneLease(ctx, holder)
}

func (s *swappable) RenewLaneLease(ctx context.Context, r lane.Renewal) (lane.RenewResult, error) {
	return s.current.Load().RenewLaneLease(ctx, r)
}

func (s *swappable) ReleaseLaneLease(ctx context.Context, r lane.Release) (bool, error) {
	return s.current.Load().ReleaseLaneLease(ctx, r)
}

// A database that comes back without a lane's newest grants grants that lane below what the
// process gave out, and the process refuses it. The retry takes another lane, so creates resume
// after one refusal, not after one refusal per grant the process had used.
func TestLaneAllocatorLeavesALaneWhoseFirstGrantItRefused(t *testing.T) {
	ctx := context.Background()

	before, _ := newLocalLeaseClient(t)
	src := &swappable{}
	src.current.Store(before)

	a := lane.NewAllocator(src, "pod", lane.Timings{Renew: 20 * time.Millisecond, Stop: time.Hour}, nil)
	t.Cleanup(func() { _ = a.Close() })

	var v uint64

	for range 350 {
		var err error

		v, err = a.Next(ctx)
		require.NoError(t, err)
	}

	require.Equal(t, uint8(0), lane.Lane(v))

	// The restored database holds only pod's first grant on lane 0, under a lease that lapsed.
	after, store := newLocalLeaseClient(t)
	_, g, err := after.OpenLaneLease(ctx, "pod")
	require.NoError(t, err)
	require.Equal(t, lane.Grant{Lane: 0, First: 1, Last: 100}, g)

	ageLaneLeases(t, store, 10*time.Minute)
	_, err = store.CloseStaleLaneLeases(ctx, 3*time.Minute)
	require.NoError(t, err)

	src.current.Store(after)

	require.Eventually(t, func() bool {
		var l int
		return store.GetDB().QueryRow(`SELECT lane FROM lane_lease WHERE closed_at IS NULL`).Scan(&l) == nil && l == 1
	}, 10*time.Second, 10*time.Millisecond, "the retry takes lane 1, not a grant above the refused one on lane 0")

	var refused int
	require.NoError(t, store.GetDB().QueryRow(`SELECT COUNT(*) FROM lane_close WHERE kind = 'clean'`).Scan(&refused))
	require.Equal(t, 1, refused, "one first grant refused, and released")

	v, err = a.Next(ctx)
	require.NoError(t, err)
	require.Equal(t, uint8(1), lane.Lane(v))
}

// The daemon cancels its context before it closes its clients, so a lane client built on that
// context would have closed its connection before the allocator's release went out. The release
// must still land, and close the lease clean.
func TestLaneClientReleasesAfterItsContextEnds(t *testing.T) {
	b, s, _ := startAuthenticatedBlockchain(t, false)

	ctx, cancel := context.WithCancel(context.Background())

	client, err := NewLaneClient(ctx, ulogger.NewErrorTestLogger(t), s)
	require.NoError(t, err)

	a := lane.NewAllocator(client, "pod", lane.Timings{Renew: time.Hour, Stop: 2 * time.Hour}, nil)

	_, err = a.Next(context.Background())
	require.NoError(t, err)

	// Shutdown: the context ends first, and the clients close after.
	cancel()
	time.Sleep(300 * time.Millisecond)

	require.NoError(t, a.Close())

	var kind string
	require.NoError(t, b.store.GetDB().QueryRow(`SELECT kind FROM lane_close`).Scan(&kind))
	require.Equal(t, "clean", kind)
}

// A blockchain service that accepts the connection and never answers must not hold up a process
// that is shutting down: the lane client's startup calls end with its context, even though the
// client it would build is detached from that context.
func TestLaneClientStartEndsWithItsContext(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}

			t.Cleanup(func() { _ = conn.Close() }) // hold it open, answer nothing
		}
	}()

	s := test.CreateBaseTestSettings(t)
	s.BlockChain.GRPCAddress = ln.Addr().String()
	s.BlockChain.MaxRetries = 0

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	done := make(chan error, 1)

	go func() {
		_, err := NewLaneClient(ctx, ulogger.TestLogger{}, s)
		done <- err
	}()

	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("NewLaneClient did not return after its context ended")
	}
}

// TestLaneLeaseRateCurrentLastAndLastTakenCrossTheWire sends a renewal and a release through a real
// gRPC client and server: the rate, current_last, the last taken and the handover each reach the
// rows they decide, and a second release of the closed lease is not a clean close.
func TestLaneLeaseRateCurrentLastAndLastTakenCrossTheWire(t *testing.T) {
	server, s, _ := startTunedBlockchain(t, false, func(tuned *settings.Settings) {
		tuned.BlockChain.LaneGrantMin = 100
		tuned.BlockChain.LaneGrantDuration = 10 * time.Second
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	client, err := NewClient(ctx, ulogger.NewErrorTestLogger(t), s, "lane-wire-client")
	require.NoError(t, err)

	defer func() { require.NoError(t, client.(*Client).Close()) }()

	requireLaneLeaseRoundTrip(t, client, server.store)
}

// TestLocalClientCarriesRateCurrentLastAndLastTaken is the same round trip through LocalClient,
// which a single-process daemon uses in place of the gRPC client.
func TestLocalClientCarriesRateCurrentLastAndLastTaken(t *testing.T) {
	client, store := newLocalLeaseClient(t)
	// At rows the open is refused unless the local client passes its own stop to the timing check.
	client.settings.UtxoStore.LaneMigration = settings.LaneMigrationRows

	requireLaneLeaseRoundTrip(t, client, store)
}

// requireLaneLeaseRoundTrip opens, renews with a rate and a current last, repeats that request,
// and releases through src, and reads the rows the service wrote. It needs blockchain_laneGrantMin
// 100 and blockchain_laneGrantDuration 10s on a store with no lease yet.
func requireLaneLeaseRoundTrip(t *testing.T, src lane.LeaseSource, store blockchain_store.Store) {
	t.Helper()

	ctx := t.Context()

	cleans := testutil.ToFloat64(prometheusBlockchainLaneLeaseCloses.WithLabelValues("clean"))

	id, opened, err := src.OpenLaneLease(ctx, "holder-wire")
	require.NoError(t, err)
	require.Equal(t, lane.Grant{Lane: 0, First: 1, Last: 100}, opened)

	// 1,000 positions a second for 10 seconds is 10,000 positions, far above the minimum of 100.
	renewal := lane.Renewal{Lease: id, Lane: opened.Lane, Rate: 1000, WantGrant: true, CurrentLast: opened.Last}

	res, err := src.RenewLaneLease(ctx, renewal)
	require.NoError(t, err)
	require.Equal(t, lane.RenewResult{Granted: true, Grant: lane.Grant{Lane: 0, First: 101, Last: 10100}}, res)

	// The same request again, as after a lost reply, gets that grant and adds no hand-out row.
	repeated, err := src.RenewLaneLease(ctx, renewal)
	require.NoError(t, err)
	require.Equal(t, res, repeated, "current_last reaches the store")

	var rows int

	require.NoError(t, store.GetDB().QueryRow(`SELECT COUNT(*) FROM lane_handout WHERE lane = 0`).Scan(&rows))
	require.Equal(t, 2, rows)

	renewal.CurrentLast = res.Grant.Last

	next, err := src.RenewLaneLease(ctx, renewal)
	require.NoError(t, err)
	require.Equal(t, uint64(10101), next.Grant.First, "a request for the grant after it is a new grant")

	already, err := src.ReleaseLaneLease(ctx, lane.Release{Lease: id, Lane: opened.Lane, LastTaken: 9000, Handover: true})
	require.NoError(t, err)
	require.False(t, already)

	var last, handover int64

	require.NoError(t, store.GetDB().QueryRow(`SELECT last, settles_last_taken FROM lane_close WHERE lease_id = $1`, id[:]).Scan(&last, &handover))
	require.Equal(t, int64(9000), last)
	require.Equal(t, int64(9000), handover, "the handover reaches the store")

	already, err = src.ReleaseLaneLease(ctx, lane.Release{Lease: id, Lane: opened.Lane, LastTaken: 9000})
	require.NoError(t, err)
	require.True(t, already)

	require.Equal(t, cleans+1, testutil.ToFloat64(prometheusBlockchainLaneLeaseCloses.WithLabelValues("clean")), "only the first release is a clean close")

	// The holder's next lease continues its lane right after 9,000, sized like the last grant.
	_, reopened, err := src.OpenLaneLease(ctx, "holder-wire")
	require.NoError(t, err)
	require.Equal(t, lane.Grant{Lane: 0, First: 9001, Last: 19_000}, reopened)
}

// oldBuildAPI stands in for a peer on a build from before lease opens carried timings: it drops the
// holder's stop from the open request, or the service's close from its reply.
type oldBuildAPI struct {
	blockchain_api.BlockchainAPIClient
	dropStop, dropClose bool
	// cancel, when set, ends the open's context once its reply is in.
	cancel context.CancelFunc
}

func (o *oldBuildAPI) OpenLaneLease(ctx context.Context, in *blockchain_api.OpenLaneLeaseRequest, opts ...grpc.CallOption) (*blockchain_api.LaneLeaseGrant, error) {
	if o.dropStop {
		in = &blockchain_api.OpenLaneLeaseRequest{Holder: in.GetHolder()}
	}

	resp, err := o.BlockchainAPIClient.OpenLaneLease(ctx, in, opts...)
	if err == nil && o.dropClose {
		resp.CloseAfterNanos = 0
	}

	if o.cancel != nil {
		o.cancel()
	}

	return resp, err
}

// A lease open carries the holder's stop to the service and the service's close back. At rows and
// lanes each side refuses a missing value or a stop not below the close; at shadow it only counts.
// A refusal by the service takes no lease; one by the holder releases the lease it was given.
func TestLaneLeaseOpenChecksTheHolderStopAgainstTheServiceClose(t *testing.T) {
	const (
		rows   = settings.LaneMigrationRows
		lanes  = settings.LaneMigrationLanes
		shadow = settings.LaneMigrationShadow
	)

	type count struct{ side, reason string }

	tests := []struct {
		name            string
		service, holder settings.LaneMigration
		stop            time.Duration
		// closeAfter is the service's close, 3m when zero.
		closeAfter          time.Duration
		dropStop, dropClose bool
		// cancelAfterOpen cancels the open's context once the reply is in, before any release.
		cancelAfterOpen bool
		// refusedBy is the side that refuses the open, "" when it opens.
		refusedBy string
		counted   []count
	}{
		{name: "matching pods at rows", service: rows, holder: rows, stop: 2 * time.Minute},
		{name: "a stop below the close by under a millisecond at rows, as the start check allows", service: rows, holder: rows,
			stop: 3*time.Minute + 100*time.Microsecond, closeAfter: 3*time.Minute + 500*time.Microsecond},
		{name: "a stop equal to the close at lanes", service: lanes, holder: lanes, stop: 3 * time.Minute,
			refusedBy: "service", counted: []count{{"service", laneLeaseTimingStopNotBelow}}},
		{name: "an older service at lanes, with the open's caller gone before the release", service: shadow, holder: lanes, stop: 2 * time.Minute,
			dropClose: true, cancelAfterOpen: true,
			refusedBy: "holder", counted: []count{{"holder", laneLeaseTimingMissing}}},
		{name: "a stop equal to the close at rows", service: rows, holder: rows, stop: 3 * time.Minute,
			refusedBy: "service", counted: []count{{"service", laneLeaseTimingStopNotBelow}}},
		{name: "an older holder at rows", service: rows, holder: rows, stop: 2 * time.Minute, dropStop: true,
			refusedBy: "service", counted: []count{{"service", laneLeaseTimingMissing}}},
		{name: "a longer stop, the service at shadow, the holder at rows", service: shadow, holder: rows, stop: 4 * time.Minute,
			refusedBy: "holder", counted: []count{{"service", laneLeaseTimingStopNotBelow}, {"holder", laneLeaseTimingStopNotBelow}}},
		{name: "an older service, the holder at rows", service: shadow, holder: rows, stop: 2 * time.Minute, dropClose: true,
			refusedBy: "holder", counted: []count{{"holder", laneLeaseTimingMissing}}},
		{name: "an older holder at shadow", service: shadow, holder: shadow, stop: 2 * time.Minute, dropStop: true,
			counted: []count{{"service", laneLeaseTimingMissing}}},
		{name: "an older service at shadow", service: shadow, holder: shadow, stop: 2 * time.Minute, dropClose: true,
			counted: []count{{"holder", laneLeaseTimingMissing}}},
		{name: "a longer stop at shadow", service: shadow, holder: shadow, stop: 4 * time.Minute,
			counted: []count{{"service", laneLeaseTimingStopNotBelow}, {"holder", laneLeaseTimingStopNotBelow}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			server, s, _ := startTunedBlockchain(t, false, func(tuned *settings.Settings) {
				tuned.BlockChain.LaneGrantMin = 100
				tuned.BlockChain.LaneLeaseCloseAfter = cmp.Or(tt.closeAfter, 3*time.Minute)
				tuned.UtxoStore.LaneMigration = tt.service
			})

			holderSettings := *s
			holderSettings.UtxoStore.LaneMigration = tt.holder
			holderSettings.BlockChain.LaneLeaseStopAfter = tt.stop

			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()

			client, err := NewClient(ctx, ulogger.NewErrorTestLogger(t), &holderSettings, "lane-timings-client")
			require.NoError(t, err)

			defer func() { require.NoError(t, client.(*Client).Close()) }()

			// A Client of its own over the same connection, since the client's subscription already
			// reads the field the wrapper would replace.
			dialled := client.(*Client)
			c := &Client{
				client:   &oldBuildAPI{BlockchainAPIClient: dialled.client, dropStop: tt.dropStop, dropClose: tt.dropClose},
				logger:   dialled.logger,
				settings: &holderSettings,
			}

			sides := []string{"service", "holder"}
			reasons := []string{laneLeaseTimingMissing, laneLeaseTimingStopNotBelow}
			before := map[count]float64{}

			for _, side := range sides {
				for _, reason := range reasons {
					before[count{side, reason}] = testutil.ToFloat64(prometheusBlockchainLaneLeaseTimingMismatches.WithLabelValues(side, reason))
				}
			}

			openCtx, cancelOpen := context.WithCancel(ctx)
			defer cancelOpen()

			if tt.cancelAfterOpen {
				c.client.(*oldBuildAPI).cancel = cancelOpen
			}

			id, g, err := c.OpenLaneLease(openCtx, "holder-timings")

			var leases, cleans int

			require.NoError(t, server.store.GetDB().QueryRow(`SELECT COUNT(*) FROM lane_lease`).Scan(&leases))
			require.NoError(t, server.store.GetDB().QueryRow(`SELECT COUNT(*) FROM lane_close WHERE kind = 'clean' AND settles_last_taken IS NULL`).Scan(&cleans))

			switch tt.refusedBy {
			case "":
				require.NoError(t, err)
				require.False(t, id.IsZero())
				require.Equal(t, lane.Grant{Lane: 0, First: 1, Last: 100}, g)
				require.Equal(t, []int{1, 0}, []int{leases, cleans}, "the lease is open")
			case "service":
				require.True(t, errors.Is(err, errors.ErrConfiguration), "got %v", err)
				require.Contains(t, err.Error(), "service refuses")
				require.Equal(t, 0, leases, "the service takes no lease")
			case "holder":
				require.True(t, errors.Is(err, errors.ErrConfiguration), "got %v", err)
				require.Contains(t, err.Error(), "holder refuses")
				require.Equal(t, []int{1, 1}, []int{leases, cleans}, "the holder releases the lease it refused, with no handover")
			}

			for _, side := range sides {
				for _, reason := range reasons {
					want := before[count{side, reason}]
					if slices.Contains(tt.counted, count{side, reason}) {
						want++
					}

					require.Equal(t, want, testutil.ToFloat64(prometheusBlockchainLaneLeaseTimingMismatches.WithLabelValues(side, reason)), "%s %s", side, reason)
				}
			}

			if tt.refusedBy == "" {
				return
			}

			// The allocator retries a refused open with the refusal still in place: the service's
			// takes nothing again, and the holder's closes a second lease, on another lane.
			_, _, err = c.OpenLaneLease(ctx, "holder-timings")
			require.True(t, errors.Is(err, errors.ErrConfiguration), "got %v", err)

			var lanesUsed int

			require.NoError(t, server.store.GetDB().QueryRow(`SELECT COUNT(*) FROM lane_lease`).Scan(&leases))
			require.NoError(t, server.store.GetDB().QueryRow(`SELECT COUNT(*) FROM lane_close WHERE kind = 'clean' AND settles_last_taken IS NULL`).Scan(&cleans))
			require.NoError(t, server.store.GetDB().QueryRow(`SELECT COUNT(DISTINCT lane) FROM lane_lease`).Scan(&lanesUsed))

			if tt.refusedBy == "service" {
				require.Equal(t, 0, leases, "a repeated refusal by the service takes no lease either")
			} else {
				require.Equal(t, []int{2, 2, 2}, []int{leases, cleans, lanesUsed}, "each refused lease is closed clean, and the retry spends another lane (bsv-blockchain/teranode#2517)")
			}
		})
	}
}

// TestStartedServiceSweepsASilentLease checks that Start runs the sweep: a lease that nobody
// renews is closed as lapsed with no call to the sweep from the test.
func TestStartedServiceSweepsASilentLease(t *testing.T) {
	server, _, _ := startTunedBlockchain(t, false, func(tuned *settings.Settings) {
		tuned.BlockChain.LaneLeaseRenewInterval = 10 * time.Millisecond
		tuned.BlockChain.LaneLeaseStopAfter = 30 * time.Millisecond
		tuned.BlockChain.LaneLeaseCloseAfter = 60 * time.Millisecond
	})

	g, err := server.OpenLaneLease(context.Background(), &blockchain_api.OpenLaneLeaseRequest{Holder: "validator-silent"})
	require.NoError(t, err)

	var id lane.LeaseID

	copy(id[:], g.LeaseId)

	require.Eventually(t, func() bool { return closeKind(t, server.store, id) == "lapsed" }, 5*time.Second, 10*time.Millisecond)
}

// deadlineStore records how long the context of a sweep had left when the sweep began.
type deadlineStore struct {
	blockchain_store.Store
	left atomic.Int64
}

func (s *deadlineStore) CloseStaleLaneLeases(ctx context.Context, _ time.Duration) (int, error) {
	if deadline, ok := ctx.Deadline(); ok {
		s.left.Store(int64(time.Until(deadline)))
	}

	return 0, nil
}

// A sweep holds row locks that every open needs, so it runs under a deadline of one renewal
// interval, and at least 10 seconds when the interval is shorter.
func TestLaneLeaseSweepHasADeadline(t *testing.T) {
	for _, tc := range []struct {
		name  string
		renew time.Duration
		want  time.Duration
	}{
		{"a short interval gets 10 seconds", 10 * time.Millisecond, 10 * time.Second},
		{"a long interval gets the interval", 30 * time.Second, 30 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setupCtx := setup(t)
			setupCtx.server.settings.BlockChain.LaneLeaseRenewInterval = tc.renew

			store := &deadlineStore{Store: setupCtx.server.store}
			b, err := New(context.Background(), setupCtx.logger, setupCtx.server.settings, store, nil)
			require.NoError(t, err)

			b.sweepLaneLeases(context.Background())

			left := time.Duration(store.left.Load())
			require.LessOrEqual(t, left, tc.want, "a sweep must not run without its deadline")
			require.Greater(t, left, tc.want-time.Second)
		})
	}
}
