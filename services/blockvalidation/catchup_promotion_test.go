package blockvalidation

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/testhelpers"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jarcoal/httpmock"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Only failed writes are injected; successful writes and the FSM use SQLite.
type promotionFaultStore struct {
	blockchainstore.Store
	fail func() error
}

func (s *promotionFaultStore) SetFSMState(ctx context.Context, state string) error {
	if s.fail != nil {
		if err := s.fail(); err != nil {
			return err
		}
	}
	return s.Store.SetFSMState(ctx, state)
}

// LocalClient has no runtime FSM. Forward these methods to the real authority.
type promotionAuthorityClient struct {
	blockchain.ClientI
	authority      *blockchain.Blockchain
	runCalls       int
	beforeRun      func() error
	cachedReads    int
	cachedState    *blockchain.FSMStateType
	bestErr        error
	bestBounded    bool
	bestLeft       time.Duration
	staleCachedTip bool
	nilTipMeta     bool
}

func (c *promotionAuthorityClient) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	var deadline time.Time
	deadline, c.bestBounded = ctx.Deadline()
	c.bestLeft = time.Until(deadline)
	if c.bestErr != nil {
		return nil, nil, c.bestErr
	}
	if c.staleCachedTip {
		return &model.BlockHeader{}, &model.BlockHeaderMeta{Height: 0}, nil
	}
	return c.ClientI.GetBestBlockHeader(ctx)
}

func (c *promotionAuthorityClient) GetBestBlockHeaderUncached(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	var deadline time.Time
	deadline, c.bestBounded = ctx.Deadline()
	c.bestLeft = time.Until(deadline)
	if c.bestErr != nil {
		return nil, nil, c.bestErr
	}
	if c.nilTipMeta {
		return &model.BlockHeader{}, nil, nil
	}
	return c.ClientI.GetBestBlockHeaderUncached(ctx)
}

func (c *promotionAuthorityClient) Run(ctx context.Context, _ string) error {
	c.runCalls++
	if c.beforeRun != nil {
		if err := c.beforeRun(); err != nil {
			return err
		}
	}
	_, err := c.authority.Run(ctx, &emptypb.Empty{})
	if err != nil {
		return errors.UnwrapGRPC(err)
	}
	return nil
}

func (c *promotionAuthorityClient) CatchUpBlocks(ctx context.Context) error {
	_, err := c.authority.CatchUpBlocks(ctx, &emptypb.Empty{})
	if err != nil {
		return errors.UnwrapGRPC(err)
	}
	return nil
}

func (c *promotionAuthorityClient) GetFSMCurrentState(ctx context.Context) (*blockchain.FSMStateType, error) {
	c.cachedReads++
	if c.cachedState != nil {
		return c.cachedState, nil
	}
	state, err := c.authority.GetFSMCurrentState(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}
	return &state.State, nil
}

func newPromotionAuthority(t *testing.T) (*Server, *promotionAuthorityClient, *promotionFaultStore, *CatchupContext) {
	t.Helper()
	settings := test.CreateBaseTestSettings(t)
	store, err := blockchainstore.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, settings)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })
	faultStore := &promotionFaultStore{Store: store}
	authority, err := blockchain.New(context.Background(), ulogger.TestLogger{}, settings, faultStore, nil, blockchain.FSMStateCATCHINGBLOCKS.String())
	require.NoError(t, err)
	require.NoError(t, authority.Init(context.Background()))
	authority.SetSubscriptionManagerReadyForTesting(true)
	client, err := blockchain.NewLocalClient(ulogger.TestLogger{}, settings, store, nil, nil)
	require.NoError(t, err)
	adapter := &promotionAuthorityClient{ClientI: client, authority: authority}
	server := &Server{settings: settings, logger: ulogger.TestLogger{}, blockchainClient: adapter}
	return server, adapter, faultStore, &CatchupContext{blockUpTo: testhelpers.CreateTestBlockChain(t, 2)[1]}
}

func requirePromotionState(t *testing.T, client *promotionAuthorityClient, store *promotionFaultStore, want blockchain.FSMStateType) {
	t.Helper()
	state, err := client.GetFSMCurrentState(context.Background())
	require.NoError(t, err)
	require.Equal(t, want, *state)
	persisted, err := store.GetFSMState(context.Background())
	require.NoError(t, err)
	require.Equal(t, want.String(), persisted)
}

func TestRestoreFSMState_RetriesPersistenceFailure(t *testing.T) {
	t.Parallel()

	server, client, store, catchupCtx := newPromotionAuthority(t)
	writes := 0
	store.fail = func() error {
		writes++
		if writes == 1 {
			return errors.NewStorageError("temporary database failure")
		}
		return nil
	}
	server.restoreFSMState(context.Background(), catchupCtx)
	requirePromotionState(t, client, store, blockchain.FSMStateRUNNING)
	require.Equal(t, 2, client.runCalls)
}

func TestRestoreFSMState_ExhaustedPersistenceRetriesRemainCatching(t *testing.T) {
	t.Parallel()

	server, client, store, catchupCtx := newPromotionAuthority(t)
	store.fail = func() error { return errors.NewStorageError("database unavailable") }
	server.restoreFSMState(context.Background(), catchupCtx)
	requirePromotionState(t, client, store, blockchain.FSMStateCATCHINGBLOCKS)
	require.Equal(t, 3, client.runCalls)
}

func TestRestoreFSMState_CancellationStopsRetry(t *testing.T) {
	server, client, store, catchupCtx := newPromotionAuthority(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store.fail = func() error {
		cancel()
		return errors.NewStorageError("database unavailable")
	}
	server.restoreFSMState(ctx, catchupCtx)
	requirePromotionState(t, client, store, blockchain.FSMStateCATCHINGBLOCKS)
	require.Equal(t, 1, client.runCalls)
}

func TestRestoreFSMState_CancellationInterruptsBackoff(t *testing.T) {
	server, client, store, catchupCtx := newPromotionAuthority(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store.fail = func() error {
		timer := time.AfterFunc(50*time.Millisecond, cancel)
		t.Cleanup(func() { timer.Stop() })
		return errors.NewStorageError("database unavailable")
	}
	start := time.Now()
	server.restoreFSMState(ctx, catchupCtx)
	require.Less(t, time.Since(start), 800*time.Millisecond, "cancellation must interrupt the one-second backoff")
	requirePromotionState(t, client, store, blockchain.FSMStateCATCHINGBLOCKS)
	require.Equal(t, 1, client.runCalls)
}

func TestRestoreFSMState_TransientTransportFailure(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		err  error
	}{
		{"unavailable", status.Error(codes.Unavailable, "temporary transport failure")},
		{"deadline", status.Error(codes.DeadlineExceeded, "temporary transport failure")},
		{"checkpoint read deadline", errors.UnwrapGRPC(errors.WrapGRPC(errors.NewStateError("tip read failed", context.DeadlineExceeded)))},
		{"checkpoint read storage failure", errors.UnwrapGRPC(errors.WrapGRPC(errors.NewStateError("tip read failed", errors.NewStorageError("temporary read failure"))))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, client, store, catchupCtx := newPromotionAuthority(t)
			client.beforeRun = func() error {
				if client.runCalls == 1 {
					return tc.err
				}
				return nil
			}
			server.restoreFSMState(context.Background(), catchupCtx)
			requirePromotionState(t, client, store, blockchain.FSMStateRUNNING)
			require.Equal(t, 2, client.runCalls)
		})
	}
}

func TestRestoreFSMState_DoesNotRetryStateRejection(t *testing.T) {
	server, client, store, catchupCtx := newPromotionAuthority(t)
	client.beforeRun = func() error { return errors.NewStateError("tip below highest checkpoint") }
	server.restoreFSMState(context.Background(), catchupCtx)
	requirePromotionState(t, client, store, blockchain.FSMStateCATCHINGBLOCKS)
	require.Equal(t, 1, client.runCalls)
}

func TestRestoreFSMState_IgnoresCachedIdle(t *testing.T) {
	server, client, store, catchupCtx := newPromotionAuthority(t)
	idle := blockchain.FSMStateIDLE
	client.cachedState = &idle
	server.restoreFSMState(context.Background(), catchupCtx)
	require.Zero(t, client.cachedReads, "cached/synthetic IDLE must not suppress authoritative promotion")
	client.cachedState = nil
	requirePromotionState(t, client, store, blockchain.FSMStateRUNNING)
}

func TestRestoreFSMState_RetryPreservesOperatorIdle(t *testing.T) {
	t.Parallel()

	server, client, store, catchupCtx := newPromotionAuthority(t)
	client.beforeRun = func() error {
		if client.runCalls == 1 {
			// Another promotion completes, then an operator parks the node before
			// our retry. The retry must consult the authority after this STOP.
			_, err := client.authority.SendFSMEvent(context.Background(), &blockchain_api.SendFSMEventRequest{Event: blockchain_api.FSMEventType_RUN})
			require.NoError(t, err)
			_, err = client.authority.Idle(context.Background(), &emptypb.Empty{})
			require.NoError(t, err)
			return status.Error(codes.Unavailable, "lost transport response")
		}
		return nil
	}
	server.restoreFSMState(context.Background(), catchupCtx)
	requirePromotionState(t, client, store, blockchain.FSMStateIDLE)
	require.Equal(t, 2, client.runCalls, "IDLE refusal must stop further retries")
}

// One row per rule for whether a catchup run asks for RUN; each row's name states its case. The
// cached tip is genesis, including the row where a commit has moved the uncached tip to height one.
func TestRestoreFSMState_FailedCatchupBehindTarget(t *testing.T) {
	t.Parallel()

	failed := errors.NewProcessingError("peer data unavailable")

	for _, tc := range []struct {
		name           string
		catchupErr     error
		headers        int    // with genesis as the ancestor and no trimmed prefix, the last header's height
		firstHeight    uint32 // the first header's height after a trimmed prefix; 0 for none
		noAncestor     bool
		bestErr        error
		nilTipMeta     bool
		staleCachedTip bool
		skipsTipRead   bool
		want           blockchain.FSMStateType
	}{
		{name: "failed eleven blocks behind stays catching", catchupErr: failed, headers: 11, want: blockchain.FSMStateCATCHINGBLOCKS},
		{name: "failed ten blocks behind runs", catchupErr: failed, headers: 10, want: blockchain.FSMStateRUNNING},
		{name: "failed after commit moves cached eleven-block gap to ten runs", catchupErr: failed, headers: 11, staleCachedTip: true, want: blockchain.FSMStateRUNNING},
		{name: "failed one block from the tip runs", catchupErr: failed, headers: 1, want: blockchain.FSMStateRUNNING},
		{name: "failed eleven blocks behind after a trimmed prefix stays catching", catchupErr: failed, headers: 10, firstHeight: 2, want: blockchain.FSMStateCATCHINGBLOCKS},
		{name: "succeeded far behind runs", headers: 100, want: blockchain.FSMStateRUNNING},
		{name: "failed with an unreadable tip runs", catchupErr: failed, headers: 100, bestErr: errors.NewServiceError("tip unavailable"), want: blockchain.FSMStateRUNNING},
		{name: "failed with no tip metadata runs", catchupErr: failed, headers: 100, nilTipMeta: true, want: blockchain.FSMStateRUNNING},
		{name: "failed with no headers runs without reading the tip", catchupErr: failed, skipsTipRead: true, want: blockchain.FSMStateRUNNING},
		{name: "failed with no ancestor runs without reading the tip", catchupErr: failed, headers: 100, noAncestor: true, skipsTipRead: true, want: blockchain.FSMStateRUNNING},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, client, store, catchupCtx := newPromotionAuthority(t)
			catchupCtx.catchupError = tc.catchupErr
			catchupCtx.firstBlockHeight = tc.firstHeight
			if !tc.noAncestor {
				catchupCtx.commonAncestorMeta = &model.BlockHeaderMeta{Height: 0}
			}
			catchupCtx.blockHeaders = make([]*model.BlockHeader, tc.headers)
			client.bestErr = tc.bestErr
			client.nilTipMeta = tc.nilTipMeta
			client.staleCachedTip = tc.staleCachedTip
			if tc.staleCachedTip {
				block := testhelpers.CreateTestBlocksWithPrev(t, 1, server.settings.ChainCfgParams.GenesisHash)[0]
				_, _, err := store.StoreBlock(context.Background(), block, "test")
				require.NoError(t, err)
				_, tipMeta, err := store.GetBestBlockHeaderUncached(context.Background())
				require.NoError(t, err)
				require.Equal(t, uint32(1), tipMeta.Height)
			}

			server.restoreFSMState(context.Background(), catchupCtx)

			requirePromotionState(t, client, store, tc.want)
			runCalls := 0
			if tc.want == blockchain.FSMStateRUNNING {
				runCalls = 1
			}
			require.Equal(t, runCalls, client.runCalls)
			require.Equal(t, tc.catchupErr != nil && !tc.skipsTipRead, client.bestBounded, "the tip read holds the catchup slot, so it must have a deadline")
			if client.bestBounded {
				require.LessOrEqual(t, client.bestLeft, 10*time.Second, "a hung read must free the catchup slot within ten seconds")
			}
		})
	}
}

// The same decision through the real run: a block fetch that fails eleven blocks below the target
// records the run's error before its deferred restore, so the node stays in CATCHINGBLOCKS.
func TestFetchAndValidateBlocks_FailedFetchFarBelowTargetStaysCatching(t *testing.T) {
	server, client, store, _ := newPromotionAuthority(t)
	_, err := client.authority.SendFSMEvent(context.Background(), &blockchain_api.SendFSMEventRequest{Event: blockchain_api.FSMEventType_RUN})
	require.NoError(t, err)
	client.runCalls = 0
	blocks := testhelpers.CreateTestBlockChain(t, 12)
	headers := make([]*model.BlockHeader, 0, 11)
	for _, block := range blocks[1:] {
		headers = append(headers, block.Header)
	}
	catchupCtx := &CatchupContext{
		blockUpTo:          blocks[11],
		baseURL:            "http://peer",
		peerID:             "peer",
		blockHeaders:       headers,
		commonAncestorMeta: &model.BlockHeaderMeta{Height: 0},
	}

	httpmock.ActivateNonDefault(util.HTTPClient())
	defer httpmock.DeactivateAndReset()
	httpmock.RegisterNoResponder(httpmock.NewStringResponder(500, "peer data unavailable"))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	require.Error(t, server.fetchAndValidateBlocks(ctx, catchupCtx))

	require.Zero(t, client.runCalls)
	requirePromotionState(t, client, store, blockchain.FSMStateCATCHINGBLOCKS)
}
