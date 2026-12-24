package blockvalidation

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/p2p"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobfile "github.com/bsv-blockchain/teranode/stores/blob/file"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	blockchainsql "github.com/bsv-blockchain/teranode/stores/blockchain/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/jarcoal/httpmock"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/require"
)

// TestSetTxMinedStatus_FetchesMissingSubtree marks a block whose subtree file the pruner deleted:
// setMined fetches it from a teranode peer, checks it and uses it. A body with the wrong hash is
// refused, no peer is struck, and a legacy peer, which has no URL, is passed over.
func TestSetTxMinedStatus_FetchesMissingSubtree(t *testing.T) {
	const (
		goodURL      = "http://good-peer:8090/api/v1"
		badURL       = "http://bad-peer:8090/api/v1"
		maliciousURL = "http://malicious-peer:8090/api/v1"
		secondURL    = "http://second-good-peer:8090/api/v1"
		paddedURL    = "http://padded-peer:8090/api/v1"
		zeroURL      = "http://zero-node-peer:8090/api/v1"
		poisonedURL  = "http://poisoned-cache-peer:8090/api/v1"
		slowURL      = "http://slow-peer:8090/api/v1"
	)

	good := &p2p.PeerInfo{ID: peer.ID("peer-serving-the-subtree"), DataHubURL: goodURL}
	bad := &p2p.PeerInfo{ID: peer.ID("peer-serving-the-wrong-subtree"), DataHubURL: badURL}
	legacy := &p2p.PeerInfo{ID: peer.ID("legacy-peer-without-a-data-hub")}
	malicious := &p2p.PeerInfo{ID: peer.ID("peer-recorded-as-malicious"), DataHubURL: maliciousURL}
	second := &p2p.PeerInfo{ID: peer.ID("second-peer-serving-the-subtree"), DataHubURL: secondURL}
	padded := &p2p.PeerInfo{ID: peer.ID("peer-repeating-the-last-node"), DataHubURL: paddedURL}
	zero := &p2p.PeerInfo{ID: peer.ID("peer-adding-a-zero-node"), DataHubURL: zeroURL}
	poisoned := &p2p.PeerInfo{ID: peer.ID("peer-behind-a-poisoned-cache"), DataHubURL: poisonedURL}
	slow := &p2p.PeerInfo{ID: peer.ID("peer-that-times-out"), DataHubURL: slowURL}

	storeFailure := errors.NewStorageError("injected subtree store failure")
	storeTimeout := errors.NewStorageError("injected subtree store timeout", context.DeadlineExceeded)

	tests := []struct {
		name    string
		peers   []*p2p.PeerInfo
		failSet error
		// stored is a same-root list with one node too many, already in the store unvalidated;
		// replaced is the same list written over the one recovery stores.
		stored        bool
		replaced      bool
		alwaysReplace bool
		// validatedPadded keeps the subtree data and stores the padded list as the validated
		// FileTypeSubtree, on a block whose every transaction has a record.
		validatedPadded bool
		cachedRepeated  bool
		// lanes runs the mined step at lane migration shadow, which writes the lane bitmaps file
		// again from the fetched list.
		lanes bool
		// offByOneCount stores the block with one transaction too few and keeps the subtree as an
		// honest unvalidated list; zeroCount stores it with a count of 0 and the subtree missing.
		offByOneCount bool
		zeroCount     bool
		wantErr       bool
	}{
		{name: "fetched from a peer and used", peers: []*p2p.PeerInfo{good}},
		{name: "at lane migration shadow a fetched list is used for the lane bitmaps", peers: []*p2p.PeerInfo{good}, lanes: true},
		{name: "a body with the wrong hash is refused and the next peer asked", peers: []*p2p.PeerInfo{bad, good}},
		{name: "a legacy peer is passed over", peers: []*p2p.PeerInfo{legacy, good}},
		{name: "only a body with the wrong hash leaves the block unmarked", peers: []*p2p.PeerInfo{bad}, wantErr: true},
		{name: "a peer recorded as malicious is not asked", peers: []*p2p.PeerInfo{malicious}, wantErr: true},
		{name: "a failure of our own store asks no other peer", peers: []*p2p.PeerInfo{good, second}, failSet: storeFailure, wantErr: true},
		{name: "a timeout of our own store asks no other peer", peers: []*p2p.PeerInfo{good, second}, failSet: storeTimeout, wantErr: true},
		{name: "a list with the last node repeated is refused and the next peer asked", peers: []*p2p.PeerInfo{padded, good}},
		{name: "only a list with a zero node leaves the block unmarked", peers: []*p2p.PeerInfo{zero}, wantErr: true},
		{name: "a peer behind a poisoned cache is asked again past the cache", peers: []*p2p.PeerInfo{poisoned}},
		{name: "a same-root wrong-node cache response is retried past the cache", peers: []*p2p.PeerInfo{poisoned}, cachedRepeated: true},
		{name: "a peer that times out is passed over", peers: []*p2p.PeerInfo{slow, good}},
		{name: "a stored list with the last node repeated is dropped and fetched again", peers: []*p2p.PeerInfo{good}, stored: true},
		{name: "a list replaced after recovery stores it is dropped and fetched again", peers: []*p2p.PeerInfo{good}, replaced: true},
		{name: "a validated list with the wrong nodes is left in place and used", peers: []*p2p.PeerInfo{good}, validatedPadded: true},
		{name: "a list replaced after every fetch stops after the last fetch", peers: []*p2p.PeerInfo{good}, replaced: true, alwaysReplace: true, wantErr: true},
		{name: "a wrong stored count leaves an honest unvalidated list in place", peers: []*p2p.PeerInfo{good}, offByOneCount: true},
		{name: "a stored count of 0 asks no peer for the subtree", peers: []*p2p.PeerInfo{good}, zeroCount: true, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			var fixtureOpts []setMinedFixtureOption

			switch {
			case tt.offByOneCount:
				fixtureOpts = append(fixtureOpts, withStoredTxCount(10)) // coinbase aside
			case tt.zeroCount:
				fixtureOpts = append(fixtureOpts, withStoredTxCount(0))
			}

			f := newSetMinedFixture(t, 10, fixtureOpts...)
			subtreeHash := f.subtree.RootHash()

			if tt.lanes {
				f.bv.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			}

			// The pruner took the subtree file by height.
			if !tt.validatedPadded {
				require.NoError(t, f.subtreeStore.Del(ctx, subtreeHash[:], fileformat.FileTypeSubtree))
			}

			nodes := make([]byte, 0, len(f.subtree.Nodes)*chainhash.HashSize)
			for _, node := range f.subtree.Nodes {
				nodes = append(nodes, node.Hash[:]...)
			}

			// The wrong body is a well-formed node list in another order, coinbase placeholder still
			// first, so it reaches the root check and hashes to another root.
			wrong := append(make([]byte, 0, len(nodes)), f.subtree.Nodes[0].Hash[:]...)
			for i := len(f.subtree.Nodes) - 1; i > 0; i-- {
				wrong = append(wrong, f.subtree.Nodes[i].Hash[:]...)
			}

			// Same root as the node list, more nodes: the last node repeated, or a zero node after it.
			repeated := append(append([]byte(nil), nodes...), f.subtree.Nodes[len(f.subtree.Nodes)-1].Hash[:]...)
			zeroNode := append(append([]byte(nil), nodes...), make([]byte, chainhash.HashSize)...)
			requireSameRoot(t, repeated, subtreeHash)
			requireSameRoot(t, zeroNode, subtreeHash)

			var paddedBytes []byte

			if tt.stored || tt.replaced || tt.validatedPadded {
				paddedList, parseErr := subtreepkg.NewIncompleteTreeByLeafCount(len(repeated) / chainhash.HashSize)
				require.NoError(t, parseErr)
				require.NoError(t, paddedList.AddCoinbaseNode())

				for i := 1; i < len(repeated)/chainhash.HashSize; i++ {
					hash, hashErr := chainhash.NewHash(repeated[i*chainhash.HashSize : (i+1)*chainhash.HashSize])
					require.NoError(t, hashErr)
					require.NoError(t, paddedList.AddNode(*hash, 0, 0))
				}

				var serErr error
				paddedBytes, serErr = paddedList.Serialize()
				require.NoError(t, serErr)
			}

			if tt.stored {
				require.NoError(t, f.subtreeStore.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck, paddedBytes))
			}

			if tt.offByOneCount {
				honest, serErr := f.subtree.Serialize()
				require.NoError(t, serErr)
				require.NoError(t, f.subtreeStore.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck, honest))
			}

			if tt.validatedPadded {
				require.NoError(t, f.subtreeStore.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtree, paddedBytes, options.WithAllowOverwrite(true)))
			}

			httpmock.ActivateNonDefault(util.HTTPClient())
			t.Cleanup(httpmock.DeactivateAndReset)

			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", goodURL, subtreeHash), httpmock.NewBytesResponder(200, nodes))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", badURL, subtreeHash), httpmock.NewBytesResponder(200, wrong))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", maliciousURL, subtreeHash), httpmock.NewBytesResponder(200, nodes))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", secondURL, subtreeHash), httpmock.NewBytesResponder(200, nodes))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", paddedURL, subtreeHash), httpmock.NewBytesResponder(200, repeated))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", zeroURL, subtreeHash), httpmock.NewBytesResponder(200, zeroNode))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", slowURL, subtreeHash), httpmock.NewErrorResponder(context.DeadlineExceeded))

			// The cache in front of this peer replays a truncated body until the request misses it.
			var cacheBypassRequests int
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", poisonedURL, subtreeHash), func(req *http.Request) (*http.Response, error) {
				if req.URL.Query().Has("cachebust") {
					cacheBypassRequests++
					return httpmock.NewBytesResponse(200, nodes), nil
				}

				if tt.cachedRepeated {
					return httpmock.NewBytesResponse(200, repeated), nil
				}

				return httpmock.NewBytesResponse(200, nodes[:len(nodes)-1]), nil
			})

			// The best height is well past the block's, as on a node that kept syncing.
			bestHeight := bestHeightClient{ClientI: f.blockchainClient, height: 500}

			recording := &deleteAtRecordingStore{Store: f.subtreeStore, dah: map[fileformat.FileType]uint32{}, failSet: tt.failSet}
			if tt.replaced {
				recording.replaceWith = paddedBytes
				recording.replaceAlways = tt.alwaysReplace
			}
			p2pClient := &maliciousPeerP2PClient{subtreeAttributionP2PClient: &subtreeAttributionP2PClient{peers: tt.peers}, malicious: malicious.ID}
			// Wired as in production, so a strike would reach the peer client.
			f.bv.p2pClient = p2pClient
			f.bv.subtreeRecovery = &peerSubtreeRecovery{server: &Server{
				blockValidation:  f.bv,
				logger:           f.bv.logger,
				settings:         f.bv.settings,
				subtreeStore:     recording,
				blockchainClient: bestHeight,
				p2pClient:        p2pClient,
			}}

			err := f.bv.setTxMinedStatus(ctx, f.block.Hash())

			require.Empty(t, p2pClient.struck(), "a peer is never struck for a subtree it could not serve")

			mined, minedErr := f.blockchainClient.GetBlockIsMined(ctx, f.block.Hash())
			require.NoError(t, minedErr)

			stored, existsErr := f.subtreeStore.Exists(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck)
			require.NoError(t, existsErr)

			if tt.failSet != nil {
				require.ErrorIs(t, err, tt.failSet)
				require.Zero(t, httpmock.GetCallCountInfo()[fmt.Sprintf("GET %s/subtree/%s", secondURL, subtreeHash)], "no other peer is asked after a failure of our own store")
			}

			if tt.zeroCount {
				require.Zero(t, httpmock.GetCallCountInfo()[fmt.Sprintf("GET %s/subtree/%s", goodURL, subtreeHash)], "a count of 0 cannot judge a fetched list, so no peer is asked")
			}

			if tt.wantErr {
				require.Error(t, err)
				require.False(t, mined)
				require.LessOrEqual(t, httpmock.GetCallCountInfo()[fmt.Sprintf("GET %s/subtree/%s", goodURL, subtreeHash)], maxSubtreeRecoveries, "one attempt fetches at most maxSubtreeRecoveries times")
				require.False(t, stored, "a list with the wrong root or nodes is not left behind")

				return
			}

			if tt.validatedPadded {
				require.NoError(t, err)
				require.True(t, mined)

				validated, existsErr := f.subtreeStore.Exists(ctx, subtreeHash[:], fileformat.FileTypeSubtree)
				require.NoError(t, existsErr)
				require.True(t, validated, "a validated subtree file is never deleted")
				require.Zero(t, httpmock.GetCallCountInfo()[fmt.Sprintf("GET %s/subtree/%s", goodURL, subtreeHash)], "no peer is asked for a validated subtree")

				return
			}

			require.NoError(t, err)
			require.True(t, mined)
			require.True(t, stored, "the fetched subtree is stored as FileTypeSubtreeToCheck")

			if tt.offByOneCount {
				require.Zero(t, httpmock.GetCallCountInfo()[fmt.Sprintf("GET %s/subtree/%s", goodURL, subtreeHash)], "an honest list is not dropped and fetched again over a wrong count")

				return
			}
			if tt.cachedRepeated {
				require.Equal(t, 1, cacheBypassRequests, "the only peer is retried past the cache")
			}

			storedList, getErr := f.subtreeStore.Get(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck)
			require.NoError(t, getErr)

			loaded, parseErr := subtreepkg.NewSubtreeFromBytes(storedList)
			require.NoError(t, parseErr)
			require.Equal(t, len(f.subtree.Nodes), loaded.Length(), "the stored list has the block's nodes")

			retention := f.bv.settings.GetSubtreeValidationBlockHeightRetention()
			require.Equal(t, 500+retention, recording.dah[fileformat.FileTypeSubtreeToCheck], "kept a retention past the best height")

			if tt.lanes {
				encoded, getErr := f.subtreeStore.Get(ctx, subtreeHash[:], fileformat.FileTypeSubtreeLaneBitmaps)
				require.NoError(t, getErr)

				bitmaps, decodeErr := lane.DecodeSubtreeBitmaps(encoded)
				require.NoError(t, decodeErr)
				require.Len(t, bitmaps.Lanes, 1)
				require.Equal(t, []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, bitmaps.Lanes[setMinedFixtureLane].ToArray(), "every record's position, read through the fetched list")
			}
		})
	}
}

// TestSetTxMinedStatus_KeepsSubtreeFilesOfAFailedAttempt pins that a failed setMined attempt extends
// its block's subtree files, extend-only, to a retention past the best height, so the retry still
// finds them; on real stores a permanent file stays permanent, and a marked block extends nothing.
func TestSetTxMinedStatus_KeepsSubtreeFilesOfAFailedAttempt(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name      string
		failing   bool
		realStore bool
		permanent bool
		// belowBlock puts the best height below the block's, as for a block not yet on the chain tip.
		belowBlock bool
		// cancelled cancels the attempt's context once it reads the block's subtree, as a shutdown does.
		cancelled bool
		// requeued starts the attempt believing the block invalid, so it is re-queued, not failed.
		requeued bool
		// lanes runs at utxostore_laneMigration shadow, where the block's proof file is extended too.
		lanes bool
	}{
		{name: "a failed attempt extends the block's subtree files", failing: true},
		{name: "at lanes shadow a failed attempt extends the block's proof file too", failing: true, lanes: true},
		{name: "a block above the best height counts from its own height", failing: true, belowBlock: true},
		{name: "an attempt cancelled after it reads its subtree still extends its files", failing: true, cancelled: true},
		{name: "a marked block extends nothing"},
		{name: "a re-queued attempt extends nothing", requeued: true},
		{name: "on real stores the data file's deletion moves past the best height", failing: true, realStore: true},
		{name: "on real stores a permanent file stays permanent", failing: true, realStore: true, permanent: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			f := newSetMinedFixture(t, 4)
			subtreeHash := f.subtree.RootHash()
			retention := f.bv.settings.GetSubtreeValidationBlockHeightRetention()

			if tt.lanes {
				f.bv.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
			}

			// The best height is well past the block's, as on a node that kept syncing.
			bestHeight := uint32(500)
			if tt.belowBlock {
				bestHeight = 0
			}

			f.bv.blockchainClient = bestHeightClient{ClientI: f.bv.blockchainClient, height: bestHeight}

			if tt.realStore {
				// A file store over a real blockchain SQL store, holding only the subtree data: the
				// missing subtree list fails the attempt.
				fileStore, deletions := realSubtreeStore(t, f.bv.logger, f.bv.settings)

				data, err := f.subtreeStore.Get(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData)
				require.NoError(t, err)
				require.NoError(t, fileStore.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData, data, options.WithDeleteAt(f.block.Height+1)))

				if tt.permanent {
					require.NoError(t, fileStore.SetDAH(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData, 0))
				}

				f.bv.subtreeStore = fileStore

				require.Error(t, f.bv.setTxMinedStatus(ctx, f.block.Hash()))

				scheduled, _, err := deletions.ListScheduledBlobDeletions(ctx, &blockchainsql.ListFilters{Limit: 10})
				require.NoError(t, err)

				if tt.permanent {
					require.Empty(t, scheduled, "a permanent file stays permanent")

					return
				}

				require.Len(t, scheduled, 1)
				require.Equal(t, 500+retention, scheduled[0].DeleteAtHeight)

				return
			}

			// With no peer to fetch it from, a missing subtree list fails the attempt.
			if tt.failing {
				require.NoError(t, f.subtreeStore.Del(ctx, subtreeHash[:], fileformat.FileTypeSubtree))
			}

			recording := &setDAHRecordingStore{Store: f.subtreeStore}
			f.bv.subtreeStore = recording

			if tt.cancelled {
				var cancel context.CancelFunc

				ctx, cancel = context.WithCancel(ctx)
				recording.onRead = cancel
			}

			err := f.bv.setTxMinedStatus(ctx, f.block.Hash(), tt.requeued)

			if tt.requeued {
				var requeue *setMinedRequeueError
				require.ErrorAs(t, err, &requeue)
				require.Empty(t, recording.calls, "a re-queue is not a failure")

				return
			}

			if !tt.failing {
				require.NoError(t, err)
				require.Empty(t, recording.calls, "the normal path extends nothing")

				return
			}

			require.Error(t, err)

			want := max(bestHeight, f.block.Height) + retention
			if tt.belowBlock {
				require.Greater(t, f.block.Height, bestHeight)
			}
			wantCalls := []setDAHCall{
				{key: *subtreeHash, fileType: fileformat.FileTypeSubtree, dah: want, extendOnly: true},
				{key: *subtreeHash, fileType: fileformat.FileTypeSubtreeToCheck, dah: want, extendOnly: true},
				{key: *subtreeHash, fileType: fileformat.FileTypeSubtreeData, dah: want, extendOnly: true},
				{key: *subtreeHash, fileType: fileformat.FileTypeSubtreeLaneBitmaps, dah: want, extendOnly: true},
				{key: *subtreeHash, fileType: fileformat.FileTypeSubtreeMeta, dah: want, extendOnly: true},
				{key: *subtreeHash, fileType: fileformat.FileTypeSubtreeLanePositions, dah: want, extendOnly: true},
			}
			if tt.lanes {
				wantCalls = append(wantCalls, setDAHCall{key: *f.block.Hash(), fileType: fileformat.FileTypeLaneProof, dah: want, extendOnly: true})
			}

			require.ElementsMatch(t, wantCalls, recording.calls)
		})
	}
}

// realSubtreeStore returns a file store whose deletions are scheduled in a real blockchain SQL store,
// and that SQL store.
func realSubtreeStore(t *testing.T, logger ulogger.Logger, tSettings *settings.Settings) (blob.Store, *blockchainsql.SQL) {
	t.Helper()

	sqlURL, err := url.Parse("sqlitememory:///")
	require.NoError(t, err)

	deletions, err := blockchainsql.New(logger, sqlURL, tSettings)
	require.NoError(t, err)
	t.Cleanup(func() { _ = deletions.Close(context.Background()) })

	blobURL, err := url.Parse("file://" + t.TempDir())
	require.NoError(t, err)

	fileStore, err := blobfile.New(logger, blobURL, options.WithBlobDeletionScheduler(sqlScheduler{deletions}))
	require.NoError(t, err)

	return fileStore, deletions
}

// sqlScheduler schedules blob deletions in a blockchain SQL store, as the blockchain service does.
type sqlScheduler struct {
	store *blockchainsql.SQL
}

func (s sqlScheduler) ScheduleBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType, dah uint32) (int64, bool, error) {
	id, err := s.store.ScheduleBlobDeletion(ctx, &blockchainsql.ScheduleRequest{BlobKey: key, FileType: fileType, StoreType: int32(storeType), DeleteAtHeight: dah})

	return id, err == nil, err
}

// CancelBlobDeletion reports no pending deletion as false, as the blockchain service does.
func (s sqlScheduler) CancelBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType) (bool, error) {
	err := s.store.CancelBlobDeletion(ctx, key, fileType, int32(storeType))
	if errors.Is(err, errors.ErrNotFound) {
		return false, nil
	}

	return err == nil, err
}

func (s sqlScheduler) ExtendBlobDeletion(ctx context.Context, key []byte, fileType string, storeType storetypes.BlobStoreType, dah uint32) (bool, error) {
	return s.store.ExtendBlobDeletion(ctx, key, fileType, int32(storeType), dah)
}

// bestHeightClient reports a fixed best height and passes every other call on.
type bestHeightClient struct {
	blockchain.ClientI
	height uint32
}

func (c bestHeightClient) GetBestHeightAndTime(context.Context) (uint32, uint32, error) {
	return c.height, 0, nil
}

// setDAHCall is one SetDAH a setDAHRecordingStore saw.
type setDAHCall struct {
	key        chainhash.Hash
	fileType   fileformat.FileType
	dah        uint32
	extendOnly bool
}

// setDAHRecordingStore records every SetDAH and passes it on, and refuses one on a done context as
// a real store does. onRead, when set, runs on each GetIoReader.
type setDAHRecordingStore struct {
	blob.Store

	onRead func()

	mu    sync.Mutex
	calls []setDAHCall
}

func (s *setDAHRecordingStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...options.FileOption) (io.ReadCloser, error) {
	if s.onRead != nil {
		s.onRead()
	}

	return s.Store.GetIoReader(ctx, key, fileType, opts...)
}

func (s *setDAHRecordingStore) SetDAH(ctx context.Context, key []byte, fileType fileformat.FileType, dah uint32, opts ...options.FileOption) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	s.calls = append(s.calls, setDAHCall{key: chainhash.Hash(key), fileType: fileType, dah: dah, extendOnly: options.NewFileOptions(opts...).ExtendOnly})
	s.mu.Unlock()

	return s.Store.SetDAH(ctx, key, fileType, dah, opts...)
}

// TestSubtreeNodeCount pins the node count a recovered subtree must have: every subtree but the
// last holds the same power of two, and the last holds the rest.
func TestSubtreeNodeCount(t *testing.T) {
	for _, tt := range []struct {
		txCount         uint64
		subtrees, index int
		want            uint64
		wantErr         bool
	}{
		{txCount: 13, subtrees: 1, index: 0, want: 13},
		{txCount: 1029, subtrees: 2, index: 0, want: 1024},
		{txCount: 1029, subtrees: 2, index: 1, want: 5},
		{txCount: 2048, subtrees: 2, index: 1, want: 1024},
		{txCount: 9, subtrees: 3, index: 2, want: 1},
		{txCount: 9, subtrees: 3, index: 1, want: 4},
		{txCount: 2, subtrees: 3, index: 0, wantErr: true},
		{txCount: 9, subtrees: 3, index: 3, wantErr: true},
		{txCount: 0, subtrees: 1, index: 0, wantErr: true},
		{txCount: math.MaxUint64, subtrees: 2, index: 0, wantErr: true},
	} {
		got, err := subtreeNodeCount(tt.txCount, tt.subtrees, tt.index)
		if tt.wantErr {
			require.Error(t, err, "%d transactions in %d subtrees, subtree %d", tt.txCount, tt.subtrees, tt.index)

			continue
		}

		require.NoError(t, err)
		require.Equal(t, tt.want, got, "%d transactions in %d subtrees, subtree %d", tt.txCount, tt.subtrees, tt.index)
	}
}

// TestHasNodes pins what a recovered subtree list must be: the node count the block gives it, with no
// zero node and no node repeated anywhere, since a list padded to the same root repeats one.
func TestHasNodes(t *testing.T) {
	a, b, c := chainhash.Hash{0x0a}, chainhash.Hash{0x0b}, chainhash.Hash{0x0c}

	for _, tt := range []struct {
		name  string
		nodes []chainhash.Hash
		count uint64
		want  bool
	}{
		{name: "the block's nodes", nodes: []chainhash.Hash{a, b, c}, count: 3, want: true},
		{name: "the right nodes against another count", nodes: []chainhash.Hash{a, b, c}, count: 2},
		{name: "a node repeated in the middle", nodes: []chainhash.Hash{a, b, a, c}, count: 4},
		{name: "a zero node", nodes: []chainhash.Hash{a, b, {}}, count: 3},
	} {
		list, err := subtreepkg.NewTreeByLeafCount(4)
		require.NoError(t, err, tt.name)

		for _, node := range tt.nodes {
			require.NoError(t, list.AddNode(node, 1, 0), tt.name)
		}

		require.Equal(t, tt.want, hasNodes(list, tt.count), tt.name)
	}
}

// requireSameRoot pins that a node list hashes to root, as a peer's padded list would.
func requireSameRoot(t *testing.T, nodes []byte, root *chainhash.Hash) {
	t.Helper()

	count := len(nodes) / chainhash.HashSize

	subtree, err := subtreepkg.NewIncompleteTreeByLeafCount(count)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())

	for i := 1; i < count; i++ {
		hash, err := chainhash.NewHash(nodes[i*chainhash.HashSize : (i+1)*chainhash.HashSize])
		require.NoError(t, err)
		require.NoError(t, subtree.AddNode(*hash, 0, 0))
	}

	require.Equal(t, *root, *subtree.RootHash())
}

// maliciousPeerP2PClient reports one peer as malicious.
type maliciousPeerP2PClient struct {
	*subtreeAttributionP2PClient

	malicious peer.ID
}

func (c *maliciousPeerP2PClient) IsPeerMalicious(_ context.Context, peerID string) (bool, string, error) {
	return peerID == c.malicious.String(), "recorded as malicious", nil
}

// deleteAtRecordingStore records the delete-at height each file type was last written with.
type deleteAtRecordingStore struct {
	blob.Store

	mu  sync.Mutex
	dah map[fileformat.FileType]uint32

	// failSet, when set, is what every Set returns instead of writing.
	failSet error

	// replaceWith, when set, overwrites the first subtree list Set writes, as another writer could;
	// with replaceAlways it overwrites every one.
	replaceWith   []byte
	replaceAlways bool
}

func (s *deleteAtRecordingStore) record(fileType fileformat.FileType, opts []options.FileOption) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.dah[fileType] = options.NewFileOptions(opts...).DAH
}

func (s *deleteAtRecordingStore) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...options.FileOption) error {
	if s.failSet != nil {
		return s.failSet
	}

	s.record(fileType, opts)

	if err := s.Store.Set(ctx, key, fileType, value, opts...); err != nil {
		return err
	}

	if fileType == fileformat.FileTypeSubtreeToCheck && s.replaceWith != nil {
		value = s.replaceWith
		if !s.replaceAlways {
			s.replaceWith = nil
		}

		return s.Store.Set(ctx, key, fileType, value, options.WithAllowOverwrite(true))
	}

	return nil
}

func (s *deleteAtRecordingStore) SetFromReader(ctx context.Context, key []byte, fileType fileformat.FileType, reader io.ReadCloser, opts ...options.FileOption) error {
	s.record(fileType, opts)

	return s.Store.SetFromReader(ctx, key, fileType, reader, opts...)
}

// TestPeerSubtreeRecovery_DeleteAtHeight pins the height a recovered file is kept until: the
// retention counted from the best height, since the block's own height may already be passed.
func TestPeerSubtreeRecovery_DeleteAtHeight(t *testing.T) {
	f := newSetMinedFixture(t, 1)

	recovery := &peerSubtreeRecovery{server: &Server{settings: f.bv.settings, blockchainClient: bestHeightClient{ClientI: f.blockchainClient, height: 500}}}
	retention := f.bv.settings.GetSubtreeValidationBlockHeightRetention()

	dah, err := recovery.deleteAtHeight(context.Background(), &model.Block{Height: 100})
	require.NoError(t, err)
	require.Equal(t, 500+retention, dah)

	dah, err = recovery.deleteAtHeight(context.Background(), &model.Block{Height: 900})
	require.NoError(t, err)
	require.Equal(t, 900+retention, dah)
}
