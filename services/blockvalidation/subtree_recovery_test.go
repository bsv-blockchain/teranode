package blockvalidation

import (
	"context"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/p2p"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/jarcoal/httpmock"
	"github.com/libp2p/go-libp2p/core/peer"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestSetTxMinedStatus_FetchesMissingSubtree marks a block whose subtree and subtree data files the
// pruner deleted: setMined fetches them from a teranode peer, checks them and uses them. A body with
// the wrong hash is refused, no peer is struck, and a legacy peer, which has no URL, is passed over.
func TestSetTxMinedStatus_FetchesMissingSubtree(t *testing.T) {
	const (
		goodURL      = "http://good-peer:8090/api/v1"
		badURL       = "http://bad-peer:8090/api/v1"
		maliciousURL = "http://malicious-peer:8090/api/v1"
		secondURL    = "http://second-good-peer:8090/api/v1"
	)

	good := &p2p.PeerInfo{ID: peer.ID("peer-serving-the-subtree"), DataHubURL: goodURL}
	bad := &p2p.PeerInfo{ID: peer.ID("peer-serving-the-wrong-subtree"), DataHubURL: badURL}
	legacy := &p2p.PeerInfo{ID: peer.ID("legacy-peer-without-a-data-hub")}
	malicious := &p2p.PeerInfo{ID: peer.ID("peer-recorded-as-malicious"), DataHubURL: maliciousURL}
	second := &p2p.PeerInfo{ID: peer.ID("second-peer-serving-the-subtree"), DataHubURL: secondURL}

	storeFailure := errors.NewStorageError("injected subtree store failure")

	tests := []struct {
		name    string
		peers   []*p2p.PeerInfo
		failSet error
		wantErr bool
	}{
		{name: "fetched from a peer and used", peers: []*p2p.PeerInfo{good}},
		{name: "a body with the wrong hash is refused and the next peer asked", peers: []*p2p.PeerInfo{bad, good}},
		{name: "a legacy peer is passed over", peers: []*p2p.PeerInfo{legacy, good}},
		{name: "only a body with the wrong hash leaves the block unmarked", peers: []*p2p.PeerInfo{bad}, wantErr: true},
		{name: "a peer recorded as malicious is not asked", peers: []*p2p.PeerInfo{malicious}, wantErr: true},
		{name: "a failure of our own store asks no other peer", peers: []*p2p.PeerInfo{good, second}, failSet: storeFailure, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			f := newSetMinedFixture(t, 10, 2)
			subtreeHash := f.subtree.RootHash()

			subtreeData, err := f.subtreeStore.Get(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData)
			require.NoError(t, err)

			// The pruner took both files by height.
			require.NoError(t, f.subtreeStore.Del(ctx, subtreeHash[:], fileformat.FileTypeSubtree))
			require.NoError(t, f.subtreeStore.Del(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData))

			nodes := make([]byte, 0, len(f.subtree.Nodes)*chainhash.HashSize)
			for _, node := range f.subtree.Nodes {
				nodes = append(nodes, node.Hash[:]...)
			}

			// The wrong body is a well-formed node list in another order, so it hashes to another root.
			wrong := make([]byte, 0, len(nodes))
			for i := len(f.subtree.Nodes) - 1; i >= 0; i-- {
				wrong = append(wrong, f.subtree.Nodes[i].Hash[:]...)
			}

			httpmock.ActivateNonDefault(util.HTTPClient())
			t.Cleanup(httpmock.DeactivateAndReset)

			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", goodURL, subtreeHash), httpmock.NewBytesResponder(200, nodes))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", goodURL, subtreeHash), httpmock.NewBytesResponder(200, subtreeData))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", badURL, subtreeHash), httpmock.NewBytesResponder(200, wrong))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", maliciousURL, subtreeHash), httpmock.NewBytesResponder(200, nodes))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree/%s", secondURL, subtreeHash), httpmock.NewBytesResponder(200, nodes))
			httpmock.RegisterResponder("GET", fmt.Sprintf("%s/subtree_data/%s", maliciousURL, subtreeHash), httpmock.NewBytesResponder(200, subtreeData))

			// The best height is well past the block's, as on a node that kept syncing.
			bestHeight := &blockchain.Mock{}
			bestHeight.On("GetBestHeightAndTime", mock.Anything).Return(500, 0, nil)

			recording := &deleteAtRecordingStore{Store: f.subtreeStore, dah: map[fileformat.FileType]uint32{}, failSet: tt.failSet}
			p2pClient := &maliciousPeerP2PClient{subtreeAttributionP2PClient: &subtreeAttributionP2PClient{peers: tt.peers}, malicious: malicious.ID}
			f.bv.subtreeRecovery = &peerSubtreeRecovery{server: &Server{
				logger:           f.bv.logger,
				settings:         f.bv.settings,
				subtreeStore:     recording,
				blockchainClient: bestHeight,
				p2pClient:        p2pClient,
			}}

			err = f.bv.setTxMinedStatus(ctx, f.block.Hash())

			require.Empty(t, p2pClient.struck(), "a peer is never struck for a subtree it could not serve")

			mined, minedErr := f.blockchainClient.GetBlockIsMined(ctx, f.block.Hash())
			require.NoError(t, minedErr)

			stored, existsErr := f.subtreeStore.Exists(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck)
			require.NoError(t, existsErr)

			if tt.failSet != nil {
				require.ErrorIs(t, err, tt.failSet)
				require.Zero(t, httpmock.GetCallCountInfo()[fmt.Sprintf("GET %s/subtree/%s", secondURL, subtreeHash)], "no other peer is asked after a failure of our own store")
			}

			if tt.wantErr {
				require.Error(t, err)
				require.False(t, mined)
				require.False(t, stored, "a body that does not hash to the subtree is never stored")

				return
			}

			require.NoError(t, err)
			require.True(t, mined)
			require.True(t, stored, "the fetched subtree is stored as FileTypeSubtreeToCheck")

			dataStored, existsErr := f.subtreeStore.Exists(ctx, subtreeHash[:], fileformat.FileTypeSubtreeData)
			require.NoError(t, existsErr)
			require.True(t, dataStored, "the subtree data, needed to judge the skipped records, is fetched too")

			retention := f.bv.settings.GetSubtreeValidationBlockHeightRetention()
			require.Equal(t, 500+retention, recording.dah[fileformat.FileTypeSubtreeToCheck], "kept a retention past the best height")
			require.Equal(t, 500+retention, recording.dah[fileformat.FileTypeSubtreeData], "kept a retention past the best height")
		})
	}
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

	return s.Store.Set(ctx, key, fileType, value, opts...)
}

func (s *deleteAtRecordingStore) SetFromReader(ctx context.Context, key []byte, fileType fileformat.FileType, reader io.ReadCloser, opts ...options.FileOption) error {
	s.record(fileType, opts)

	return s.Store.SetFromReader(ctx, key, fileType, reader, opts...)
}

// TestPeerSubtreeRecovery_DeleteAtHeight pins the height a recovered file is kept until: the
// retention counted from the best height, since the block's own height may already be passed.
func TestPeerSubtreeRecovery_DeleteAtHeight(t *testing.T) {
	f := newSetMinedFixture(t, 1, 0)

	blockchainClient := &blockchain.Mock{}
	blockchainClient.On("GetBestHeightAndTime", mock.Anything).Return(500, 0, nil)
	t.Cleanup(func() { blockchainClient.AssertExpectations(t) })

	recovery := &peerSubtreeRecovery{server: &Server{settings: f.bv.settings, blockchainClient: blockchainClient}}
	retention := f.bv.settings.GetSubtreeValidationBlockHeightRetention()

	dah, err := recovery.deleteAtHeight(context.Background(), &model.Block{Height: 100})
	require.NoError(t, err)
	require.Equal(t, 500+retention, dah)

	dah, err = recovery.deleteAtHeight(context.Background(), &model.Block{Height: 900})
	require.NoError(t, err)
	require.Equal(t, 900+retention, dah)
}
