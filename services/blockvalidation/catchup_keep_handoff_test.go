package blockvalidation

import (
	"context"
	"fmt"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/catchup"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/testhelpers"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blockchain_store "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/jarcoal/httpmock"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestKeepBlockAssemblyHandoff pins issue 2067's rule: a catchup keeps handing unseen
// transactions to block assembly only when it starts from RUNNING and fetches no more than
// CatchupKeepBlockAssemblyMaxBlocks blocks. A long run, a run from any other state, a failed
// state read and a bound of zero all keep the hand-off off, as before the rule existed.
func TestKeepBlockAssemblyHandoff(t *testing.T) {
	const bound = 6

	cases := []struct {
		name     string
		state    blockchain.FSMStateType
		stateErr error
		blocks   int
		bound    int
		want     bool
	}{
		{name: "short run from RUNNING", state: blockchain.FSMStateRUNNING, blocks: 2, bound: bound, want: true},
		{name: "run of exactly the bound from RUNNING", state: blockchain.FSMStateRUNNING, blocks: bound, bound: bound, want: true},
		{name: "run above the bound from RUNNING", state: blockchain.FSMStateRUNNING, blocks: bound + 1, bound: bound, want: false},
		{name: "short run from IDLE", state: blockchain.FSMStateIDLE, blocks: 2, bound: bound, want: false},
		{name: "short run already in CATCHINGBLOCKS", state: blockchain.FSMStateCATCHINGBLOCKS, blocks: 2, bound: bound, want: false},
		{name: "state read fails", stateErr: errors.NewServiceError("blockchain unavailable"), blocks: 2, bound: bound, want: false},
		{name: "bound of zero turns the rule off", state: blockchain.FSMStateRUNNING, blocks: 1, bound: 0, want: false},
	}

	blockUpTo := testhelpers.CreateTestBlockChain(t, 2)[1]

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.BlockValidation.CatchupKeepBlockAssemblyMaxBlocks = tc.bound

			bc := &blockchain.Mock{}
			if tc.stateErr != nil {
				bc.On("GetFSMCurrentState", mock.Anything).Return((*blockchain.FSMStateType)(nil), tc.stateErr).Maybe()
			} else {
				state := tc.state
				bc.On("GetFSMCurrentState", mock.Anything).Return(&state, nil).Maybe()
			}

			srv := &Server{logger: ulogger.TestLogger{}, settings: tSettings, blockchainClient: bc}

			got := srv.keepBlockAssemblyHandoff(context.Background(), &CatchupContext{blockUpTo: blockUpTo}, tc.blocks)
			require.Equal(t, tc.want, got, fmt.Sprintf("state=%s blocks=%d bound=%d", tc.state, tc.blocks, tc.bound))
		})
	}
}

// handoffRecordingClient records the service-boundary flag while allowing the real
// subtree validation and sqlitememory-backed block validation to finish.
type handoffRecordingClient struct {
	subtreevalidation.Interface
	handoffs []bool
}

func (c *handoffRecordingClient) CheckBlockSubtrees(ctx context.Context, block *model.Block, peerID, baseURL string, keep bool) error {
	c.handoffs = append(c.handoffs, keep)
	return c.Interface.CheckBlockSubtrees(ctx, block, peerID, baseURL, keep)
}

// TestValidateBlocksOnChannel_ForwardsBlockAssemblyHandoff exercises the options
// chain from the catch-up consumer through full validation to CheckBlockSubtrees.
// It also checks the accepted block in the real store, so an early exit cannot
// satisfy the flag assertion without completing validation.
func TestValidateBlocksOnChannel_ForwardsBlockAssemblyHandoff(t *testing.T) {
	initPrometheusMetrics()
	for _, keep := range []bool{false, true} {
		t.Run(fmt.Sprintf("keep=%t", keep), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			utxoStore, subtreeClient, localClient, txStore, subtreeStore, cleanup := setup(t)
			defer cleanup()
			tSettings := test.CreateBaseTestSettings(t)
			tSettings.BlockValidation.OptimisticMining = false
			recorder := &handoffRecordingClient{Interface: subtreeClient}

			block := coinbaseOnlyCatchupBlock(ctx, t, tSettings, subtreeStore)

			bv := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, localClient, subtreeStore, txStore, utxoStore, nil, recorder, NoSetMined{})
			defer bv.StopCaches()
			srv := &Server{
				logger: ulogger.TestLogger{}, settings: tSettings, blockchainClient: localClient,
				blockValidation: bv, headerChainCache: catchup.NewHeaderChainCache(ulogger.TestLogger{}),
			}
			catchupCtx := &CatchupContext{blockUpTo: block, baseURL: "http://peer", peerID: "peer", keepBlockAssemblyHandoff: keep}
			input := make(chan blockForValidation, 1)
			input <- blockForValidation{block: block}
			close(input)
			var size atomic.Int64
			size.Store(1)
			require.NoError(t, srv.validateBlocksOnChannel(input, ctx, catchupCtx, &size, nil))
			require.Equal(t, []bool{keep}, recorder.handoffs)
			require.Zero(t, size.Load())
			stored, err := localClient.GetBlock(ctx, block.Hash())
			require.NoError(t, err)
			require.Equal(t, block.Hash(), stored.Hash())
			require.Equal(t, block.Subtrees, stored.Subtrees)
		})
	}
}

// coinbaseOnlyCatchupBlock builds block 1 with one coinbase-only subtree and writes its subtree and
// meta files. It still crosses CheckBlockSubtrees, keeping the fixture on block validation rather
// than transaction policy.
func coinbaseOnlyCatchupBlock(ctx context.Context, t *testing.T, tSettings *settings.Settings, subtreeStore blob.Store) *model.Block {
	t.Helper()

	block := testhelpers.CreateTestBlocksWithPrev(t, 1, tSettings.ChainCfgParams.GenesisHash)[0]
	block.Height = 1
	block.TransactionCount = 1
	block.SizeInBytes = uint64(block.CoinbaseTx.Size())
	subtree, err := subtreepkg.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, subtree.AddCoinbaseNode())
	block.Subtrees = []*chainhash.Hash{subtree.RootHash()}
	subtreeBytes, err := subtree.Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, block.Subtrees[0][:], fileformat.FileTypeSubtree, subtreeBytes))
	metaBytes, err := subtreepkg.NewSubtreeMeta(subtree).Serialize()
	require.NoError(t, err)
	require.NoError(t, subtreeStore.Set(ctx, block.Subtrees[0][:], fileformat.FileTypeSubtreeMeta, metaBytes))
	require.NoError(t, subtreeStore.Set(ctx, block.Subtrees[0][:], fileformat.FileTypeSubtreeData, serializeSubtreeData(t, subtree, true, block.CoinbaseTx, nil)))

	return block
}

// With blockvalidation_quick_validate_below_checkpoint off, catch-up still finishes by quick validation
// a block whose quick validation started, since the store refuses its full validation. Without a
// checkpoint proven in the run, the refusal is returned, and any other store error never starts it.
func TestValidateBlocksOnChannel_FinishesAStartedQuickValidationWithTheSettingOff(t *testing.T) {
	initPrometheusMetrics()

	for _, tc := range []struct {
		name         string
		proven       bool
		provenHeight uint32
		viaFetch     bool
		otherErr     bool
		finished     bool
	}{
		{name: "checkpoint proven: finished", proven: true, provenHeight: 1000, finished: true},
		{name: "checkpoint proven, through fetchAndValidateBlocks: finished", proven: true, provenHeight: 1000, viaFetch: true, finished: true},
		{name: "no checkpoint proven: refused", provenHeight: 1000},
		{name: "block above the proven checkpoint: refused", proven: true},
		{name: "another store error: returned without quick validation", proven: true, provenHeight: 1000, otherErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			utxoStore, subtreeClient, _, txStore, subtreeStore, cleanup := setup(t)
			defer cleanup()

			tSettings := test.CreateBaseTestSettings(t)
			tSettings.BlockValidation.OptimisticMining = false
			tSettings.BlockValidation.QuickValidateBelowCheckpoint = false
			tSettings.ChainCfgParams.Checkpoints = []chaincfg.Checkpoint{{Height: 1000}}

			chainStore, err := blockchain_store.NewStore(ulogger.TestLogger{}, &url.URL{Scheme: "sqlitememory"}, tSettings)
			require.NoError(t, err)
			localClient, err := blockchain.NewLocalClient(ulogger.TestLogger{}, tSettings, chainStore, nil, nil)
			require.NoError(t, err)

			var chainClient blockchain.ClientI = localClient
			if tc.otherErr {
				chainClient = &noIDStoreFailsChain{ClientI: localClient}
			}

			block := coinbaseOnlyCatchupBlock(ctx, t, tSettings, subtreeStore)

			var reserved uint64
			if !tc.otherErr {
				reserved, err = chainClient.AssignBlockID(ctx, block.Hash())
				require.NoError(t, err)
			}

			bv := NewBlockValidation(ctx, ulogger.TestLogger{}, tSettings, chainClient, subtreeStore, txStore, utxoStore, nil, subtreeClient, NoSetMined{})
			defer bv.StopCaches()

			srv := &Server{
				logger: ulogger.TestLogger{}, settings: tSettings, blockchainClient: chainClient, utxoStore: utxoStore,
				blockValidation: bv, headerChainCache: catchup.NewHeaderChainCache(ulogger.TestLogger{}), subtreeStore: subtreeStore,
			}
			catchupCtx := &CatchupContext{blockUpTo: block, baseURL: "http://peer", peerID: "peer", provenWithQuickValidationOff: tc.proven, highestCheckpointHeight: tc.provenHeight}

			if tc.viaFetch {
				// The real path: fetchAndValidateBlocks must start the subtree write workers itself.
				blockBytes, bytesErr := block.Bytes()
				require.NoError(t, bytesErr)

				httpmock.ActivateNonDefault(util.HTTPClient())
				defer httpmock.DeactivateAndReset()
				httpmock.RegisterResponder("GET", fmt.Sprintf("http://peer/blocks/%s?n=1", block.Hash().String()), httpmock.NewBytesResponder(200, blockBytes))

				catchupCtx.blockHeaders = []*model.BlockHeader{block.Header}
				catchupCtx.commonAncestorMeta = &model.BlockHeaderMeta{Height: 0}
				catchupCtx.firstBlockHeight = 1

				err = srv.fetchAndValidateBlocks(ctx, catchupCtx)
			} else {
				writeJobs := make(chan *SubtreeWriteJob, 16)
				go func() { _ = bv.subtreeWriteWorker(ctx, writeJobs) }()
				defer close(writeJobs)

				input := make(chan blockForValidation, 1)
				input <- blockForValidation{block: block}
				close(input)

				var size atomic.Int64
				size.Store(1)

				err = srv.validateBlocksOnChannel(input, ctx, catchupCtx, &size, writeJobs)
			}

			if !tc.finished {
				require.Error(t, err)

				if tc.otherErr {
					require.NotErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
					require.ErrorContains(t, err, noIDStoreFailure)
				} else {
					require.ErrorIs(t, err, errors.ErrBlockQuickValidationUnfinished)
				}

				exists, existsErr := chainClient.GetBlockExists(ctx, block.Hash())
				require.NoError(t, existsErr)
				require.False(t, exists, "quick validation did not store the block")

				return
			}

			require.NoError(t, err)

			_, meta, err := chainClient.GetBlockHeader(ctx, block.Hash())
			require.NoError(t, err)
			require.Equal(t, reserved, uint64(meta.ID), "stored under the id the started quick validation reserved")
			require.True(t, meta.MinedSet, "quick validation stores the block mined")
		})
	}
}

const noIDStoreFailure = "store without an id failed"

// noIDStoreFailsChain fails every store made without an id, as full validation makes it, and passes
// the stores quick validation makes with its reserved id.
type noIDStoreFailsChain struct {
	blockchain.ClientI
}

func (c *noIDStoreFailsChain) AddBlock(ctx context.Context, block *model.Block, peerID string, opts ...options.StoreBlockOption) error {
	if options.ProcessStoreBlockOptions(opts...).ID == 0 {
		return errors.NewStorageError(noIDStoreFailure)
	}

	return c.ClientI.AddBlock(ctx, block, peerID, opts...)
}
