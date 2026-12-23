package blockassembly

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blob_memory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	blobopts "github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxoaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	testAerospike "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/ordishs/gocore"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// recordedMove is one Reorg call on the subtree processor: a catch-up has no moveBack.
type recordedMove struct {
	back    []string
	forward []string
}

// recordMoves replaces the subtree processor with a mock that accepts every Reorg and
// MoveForwardBlock and records them, in order, as moves.
func recordMoves(t *testing.T, items *baTestItems) *[]recordedMove {
	t.Helper()

	moves := &[]recordedMove{}

	hashes := func(blocks []*model.Block) []string {
		out := make([]string, len(blocks))
		for i, b := range blocks {
			out[i] = b.Header.Hash().String()
		}

		return out
	}

	mockStp := &subtreeprocessor.MockSubtreeProcessor{}
	mockStp.On("Reorg", mock.Anything, mock.Anything).Return(nil).Run(func(args mock.Arguments) {
		*moves = append(*moves, recordedMove{
			back:    hashes(args.Get(0).([]*model.Block)),
			forward: hashes(args.Get(1).([]*model.Block)),
		})
	})
	mockStp.On("MoveForwardBlock", mock.Anything).Return(nil).Run(func(args mock.Arguments) {
		*moves = append(*moves, recordedMove{forward: hashes([]*model.Block{args.Get(0).(*model.Block)})})
	})
	injectMockStp(t, items, mockStp)

	return moves
}

func headerHashes(headers ...*model.BlockHeader) []string {
	out := make([]string, len(headers))
	for i, h := range headers {
		out[i] = h.Hash().String()
	}

	return out
}

// startReplayAt puts block assembly on tip with the replay position on tip, as if it had
// handled every block up to it.
func startReplayAt(t *testing.T, items *baTestItems, tip *model.BlockHeader, height uint32) model.BestTipKey {
	t.Helper()

	items.blockAssembler.setBestBlockHeader(tip, height)

	pos := bestTipKeyOf(t, items, tip)

	items.blockAssembler.setBestTipPos(pos)
	items.blockAssembler.bestTipPosKnown.Store(true)

	return pos
}

// bestTipKeyOf reads the place of a stored block in the best-tip order.
func bestTipKeyOf(t *testing.T, items *baTestItems, header *model.BlockHeader) model.BestTipKey {
	t.Helper()

	h, meta, err := items.blockchainClient.GetBlockHeader(t.Context(), header.Hash())
	require.NoError(t, err)

	return model.NewBestTipKey(h, meta)
}

// requireReplayPosition asserts the replay position is on want.
func requireReplayPosition(t *testing.T, items *baTestItems, want *model.BlockHeader) {
	t.Helper()

	pos := items.blockAssembler.bestTipPos.Load()
	require.NotNil(t, pos)
	require.Equal(t, want.Hash().String(), pos.Hash.String(), "replay position")
}

// requireNoLowWater asserts the blockchain store holds no low-water mark of the best tip.
func requireNoLowWater(t *testing.T, items *baTestItems) {
	t.Helper()

	_, err := items.blockchainClient.GetState(t.Context(), model.BestTipLowWaterStateKey)
	require.Error(t, err, "the low-water mark is cleared once the replay has passed it")
}

func requireBlockAssemblyTip(t *testing.T, items *baTestItems, want *model.BlockHeader) {
	t.Helper()

	tip, _ := items.blockAssembler.CurrentBlock()
	require.Equal(t, want.Hash().String(), tip.Hash().String())
}

// TestReplayBestTipChanges_FlipFlop is the scenario of issue 2063: branch B becomes the best
// chain and loses it to branch A again before block assembly looks. Following the best header
// alone catches up from A1 to A3 and never touches B. The replay moves forward to B2 and then
// reorgs back to A3, so B's transactions go forward and back through the subtree processor.
func TestReplayBestTipChanges_FlipFlop(t *testing.T) {
	initPrometheusMetrics()

	// A realistic maturity: the test settings use 1, under which moving back over any block
	// of the best chain could delete a confirmed spend of its coinbase, and the replay
	// restamps the branch instead of moving over it.
	items := setupBlockAssemblyTest(t, withCoinbaseMaturity(testCoinbaseMaturity))
	genesis := genesisHeader(t, items)

	a1 := buildChain(genesis, 1, 1000)[0]
	addChain(t, items, []*model.BlockHeader{a1})

	startReplayAt(t, items, a1, 1)
	moves := recordMoves(t, items)

	// B1 ties A1 and loses the tiebreak; B2 makes B the best chain.
	b := buildChain(genesis, 2, 2000)
	addChain(t, items, b)

	// A2 ties B2 and loses; A3 makes A the best chain again.
	a := buildChain(a1, 2, 3000)
	addChain(t, items, a)

	items.blockAssembler.processNewBlockAnnouncement(t.Context())

	require.Equal(t, []recordedMove{
		{back: headerHashes(a1), forward: headerHashes(b[0], b[1])},
		{back: headerHashes(b[1], b[0]), forward: headerHashes(a1, a[0], a[1])},
	}, *moves)

	requireBlockAssemblyTip(t, items, a[1])
	requireReplayPosition(t, items, a[1])

	_, err := items.blockchainClient.GetState(t.Context(), BestTipPositionStateKey)
	require.Error(t, err, "the position is not saved while block assembly is still processing")

	items.blockAssembler.returnToRunning(t.Context())

	saved, err := items.blockchainClient.GetState(t.Context(), BestTipPositionStateKey)
	require.NoError(t, err)

	savedPos, err := model.NewBestTipKeyFromBytes(saved)
	require.NoError(t, err)
	require.Equal(t, bestTipKeyOf(t, items, a[1]), savedPos, "the position is persisted for a restart")
}

// TestReplayBestTipChanges_ExtensionsCollapse checks that a run of extensions is one catch-up,
// not one move per block.
func TestReplayBestTipChanges_ExtensionsCollapse(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t)
	genesis := genesisHeader(t, items)

	startReplayAt(t, items, genesis, 0)
	moves := recordMoves(t, items)

	chain := buildChain(genesis, 100, 4000)
	addChain(t, items, chain)

	items.blockAssembler.processNewBlockAnnouncement(t.Context())

	require.Len(t, *moves, 1)
	require.Empty(t, (*moves)[0].back)
	require.Len(t, (*moves)[0].forward, 100)
	requireBlockAssemblyTip(t, items, chain[99])
}

// TestReplayBestTipChanges_OwnLineageIsANoOp checks that a change block assembly already passed,
// for example through a reset that went straight to a later tip, moves nothing back, and that
// the position still advances past it.
func TestReplayBestTipChanges_OwnLineageIsANoOp(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t)
	genesis := genesisHeader(t, items)

	startReplayAt(t, items, genesis, 0)

	chain := buildChain(genesis, 3, 5000)
	addChain(t, items, chain)

	// Block assembly is already on the latest block, but its position is before all three.
	items.blockAssembler.setBestBlockHeader(chain[2], 3)
	moves := recordMoves(t, items)

	// The oldest change, two blocks below the tip, goes through the ancestry check.
	_, meta, err := items.blockchainClient.GetBlockHeader(t.Context(), chain[0].Hash())
	require.NoError(t, err)
	require.NoError(t, items.blockAssembler.applyBestTipChange(t.Context(), chain[0], meta, false))
	require.Empty(t, *moves)

	items.blockAssembler.processNewBlockAnnouncement(t.Context())

	require.Empty(t, *moves)
	requireBlockAssemblyTip(t, items, chain[2])
	requireReplayPosition(t, items, chain[2])
}

// TestReplayBestTipChanges_LatestChangeOnOwnChainMovesBack checks that when the best tip drops to
// an ancestor of block assembly's tip, block assembly follows. Invalidating block assembly's tip
// records its parent in the low-water mark, which sorts below the replay position.
func TestReplayBestTipChanges_LatestChangeOnOwnChainMovesBack(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t)
	genesis := genesisHeader(t, items)

	chain := buildChain(genesis, 3, 5500)
	addChain(t, items, chain)

	startReplayAt(t, items, chain[2], 3)
	moves := recordMoves(t, items)

	// A reorg off an invalid block is followed by a reset, which the mock lets succeed.
	mockStp := items.blockAssembler.subtreeProcessor.(*subtreeprocessor.MockSubtreeProcessor)
	mockStp.On("WaitForPendingBlocks", mock.Anything).Return(nil)

	resets := 0

	mockStp.On("Reset", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(subtreeprocessor.ResetResponse{}).Run(func(mock.Arguments) { resets++ })

	_, err := items.blockchainClient.InvalidateBlock(t.Context(), chain[2].Hash())
	require.NoError(t, err)
	setBlockMinedSetAtCurrentGeneration(t.Context(), t, items, chain[2].Hash())

	// The mark names chain[2] as the tip that dropped. Block assembly applied it, so the reorg
	// off it is the one reset; the dropped tip must not add a reset of its own.
	markData, err := items.blockchainClient.GetState(t.Context(), model.BestTipLowWaterStateKey)
	require.NoError(t, err)
	mark, err := model.NewBestTipLowWaterFromBytes(markData)
	require.NoError(t, err)
	require.Equal(t, []chainhash.Hash{*chain[2].Hash()}, mark.DroppedTips)

	items.blockAssembler.processNewBlockAnnouncement(t.Context())

	require.Equal(t, []recordedMove{{back: headerHashes(chain[2]), forward: []string{}}}, *moves)
	require.Equal(t, 1, resets, "moving off an invalid block resets block assembly, once")
	requireBlockAssemblyTip(t, items, chain[1])
	requireReplayPosition(t, items, chain[1])
	requireNoLowWater(t, items)

	saved, err := items.blockchainClient.GetState(t.Context(), BestTipPositionStateKey)
	require.NoError(t, err)
	require.Equal(t, bestTipKeyOf(t, items, chain[1]).Bytes(), saved, "the position is persisted before the mark is cleared")
}

// TestReplayBestTipChanges_NoOpWhenCaughtUp checks a wake-up with no new change moves nothing.
func TestReplayBestTipChanges_NoOpWhenCaughtUp(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t)
	genesis := genesisHeader(t, items)

	chain := buildChain(genesis, 2, 6000)
	addChain(t, items, chain)

	startReplayAt(t, items, chain[1], 2)
	moves := recordMoves(t, items)

	items.blockAssembler.processNewBlockAnnouncement(t.Context())

	require.Empty(t, *moves)
	requireReplayPosition(t, items, chain[1])
}

// TestReplayBestTipChanges_InvalidNeverAppliedResets covers a branch that became the best tip and
// was invalidated before block assembly applied it. Its block-only transactions reach the pool
// only through a reset, which the replay runs once block validation has processed the block.
func TestReplayBestTipChanges_InvalidNeverAppliedResets(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t)
	genesis := genesisHeader(t, items)

	a1 := buildChain(genesis, 1, 7000)[0]
	addChain(t, items, []*model.BlockHeader{a1})
	startReplayAt(t, items, a1, 1)

	b := buildChain(genesis, 2, 8000)
	addChain(t, items, b)

	_, err := items.blockchainClient.InvalidateBlock(t.Context(), b[0].Hash())
	require.NoError(t, err)

	// Block validation has processed the invalidation.
	setBlockMinedSetAtCurrentGeneration(t.Context(), t, items, b[1].Hash())

	_, bMeta, err := items.blockchainClient.GetBlockHeader(t.Context(), b[1].Hash())
	require.NoError(t, err)
	require.True(t, bMeta.Invalid)

	err = items.blockAssembler.applyBestTipChange(t.Context(), b[1], bMeta, true)
	require.ErrorIs(t, err, errors.ErrBlockAssemblyReset)
	requireBlockAssemblyTip(t, items, a1)
}

// TestReplayBestTipChanges_InvalidOnOwnChainIsLeftToTheNextChange checks that an invalid block
// block assembly's chain contains is not reset for: the change that follows its invalidation
// moves block assembly off it through the reorg's reset rule.
func TestReplayBestTipChanges_InvalidOnOwnChainIsLeftToTheNextChange(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t)
	genesis := genesisHeader(t, items)

	chain := buildChain(genesis, 2, 9000)
	addChain(t, items, chain)
	startReplayAt(t, items, chain[1], 2)

	_, err := items.blockchainClient.InvalidateBlock(t.Context(), chain[0].Hash())
	require.NoError(t, err)

	_, meta, err := items.blockchainClient.GetBlockHeader(t.Context(), chain[0].Hash())
	require.NoError(t, err)

	moves := recordMoves(t, items)

	require.NoError(t, items.blockAssembler.applyBestTipChange(t.Context(), chain[0], meta, false))
	require.Empty(t, *moves)
	requireBlockAssemblyTip(t, items, chain[1])
}

// TestDroppedTipNeedsReset checks which dropped best tips the replay resets for: an invalid one
// off block assembly's chain or one that is gone does, while one on block assembly's chain (the
// move off it resets) or one valid again (the replay moves to it) does not.
func TestDroppedTipNeedsReset(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t)
	genesis := genesisHeader(t, items)

	chain := buildChain(genesis, 3, 9500)
	addChain(t, items, chain)
	fork := buildChain(genesis, 1, 9600)
	addChain(t, items, fork)
	valid := buildChain(genesis, 1, 9700)
	addChain(t, items, valid)
	startReplayAt(t, items, chain[2], 3)

	_, err := items.blockchainClient.InvalidateBlock(t.Context(), chain[1].Hash())
	require.NoError(t, err)
	_, err = items.blockchainClient.InvalidateBlock(t.Context(), fork[0].Hash())
	require.NoError(t, err)

	ba := items.blockAssembler

	for name, tc := range map[string]struct {
		hash chainhash.Hash
		want bool
	}{
		"block assembly's tip":              {*chain[2].Hash(), false},
		"invalid on block assembly's chain": {*chain[1].Hash(), false},
		"invalid off it":                    {*fork[0].Hash(), true},
		"valid again":                       {*valid[0].Hash(), false},
		"deleted":                           {chainhash.Hash{0xde, 0xad}, true},
	} {
		got, err := ba.droppedTipNeedsReset(t.Context(), tc.hash)
		require.NoError(t, err, name)
		require.Equal(t, tc.want, got, name)
	}
}

// TestReplayBestTipChanges_RestartResumesFromPersistedPosition checks that changes made while
// block assembly was down are replayed from the persisted position.
func TestReplayBestTipChanges_RestartResumesFromPersistedPosition(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t, withCoinbaseMaturity(testCoinbaseMaturity))
	genesis := genesisHeader(t, items)

	a1 := buildChain(genesis, 1, 10000)[0]
	addChain(t, items, []*model.BlockHeader{a1})

	pos := startReplayAt(t, items, a1, 1)
	items.blockAssembler.bestTipPosSaved.Store(nil)
	items.blockAssembler.saveBestTipPosition(t.Context())

	// The flip happens while block assembly is down.
	b := buildChain(genesis, 2, 11000)
	addChain(t, items, b)
	a := buildChain(a1, 2, 12000)
	addChain(t, items, a)

	// A restart reads the position back.
	items.blockAssembler.bestTipPos.Store(nil)
	items.blockAssembler.bestTipPosKnown.Store(false)
	items.blockAssembler.loadBestTipPosition(t.Context())
	require.True(t, items.blockAssembler.bestTipPosKnown.Load())
	require.Equal(t, pos, *items.blockAssembler.bestTipPos.Load())

	moves := recordMoves(t, items)
	items.blockAssembler.processNewBlockAnnouncement(t.Context())

	require.Len(t, *moves, 2, "the downtime's flip is replayed")
	requireBlockAssemblyTip(t, items, a[1])
}

// legacyBestTipPosition encodes a replay position the way a block assembly that ordered equal-work
// blocks by peer id saved it: version 1, with the peer id between the chain work and the id.
func legacyBestTipPosition(pos model.BestTipKey, peer string) []byte {
	b := []byte{1}
	b = binary.LittleEndian.AppendUint32(b, uint32(len(pos.ChainWork)))
	b = append(b, pos.ChainWork...)
	b = binary.LittleEndian.AppendUint32(b, uint32(len(peer)))
	b = append(b, peer...)
	b = binary.LittleEndian.AppendUint32(b, pos.ID)

	return append(b, pos.Hash[:]...)
}

// TestReplayBestTipChanges_LegacyPositionRevisitsEqualWorkSiblings is an upgrade with block
// assembly down. Its saved position is A1, written by the old binary with a peer id. While it was
// down the old blockchain service made B1, an equal-work sibling of A1 stored later from a peer
// whose id sorted lower, the best tip, and then A2 extended A1. In the order by id B1 sorts worse
// than A1, so a replay from A1's id would find only A2 and extend A1 to A2 without ever visiting
// B1, leaving B1's transactions marked mined and out of the pool. The legacy position is read last
// among A1's equal-work blocks, so the replay moves to B1 and back, as the old order did.
func TestReplayBestTipChanges_LegacyPositionRevisitsEqualWorkSiblings(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t, withCoinbaseMaturity(testCoinbaseMaturity))
	genesis := genesisHeader(t, items)

	a1 := buildChain(genesis, 1, 13000)[0]
	addChain(t, items, []*model.BlockHeader{a1})

	pos := startReplayAt(t, items, a1, 1)
	require.NoError(t, items.blockchainClient.SetState(t.Context(), BestTipPositionStateKey, legacyBestTipPosition(pos, "zzz_peer")))

	b1 := buildChain(genesis, 1, 14000)[0]
	addChain(t, items, []*model.BlockHeader{b1})

	a2 := buildChain(a1, 1, 15000)[0]
	addChain(t, items, []*model.BlockHeader{a2})

	// The restart reads the legacy position back.
	items.blockAssembler.bestTipPos.Store(nil)
	items.blockAssembler.bestTipPosKnown.Store(false)
	items.blockAssembler.loadBestTipPosition(t.Context())
	require.True(t, items.blockAssembler.bestTipPosKnown.Load())

	moves := recordMoves(t, items)
	items.blockAssembler.processNewBlockAnnouncement(t.Context())

	require.Equal(t, []recordedMove{
		{back: headerHashes(a1), forward: headerHashes(b1)},
		{back: headerHashes(b1), forward: headerHashes(a1, a2)},
	}, *moves, "the replay visits the equal-work sibling the old order could have made best")
	requireBlockAssemblyTip(t, items, a2)
}

// TestReplayBestTipChanges_MockWithoutOrderFollowsBestHeader checks block assembly against a
// blockchain client that does not serve the best-tip order: it follows the best header as before.
func TestReplayBestTipChanges_MockWithoutOrderFollowsBestHeader(t *testing.T) {
	m := &blockchain.Mock{}

	ba := &BlockAssembler{blockchainClient: m, logger: ulogger.TestLogger{}}

	require.True(t, ba.followBestTipChanges(t.Context()))
	require.False(t, ba.bestTipPosKnown.Load())
}

// TestReplayBestTipChanges_RepeatedFailureFollowsBestHeader checks that a replay that keeps
// failing gives way to the best-header path after maxBestTipReplayFailures passes.
func TestReplayBestTipChanges_RepeatedFailureFollowsBestHeader(t *testing.T) {
	initPrometheusMetrics()

	best := &model.BlockHeader{Version: 2, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}
	bestMeta := &model.BlockHeaderMeta{ID: 42, PeerID: "peer", Height: 11, ChainWork: []byte{1}}

	m := &blockchain.Mock{}
	m.On("BlocksBetterThan", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return([]*model.BlockHeader(nil), []*model.BlockHeaderMeta(nil), errors.NewServiceError("down"))
	m.On("GetState", mock.Anything, model.BestTipLowWaterStateKey).Return([]byte(nil), errors.NewNotFoundError("no mark"))
	// Over gRPC the best header's metadata has no block id or peer id; the block's own header
	// metadata has both.
	m.On("GetBestBlockHeader", mock.Anything).Return(best, withoutBestTipIdentity(bestMeta), nil)
	m.On("GetBlockHeader", mock.Anything, best.Hash()).Return(best, bestMeta, nil)
	// Giving the history up owes a mark of the fork blocks in it, recorded first.
	m.On("SetState", mock.Anything, SkippedForkMarkStateKey, []byte{1}).Return(nil).Once()

	ba := &BlockAssembler{blockchainClient: m, logger: ulogger.TestLogger{}, settings: createTestSettings(t)}
	ba.bestTipPosKnown.Store(true)
	ba.setBestTipPos(model.BestTipKey{ChainWork: []byte{0}})
	ba.setBestBlockHeader(&model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}, 10)

	for i := 1; i < maxBestTipReplayFailures; i++ {
		require.False(t, ba.followBestTipChanges(t.Context()), "pass %d retries", i)
	}

	require.True(t, ba.followBestTipChanges(t.Context()))
	require.Equal(t, model.NewBestTipKey(best, bestMeta), *ba.bestTipPos.Load(), "the position jumps to the best tip, with its id")
	require.True(t, ba.skippedForkMarkPending, "the mark the history owes is pending")
	m.AssertExpectations(t)
}

// withoutBestTipIdentity returns a copy of meta as GetBestBlockHeader returns it over gRPC: without
// the block id, which places a block among others of equal work, and the peer id.
func withoutBestTipIdentity(meta *model.BlockHeaderMeta) *model.BlockHeaderMeta {
	stripped := *meta
	stripped.ID = 0
	stripped.PeerID = ""

	return &stripped
}

// grpcShapedBestHeaderClient serves GetBestBlockHeader as the gRPC client does, without the block
// id and peer id.
type grpcShapedBestHeaderClient struct {
	blockchain.ClientI
}

func (c *grpcShapedBestHeaderClient) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	header, meta, err := c.ClientI.GetBestBlockHeader(ctx)
	if err != nil {
		return nil, nil, err
	}

	return header, withoutBestTipIdentity(meta), nil
}

// TestReturnToRunning_SavesAfterLeavingProcessingState checks that the replay position is written
// only once block assembly is running again, so the write does not lengthen the time a mining
// candidate comes back empty.
func TestReturnToRunning_SavesAfterLeavingProcessingState(t *testing.T) {
	initPrometheusMetrics()

	m := &blockchain.Mock{}
	ba := &BlockAssembler{blockchainClient: m, logger: ulogger.TestLogger{}}

	var stateAtSave State

	pos := model.BestTipKey{ChainWork: []byte{7}, ID: 7}

	m.On("SetState", mock.Anything, BestTipPositionStateKey, pos.Bytes()).
		Run(func(mock.Arguments) { stateAtSave = ba.GetCurrentRunningState() }).
		Return(nil).Once()

	ba.bestTipPosKnown.Store(true)
	ba.setBestTipPos(pos)
	ba.setCurrentRunningState(StateReorging)

	ba.returnToRunning(t.Context())

	m.AssertExpectations(t)
	require.Equal(t, StateRunning, stateAtSave)
	require.Equal(t, pos, *ba.bestTipPosSaved.Load())

	// Nothing moved, so the next return writes nothing.
	ba.returnToRunning(t.Context())
	m.AssertNumberOfCalls(t, "SetState", 1)

	// A moved position waits for bestTipPositionSaveInterval, so a pass per block during
	// initial sync does not cost a write per block.
	moved := model.BestTipKey{ChainWork: []byte{8}, ID: 8}
	m.On("SetState", mock.Anything, BestTipPositionStateKey, moved.Bytes()).Return(nil).Once()
	ba.setBestTipPos(moved)
	ba.returnToRunning(t.Context())
	m.AssertNumberOfCalls(t, "SetState", 1)

	ba.lastBestTipPosSave.Store(time.Now().Add(-bestTipPositionSaveInterval).UnixNano())
	ba.returnToRunning(t.Context())
	m.AssertNumberOfCalls(t, "SetState", 2)
	require.Equal(t, moved, *ba.bestTipPosSaved.Load())
}

// syncCallCounter counts the calls to the blockchain service that a replay pass can make on top of
// moving block assembly.
type syncCallCounter struct {
	blockchain.ClientI
	betterThan, bestHeader, getState, positionSaves int
}

func (c *syncCallCounter) BlocksBetterThan(ctx context.Context, after model.BestTipKey, from *model.BestTipKey, floor, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, bool, error) {
	c.betterThan++
	return c.ClientI.BlocksBetterThan(ctx, after, from, floor, limit)
}

func (c *syncCallCounter) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	c.bestHeader++
	return c.ClientI.GetBestBlockHeader(ctx)
}

func (c *syncCallCounter) GetState(ctx context.Context, key string) ([]byte, error) {
	c.getState++
	return c.ClientI.GetState(ctx, key)
}

func (c *syncCallCounter) SetState(ctx context.Context, key string, data []byte) error {
	if key == BestTipPositionStateKey {
		c.positionSaves++
	}

	return c.ClientI.SetState(ctx, key, data)
}

// TestReplayBestTipChanges_InitialSyncCallsPerBlock pins what the replay costs per block during
// initial sync, where a pass runs for every one of many small blocks: one BlocksBetterThan read,
// which takes the place of the best header read that following the best header made, and no
// read of the low-water mark or save of the position.
func TestReplayBestTipChanges_InitialSyncCallsPerBlock(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t)
	genesis := genesisHeader(t, items)
	startReplayAt(t, items, genesis, 0)
	recordMoves(t, items)

	ba := items.blockAssembler
	chain := buildChain(genesis, 51, 35000)

	pass := func() {
		ba.setCurrentRunningState(StateBlockchainSubscription)
		ba.processNewBlockAnnouncement(t.Context())
		ba.returnToRunning(t.Context())
	}

	// The first pass reads the mark and saves the position.
	addChain(t, items, chain[:1])
	pass()

	counter := &syncCallCounter{ClientI: items.blockchainClient}
	ba.blockchainClient = counter

	for _, h := range chain[1:] {
		addChain(t, items, []*model.BlockHeader{h})
		pass()
	}

	requireBlockAssemblyTip(t, items, chain[50])
	require.Equal(t, 50, counter.betterThan)
	require.Zero(t, counter.bestHeader)
	require.Zero(t, counter.getState)
	require.Zero(t, counter.positionSaves)
}

// TestTakeBlockNotifications_CoalescesQueued checks that the notifications already queued behind
// the one received are taken with it, so one replay pass covers them all, and that a
// BlockMinedUnset among them makes the next pass read the low-water mark.
func TestTakeBlockNotifications_CoalescesQueued(t *testing.T) {
	ba := &BlockAssembler{blockchainSubscriptionCh: make(chan *blockchain.Notification, 8)}
	ba.bestTipLowWaterQuiet.Store(true)

	ba.blockchainSubscriptionCh <- &blockchain.Notification{Type: model.NotificationType_Block}
	ba.blockchainSubscriptionCh <- nil
	ba.blockchainSubscriptionCh <- &blockchain.Notification{Type: model.NotificationType_BlockMinedUnset}
	ba.blockchainSubscriptionCh <- &blockchain.Notification{Type: model.NotificationType_Block}

	require.True(t, ba.takeBlockNotifications(&blockchain.Notification{Type: model.NotificationType_Block}))
	require.Empty(t, ba.blockchainSubscriptionCh)
	require.False(t, ba.bestTipLowWaterQuiet.Load(), "an invalidation may have set the mark")

	// Notifications of other kinds need no pass.
	ba.blockchainSubscriptionCh <- &blockchain.Notification{Type: model.NotificationType_Subtree}
	require.False(t, ba.takeBlockNotifications(&blockchain.Notification{Type: model.NotificationType_PING}))
	require.Empty(t, ba.blockchainSubscriptionCh)

	// A BlockMinedUnset alone calls for a pass: its Block notification may have been handled
	// before the mark could be read.
	ba.bestTipLowWaterQuiet.Store(true)
	require.True(t, ba.takeBlockNotifications(&blockchain.Notification{Type: model.NotificationType_BlockMinedUnset}))
	require.False(t, ba.bestTipLowWaterQuiet.Load())
}

// TestReadBestTipLowWaterIfDue_ReadsOnlyWhenTheMarkCanHaveChanged checks that once a read found no
// mark, the replay reads it again only after a BlockMinedUnset notification or once
// blockassembly_reconcileInterval has passed, and keeps reading while a mark is set.
func TestReadBestTipLowWaterIfDue_ReadsOnlyWhenTheMarkCanHaveChanged(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t)
	ba := items.blockAssembler
	ctx := t.Context()

	mark, _, err := ba.readBestTipLowWaterIfDue(ctx)
	require.NoError(t, err)
	require.Nil(t, mark)
	require.True(t, ba.bestTipLowWaterQuiet.Load())

	// A drop recorded now is not read on the next pass.
	genesis := genesisHeader(t, items)
	chain := buildChain(genesis, 2, 34000)
	addChain(t, items, chain)
	_, err = items.blockchainClient.InvalidateBlock(ctx, chain[1].Hash())
	require.NoError(t, err)

	mark, _, err = ba.readBestTipLowWaterIfDue(ctx)
	require.NoError(t, err)
	require.Nil(t, mark, "no notification and no interval, so the mark is not read")

	// The invalidation's BlockMinedUnset notification makes the next pass read it.
	require.True(t, ba.takeBlockNotifications(&blockchain.Notification{Type: model.NotificationType_BlockMinedUnset}))
	mark, data, err := ba.readBestTipLowWaterIfDue(ctx)
	require.NoError(t, err)
	require.NotNil(t, mark)

	// A mark is read on every pass until it is cleared.
	mark, _, err = ba.readBestTipLowWaterIfDue(ctx)
	require.NoError(t, err)
	require.NotNil(t, mark)

	require.NoError(t, items.blockchainClient.ClearBestTipLowWater(ctx, data))
	mark, _, err = ba.readBestTipLowWaterIfDue(ctx)
	require.NoError(t, err)
	require.Nil(t, mark)
	require.True(t, ba.bestTipLowWaterQuiet.Load())

	// A lost notification is covered once the interval has passed.
	_, err = items.blockchainClient.InvalidateBlock(ctx, chain[0].Hash())
	require.NoError(t, err)
	mark, _, err = ba.readBestTipLowWaterIfDue(ctx)
	require.NoError(t, err)
	require.Nil(t, mark)

	ba.lastBestTipLowWaterRead.Store(time.Now().Add(-ba.settings.BlockAssembly.ReconcileInterval).UnixNano())
	mark, _, err = ba.readBestTipLowWaterIfDue(ctx)
	require.NoError(t, err)
	require.NotNil(t, mark, "the interval read finds the mark the lost notification would have flagged")
}

// TestReplayBestTipChanges_ProbeIsRateLimited checks that against a blockchain service without
// the best-tip order, block assembly asks again only after bestTipProbeInterval, so a
// mixed-version deploy does not cost an RPC and a warning on every wake-up.
func TestReplayBestTipChanges_ProbeIsRateLimited(t *testing.T) {
	m := &blockchain.Mock{}
	m.On("BlocksBetterThan", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return([]*model.BlockHeader(nil), []*model.BlockHeaderMeta(nil), errors.NewServiceUnavailableError("not implemented"))

	ba := &BlockAssembler{blockchainClient: m, logger: ulogger.TestLogger{}}

	require.True(t, ba.followBestTipChanges(t.Context()))
	require.True(t, ba.followBestTipChanges(t.Context()))
	m.AssertNumberOfCalls(t, "BlocksBetterThan", 1)
	require.True(t, ba.bestTipUnsupportedLogged.Load())

	ba.lastBestTipProbe.Store(time.Now().Add(-bestTipProbeInterval).UnixNano())
	require.True(t, ba.followBestTipChanges(t.Context()))
	m.AssertNumberOfCalls(t, "BlocksBetterThan", 2)
}

// TestLoadBestTipPosition_NoPersistedPosition checks the start without a persisted position: on
// the best tip, block assembly starts there, so it is not moved through the stale branches
// before it; off the best tip, it starts at its own tip and replays what sorts better.
func TestLoadBestTipPosition_NoPersistedPosition(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t)
	genesis := genesisHeader(t, items)

	a1 := buildChain(genesis, 1, 13000)[0]
	addChain(t, items, []*model.BlockHeader{a1})

	// A stale branch that was the best chain for a while.
	b := buildChain(genesis, 2, 14000)
	addChain(t, items, b)
	a := buildChain(a1, 2, 15000)
	addChain(t, items, a)

	ba := items.blockAssembler
	local := ba.blockchainClient
	ba.blockchainClient = &grpcShapedBestHeaderClient{ClientI: local}

	ba.setBestBlockHeader(a[1], 3)
	ba.bestTipPosKnown.Store(false)
	ba.loadBestTipPosition(t.Context())
	require.True(t, ba.bestTipPosKnown.Load())
	requireReplayPosition(t, items, a[1])
	// The whole key, not only the hash: without the id and peer id the position would sort
	// better than the best block and hide a block of equal work.
	require.Equal(t, bestTipKeyOf(t, items, a[1]), *ba.bestTipPos.Load(), "the position carries the best block's id and peer id")
	ba.blockchainClient = local

	moves := recordMoves(t, items)
	ba.processNewBlockAnnouncement(t.Context())
	require.Empty(t, *moves, "the stale branch is not replayed")

	ba.setBestBlockHeader(a1, 1)
	ba.bestTipPosKnown.Store(false)
	ba.loadBestTipPosition(t.Context())
	require.True(t, ba.bestTipPosKnown.Load())
	requireReplayPosition(t, items, a1)

	// A persisted value from the build that numbered tip changes is under another key, and an
	// unreadable value under this key is ignored rather than misparsed.
	require.NoError(t, items.blockchainClient.SetState(t.Context(), "BlockAssemblerBestTipSeq", []byte{1, 0, 0, 0, 0, 0, 0, 0}))
	require.NoError(t, items.blockchainClient.SetState(t.Context(), BestTipPositionStateKey, []byte{1, 0, 0, 0, 0, 0, 0, 0}))
	ba.bestTipPosKnown.Store(false)
	ba.loadBestTipPosition(t.Context())
	require.True(t, ba.bestTipPosKnown.Load())
	requireReplayPosition(t, items, a1)
}

// TestIdleReconcileNeeded checks that the idle tick starts a replay only when the tip moved:
// a check that finds nothing keeps block assembly out of StateReconciling, where a mining
// candidate is an empty one.
func TestIdleReconcileNeeded(t *testing.T) {
	initPrometheusMetrics()

	items := setupBlockAssemblyTest(t)
	genesis := genesisHeader(t, items)

	chain := buildChain(genesis, 2, 16000)
	addChain(t, items, chain[:1])

	ba := items.blockAssembler
	startReplayAt(t, items, chain[0], 1)

	ba.lastBestTipReplay.Store(0)
	require.False(t, ba.idleReconcileNeeded(t.Context()), "nothing moved")
	require.NotZero(t, ba.lastBestTipReplay.Load(), "the check waits a full interval before the next one")

	// A block whose notification was lost.
	addChain(t, items, chain[1:])
	require.True(t, ba.idleReconcileNeeded(t.Context()), "a block sorts better than the position")

	// Against a blockchain service without the best-tip order, the best header decides.
	ba.bestTipPosKnown.Store(false)
	require.True(t, ba.idleReconcileNeeded(t.Context()), "block assembly is behind the best header")

	ba.setBestBlockHeader(chain[1], 2)
	require.False(t, ba.idleReconcileNeeded(t.Context()), "block assembly is on the best header")

	ba.skippedForkMarkPending = true
	require.True(t, ba.idleReconcileNeeded(t.Context()), "an unfinished mark of skipped fork transactions must not wait for a new block")

	ba.skippedForkMarkRetryAt = time.Now().Add(time.Hour)
	require.False(t, ba.idleReconcileNeeded(t.Context()), "a mark inside its back-off does not wake the idle reconcile")
}

func TestReconcileDue(t *testing.T) {
	ba := &BlockAssembler{settings: createTestSettings(t)}
	ba.settings.BlockAssembly.ReconcileInterval = 30 * time.Second

	now := time.Now()
	ba.lastBestTipReplay.Store(now.Add(-29 * time.Second).UnixNano())
	require.False(t, ba.reconcileDue(now))

	ba.lastBestTipReplay.Store(now.Add(-30 * time.Second).UnixNano())
	require.True(t, ba.reconcileDue(now))

	ba.settings.BlockAssembly.ReconcileInterval = 0
	require.False(t, ba.reconcileDue(now), "0 turns the timer off")
	ba.bestTipResetReplayPending.Store(true)
	require.True(t, ba.reconcileDue(now), "failed reset recovery is retried even with the timer off")
	require.True(t, ba.idleReconcileNeeded(t.Context()), "pending reset recovery must not wait for a new block")

	ba.bestTipResetReplayPending.Store(false)
	ba.skippedForkMarkPending = true
	require.True(t, ba.reconcileDue(now), "an unfinished mark of skipped fork transactions is retried even with the timer off")
}

func TestBestTipFloor(t *testing.T) {
	ba := &BlockAssembler{settings: createTestSettings(t)}
	retention := ba.settings.GetUtxoStoreBlockHeightRetention()
	require.NotZero(t, retention)

	require.Equal(t, uint32(0), ba.bestTipFloor(retention))
	require.Equal(t, uint32(10), ba.bestTipFloor(retention+10))
}

// historicalWinnerSetup puts block assembly on A1 at height 1002 with its position there, then
// adds branch B of bLen blocks off A1's parent and branch A of aLen blocks on A1, so B is the
// best chain for a while and A wins it back. It records every Reorg and Reset.
func historicalWinnerSetup(t *testing.T, retention uint32, bLen, aLen int) (*baTestItems, *model.BlockHeader, []*model.BlockHeader, []*model.BlockHeader, *[]recordedMove, *[]recordedMove) {
	t.Helper()

	items := setupBlockAssemblyTest(t, func(s *settings.Settings) {
		s.GlobalBlockHeightRetention = retention
		s.UtxoStore.BlockHeightRetentionAdjustment = 0
	}, withCoinbaseMaturity(testCoinbaseMaturity))
	genesis := genesisHeader(t, items)
	prefix := buildChain(genesis, 1001, 18000)
	addChain(t, items, prefix)
	common := prefix[len(prefix)-1]
	a1 := buildChain(common, 1, 15000)[0]
	addChain(t, items, []*model.BlockHeader{a1})
	startReplayAt(t, items, a1, 1002)
	moves := recordMoves(t, items)
	mockStp := items.blockAssembler.subtreeProcessor.(*subtreeprocessor.MockSubtreeProcessor)
	mockStp.On("WaitForPendingBlocks", mock.Anything).Return(nil)
	resetMoves := &[]recordedMove{}
	mockStp.On("Reset", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(subtreeprocessor.ResetResponse{}).Run(func(args mock.Arguments) {
		m := recordedMove{}
		for _, block := range args.Get(1).([]*model.Block) {
			m.back = append(m.back, block.Hash().String())
		}
		for _, block := range args.Get(2).([]*model.Block) {
			m.forward = append(m.forward, block.Hash().String())
		}
		*resetMoves = append(*resetMoves, m)
	})
	b := buildChain(common, bLen, 16000)
	addChain(t, items, b)
	a := buildChain(a1, aLen, 17000)
	addChain(t, items, a)

	return items, a1, a, b, moves, resetMoves
}

// movesTouch reports whether any recorded move takes hash back, and whether any takes it forward.
func movesTouch(hash string, moves ...[]recordedMove) (back, forward bool) {
	for _, ms := range moves {
		for _, m := range ms {
			for _, h := range m.back {
				back = back || h == hash
			}
			for _, h := range m.forward {
				forward = forward || h == hash
			}
		}
	}

	return back, forward
}

// Regression proof: a historical tip that takes reset must still be traversed. B is longer
// than the UTXO retention, so moving to it is a reset. Going from B back to A then moves back
// past the retention, so block assembly halts there for an operator instead of resetting.
func TestReplayBestTipChanges_ResetVisitsHistoricalWinner(t *testing.T) {
	initPrometheusMetrics()
	items, _, _, b, moves, resetMoves := historicalWinnerSetup(t, 50, 60, 61)

	_, err := items.blockAssembler.replayBestTipChanges(t.Context())
	require.Error(t, err)
	require.True(t, items.blockAssembler.DeepReorgHalted(), "moving 60 blocks of B back at retention 50 must halt")
	requireBlockAssemblyTip(t, items, b[len(b)-1])
	require.NotEmpty(t, *resetMoves)
	_, forward := movesTouch(b[len(b)-1].Hash().String(), *moves, *resetMoves)
	require.True(t, forward, "B became best within the height floor, but replay checkpointed it without passing B to the subtree processor")
}

// TestReplayBestTipChanges_DeepHistoricalWinnerIsRestamped is the coinbase case: the best tip is
// coinbase maturity blocks above A1, so a spend of A1's coinbase can already be confirmed on A.
// Moving A1 back to visit B would delete that spend for good, so the replay never moves A1 back.
// It restamps B where it lies and reloads the pool on block assembly's own tip instead.
func TestReplayBestTipChanges_DeepHistoricalWinnerIsRestamped(t *testing.T) {
	initPrometheusMetrics()
	items, a1, a, b, moves, resetMoves := historicalWinnerSetup(t, 288, 100, 100)

	_, err := items.blockAssembler.replayBestTipChanges(t.Context())
	require.NoError(t, err)
	requireBlockAssemblyTip(t, items, a[len(a)-1])
	requireReplayPosition(t, items, a[len(a)-1])

	back, _ := movesTouch(a1.Hash().String(), *moves, *resetMoves)
	require.False(t, back, "A1 is on the best chain and its coinbase may be spent there: it must never be moved back")
	_, forward := movesTouch(b[len(b)-1].Hash().String(), *moves, *resetMoves)
	require.False(t, forward, "B is restamped where it lies, not moved to")
	require.Contains(t, *resetMoves, recordedMove{}, "the restamp reloads the pool on block assembly's own tip")
}

// Regression proof: a historical tip that takes reset must still be traversed.
func TestReplayBestTipChanges_ExternalResetRetainsPendingHistory(t *testing.T) {
	initPrometheusMetrics()
	items := setupBlockAssemblyTest(t, withCoinbaseMaturity(testCoinbaseMaturity))
	genesis := genesisHeader(t, items)
	a1 := buildChain(genesis, 1, 15000)[0]
	addChain(t, items, []*model.BlockHeader{a1})
	startReplayAt(t, items, a1, 1)
	moves := recordMoves(t, items)
	mockStp := items.blockAssembler.subtreeProcessor.(*subtreeprocessor.MockSubtreeProcessor)
	mockStp.On("WaitForPendingBlocks", mock.Anything).Return(nil)
	resetMoves := []recordedMove{}
	mockStp.On("Reset", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(subtreeprocessor.ResetResponse{}).Run(func(args mock.Arguments) {
		m := recordedMove{}
		for _, block := range args.Get(1).([]*model.Block) {
			m.back = append(m.back, block.Hash().String())
		}
		for _, block := range args.Get(2).([]*model.Block) {
			m.forward = append(m.forward, block.Hash().String())
		}
		resetMoves = append(resetMoves, m)
	})
	b := buildChain(genesis, 2, 16000)
	addChain(t, items, b)
	a := buildChain(a1, 2, 17000)
	addChain(t, items, a)
	items.blockAssembler.handleResetRequests(t.Context(), resetRequest{})
	read, err := items.blockAssembler.replayBestTipChanges(t.Context())
	require.NoError(t, err)
	require.Zero(t, read, "reset must synchronously apply its pending history")
	requireBlockAssemblyTip(t, items, a[len(a)-1])
	requireReplayPosition(t, items, a[len(a)-1])
	t.Logf("incremental moves=%d resets=%d first reset back=%d forward=%d", len(*moves), len(resetMoves), len(resetMoves[0].back), len(resetMoves[0].forward))
	appliedHistorical := false
	for _, m := range append(*moves, resetMoves...) {
		for _, hash := range append(m.back, m.forward...) {
			if hash == b[len(b)-1].Hash().String() {
				appliedHistorical = true
			}
		}
	}
	require.True(t, appliedHistorical, "B2 became best within the height floor, but replay checkpointed it without passing either B block to the subtree processor")
}

// cappedTipClient keeps real blockchain storage while emulating an RPC server's
// smaller response cap (or a temporary transport failure).
type cappedTipClient struct {
	blockchain.ClientI
	cap  uint32
	fail bool
}

func (c *cappedTipClient) BlocksBetterThan(ctx context.Context, after model.BestTipKey, from *model.BestTipKey, floor, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, bool, error) {
	if c.fail {
		return nil, nil, false, errors.NewStorageError("temporary replay read failure")
	}
	return c.ClientI.BlocksBetterThan(ctx, after, from, floor, min(limit, c.cap))
}

func TestReplayBestTipChanges_CappedPagesSkipIntermediateAncestors(t *testing.T) {
	initPrometheusMetrics()
	items := setupBlockAssemblyTest(t)
	genesis := genesisHeader(t, items)
	chain := buildChain(genesis, 3, 25000)
	startReplayAt(t, items, genesis, 0)
	addChain(t, items, chain)
	items.blockAssembler.setBestBlockHeader(chain[2], 3)
	moves := recordMoves(t, items)
	items.blockAssembler.blockchainClient = &cappedTipClient{ClientI: items.blockchainClient, cap: 1}
	n, err := items.blockAssembler.replayBestTipChanges(t.Context())
	require.NoError(t, err)
	require.Equal(t, 3, n)
	require.Empty(t, *moves, "a short capped page must not turn an intermediate ancestor into a final rewind")
	requireBlockAssemblyTip(t, items, chain[2])
}

func TestReplayBestTipChanges_FailedResetRetainsPosition(t *testing.T) {
	initPrometheusMetrics()
	items := setupBlockAssemblyTest(t, func(s *settings.Settings) {
		s.GlobalBlockHeightRetention = 2
		s.UtxoStore.BlockHeightRetentionAdjustment = 0
	})
	genesis := genesisHeader(t, items)
	a1 := buildChain(genesis, 1, 26000)[0]
	addChain(t, items, []*model.BlockHeader{a1})
	startReplayAt(t, items, a1, 1)
	recordMoves(t, items)
	stp := items.blockAssembler.subtreeProcessor.(*subtreeprocessor.MockSubtreeProcessor)
	stp.On("WaitForPendingBlocks", mock.Anything).Return(nil)
	failure := errors.NewStorageError("reset failed")
	stp.On("Reset", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(subtreeprocessor.ResetResponse{Err: failure})
	stp.On("GetCurrentBlockHeader").Return(a1)
	b := buildChain(genesis, 2, 27000)
	addChain(t, items, b)
	a := buildChain(a1, 2, 28000)
	addChain(t, items, a)
	_, err := items.blockAssembler.replayBestTipChanges(t.Context())
	require.ErrorIs(t, err, failure)
	requireReplayPosition(t, items, a1)
}

// A reset onto a tip that has left the best chain fails at once when the lane index holds none of its
// chain, so the replay's retry goes to the best tip and loads the pool in one pass.
func TestReplayBestTipChanges_ResetOffTheBestChainRetriesOnTheBestTip(t *testing.T) {
	initPrometheusMetrics()
	items := setupBlockAssemblyTest(t, withLaneMigration(settings.LaneMigrationLanes), withoutRecentRuleChange, func(s *settings.Settings) {
		s.UtxoStore.UnminedTxRetention = 10
		s.BlockAssembly.UnminedTxDiskSortEnabled = false
		s.BlockAssembly.OnRestartValidateParentChain = false
	})
	ba := items.blockAssembler
	store := &laneWindowStore{Store: items.utxoStore}
	ba.utxoStore = store

	ba.subtreeProcessor.Stop(context.Background())
	stp, err := subtreeprocessor.NewSubtreeProcessor(t.Context(), ulogger.TestLogger{}, ba.settings, items.blobStore, items.blockchainClient, items.utxoStore, items.newSubtreeChan)
	require.NoError(t, err)

	ba.subtreeProcessor = stp
	stp.Start(t.Context())

	// Block assembly's tip is stale, which was the best tip until a longer branch ending in best was stored.
	genesis := genesisHeader(t, items)
	stale := buildChain(genesis, 1, 40000)[0]
	addChain(t, items, []*model.BlockHeader{stale})
	startReplayAt(t, items, stale, 1)
	stp.InitCurrentBlockHeader(stale)

	branch := buildChain(genesis, 2, 41000)
	addChain(t, items, branch)

	// The reset validates inputs, so the transaction's parent is in the store and on the best chain.
	funding := replayPoolTx(&chainhash.Hash{}, 100)
	_, err = items.utxoStore.(*utxosql.Store).Create(t.Context(), funding, 1)
	require.NoError(t, err)
	require.NoError(t, items.utxoStore.MarkTransactionsOnLongestChain(t.Context(), []chainhash.Hash{*funding.TxIDChainHash()}, true))

	unmined := store.add(t, *funding.TxIDChainHash(), 1, lane.Pack(1, 30), false, nil)

	// The lane index of a restarted node holds the best chain only.
	idx := lane.NewIndex(lanetest.Depth)

	for i, header := range append([]*model.BlockHeader{genesis}, branch...) {
		_, meta, err := items.blockchainClient.GetBlockHeader(t.Context(), header.Hash())
		require.NoError(t, err)

		block := lane.IndexBlock{ID: meta.ID, Height: meta.Height, Hash: *header.Hash()}

		var rows []lane.MapRow

		if i == 0 {
			block.TxCount = 1
		} else {
			block.Parent = *header.HashPrevBlock
			rows = laneWindowRows(t, meta.ID, nil)
		}

		require.NoError(t, idx.AddBlock(block, rows))
	}

	require.NoError(t, idx.SetTip(*branch[1].Hash()))

	// The index holds no view of the stale tip's chain: the reset onto it fails and leaves its reload owed.
	err = ba.resetToBlockAndRecord(t.Context(), stale, 1, true)
	require.ErrorContains(t, err, stale.Hash().String()+" is not on the best chain")
	require.True(t, ba.bestTipResetIncomplete.Load())
	require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(unmined))
	require.NotZero(t, laneWindowUnminedSince(t, store, unmined))

	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, &settings.Settings{}, nil) })

	ba.followBestTipChanges(t.Context())

	requireBlockAssemblyTip(t, items, branch[1])
	require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(unmined), "the pool is loaded")
	require.False(t, ba.bestTipResetIncomplete.Load())
	require.Zero(t, ba.bestTipReplayFailures.Load())
	require.False(t, ba.bestTipResetReplayPending.Load())
}

func TestReplayBestTipChanges_ExternalResetFailureGatesCandidates(t *testing.T) {
	initPrometheusMetrics()
	items := setupBlockAssemblyTest(t)
	genesis := genesisHeader(t, items)
	a1 := buildChain(genesis, 1, 29000)[0]
	addChain(t, items, []*model.BlockHeader{a1})
	startReplayAt(t, items, a1, 1)
	recordMoves(t, items)
	stp := items.blockAssembler.subtreeProcessor.(*subtreeprocessor.MockSubtreeProcessor)
	stp.On("WaitForPendingBlocks", mock.Anything).Return(nil)
	stp.On("Reset", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(subtreeprocessor.ResetResponse{})
	b := buildChain(genesis, 2, 30000)
	addChain(t, items, b)
	a := buildChain(a1, 2, 31000)
	addChain(t, items, a)
	client := &cappedTipClient{ClientI: items.blockchainClient, cap: 1, fail: true}
	ba := items.blockAssembler
	ba.blockchainClient = client
	answer := make(chan error, 1)
	ba.handleResetRequests(t.Context(), resetRequest{ErrCh: answer})
	require.NoError(t, <-answer, "the reset itself succeeded, so its sender is not asked to reset again")
	require.True(t, ba.bestTipResetReplayPending.Load())
	require.Len(t, ba.reconcileCh, 1, "the failed replay is retried on the next pass")
	ba.setCurrentRunningState(StateRunning)
	candidate, _, err := ba.GetMiningCandidate(t.Context())
	require.NoError(t, err)
	require.Zero(t, candidate.NumTxs, "current tip must not expose child-only pool while replay is pending")
	for i := 1; i < maxBestTipReplayFailures; i++ {
		require.False(t, ba.followBestTipChanges(t.Context()), "pass %d retries the pending history", i)
		require.True(t, ba.bestTipResetReplayPending.Load())
	}
	require.True(t, ba.followBestTipChanges(t.Context()), "the last failure gives the history up and follows the best header")
	require.False(t, ba.bestTipResetReplayPending.Load(), "a replay that keeps failing must not hold candidates empty for ever")
	client.fail = false
	ba.processNewBlockAnnouncement(t.Context())
	require.False(t, ba.bestTipResetReplayPending.Load())
	requireBlockAssemblyTip(t, items, a[1])
}

// noBestTipOrderClient is a blockchain client whose BlocksBetterThan fails, as a blockchain
// service that does not serve the best-tip order yet, or one the replay keeps failing on. With
// failMarkSave it refuses writes of SkippedForkMarkStateKey. afterList runs once, after the first
// GetBlockHeadersFromHeight. fail names a method that fails while it is set (GetState only for
// SkippedForkMarkStateKey). staleMinedSet makes header reads report mined_set unset, as a read
// just before block validation sets it does. headerIDsCalls counts GetBlockHeaderIDs calls, one per load
// of the unmined transactions, and onIsMined runs on every GetBlockIsMined.
type noBestTipOrderClient struct {
	blockchain.ClientI
	failMarkSave bool
	// failListSave refuses a write of SkippedForkMarkStateKey that carries held transactions.
	failListSave   bool
	afterList      func()
	fail           string
	staleMinedSet  bool
	headerIDsCalls int
	onIsMined      func()
	// maxHeaders rejects a GetBlockHeadersFromHeight of more heights, as the blockchain service
	// does above blockchain_maxBlockHeadersPerRequest; only the mark reads it, and its best-chain
	// read shares the page size. emptyHeaders makes GetBlockHeaders return
	// none. blockHeaderCalls counts GetBlockHeader calls. onBestCall runs before each
	// GetBestBlockHeader with its number, counting from 1, and failBestCall fails that call.
	onSave           func(value byte)
	maxHeaders       int
	maxHeadersAll    int
	mismatchMetas    bool
	emptyHeaders     bool
	blockHeaderCalls int
	bestCalls        int
	onBestCall       func(n int)
	failBestCall     int
}

func (c *noBestTipOrderClient) failing(method string) error {
	if c.fail == method {
		return errors.NewServiceError("%s failed", method)
	}

	return nil
}

func (c *noBestTipOrderClient) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	c.bestCalls++

	if c.onBestCall != nil {
		c.onBestCall(c.bestCalls)
	}

	if c.failBestCall == c.bestCalls {
		return nil, nil, errors.NewServiceError("GetBestBlockHeader failed")
	}

	if err := c.failing("GetBestBlockHeader"); err != nil {
		return nil, nil, err
	}

	return c.ClientI.GetBestBlockHeader(ctx)
}

func (c *noBestTipOrderClient) GetBlockHeaders(ctx context.Context, hash *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if err := c.failing("GetBlockHeaders"); err != nil {
		return nil, nil, err
	}

	if c.maxHeadersAll > 0 && n > uint64(c.maxHeadersAll) {
		return nil, nil, errors.NewInvalidArgumentError("%d headers requested, maximum is %d", n, c.maxHeadersAll)
	}

	if c.emptyHeaders {
		return nil, nil, nil
	}

	if c.mismatchMetas {
		headers, metas, err := c.ClientI.GetBlockHeaders(ctx, hash, n)
		if err != nil || len(metas) == 0 {
			return headers, metas, err
		}

		return headers, metas[:len(metas)-1], nil
	}

	headers, metas, err := c.ClientI.GetBlockHeaders(ctx, hash, n)
	if err != nil || !c.staleMinedSet {
		return headers, metas, err
	}

	stale := make([]*model.BlockHeaderMeta, len(metas))
	for i, m := range metas {
		copied := *m
		copied.MinedSet = false
		stale[i] = &copied
	}

	return headers, stale, nil
}

func (c *noBestTipOrderClient) GetBlockHeader(ctx context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	c.blockHeaderCalls++

	if err := c.failing("GetBlockHeader"); err != nil {
		return nil, nil, err
	}

	header, meta, err := c.ClientI.GetBlockHeader(ctx, hash)
	if err != nil || !c.staleMinedSet {
		return header, meta, err
	}

	stale := *meta
	stale.MinedSet = false

	return header, &stale, nil
}

func (c *noBestTipOrderClient) GetBlockHeadersFromHeight(ctx context.Context, height, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if err := c.failing("GetBlockHeadersFromHeight"); err != nil {
		return nil, nil, err
	}

	if c.maxHeaders > 0 && limit > uint32(c.maxHeaders) { //nolint:gosec // a small test limit
		return nil, nil, errors.NewInvalidArgumentError("invalid count %d, maximum is %d", limit, c.maxHeaders)
	}

	headers, metas, err := c.ClientI.GetBlockHeadersFromHeight(ctx, height, limit)

	if c.afterList != nil {
		hook := c.afterList
		c.afterList = nil
		hook()
	}

	return headers, metas, err
}

func (c *noBestTipOrderClient) GetState(ctx context.Context, key string) ([]byte, error) {
	if key == SkippedForkMarkStateKey {
		if err := c.failing("GetState"); err != nil {
			return nil, err
		}
	}

	return c.ClientI.GetState(ctx, key)
}

// unreachableSubtreeStore is a subtree store that cannot be reached for a file it does not have:
// it reports a storage error, not that the file is missing, as a store that is down does.
type unreachableSubtreeStore struct {
	blob.Store
}

func (s *unreachableSubtreeStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...blobopts.FileOption) (io.ReadCloser, error) {
	r, err := s.Store.GetIoReader(ctx, key, fileType, opts...)
	if errors.Is(err, errors.ErrNotFound) {
		return nil, errors.NewStorageError("subtree store unreachable")
	}

	return r, err
}

// Exists cannot say a file is not there either.
func (s *unreachableSubtreeStore) Exists(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...blobopts.FileOption) (bool, error) {
	exists, err := s.Store.Exists(ctx, key, fileType, opts...)
	if err == nil && !exists {
		return false, errors.NewStorageError("subtree store unreachable")
	}

	return exists, err
}

// failingUtxoStore is a UTXO store whose BatchDecorate or MarkTransactionsOnLongestChain fails
// while fail names it.
type failingUtxoStore struct {
	utxo.Store
	fail string
}

func (s *failingUtxoStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, f ...fields.FieldName) error {
	if s.fail == "BatchDecorate" {
		return errors.NewStorageError("BatchDecorate failed")
	}

	return s.Store.BatchDecorate(ctx, items, f...)
}

func (s *failingUtxoStore) MarkTransactionsOnLongestChain(ctx context.Context, hashes []chainhash.Hash, onLongestChain bool) error {
	if s.fail == "MarkTransactionsOnLongestChain" || (onLongestChain && s.fail == "MarkTransactionsOnLongestChain(true)") {
		return errors.NewStorageError("MarkTransactionsOnLongestChain failed")
	}

	return s.Store.MarkTransactionsOnLongestChain(ctx, hashes, onLongestChain)
}

func (c *noBestTipOrderClient) GetBlockHeaderIDs(ctx context.Context, hash *chainhash.Hash, n uint64) ([]uint32, error) {
	c.headerIDsCalls++

	if err := c.failing("GetBlockHeaderIDs"); err != nil {
		return nil, err
	}

	return c.ClientI.GetBlockHeaderIDs(ctx, hash, n)
}

func (c *noBestTipOrderClient) GetBlockIsMined(ctx context.Context, hash *chainhash.Hash) (bool, error) {
	if c.onIsMined != nil {
		c.onIsMined()
	}

	if err := c.failing("GetBlockIsMined"); err != nil {
		return false, err
	}

	return c.ClientI.GetBlockIsMined(ctx, hash)
}

func (c *noBestTipOrderClient) CheckBlockIsAncestorOfBlock(ctx context.Context, ids []uint32, hash *chainhash.Hash) (bool, error) {
	if err := c.failing("CheckBlockIsAncestorOfBlock"); err != nil {
		return false, err
	}

	return c.ClientI.CheckBlockIsAncestorOfBlock(ctx, ids, hash)
}

func (c *noBestTipOrderClient) BlocksBetterThan(context.Context, model.BestTipKey, *model.BestTipKey, uint32, uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, bool, error) {
	return nil, nil, false, errors.NewServiceError("best-tip order not served")
}

func (c *noBestTipOrderClient) SetState(ctx context.Context, key string, data []byte) error {
	if key == SkippedForkMarkStateKey && (c.failMarkSave || c.fail == "SetState" || (c.failListSave && len(data) > 1)) {
		return errors.NewStorageError("state write refused")
	}

	if err := c.ClientI.SetState(ctx, key, data); err != nil {
		return err
	}

	if c.onSave != nil && key == SkippedForkMarkStateKey && len(data) == 1 {
		c.onSave(data[0])
	}

	return nil
}

// startBlockAssembler starts a new block assembler on the test's stores, as a restart does, with
// subtreeStore, the test's blob store when nil. The subtree processor of one whose start failed is
// stopped.
func startBlockAssembler(t *testing.T, items *baTestItems, tSettings *settings.Settings, subtreeStore blob.Store) (*BlockAssembler, error) {
	t.Helper()

	if subtreeStore == nil {
		subtreeStore = items.blobStore
	}

	restarted, err := NewBlockAssembler(t.Context(), ulogger.TestLogger{}, tSettings, gocore.NewStat("test"), items.utxoStore, subtreeStore, items.blockchainClient, make(chan subtreeprocessor.NewSubtreeRequest, 10))
	require.NoError(t, err)
	restarted.SetSkipWaitForPendingBlocks(true)

	if err = restarted.Start(t.Context()); err != nil {
		restarted.subtreeProcessor.Stop(context.Background())
	}

	return restarted, err
}

// TestFollowBestHeader_MarksTxsOfSkippedTip is the case following the best header skips. Block
// assembly is on A1 and holds X. B extends A1 with X, becomes the best tip, and block
// validation marks X mined in it; C overtakes B before block assembly looks. The replay would
// move onto B and back. Without it block assembly follows the best header from A1 to C2, B is
// never moved back, and X would stay marked mined, so a restart, which reloads only unmined
// transactions, would drop it. Both ways the replay falls back are covered, a fork block that
// cannot be read does not keep B's transactions from being marked, and a run that could not
// read B is finished by a later pass even when the replay works again by then, or by the next
// start when block assembly restarts first. B is found when its only child is invalid, so
// the chain tip of its fork is that child, and when its fork is longer than one read of
// headers. A start does not finish while a fork block it owes cannot be read, and block
// assembly does not follow the best header while it cannot record the mark it then owes.
func TestFollowBestHeader_MarksTxsOfSkippedTip(t *testing.T) {
	for _, tc := range []struct {
		name string
		// positionKnown sets a replay position, which the replay then fails to move on from.
		positionKnown bool
		// unreadableFork adds a fork block whose subtree the subtree store cannot be reached
		// for, still at the first restart, which therefore fails.
		unreadableFork bool
		// subtreeLate makes B's subtree unreachable until after the fallback, and the next pass
		// replays. The restart sees it missing until then.
		subtreeLate bool
		// subtreeGone leaves B's subtree missing from the subtree store for good.
		subtreeGone bool
		// restartFirst restarts block assembly before that next pass.
		restartFirst bool
		// startUnreadable makes that restart happen while the subtree store still cannot be
		// reached for B; it fails.
		startUnreadable bool
		// invalidChild gives B a child D that is then invalidated.
		invalidChild bool
		// failSave refuses the first fallback's write of the pending mark.
		failSave bool
		// forkAbove builds that many blocks on B, so its fork is longer.
		forkAbove int
		// headerLimit is blockchain_maxBlockHeadersPerRequest, 0 for the default.
		headerLimit int
		// bestMovesOntoB extends B's fork past C while the mark walks the forks.
		bestMovesOntoB bool
		// resetFirst resets block assembly to the best tip before the passes, as a reset the
		// replay does not follow.
		resetFirst bool
		// refusedReset refuses the reset's write of the pending mark once, so the reset is
		// refused, and lets the next reset through.
		refusedReset bool
	}{
		{name: "best-tip order not served"},
		{name: "replay given up", positionKnown: true},
		{name: "another fork block cannot be read", unreadableFork: true},
		{name: "B read after the replay works again", positionKnown: true, subtreeLate: true},
		{name: "B read by the next start", positionKnown: true, subtreeLate: true, restartFirst: true},
		{name: "B unreadable through a start", positionKnown: true, subtreeLate: true, restartFirst: true, startUnreadable: true},
		{name: "B under an invalid child", invalidChild: true},
		{name: "pending mark cannot be saved", failSave: true},
		{name: "fork and best chain longer than one read", forkAbove: 3, headerLimit: 2},
		{name: "one height per read", forkAbove: 3, headerLimit: 1},
		{name: "B on the best chain by the time it is marked", bestMovesOntoB: true},
		{name: "B skipped by a reset without the best-tip order", resetFirst: true},
		{name: "B skipped by a reset, then the replay given up", positionKnown: true, resetFirst: true},
		{name: "history not given up while the pending mark cannot be saved", positionKnown: true, resetFirst: true, failSave: true},
		{name: "reset refused while its pending mark cannot be saved", resetFirst: true, refusedReset: true},
		{name: "B's subtree gone", subtreeGone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			initPrometheusMetrics()
			ctx := t.Context()

			items := setupBlockAssemblyTest(t, func(s *settings.Settings) {
				s.BlockAssembly.StoreTxInpointsForSubtreeMeta = true
				if tc.headerLimit > 0 {
					s.BlockChain.MaxBlockHeadersPerRequest = tc.headerLimit
				}

			}, withCoinbaseMaturity(testCoinbaseMaturity))
			ba := items.blockAssembler
			ba.subtreeProcessor.Stop(context.Background())
			stp, err := subtreeprocessor.NewSubtreeProcessor(ctx, ulogger.TestLogger{}, ba.settings, items.blobStore, items.blockchainClient, items.utxoStore, items.newSubtreeChan)
			require.NoError(t, err)
			ba.subtreeProcessor = stp
			stp.Start(ctx)

			genesis := genesisHeader(t, items)
			a1 := buildChain(genesis, 1, 60000)[0]
			addBlockWithMinedSet(ctx, t, items, a1)

			if tc.positionKnown {
				startReplayAt(t, items, a1, 1)
			} else {
				ba.setBestBlockHeader(a1, 1)
			}

			stp.InitCurrentBlockHeader(a1)
			require.NoError(t, items.utxoStore.SetBlockHeight(2))

			// X spends a confirmed transaction and is in block assembly.
			funding := replayPoolTx(&chainhash.Hash{}, 100)
			x := replayPoolTx(funding.TxIDChainHash(), 99)
			for _, tx := range []*bt.Tx{funding, x} {
				_, err = items.utxoStore.(*utxosql.Store).Create(ctx, tx, 1)
				require.NoError(t, err)
			}
			require.NoError(t, items.utxoStore.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*funding.TxIDChainHash()}, true))

			stp.AddBatch([]subtree.Node{{Hash: *x.TxIDChainHash(), Fee: 1, SizeInBytes: uint64(len(x.Bytes()))}}, []*subtree.TxInpoints{{}})
			require.Eventually(t, func() bool { return stp.GetCurrentTxMap().Exists(*x.TxIDChainHash()) }, 5*time.Second, 10*time.Millisecond, "X is in block assembly")

			// Y spends the same confirmed transaction, and only B has it: block assembly never held it.
			y := replayPoolTx(funding.TxIDChainHash(), 98)
			_, err = items.utxoStore.(*utxosql.Store).Create(ctx, y, 1)
			require.NoError(t, err)

			// B extends A1 with X and Y and is the best tip; block validation marks both mined in it.
			tree, err := subtree.NewTreeByLeafCount(4)
			require.NoError(t, err)
			require.NoError(t, tree.AddCoinbaseNode())
			require.NoError(t, tree.AddNode(*x.TxIDChainHash(), 1, uint64(len(x.Bytes()))))
			require.NoError(t, tree.AddNode(*y.TxIDChainHash(), 1, uint64(len(y.Bytes()))))
			treeBytes, err := tree.Serialize()
			require.NoError(t, err)

			if !tc.subtreeLate && !tc.subtreeGone {
				require.NoError(t, items.blobStore.Set(ctx, tree.RootHash()[:], fileformat.FileTypeSubtree, treeBytes))
			}

			if tc.subtreeLate || tc.unreadableFork {
				ba.subtreeStore = &unreachableSubtreeStore{Store: items.blobStore}
			}

			b := buildChain(a1, 1, 61000)[0]
			coinbase, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
			require.NoError(t, err)
			// Block validation sets subtrees_set before it marks a block's transactions mined.
			require.NoError(t, items.blockchainClient.AddBlock(ctx, &model.Block{Header: b, CoinbaseTx: coinbase, TransactionCount: 3, Subtrees: []*chainhash.Hash{tree.RootHash()}}, "", blockchainoptions.WithSubtreesSet(true), blockchainoptions.WithMinedSet(true)))

			// Blocks on B, without subtrees, make its fork longer than one read of headers.
			forkTip := b
			for _, h := range buildChain(b, tc.forkAbove, 65000) {
				addBlockWithMinedSet(ctx, t, items, h)
				forkTip = h
			}

			best, _, err := items.blockchainClient.GetBestBlockHeader(ctx)
			require.NoError(t, err)
			require.Equal(t, forkTip.Hash().String(), best.Hash().String(), "B's fork was the best chain")

			_, genMeta, err := items.blockchainClient.GetBlockHeader(ctx, genesis.Hash())
			require.NoError(t, err)
			_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{funding.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: genMeta.ID, BlockHeight: 0, OnLongestChain: true})
			require.NoError(t, err)

			_, bMeta, err := items.blockchainClient.GetBlockHeader(ctx, b.Hash())
			require.NoError(t, err)
			_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{x.TxIDChainHash(), y.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: bMeta.ID, BlockHeight: 2, OnLongestChain: true})
			require.NoError(t, err)
			require.Zero(t, unminedSince(t, items, x), "precondition: X is marked mined in B")

			if tc.invalidChild {
				// D extends B and is invalidated; block validation processes the invalidation and
				// sets D's mined_set again. B is no longer a chain tip.
				d := buildChain(b, 1, 64000)[0]
				addBlockWithMinedSet(ctx, t, items, d)
				_, err = items.blockchainClient.InvalidateBlock(ctx, d.Hash())
				require.NoError(t, err)
				setBlockMinedSetAtCurrentGeneration(ctx, t, items, d.Hash())
			}

			// C overtakes B's fork before block assembly looks.
			c := buildChain(a1, 2+tc.forkAbove, 62000)
			for _, h := range c {
				addBlockWithMinedSet(ctx, t, items, h)
			}
			cTip := c[len(c)-1]

			var eTree *subtree.Subtree
			if tc.unreadableFork {
				// E has as much work as C, so it is read before B, and C, stored first, stays
				// the best tip. E's subtree is not in the subtree store yet.
				eTree, err = subtree.NewTreeByLeafCount(2)
				require.NoError(t, err)
				require.NoError(t, eTree.AddCoinbaseNode())
				require.NoError(t, eTree.AddNode(chainhash.HashH([]byte("E only")), 1, 100))

				for _, e := range buildChain(a1, 2, 63000) {
					require.NoError(t, items.blockchainClient.AddBlock(ctx, &model.Block{Header: e, CoinbaseTx: coinbase, TransactionCount: 2, Subtrees: []*chainhash.Hash{eTree.RootHash()}}, "", blockchainoptions.WithSubtreesSet(true), blockchainoptions.WithMinedSet(true)))
				}
			}

			best, _, err = items.blockchainClient.GetBestBlockHeader(ctx)
			require.NoError(t, err)
			require.Equal(t, cTip.Hash().String(), best.Hash().String())

			client := &noBestTipOrderClient{ClientI: items.blockchainClient, failMarkSave: tc.failSave || tc.refusedReset, maxHeaders: tc.headerLimit}
			ba.blockchainClient = client

			if tc.bestMovesOntoB {
				client.afterList = func() {
					for _, h := range buildChain(b, 2, 66000) {
						addBlockWithMinedSet(ctx, t, items, h)
					}
				}
			}

			passes := 1
			if tc.positionKnown {
				passes = maxBestTipReplayFailures
			}

			if tc.resetFirst {
				answer := make(chan error, 1)

				if tc.refusedReset {
					// The reset would persist its tip with nothing recorded to say the fork blocks
					// it skips still need marking, so it does not run.
					ba.handleResetRequests(ctx, resetRequest{ErrCh: answer})
					require.Error(t, <-answer, "the reset is refused")
					requireBlockAssemblyTip(t, items, a1)
					require.Zero(t, unminedSince(t, items, y), "precondition: nothing is marked before the record")

					client.failMarkSave = false
				}

				client.headerIDsCalls = 0
				ba.handleResetRequests(ctx, resetRequest{ErrCh: answer})
				require.NoError(t, <-answer)
				requireBlockAssemblyTip(t, items, cTip)

				if !tc.positionKnown {
					// The reset owed the mark and ran it first, so its one reload took Y in.
					require.False(t, ba.skippedForkMarkPending, "the reset ran the mark it owed")
					require.Equal(t, 1, client.headerIDsCalls, "one load of the unmined transactions, the reset's own")
					require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the reset's reload holds Y")
				}
			}

			recordFailures := testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_record"))

			for range passes {
				ba.processNewBlockAnnouncement(ctx)
			}

			if tc.failSave {
				require.Greater(t, testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_record")), recordFailures, "the refused record is counted")
				if !tc.resetFirst {
					require.Equal(t, skippedForkMarkRetryBase, ba.skippedForkMarkWait, "the refusal is the pass's one attempt")
				}
			}

			if tc.failSave {
				if tc.resetFirst {
					// Giving the history up would persist the replay position past B with nothing
					// recorded to say B's transactions still need marking, so it is kept.
					requireReplayPosition(t, items, a1)
				} else {
					// The move would persist the new tip with nothing recorded to say the fork
					// blocks it skipped still need marking, so block assembly stays where it is.
					requireBlockAssemblyTip(t, items, a1)
				}

				require.Zero(t, unminedSince(t, items, y), "precondition: nothing is marked before the record")
				require.True(t, ba.reconcileDue(time.Now().Add(skippedForkMarkRetryMax)), "the failed fallback is retried without waiting for a block")

				client.failMarkSave = false
				ba.processNewBlockAnnouncement(ctx)
			}

			requireBlockAssemblyTip(t, items, cTip)
			require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*x.TxIDChainHash()), "X is still in block assembly")

			if tc.subtreeGone {
				// Nothing can read B's transactions. B is given up, not retried for ever, and
				// block assembly keeps going: a raised retention can lawfully delete the file.
				require.Zero(t, unminedSince(t, items, y), "nothing can mark Y")
				require.False(t, ba.skippedForkMarkPending, "B is given up, not retried")
				require.Contains(t, ba.skippedForkBlocksMarked, *b.Hash(), "B is recorded as done")

				ba.subtreeProcessor.Stop(context.Background())

				// A start that owes the mark gives B up too.
				require.NoError(t, items.blockchainClient.SetState(ctx, SkippedForkMarkStateKey, []byte{1}))
				_, err = startBlockAssembler(t, items, ba.settings, nil)
				require.NoError(t, err, "a start does not fail on it")

				record, err := items.blockchainClient.GetState(ctx, SkippedForkMarkStateKey)
				require.NoError(t, err)
				require.Equal(t, []byte{0}, record, "the start finished the mark")

				return
			}

			if tc.bestMovesOntoB {
				// B is on the best chain now, so X and Y are mined on it; moving there is a reorg.
				require.Zero(t, unminedSince(t, items, x), "X, mined in B on the best chain, stays marked mined")
				require.Zero(t, unminedSince(t, items, y), "Y, mined in B on the best chain, stays marked mined")
				require.Nil(t, client.afterList, "the fork blocks were listed")
				require.NotContains(t, ba.skippedForkBlocksMarked, *b.Hash(), "B, whose transactions the best chain took back, is read again on a later run")

				return
			}

			if tc.subtreeLate {
				require.Zero(t, unminedSince(t, items, x), "precondition: B could not be read at the fallback")

				if tc.startUnreadable {
					// The restart cannot reach the store for B either: it must not load the pool
					// without X.
					ba.subtreeProcessor.Stop(context.Background())

					_, err = startBlockAssembler(t, items, ba.settings, &unreachableSubtreeStore{Store: items.blobStore})
					require.Error(t, err, "a start that cannot finish the mark it owes fails")
					require.Zero(t, unminedSince(t, items, x), "precondition: B is still unreadable")
				}

				// The subtree store recovers, and so does the replay.
				require.NoError(t, items.blobStore.Set(ctx, tree.RootHash()[:], fileformat.FileTypeSubtree, treeBytes))
				ba.subtreeStore = items.blobStore

				if !tc.restartFirst {
					ba.blockchainClient = items.blockchainClient
					ba.processNewBlockAnnouncement(ctx)
					requireBlockAssemblyTip(t, items, cTip)
				}
			}

			if !tc.restartFirst {
				require.NotZero(t, unminedSince(t, items, x), "X is marked not on the longest chain")
				require.NotZero(t, unminedSince(t, items, y), "Y is marked not on the longest chain")
				require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the pool is reloaded with Y, which only B had")
				require.False(t, ba.bestTipResetReplayPending.Load(), "the reload on block assembly's own tip leaves no tip history pending, so mining candidates are built")
				require.Equal(t, tc.unreadableFork, ba.skippedForkMarkPending, "only a fork block that could not be read keeps the mark pending")
			}

			if tc.unreadableFork {
				// A failed run is retried after a back-off, not on every idle tick.
				require.False(t, ba.reconcileDue(time.Now()), "the failed run is not retried at once")
				require.True(t, ba.reconcileDue(time.Now().Add(skippedForkMarkRetryMax)), "the failed run is retried after its back-off")

				// The restart cannot reach the store for E: it must not report success with the
				// mark unfinished.
				ba.subtreeProcessor.Stop(context.Background())

				_, err = startBlockAssembler(t, items, ba.settings, &unreachableSubtreeStore{Store: items.blobStore})
				require.Error(t, err, "a start that cannot finish the mark it owes fails")

				eBytes, err := eTree.Serialize()
				require.NoError(t, err)
				require.NoError(t, items.blobStore.Set(ctx, eTree.RootHash()[:], fileformat.FileTypeSubtree, eBytes))
			}

			// A restart reloads the unmined transactions, and X is one of them.
			ba.subtreeProcessor.Stop(context.Background())

			restarted, err := startBlockAssembler(t, items, ba.settings, nil)
			require.NoError(t, err)
			require.NotZero(t, unminedSince(t, items, x), "X is marked not on the longest chain after the restart")
			require.False(t, restarted.skippedForkReloadPending, "the start's load of the unmined transactions is the reload")

			require.Eventually(t, func() bool { return restarted.subtreeProcessor.GetCurrentTxMap().Exists(*x.TxIDChainHash()) }, 10*time.Second, 10*time.Millisecond, "the restart reloads X")
			require.True(t, restarted.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the restart reloads Y")
		})
	}
}

// TestFollowBestHeader_PendingMarkWaitsForTheBestTip: a pending mark runs on a pass only when
// block assembly is on the best tip. Off it, here while the replay is failing, its own blocks
// would read as fork blocks.
func TestFollowBestHeader_PendingMarkWaitsForTheBestTip(t *testing.T) {
	for _, invalidChild := range []bool{false, true} {
		t.Run(map[bool]string{false: "best block is a chain tip", true: "best block has an invalid child"}[invalidChild], func(t *testing.T) {
			pendingMarkWaitsForTheBestTip(t, invalidChild)
		})
	}
}

// pendingMarkWaitsForTheBestTip: with invalidChild the best block has an invalid child, so no
// chain tip reads active.
func pendingMarkWaitsForTheBestTip(t *testing.T, invalidChild bool) {
	initPrometheusMetrics()
	ctx := t.Context()

	items := setupBlockAssemblyTest(t, withCoinbaseMaturity(testCoinbaseMaturity))
	genesis := genesisHeader(t, items)

	a1 := buildChain(genesis, 1, 90000)[0]
	addChain(t, items, []*model.BlockHeader{a1})
	startReplayAt(t, items, a1, 1)
	c := buildChain(a1, 2, 91000)
	addChain(t, items, c)

	if invalidChild {
		// Block validation stores a block it finds invalid with its parent.
		d := buildChain(c[1], 1, 92000)[0]
		coinbase, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
		require.NoError(t, err)
		require.NoError(t, items.blockchainClient.AddBlock(ctx, &model.Block{Header: d, CoinbaseTx: coinbase, TransactionCount: 1, Subtrees: []*chainhash.Hash{}}, "", blockchainoptions.WithInvalid(true), blockchainoptions.WithMinedSet(true)))

		tips, err := items.blockchainClient.GetChainTips(ctx)
		require.NoError(t, err)
		for _, tip := range tips {
			require.NotEqual(t, "active", tip.Status, "precondition: no chain tip reads active")
		}
	}

	client := &noBestTipOrderClient{ClientI: items.blockchainClient}
	items.blockAssembler.blockchainClient = client
	items.blockAssembler.skippedForkMarkPending = true

	// The first failed replay pass neither moves block assembly nor follows the best header.
	items.blockAssembler.processNewBlockAnnouncement(ctx)

	requireBlockAssemblyTip(t, items, a1)
	require.True(t, items.blockAssembler.skippedForkMarkPending, "the mark did not run off the best tip and stays pending")
	require.Zero(t, items.blockAssembler.skippedForkMarkWait, "waiting for the best tip is no failure")
}

// TestFollowBestHeader_ReloadsOnlyForTxsItUnmarks: the mark reloads the pool, a full reset, only
// for a transaction it takes off the longest chain that block assembly could hold and does not.
// F is a fork block that was never the best tip, validated during a catch-up: Z, which only F
// has, is still stamped unmined and block assembly never held it. W lost a double spend to the
// best chain after a block marked it mined, so it is conflicting. Neither needs a reload: Z is
// loaded at the next start as it always was, and W is not loaded at all.
func TestFollowBestHeader_ReloadsOnlyForTxsItUnmarks(t *testing.T) {
	initPrometheusMetrics()
	ctx := t.Context()

	items := setupBlockAssemblyTest(t, func(s *settings.Settings) {
		s.BlockAssembly.StoreTxInpointsForSubtreeMeta = true
	}, withCoinbaseMaturity(testCoinbaseMaturity))
	ba := items.blockAssembler
	ba.subtreeProcessor.Stop(context.Background())
	stp, err := subtreeprocessor.NewSubtreeProcessor(ctx, ulogger.TestLogger{}, ba.settings, items.blobStore, items.blockchainClient, items.utxoStore, items.newSubtreeChan)
	require.NoError(t, err)
	ba.subtreeProcessor = stp
	stp.Start(ctx)

	genesis := genesisHeader(t, items)
	a1 := buildChain(genesis, 1, 80000)[0]
	addBlockWithMinedSet(ctx, t, items, a1)
	ba.setBestBlockHeader(a1, 1)
	stp.InitCurrentBlockHeader(a1)
	require.NoError(t, items.utxoStore.SetBlockHeight(2))

	funding := replayPoolTx(&chainhash.Hash{}, 100)
	z := replayPoolTx(funding.TxIDChainHash(), 99)
	w := replayPoolTx(funding.TxIDChainHash(), 98)
	for _, tx := range []*bt.Tx{funding, z} {
		_, err = items.utxoStore.(*utxosql.Store).Create(ctx, tx, 1)
		require.NoError(t, err)
	}

	// W lost a double spend to the best chain.
	_, err = items.utxoStore.(*utxosql.Store).Create(ctx, w, 1, utxo.WithConflicting(true))
	require.NoError(t, err)

	_, genMeta, err := items.blockchainClient.GetBlockHeader(ctx, genesis.Hash())
	require.NoError(t, err)
	_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{funding.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: genMeta.ID, BlockHeight: 0, OnLongestChain: true})
	require.NoError(t, err)

	// C is the best chain before F is stored, so F never is the best tip.
	c := buildChain(a1, 2, 81000)
	for _, h := range c {
		addBlockWithMinedSet(ctx, t, items, h)
	}

	tree, err := subtree.NewTreeByLeafCount(4)
	require.NoError(t, err)
	require.NoError(t, tree.AddCoinbaseNode())
	require.NoError(t, tree.AddNode(*z.TxIDChainHash(), 1, uint64(len(z.Bytes()))))
	require.NoError(t, tree.AddNode(*w.TxIDChainHash(), 1, uint64(len(w.Bytes()))))
	treeBytes, err := tree.Serialize()
	require.NoError(t, err)
	require.NoError(t, items.blobStore.Set(ctx, tree.RootHash()[:], fileformat.FileTypeSubtree, treeBytes))

	f := buildChain(a1, 1, 82000)[0]
	coinbase, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
	require.NoError(t, err)
	require.NoError(t, items.blockchainClient.AddBlock(ctx, &model.Block{Header: f, CoinbaseTx: coinbase, TransactionCount: 3, Subtrees: []*chainhash.Hash{tree.RootHash()}}, "", blockchainoptions.WithSubtreesSet(true), blockchainoptions.WithMinedSet(true)))

	_, fMeta, err := items.blockchainClient.GetBlockHeader(ctx, f.Hash())
	require.NoError(t, err)

	// Block validation marks a block off the longest chain without clearing unmined_since.
	_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{z.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: fMeta.ID, BlockHeight: 2, OnLongestChain: false})
	require.NoError(t, err)
	zUnminedSince := unminedSince(t, items, z)
	require.NotZero(t, zUnminedSince, "precondition: Z is still stamped unmined")

	// A block marked W mined while it was the best tip.
	_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{w.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: fMeta.ID, BlockHeight: 2, OnLongestChain: true})
	require.NoError(t, err)
	require.Zero(t, unminedSince(t, items, w), "precondition: W is marked mined")
	wMeta, err := items.utxoStore.Get(ctx, w.TxIDChainHash(), fields.Conflicting)
	require.NoError(t, err)
	require.True(t, wMeta.Conflicting, "precondition: W is conflicting")

	ba.blockchainClient = &noBestTipOrderClient{ClientI: items.blockchainClient}
	ba.processNewBlockAnnouncement(ctx)

	requireBlockAssemblyTip(t, items, c[1])
	require.False(t, ba.skippedForkMarkPending, "the mark finished")
	require.NotZero(t, unminedSince(t, items, w), "W, which F's block marked mined, is marked not on the longest chain")
	require.Equal(t, zUnminedSince, unminedSince(t, items, z), "Z, never marked mined, is left as it is")
	require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*z.TxIDChainHash()), "no reload ran: a reload would have loaded Z")
}

// TestSkippedForkMarkRetryBackoff: a run of the mark that fails is retried after a back-off that
// doubles with each failure up to skippedForkMarkRetryMax, and a run that finishes clears it.
func TestSkippedForkMarkRetryBackoff(t *testing.T) {
	items := setupBlockAssemblyTest(t)
	ba := items.blockAssembler
	ba.settings.BlockAssembly.ReconcileInterval = 0

	now := time.Now()
	ba.skippedForkMarkPending = true
	require.True(t, ba.reconcileDue(now), "a pending mark that has not failed runs at once")

	// The wait stays at the maximum however many failures follow.
	wait := skippedForkMarkRetryBase
	for range 70 {
		ba.noteSkippedForkMarkFailure(now)
		require.False(t, ba.reconcileDue(now.Add(wait-time.Millisecond)), "not before the back-off of %s", wait)
		require.True(t, ba.reconcileDue(now.Add(wait)), "after the back-off of %s", wait)
		wait = min(2*wait, skippedForkMarkRetryMax)
	}

	ba.noteSkippedForkMarkSuccess()
	require.True(t, ba.reconcileDue(now), "a run that finished clears the back-off")
}

// TestFollowBestHeader_SavesPendingMarkBeforeTheMove: the move to the best header persists block
// assembly's new tip, so a crash right after it would leave nothing to say the fork blocks it
// skipped still need marking. The pending mark is saved before the move.
func TestFollowBestHeader_SavesPendingMarkBeforeTheMove(t *testing.T) {
	initPrometheusMetrics()
	ctx := t.Context()

	items := setupBlockAssemblyTest(t, withCoinbaseMaturity(testCoinbaseMaturity))
	genesis := genesisHeader(t, items)

	a1 := buildChain(genesis, 1, 70000)[0]
	addChain(t, items, []*model.BlockHeader{a1})
	items.blockAssembler.setBestBlockHeader(a1, 1)

	addChain(t, items, buildChain(a1, 2, 71000))

	var atMove [][]byte

	record := func(mock.Arguments) {
		data, err := items.blockchainClient.GetState(ctx, SkippedForkMarkStateKey)
		if err != nil {
			data = nil
		}

		atMove = append(atMove, data)
	}

	mockStp := &subtreeprocessor.MockSubtreeProcessor{}
	mockStp.On("Reorg", mock.Anything, mock.Anything).Return(nil).Run(record)
	mockStp.On("MoveForwardBlock", mock.Anything).Return(nil).Run(record)
	injectMockStp(t, items, mockStp)

	items.blockAssembler.blockchainClient = &noBestTipOrderClient{ClientI: items.blockchainClient}
	items.blockAssembler.processNewBlockAnnouncement(ctx)

	require.NotEmpty(t, atMove, "block assembly followed the best header")
	require.Equal(t, []byte{1}, atMove[0], "the mark is pending before the first move")
}

// unminedSince reads the unmined_since of tx from the UTXO store.
func unminedSince(t *testing.T, items *baTestItems, tx *bt.Tx) uint32 {
	t.Helper()

	meta, err := items.utxoStore.Get(t.Context(), tx.TxIDChainHash(), fields.UnminedSince)
	require.NoError(t, err)

	return meta.UnminedSince
}

// skippedForkSetup is block assembly on C2, the best tip, with a real subtree processor. F, a
// fork block on A1, has Y, which F's block marked mined and block assembly does not hold. F is
// read by markSkippedForkTxs unless its subtree is withheld; fMinedSet says whether block
// validation has finished F.
func skippedForkSetup(t *testing.T, withSubtree, fMinedSet bool, opts ...func(*settings.Settings)) (*baTestItems, *noBestTipOrderClient, *model.BlockHeader, *bt.Tx) {
	t.Helper()
	initPrometheusMetrics()
	ctx := t.Context()

	items := setupBlockAssemblyTest(t, append([]func(*settings.Settings){func(s *settings.Settings) {
		s.BlockAssembly.StoreTxInpointsForSubtreeMeta = true
	}, withCoinbaseMaturity(testCoinbaseMaturity)}, opts...)...)
	ba := items.blockAssembler
	ba.subtreeProcessor.Stop(context.Background())
	stp, err := subtreeprocessor.NewSubtreeProcessor(ctx, ulogger.TestLogger{}, ba.settings, items.blobStore, items.blockchainClient, items.utxoStore, items.newSubtreeChan)
	require.NoError(t, err)
	ba.subtreeProcessor = stp
	stp.Start(ctx)

	genesis := genesisHeader(t, items)
	a1 := buildChain(genesis, 1, 100000)[0]
	addBlockWithMinedSet(ctx, t, items, a1)

	funding := replayPoolTx(&chainhash.Hash{}, 100)
	y := replayPoolTx(funding.TxIDChainHash(), 97)
	for _, tx := range []*bt.Tx{funding, y} {
		_, err = items.utxoStore.(*utxosql.Store).Create(ctx, tx, 1)
		require.NoError(t, err)
	}

	_, genMeta, err := items.blockchainClient.GetBlockHeader(ctx, genesis.Hash())
	require.NoError(t, err)
	_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{funding.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: genMeta.ID, BlockHeight: 0, OnLongestChain: true})
	require.NoError(t, err)

	tree, err := subtree.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, tree.AddCoinbaseNode())
	require.NoError(t, tree.AddNode(*y.TxIDChainHash(), 1, uint64(len(y.Bytes()))))

	if withSubtree {
		treeBytes, err := tree.Serialize()
		require.NoError(t, err)
		require.NoError(t, items.blobStore.Set(ctx, tree.RootHash()[:], fileformat.FileTypeSubtree, treeBytes))
	}

	f := buildChain(a1, 1, 101000)[0]
	coinbase, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
	require.NoError(t, err)
	require.NoError(t, items.blockchainClient.AddBlock(ctx, &model.Block{Header: f, CoinbaseTx: coinbase, TransactionCount: 2, Subtrees: []*chainhash.Hash{tree.RootHash()}}, "", blockchainoptions.WithSubtreesSet(true), blockchainoptions.WithMinedSet(fMinedSet)))

	_, fMeta, err := items.blockchainClient.GetBlockHeader(ctx, f.Hash())
	require.NoError(t, err)
	_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{y.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: fMeta.ID, BlockHeight: 2, OnLongestChain: true})
	require.NoError(t, err)

	c := buildChain(a1, 2, 102000)
	for _, h := range c {
		addBlockWithMinedSet(ctx, t, items, h)
	}

	ba.setBestBlockHeader(c[1], 3)
	stp.InitCurrentBlockHeader(c[1])

	client := &noBestTipOrderClient{ClientI: items.blockchainClient}
	ba.blockchainClient = client

	return items, client, f, y
}

// TestMarkSkippedForkTxs_FailuresKeepItPending: a run that cannot read what it needs, cannot
// reload the pool or cannot record its end returns an error and stays pending, and the next run
// after the store recovers finishes it.
func TestMarkSkippedForkTxs_FailuresKeepItPending(t *testing.T) {
	for _, method := range []string{"GetBestBlockHeader", "GetBlockHeadersFromHeight", "GetBlockHeader", "GetBlockHeaders", "CheckBlockIsAncestorOfBlock", "GetBlockHeaderIDs", "GetBlockIsMined", "SetState", "BatchDecorate", "MarkTransactionsOnLongestChain"} {
		t.Run(method, func(t *testing.T) {
			items, client, _, y := skippedForkSetup(t, true, true)
			ba := items.blockAssembler
			ba.settings.BlockAssembly.ReconcileInterval = 0

			store := &failingUtxoStore{Store: items.utxoStore}
			ba.utxoStore = store

			client.fail, store.fail = method, method
			if method == "GetBlockIsMined" {
				// It is asked only when the read headers say mined_set is not set.
				client.staleMinedSet = true
			}

			require.Error(t, ba.markSkippedForkTxs(t.Context(), false))
			require.True(t, ba.skippedForkMarkPending, "the run stays pending")
			require.False(t, ba.reconcileDue(time.Now()), "and is retried after a back-off")
			// A block is recorded once its own mark is written; the pool reload and the record
			// of the run's end come after it.
			switch method {
			case "SetState":
			case "GetBlockHeaderIDs":
				require.NotEmpty(t, ba.skippedForkBlocksMarked, "a block whose mark was written is recorded although the reload failed")
				require.True(t, ba.skippedForkReloadPending, "the reload is still owed")
			default:
				require.Empty(t, ba.skippedForkBlocksMarked, "a block whose mark failed is not recorded")
			}

			client.fail, store.fail = "", ""
			require.NoError(t, ba.markSkippedForkTxs(t.Context(), false))
			require.False(t, ba.skippedForkMarkPending)
			require.False(t, ba.skippedForkReloadPending, "the pool reload ran")
			require.NotZero(t, unminedSince(t, items, y), "Y is marked not on the longest chain")
			require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the pool holds Y")
			require.Zero(t, ba.skippedForkMarkWait, "a run that finished clears the back-off")

			record, err := items.blockchainClient.GetState(t.Context(), SkippedForkMarkStateKey)
			require.NoError(t, err)
			require.Equal(t, []byte{0}, record, "a run that finished records that nothing is pending")
		})
	}

	t.Run("deferred lane mark cannot be recorded", func(t *testing.T) {
		items, _, _, y := skippedForkSetup(t, true, true, withLaneMigration(settings.LaneMigrationLanes))
		ba := items.blockAssembler

		lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil)
		t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

		// Stamped with no lane position, Y waits on the recheck without keeping F for a later run.
		ba.utxoStore = &failingMarkStore{
			Store:   items.utxoStore,
			stamped: []chainhash.Hash{*y.TxIDChainHash()},
		}
		client := &countingStateClient{ClientI: ba.blockchainClient, failRecheck: true}
		ba.blockchainClient = client

		require.ErrorContains(t, ba.markSkippedForkTxs(t.Context(), false), SkippedForkRecheckStateKey)
		require.True(t, ba.skippedForkMarkPending)
		require.Contains(t, ba.skippedForkRecheck, *y.TxIDChainHash())
		record, err := ba.blockchainClient.GetState(t.Context(), SkippedForkMarkStateKey)
		require.NoError(t, err)
		require.Equal(t, []byte{1}, record, "the restart must retry the skipped fork")
		require.Zero(t, client.recheckWrites, "the refused write did not record the deferred hash")

		client.failRecheck = false
		require.NoError(t, ba.markSkippedForkTxs(t.Context(), false))
		require.ElementsMatch(t, []chainhash.Hash{*y.TxIDChainHash()}, recordedLaneRecheck(t, ba))
	})
}

// TestMarkSkippedForkTxs_WaitsForMinedSet: a fork block block validation has not finished is
// left for a later run, so its setTxMined cannot clear unmined_since after the mark.
func TestMarkSkippedForkTxs_WaitsForMinedSet(t *testing.T) {
	items, client, f, y := skippedForkSetup(t, true, false)
	ba := items.blockAssembler
	ctx := t.Context()

	require.Error(t, ba.markSkippedForkTxs(ctx, false))
	require.True(t, ba.skippedForkMarkPending, "F is left for a later run")
	require.Zero(t, unminedSince(t, items, y), "nothing of F is marked yet")

	// The header read can still say mined_set is not set, from a cache SetBlockMinedSet does
	// not clear; the mark asks the block itself.
	setBlockMinedSetAtCurrentGeneration(ctx, t, items, f.Hash())
	client.staleMinedSet = true
	require.NoError(t, ba.markSkippedForkTxs(ctx, false))
	require.False(t, ba.skippedForkMarkPending)
	require.NotZero(t, unminedSince(t, items, y), "Y is marked once block validation finished F")
}

// TestMarkSkippedForkTxs_ReadsOnlyForksWithRetainedSubtrees: a fork block whose subtree file the
// subtree retention may have expired is not read, so a run, and a start, do not fail on it. F is
// at height 2 with no subtree; with the best tip at 3 and a subtree retention of 2 the mark reads
// from height 3.
func TestMarkSkippedForkTxs_ReadsOnlyForksWithRetainedSubtrees(t *testing.T) {
	items, _, f, y := skippedForkSetup(t, false, true, func(s *settings.Settings) {
		s.GlobalBlockHeightRetention = 10
		s.SubtreeValidation.BlockHeightRetentionAdjustment = -8
	})
	ba := items.blockAssembler

	stale := chainhash.HashH([]byte("recorded below the floor"))
	ba.skippedForkBlocksMarked = map[chainhash.Hash]uint32{stale: 1}
	ba.skippedForkUnjudged = map[chainhash.Hash]skippedForkWait{stale: {height: 3, hashes: []chainhash.Hash{*y.TxIDChainHash()}}}

	require.Equal(t, uint32(3), ba.skippedForkMarkFloor(3))
	require.NoError(t, ba.markSkippedForkTxs(t.Context(), false))
	require.False(t, ba.skippedForkMarkPending)
	require.Zero(t, unminedSince(t, items, y), "F is below the floor and not read")
	require.NotContains(t, ba.skippedForkBlocksMarked, *f.Hash(), "F was not read, so not given up either")
	require.NotContains(t, ba.skippedForkBlocksMarked, stale, "a record below the floor is dropped")
	require.Empty(t, ba.skippedForkUnjudged, "the unjudged transactions of a block that is no fork block of this run are dropped")
}

// TestFollowBestHeader_FailedMoveBacksOff: a fallback move that fails leaves the mark it owes
// pending, and the idle wake retries it after a back-off, not on every tick.
//
// A move can fail after it put block assembly on the best tip, as a reset that fails after it set
// the tip does. The failure is the pass's one attempt then too: the owed mark, whose reload is a
// reset as well, waits for the back-off.
func TestFollowBestHeader_FailedMoveBacksOff(t *testing.T) {
	for _, reachesTip := range []bool{false, true} {
		t.Run(map[bool]string{false: "off the tip", true: "on the tip"}[reachesTip], func(t *testing.T) {
			initPrometheusMetrics()
			ctx := t.Context()

			items := setupBlockAssemblyTest(t, withCoinbaseMaturity(testCoinbaseMaturity))
			genesis := genesisHeader(t, items)

			a1 := buildChain(genesis, 1, 110000)[0]
			addChain(t, items, []*model.BlockHeader{a1})
			items.blockAssembler.setBestBlockHeader(a1, 1)
			c := buildChain(a1, 2, 111000)
			addChain(t, items, c)

			fail := func(mock.Arguments) {
				if reachesTip {
					items.blockAssembler.setBestBlockHeader(c[1], 3)
				}
			}

			mockStp := &subtreeprocessor.MockSubtreeProcessor{}
			mockStp.On("Reorg", mock.Anything, mock.Anything).Run(fail).Return(errors.NewProcessingError("move failed"))
			mockStp.On("MoveForwardBlock", mock.Anything).Run(fail).Return(errors.NewProcessingError("move failed"))
			injectMockStp(t, items, mockStp)

			client := &noBestTipOrderClient{ClientI: items.blockchainClient}
			listed := false
			client.afterList = func() { listed = true }

			items.blockAssembler.settings.BlockAssembly.ReconcileInterval = 0
			items.blockAssembler.blockchainClient = client
			items.blockAssembler.processNewBlockAnnouncement(ctx)

			if !reachesTip {
				requireBlockAssemblyTip(t, items, a1)
			}

			require.False(t, listed, "the mark does not run in the pass")
			require.True(t, items.blockAssembler.skippedForkMarkPending, "the move owes a mark")
			require.Equal(t, skippedForkMarkRetryBase, items.blockAssembler.skippedForkMarkWait, "the failed move is the pass's one failure")
			require.False(t, items.blockAssembler.reconcileDue(time.Now()), "not retried at once")
			require.True(t, items.blockAssembler.reconcileDue(time.Now().Add(skippedForkMarkRetryMax)), "retried after the back-off")
		})
	}
}

// TestFollowBestHeader_MoveThatResetsIsNoFailure: a fallback move that ran a reset ends on the
// best tip; it is not a failed move, so it does not back the owed mark off.
func TestFollowBestHeader_MoveThatResetsIsNoFailure(t *testing.T) {
	initPrometheusMetrics()
	ctx := t.Context()

	items := setupBlockAssemblyTest(t, withCoinbaseMaturity(testCoinbaseMaturity))
	genesis := genesisHeader(t, items)

	a1 := buildChain(genesis, 1, 120000)[0]
	addChain(t, items, []*model.BlockHeader{a1})
	items.blockAssembler.setBestBlockHeader(a1, 1)
	addChain(t, items, buildChain(a1, 2, 121000))

	mockStp := &subtreeprocessor.MockSubtreeProcessor{}
	mockStp.On("Reorg", mock.Anything, mock.Anything).Return(errors.NewBlockAssemblyResetError("reset instead"))
	mockStp.On("MoveForwardBlock", mock.Anything).Return(errors.NewBlockAssemblyResetError("reset instead"))
	injectMockStp(t, items, mockStp)

	items.blockAssembler.settings.BlockAssembly.ReconcileInterval = 0
	items.blockAssembler.blockchainClient = &noBestTipOrderClient{ClientI: items.blockchainClient}
	items.blockAssembler.processNewBlockAnnouncement(ctx)

	require.Zero(t, items.blockAssembler.skippedForkMarkWait, "a move that reset is no failure")
	require.True(t, items.blockAssembler.reconcileDue(time.Now()), "the owed mark is not backed off")
}

// TestMarkSkippedForkTxs_NoReloadForATxInThePool: a marked transaction block assembly holds needs
// no pool reload, which is a full reset.
func TestMarkSkippedForkTxs_NoReloadForATxInThePool(t *testing.T) {
	items, _, _, y := skippedForkSetup(t, true, true)
	ba := items.blockAssembler

	ba.subtreeProcessor.AddBatch([]subtree.Node{{Hash: *y.TxIDChainHash(), Fee: 1, SizeInBytes: uint64(len(y.Bytes()))}}, []*subtree.TxInpoints{{}})
	require.Eventually(t, func() bool { return ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()) }, 5*time.Second, 10*time.Millisecond, "Y is in block assembly")

	before := ba.subtreeProcessor.GetCurrentTxMap()

	require.NoError(t, ba.markSkippedForkTxs(t.Context(), false))
	require.NotZero(t, unminedSince(t, items, y), "Y is marked not on the longest chain")
	require.False(t, ba.skippedForkReloadPending)
	require.Same(t, before, ba.subtreeProcessor.GetCurrentTxMap(), "no reset rotated the tx map")
}

// TestMarkSkippedForkTxs_SkipsABlockInvalidatedSinceTheListing: a fork block invalidated between
// the listing, which reads only valid blocks, and the read of its meta is block validation's to
// unmark.
func TestMarkSkippedForkTxs_SkipsABlockInvalidatedSinceTheListing(t *testing.T) {
	items, client, f, y := skippedForkSetup(t, true, true)
	ba := items.blockAssembler

	client.afterList = func() {
		_, err := items.blockchainClient.InvalidateBlock(t.Context(), f.Hash())
		require.NoError(t, err)
	}

	require.NoError(t, ba.markSkippedForkTxs(t.Context(), false))
	require.Nil(t, client.afterList, "the blocks were listed")
	require.Zero(t, unminedSince(t, items, y), "Y of the invalid block is left to block validation")
}

// TestFinishSkippedForkMarkAtStart_ReadsTheRecordStrictly: a record that cannot be read fails
// the start, a single byte other than 0 reads as pending, and a longer record that is not a
// pending mark with whole transaction hashes fails the start.
func TestFinishSkippedForkMarkAtStart_ReadsTheRecordStrictly(t *testing.T) {
	t.Run("unreadable", func(t *testing.T) {
		items, client, _, _ := skippedForkSetup(t, true, true)

		client.fail = "GetState"
		require.Error(t, items.blockAssembler.finishSkippedForkMarkAtStart(t.Context()))
	})

	t.Run("unknown byte", func(t *testing.T) {
		items, _, _, y := skippedForkSetup(t, true, true)

		require.NoError(t, items.blockchainClient.SetState(t.Context(), SkippedForkMarkStateKey, []byte{7}))
		require.NoError(t, items.blockAssembler.finishSkippedForkMarkAtStart(t.Context()))
		require.NotZero(t, unminedSince(t, items, y), "the run it reads as pending marked Y")
	})

	// A record that carries held transactions it cannot read would lose them: the start fails.
	for name, record := range map[string][]byte{
		"cut list":     append([]byte{1}, make([]byte, chainhash.HashSize-1)...),
		"list after 0": append([]byte{0}, make([]byte, chainhash.HashSize)...),
		"unknown data": {7, 7},
	} {
		t.Run(name, func(t *testing.T) {
			items, _, _, y := skippedForkSetup(t, true, true)

			require.NoError(t, items.blockchainClient.SetState(t.Context(), SkippedForkMarkStateKey, record))
			require.ErrorContains(t, items.blockAssembler.finishSkippedForkMarkAtStart(t.Context()), SkippedForkMarkStateKey)
			require.Zero(t, unminedSince(t, items, y), "nothing ran")
		})
	}
}

// TestFinishSkippedForkMarkAtStart_WaitsForBlockValidation: block validation starts alongside
// block assembly, so a fork block it is still finishing at start-up is waited for, not a failed
// start.
func TestFinishSkippedForkMarkAtStart_WaitsForBlockValidation(t *testing.T) {
	items, client, f, y := skippedForkSetup(t, true, false)
	ba := items.blockAssembler
	ctx := t.Context()

	require.NoError(t, items.blockchainClient.SetState(ctx, SkippedForkMarkStateKey, []byte{1}))

	// Block validation finishes F just after the first run asked.
	client.onIsMined = func() {
		client.onIsMined = nil

		go func() {
			time.Sleep(100 * time.Millisecond)
			if _, fMeta, err := items.blockchainClient.GetBlockHeader(context.Background(), f.Hash()); err == nil {
				_ = items.blockchainClient.SetBlockMinedSet(context.Background(), f.Hash(), fMeta.MinedSetGeneration)
			}
		}()
	}

	require.NoError(t, ba.finishSkippedForkMarkAtStart(ctx))
	require.NotZero(t, unminedSince(t, items, y), "Y is marked once block validation finished F")
}

// TestMarkSkippedForkTxs_FailedReloadLeavesNoTipHistoryPending: a pool reload that fails after the
// reset rotated the tx map leaves no tip history pending, and holds candidates empty only through
// the missing pool. While a replay position makes the replay retry that reset the mark does not run
// a second one beside it. A reset that finishes satisfies the reload the mark owes.
func TestMarkSkippedForkTxs_FailedReloadLeavesNoTipHistoryPending(t *testing.T) {
	items, client, _, _ := skippedForkSetup(t, true, true)
	ba := items.blockAssembler
	ctx := t.Context()

	tip, height := ba.CurrentBlock()
	ba.setBestTipPos(bestTipKeyOf(t, items, tip))
	ba.bestTipPosKnown.Store(true)

	client.fail = "GetBlockHeaderIDs"
	require.Error(t, ba.markSkippedForkTxs(ctx, false))
	require.True(t, ba.bestTipResetIncomplete.Load(), "precondition: the reload failed after the rotation")
	require.False(t, ba.bestTipResetReplayPending.Load(), "a failed reload leaves no history pending")
	require.True(t, ba.unminedPoolOut(), "the pool is not loaded")
	require.True(t, ba.skippedForkReloadPending)

	client.headerIDsCalls = 0
	require.Error(t, ba.markSkippedForkTxs(ctx, false))
	require.Zero(t, client.headerIDsCalls, "the reload waits for the replay's retry of the incomplete reset")

	client.fail = ""
	require.NoError(t, ba.resetToBlockAndRecord(ctx, tip, height, true))
	require.False(t, ba.skippedForkReloadPending, "the reset's reload is the one owed")
	require.False(t, ba.unminedPoolOut(), "the reset that succeeds loads the pool")
}

// TestHandleResetRequests_SkippedForkMarkBeforeTheReset: without a replay position a reset runs
// the mark it owes first, so its own reload takes in what the mark unmarks. A reset that fails
// leaves that reload owed, and the idle wake retries it even with the reconcile timer off. A
// fork block whose subtree is gone is given up and the reset runs.
func TestHandleResetRequests_SkippedForkMarkBeforeTheReset(t *testing.T) {
	t.Run("reset fails", func(t *testing.T) {
		items, client, _, y := skippedForkSetup(t, true, true)
		ba := items.blockAssembler
		ba.settings.BlockAssembly.ReconcileInterval = 0
		ctx := t.Context()

		answer := make(chan error, 1)

		client.fail = "GetBlockHeaderIDs"
		client.headerIDsCalls = 0
		ba.handleResetRequests(ctx, resetRequest{ErrCh: answer})
		require.Error(t, <-answer, "the reset's reload fails after the tx map rotation")
		require.Equal(t, 1, client.headerIDsCalls, "the failed reset is not followed by a second in the pass")
		require.False(t, ba.reconcileDue(time.Now()), "the owed reload is backed off")
		require.NotZero(t, unminedSince(t, items, y), "the mark before the reset marked Y")
		require.True(t, ba.skippedForkReloadPending, "the reload the failed reset did not do is owed")
		require.True(t, ba.skippedForkWorkOwed())
		require.True(t, ba.reconcileDue(time.Now().Add(skippedForkMarkRetryMax)), "the owed reload wakes a pass with the timer off, after its back-off")

		client.fail = ""
		ba.processNewBlockAnnouncement(ctx)
		require.False(t, ba.skippedForkWorkOwed())
		require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the owed reload puts Y in the pool")
	})

	t.Run("subtree gone", func(t *testing.T) {
		items, client, f, _ := skippedForkSetup(t, false, true)
		ba := items.blockAssembler

		answer := make(chan error, 1)

		client.headerIDsCalls = 0
		ba.handleResetRequests(t.Context(), resetRequest{ErrCh: answer})
		require.NoError(t, <-answer, "the reset runs")
		require.Equal(t, 1, client.headerIDsCalls, "the reset's one reload")
		require.False(t, ba.skippedForkWorkOwed())
		require.Contains(t, ba.skippedForkBlocksMarked, *f.Hash(), "F is given up")
	})
}

// TestMarkSkippedForkTxs_GivesUpABlockWhoseSubtreeIsGone: a fork block within the floor can have
// lost its subtree lawfully, here because the retention was raised after the file was deleted.
// The run gives the block up and finishes, and so does a start that owes it.
func TestMarkSkippedForkTxs_GivesUpABlockWhoseSubtreeIsGone(t *testing.T) {
	items, _, f, y := skippedForkSetup(t, false, true, func(s *settings.Settings) {
		s.GlobalBlockHeightRetention = 1000
	})
	ba := items.blockAssembler
	ctx := t.Context()

	require.LessOrEqual(t, ba.skippedForkMarkFloor(3), uint32(2), "precondition: F is within the floor")

	before := testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_subtree_lost"))

	require.NoError(t, ba.markSkippedForkTxs(ctx, false))
	require.Equal(t, before+1, testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_subtree_lost")))
	require.Contains(t, ba.skippedForkBlocksMarked, *f.Hash(), "F is given up")
	require.Zero(t, unminedSince(t, items, y))

	ba.skippedForkBlocksMarked = nil
	require.NoError(t, items.blockchainClient.SetState(ctx, SkippedForkMarkStateKey, []byte{1}))
	require.NoError(t, ba.finishSkippedForkMarkAtStart(ctx), "a start does not fail on it")
}

// fallbackFailingSubtreeStore has no subtree file, and fails to answer for the one still to be
// checked, as a store that is down does.
type fallbackFailingSubtreeStore struct {
	blob.Store
	// toCheckExists answers Exists: the subtree file is gone and the one still to be checked
	// is there.
	toCheckExists bool
}

func (s *fallbackFailingSubtreeStore) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...blobopts.FileOption) (io.ReadCloser, error) {
	if fileType == fileformat.FileTypeSubtree {
		return nil, errors.ErrNotFound
	}

	return nil, errors.NewStorageError("subtree store unreachable")
}

func (s *fallbackFailingSubtreeStore) Exists(_ context.Context, _ []byte, fileType fileformat.FileType, _ ...blobopts.FileOption) (bool, error) {
	if s.toCheckExists {
		return fileType == fileformat.FileTypeSubtreeToCheck, nil
	}

	return false, errors.NewStorageError("subtree store unreachable")
}

// TestMarkSkippedForkTxs_GivesUpOnlyWhenTheStoreSaysTheFilesAreGone: the subtree read reports a
// failure of its fallback read as not found, so a block is given up only once the store answers
// that neither file exists. A store that does not answer leaves the block for a later run.
func TestMarkSkippedForkTxs_GivesUpOnlyWhenTheStoreSaysTheFilesAreGone(t *testing.T) {
	items, _, f, y := skippedForkSetup(t, true, true)
	ba := items.blockAssembler
	ba.subtreeStore = &fallbackFailingSubtreeStore{Store: items.blobStore}

	before := testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_subtree_lost"))

	require.Error(t, ba.markSkippedForkTxs(t.Context(), false))
	require.NotContains(t, ba.skippedForkBlocksMarked, *f.Hash(), "F is not given up")
	require.True(t, ba.skippedForkMarkPending)
	require.Equal(t, before, testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_subtree_lost")))

	// The store answers, and the file still to be checked is there.
	ba.subtreeStore = &fallbackFailingSubtreeStore{Store: items.blobStore, toCheckExists: true}
	require.Error(t, ba.markSkippedForkTxs(t.Context(), false))
	require.NotContains(t, ba.skippedForkBlocksMarked, *f.Hash(), "F, whose file is there, is not given up")

	ba.subtreeStore = items.blobStore
	require.NoError(t, ba.markSkippedForkTxs(t.Context(), false))
	require.NotZero(t, unminedSince(t, items, y), "the store answers again and Y is marked")
}

// TestMarkSkippedForkTxs_NoReloadWhileABlockIsUnprocessed: a reload is a reset, which waits for
// every block block validation has not finished, so a run with such a fork block keeps the reload
// owed instead of holding block assembly on it.
func TestMarkSkippedForkTxs_NoReloadWhileABlockIsUnprocessed(t *testing.T) {
	items, client, f, y := skippedForkSetup(t, true, true)
	ba := items.blockAssembler
	ctx := t.Context()

	coinbase, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
	require.NoError(t, err)

	_, fMeta, err := items.blockchainClient.GetBlockHeader(ctx, f.Hash())
	require.NoError(t, err)

	parent, _, err := items.blockchainClient.GetBlockHeader(ctx, f.HashPrevBlock)
	require.NoError(t, err)

	g := buildChain(parent, 1, 103000)[0]
	missing := chainhash.HashH([]byte("G's subtree"))
	require.NoError(t, items.blockchainClient.AddBlock(ctx, &model.Block{Header: g, CoinbaseTx: coinbase, TransactionCount: 2, Subtrees: []*chainhash.Hash{&missing}}, "", blockchainoptions.WithSubtreesSet(true), blockchainoptions.WithMinedSet(false)))
	require.Equal(t, fMeta.Height, uint32(2))

	client.headerIDsCalls = 0
	require.Error(t, ba.markSkippedForkTxs(ctx, false), "G is not processed yet")
	require.NotZero(t, unminedSince(t, items, y), "F is marked")
	require.Zero(t, client.headerIDsCalls, "no reload while G waits for block validation")
	require.True(t, ba.skippedForkReloadPending, "the reload stays owed")

	setBlockMinedSetAtCurrentGeneration(ctx, t, items, g.Hash())
	require.NoError(t, ba.markSkippedForkTxs(ctx, false), "G, whose subtree is gone, is given up")
	require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the reload ran")
}

// TestMarkSkippedForkTxs_RechecksAfterAnUnfinishedRemark: when the check against the best chain
// after a write fails, the transactions it wrote are checked again on the next run, here after
// F joined the best chain during the write.
func TestMarkSkippedForkTxs_RechecksAfterAnUnfinishedRemark(t *testing.T) {
	for _, failure := range []string{"re-mark", "best read"} {
		t.Run(failure, func(t *testing.T) {
			items, client, f, y := skippedForkSetup(t, true, true)
			ba := items.blockAssembler
			ctx := t.Context()

			store := &failingUtxoStore{Store: items.utxoStore}
			ba.utxoStore = store

			var top *model.BlockHeader

			// The second best read is the check after the write: F's chain is best by then.
			client.onBestCall = func(n int) {
				if n == 2 {
					for _, h := range buildChain(f, 2, 104000) {
						addBlockWithMinedSet(ctx, t, items, h)
						top = h
					}
				}
			}

			if failure == "re-mark" {
				store.fail = "MarkTransactionsOnLongestChain(true)"
			} else {
				client.failBestCall = 2
			}

			require.Error(t, ba.markSkippedForkTxs(ctx, false))
			require.NotZero(t, unminedSince(t, items, y), "precondition: Y was written off the longest chain")
			require.NotEmpty(t, ba.skippedForkRecheck)
			require.True(t, ba.skippedForkWorkOwed())

			store.fail, client.onBestCall, client.failBestCall = "", nil, 0
			ba.processNewBlockAnnouncement(ctx)

			requireBlockAssemblyTip(t, items, top)
			require.Empty(t, ba.skippedForkRecheck)
			require.Zero(t, unminedSince(t, items, y), "Y, mined in F on the best chain, is marked mined again")
		})
	}
}

// TestRestampStaleBranch_RemarksWhatTheBestChainTakes: the replay's restamp checks its write
// against the best chain read after it, as the mark does.
func TestRestampStaleBranch_RemarksWhatTheBestChainTakes(t *testing.T) {
	items, client, f, y := skippedForkSetup(t, true, true)
	ba := items.blockAssembler
	ctx := t.Context()

	best, _, err := items.blockchainClient.GetBestBlockHeader(ctx)
	require.NoError(t, err)

	header, meta, err := items.blockchainClient.GetBlockHeader(ctx, f.Hash())
	require.NoError(t, err)

	client.onBestCall = func(n int) {
		if n == 1 {
			for _, h := range buildChain(f, 2, 105000) {
				addBlockWithMinedSet(ctx, t, items, h)
			}
		}
	}

	require.NoError(t, ba.restampStaleBranch(ctx, []blockHeaderWithMeta{{header: header, meta: meta}}, best))
	require.Zero(t, unminedSince(t, items, y), "Y, mined in F on the best chain by then, stays mined")
}

// TestMarkSkippedForkTxs_ReadsNothingTwice: a fork block recorded as marked is not read again.
func TestMarkSkippedForkTxs_ReadsNothingTwice(t *testing.T) {
	items, client, f, _ := skippedForkSetup(t, true, true)
	ba := items.blockAssembler

	require.NoError(t, ba.markSkippedForkTxs(t.Context(), false))
	require.Contains(t, ba.skippedForkBlocksMarked, *f.Hash())

	client.blockHeaderCalls = 0
	ba.skippedForkMarkPending = true
	require.NoError(t, ba.markSkippedForkTxs(t.Context(), false))
	require.Zero(t, client.blockHeaderCalls, "F is not read again")
}

// TestMarkSkippedForkTxs_LeavesABlockWithoutSubtreesSet: a block block validation has not set
// subtrees for marked nothing mined, even when a subtree file for it exists.
func TestMarkSkippedForkTxs_LeavesABlockWithoutSubtreesSet(t *testing.T) {
	items, _, f, _ := skippedForkSetup(t, true, true)
	ba := items.blockAssembler
	ctx := t.Context()

	z := replayPoolTx(&chainhash.Hash{1}, 50)
	_, err := items.utxoStore.(*utxosql.Store).Create(ctx, z, 1)
	require.NoError(t, err)

	tree, err := subtree.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, tree.AddCoinbaseNode())
	require.NoError(t, tree.AddNode(*z.TxIDChainHash(), 1, uint64(len(z.Bytes()))))
	treeBytes, err := tree.Serialize()
	require.NoError(t, err)
	require.NoError(t, items.blobStore.Set(ctx, tree.RootHash()[:], fileformat.FileTypeSubtree, treeBytes))

	parent, _, err := items.blockchainClient.GetBlockHeader(ctx, f.HashPrevBlock)
	require.NoError(t, err)

	coinbase, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
	require.NoError(t, err)

	g := buildChain(parent, 1, 106000)[0]
	require.NoError(t, items.blockchainClient.AddBlock(ctx, &model.Block{Header: g, CoinbaseTx: coinbase, TransactionCount: 2, Subtrees: []*chainhash.Hash{tree.RootHash()}}, "", blockchainoptions.WithSubtreesSet(false), blockchainoptions.WithMinedSet(true)))

	_, gMeta, err := items.blockchainClient.GetBlockHeader(ctx, g.Hash())
	require.NoError(t, err)
	_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{z.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: gMeta.ID, BlockHeight: 2, OnLongestChain: true})
	require.NoError(t, err)

	require.NoError(t, ba.markSkippedForkTxs(ctx, false))
	require.Zero(t, unminedSince(t, items, z), "G is not read")
	require.NotContains(t, ba.skippedForkBlocksMarked, *g.Hash())
}

// TestMarkSkippedForkTxs_ReadErrors: a best-chain read that comes back empty is an error, not a
// panic, and the listing beats the liveness heartbeat.
func TestMarkSkippedForkTxs_ReadErrors(t *testing.T) {
	t.Run("empty best-chain read", func(t *testing.T) {
		items, client, _, _ := skippedForkSetup(t, true, true)

		client.emptyHeaders = true
		require.Error(t, items.blockAssembler.markSkippedForkTxs(t.Context(), false))
		require.True(t, items.blockAssembler.skippedForkMarkPending)
	})

	t.Run("listing beats", func(t *testing.T) {
		items, _, _, _ := skippedForkSetup(t, true, true)
		ba := items.blockAssembler

		best, bestMeta, err := items.blockchainClient.GetBestBlockHeader(t.Context())
		require.NoError(t, err)

		ba.heartbeat.Beat()
		ba.heartbeat.SetLastBeatForTest(time.Now().Add(-time.Hour))

		_, err = ba.skippedForkBlocks(t.Context(), best, bestMeta.Height, 0)
		require.NoError(t, err)
		require.Less(t, ba.heartbeat.Age(), time.Minute)
	})
}

// TestHandleResetRequests_RunsOwedWorkOncePerPass: a reset pass ends with the work a mark of
// skipped fork transactions owes, also with a replay position, and a mark that failed before the
// reset is not run, and counted, a second time in the same pass.
func TestHandleResetRequests_RunsOwedWorkOncePerPass(t *testing.T) {
	t.Run("with a replay position", func(t *testing.T) {
		items, client, _, y := skippedForkSetup(t, true, true)
		ba := items.blockAssembler
		ctx := t.Context()

		tip, _ := ba.CurrentBlock()
		ba.setBestTipPos(bestTipKeyOf(t, items, tip))
		ba.bestTipPosKnown.Store(true)
		ba.skippedForkMarkPending = true
		ba.skippedForkMarkRetryAt = time.Now().Add(time.Hour)

		answer := make(chan error, 1)
		client.headerIDsCalls = 0
		ba.handleResetRequests(ctx, resetRequest{ErrCh: answer})
		require.NoError(t, <-answer)
		require.NotZero(t, unminedSince(t, items, y), "the owed mark ran in the reset's pass")
		require.False(t, ba.skippedForkWorkOwed())
		require.Equal(t, 1, client.headerIDsCalls, "the mark ran before the reset, so the reset's one reload took Y in")
		require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()))
	})

	t.Run("mark fails before the reset", func(t *testing.T) {
		items, _, _, _ := skippedForkSetup(t, false, true)
		ba := items.blockAssembler
		ba.subtreeStore = &unreachableSubtreeStore{Store: items.blobStore}

		before := testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_unfinished"))

		answer := make(chan error, 1)
		ba.handleResetRequests(t.Context(), resetRequest{ErrCh: answer})
		require.NoError(t, <-answer, "an unfinished mark does not hold the reset")
		require.True(t, ba.skippedForkMarkPending)
		require.Equal(t, skippedForkMarkRetryBase, ba.skippedForkMarkWait, "one failure in the pass")
		require.Equal(t, before+1, testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_unfinished")))
	})

	t.Run("refused reset answers every request", func(t *testing.T) {
		items, client, _, _ := skippedForkSetup(t, true, true)
		ba := items.blockAssembler
		client.failMarkSave = true

		before := testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_record"))

		first, queued := make(chan error, 1), make(chan error, 1)
		ba.resetCh <- resetRequest{ErrCh: queued}
		client.headerIDsCalls = 0
		ba.handleResetRequests(t.Context(), resetRequest{ErrCh: first, FullReset: true})
		require.Error(t, <-first)
		require.Error(t, <-queued)
		require.Zero(t, client.headerIDsCalls, "neither the consistency scan nor the reset ran")
		require.Equal(t, before+1, testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_record")))
	})
}

// TestMarkSkippedForkTxs_RechecksAfterAPartialWrite: the stores write a mark off the longest chain
// in chunks and may fail after writing some, so a failed write is checked against the best chain
// again, as a failed check after a full write is. Here D, extending the best tip, mines Y between
// the selection and the write, the write marks Y unmined, the write or the check after it fails,
// and block assembly then moves onto D by a plain move forward. Y is in the pool, so no reload is
// owed: the load of the unmined transactions a reload runs would mark Y mined as well. The next
// run reads F again, but Y, mined on the best chain by then, is no longer among F's transactions
// it marks, so only the recheck marks Y mined again.
func TestMarkSkippedForkTxs_RechecksAfterAPartialWrite(t *testing.T) {
	for _, failure := range []string{"write fails part way", "re-mark fails"} {
		t.Run(failure, func(t *testing.T) {
			items, client, _, y := skippedForkSetup(t, true, true)
			ba := items.blockAssembler
			ctx := t.Context()

			ba.subtreeProcessor.AddBatch([]subtree.Node{{Hash: *y.TxIDChainHash(), Fee: 1, SizeInBytes: uint64(len(y.Bytes()))}}, []*subtree.TxInpoints{{}})
			require.Eventually(t, func() bool { return ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()) }, 5*time.Second, 10*time.Millisecond, "Y is in block assembly")

			best, _, err := items.blockchainClient.GetBestBlockHeader(ctx)
			require.NoError(t, err)

			d := buildChain(best, 1, 107000)[0]

			store := &partialWriteUtxoStore{Store: items.utxoStore, failRemark: failure == "re-mark fails", beforeWrite: func() {
				addBlockWithMinedSet(ctx, t, items, d)
				_, dMeta, err := items.blockchainClient.GetBlockHeader(ctx, d.Hash())
				require.NoError(t, err)
				_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{y.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: dMeta.ID, BlockHeight: dMeta.Height, OnLongestChain: true})
				require.NoError(t, err)
			}}
			ba.utxoStore = store

			require.Error(t, ba.markSkippedForkTxs(ctx, false))
			require.NotZero(t, unminedSince(t, items, y), "precondition: the write marked Y, mined in D, unmined")
			require.False(t, ba.skippedForkReloadPending, "precondition: Y is in the pool, so no reload is owed")
			require.Len(t, ba.skippedForkRecheck, 1, "Y is left to be checked again")

			store.beforeWrite, store.failRemark = nil, false
			ba.blockchainClient = client
			client.headerIDsCalls = 0
			ba.processNewBlockAnnouncement(ctx)

			requireBlockAssemblyTip(t, items, d)
			require.Zero(t, client.headerIDsCalls, "no reload ran")
			require.Zero(t, unminedSince(t, items, y), "Y, mined in D on the best chain, is marked mined again")
			require.False(t, ba.skippedForkWorkOwed())
		})
	}
}

// partialWriteUtxoStore writes the first false mark it is asked for, after running beforeWrite,
// and then reports an error, as a store that writes in chunks does when a later chunk fails.
// With failRemark the write succeeds and the mark as on the longest chain after it fails.
type partialWriteUtxoStore struct {
	utxo.Store
	beforeWrite func()
	failRemark  bool
	// succeed makes the write after beforeWrite succeed.
	succeed bool
}

func (s *partialWriteUtxoStore) MarkTransactionsOnLongestChain(ctx context.Context, hashes []chainhash.Hash, onLongestChain bool) error {
	if onLongestChain && s.failRemark {
		return errors.NewStorageError("re-mark failed")
	}

	if onLongestChain || s.beforeWrite == nil {
		return s.Store.MarkTransactionsOnLongestChain(ctx, hashes, onLongestChain)
	}

	s.beforeWrite()

	if err := s.Store.MarkTransactionsOnLongestChain(ctx, hashes, false); err != nil {
		return err
	}

	if s.failRemark || s.succeed {
		return nil
	}

	return errors.NewStorageError("a later chunk failed")
}

// TestHandleResetRequests_MarksABlockThatWasBestBeforeTheReset: without a replay position the
// mark runs before the reset, and the reset reads the best tip again. A block that was the best
// tip in between, here B2, which C3 overtook before the reset read the best tip, is marked by the
// run that ends the pass.
func TestHandleResetRequests_MarksABlockThatWasBestBeforeTheReset(t *testing.T) {
	items, client, _, _ := skippedForkSetup(t, true, true)
	ba := items.blockAssembler
	ctx := t.Context()

	best, _, err := items.blockchainClient.GetBestBlockHeader(ctx)
	require.NoError(t, err)

	z := replayPoolTx(&chainhash.Hash{2}, 40)
	_, err = items.utxoStore.(*utxosql.Store).Create(ctx, z, 1)
	require.NoError(t, err)

	tree, err := subtree.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, tree.AddCoinbaseNode())
	require.NoError(t, tree.AddNode(*z.TxIDChainHash(), 1, uint64(len(z.Bytes()))))
	treeBytes, err := tree.Serialize()
	require.NoError(t, err)
	require.NoError(t, items.blobStore.Set(ctx, tree.RootHash()[:], fileformat.FileTypeSubtree, treeBytes))

	coinbase, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
	require.NoError(t, err)

	b2 := buildChain(best, 1, 108000)[0]
	c3 := buildChain(best, 2, 109000)

	// When the mark before the reset records that it finished, B2 becomes the best tip and block
	// validation marks Z mined in it; then C3 overtakes B2.
	client.onSave = func(value byte) {
		if value != 0 {
			return
		}

		client.onSave = nil

		require.NoError(t, items.blockchainClient.AddBlock(ctx, &model.Block{Header: b2, CoinbaseTx: coinbase, TransactionCount: 2, Subtrees: []*chainhash.Hash{tree.RootHash()}}, "", blockchainoptions.WithSubtreesSet(true), blockchainoptions.WithMinedSet(true)))
		_, b2Meta, err := items.blockchainClient.GetBlockHeader(ctx, b2.Hash())
		require.NoError(t, err)
		_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{z.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: b2Meta.ID, BlockHeight: b2Meta.Height, OnLongestChain: true})
		require.NoError(t, err)

		for _, h := range c3 {
			addBlockWithMinedSet(ctx, t, items, h)
		}
	}

	answer := make(chan error, 1)
	ba.handleResetRequests(ctx, resetRequest{ErrCh: answer})
	require.NoError(t, <-answer)
	require.Nil(t, client.onSave, "precondition: the mark before the reset finished")
	requireBlockAssemblyTip(t, items, c3[1])
	require.NotZero(t, unminedSince(t, items, z), "Z, mined only in B2, is marked not on the longest chain")
	require.False(t, ba.skippedForkWorkOwed())
}

// TestFollowBestHeader_CountsOneFailurePerPass: a refused record and a failing mark in the same
// pass advance the back-off once.
func TestFollowBestHeader_CountsOneFailurePerPass(t *testing.T) {
	initPrometheusMetrics()
	ctx := t.Context()

	items := setupBlockAssemblyTest(t, withCoinbaseMaturity(testCoinbaseMaturity))
	genesis := genesisHeader(t, items)

	a1 := buildChain(genesis, 1, 110500)[0]
	addChain(t, items, []*model.BlockHeader{a1})
	items.blockAssembler.setBestBlockHeader(a1, 1)
	addChain(t, items, buildChain(a1, 2, 111500))

	// The pass's own best read is the first; the mark's would be the second.
	client := &noBestTipOrderClient{ClientI: items.blockchainClient, failMarkSave: true, failBestCall: 2}
	items.blockAssembler.blockchainClient = client
	items.blockAssembler.processNewBlockAnnouncement(ctx)

	requireBlockAssemblyTip(t, items, a1)
	require.Equal(t, skippedForkMarkRetryBase, items.blockAssembler.skippedForkMarkWait)
}

// TestMarkSkippedForkTxs_RecheckFailureKeepsItPending: a recheck that fails again leaves the run
// pending, keeps the transactions to check, reads no fork block and backs off.
func TestMarkSkippedForkTxs_RecheckFailureKeepsItPending(t *testing.T) {
	items, client, f, y := skippedForkSetup(t, true, true)
	ba := items.blockAssembler

	ba.skippedForkRecheck = map[chainhash.Hash]struct{}{*y.TxIDChainHash(): {}}
	client.failBestCall = 2

	require.Error(t, ba.markSkippedForkTxs(t.Context(), false))
	require.True(t, ba.skippedForkMarkPending)
	require.Equal(t, map[chainhash.Hash]struct{}{*y.TxIDChainHash(): {}}, ba.skippedForkRecheck)
	require.NotContains(t, ba.skippedForkBlocksMarked, *f.Hash())
	require.Equal(t, skippedForkMarkRetryBase, ba.skippedForkMarkWait)
}

// TestRunOwedSkippedForkWork_RunsARecheckAlone: transactions the replay's restamp wrote off the
// longest chain without finishing their check are owed work on their own.
func TestRunOwedSkippedForkWork_RunsARecheckAlone(t *testing.T) {
	items, client, _, y := skippedForkSetup(t, true, true)
	ba := items.blockAssembler

	ba.utxoStore = &failingUtxoStore{Store: items.utxoStore, fail: "MarkTransactionsOnLongestChain"}
	_, err := ba.markOffLongestChain(t.Context(), []chainhash.Hash{*y.TxIDChainHash()})
	require.Error(t, err)
	_, err = ba.markOffLongestChain(t.Context(), []chainhash.Hash{*y.TxIDChainHash()})
	require.Error(t, err)
	require.Len(t, ba.skippedForkRecheck, 1, "a transaction is held once, however often its write fails")

	ba.utxoStore = items.utxoStore
	require.False(t, ba.skippedForkMarkPending)
	require.False(t, ba.skippedForkReloadPending)

	listed := false
	client.afterList = func() { listed = true }

	// An earlier failure left a back-off, which a recheck that finishes clears.
	ba.noteSkippedForkMarkFailure(time.Now())

	ba.runOwedSkippedForkWork(t.Context())
	require.Empty(t, ba.skippedForkRecheck, "the recheck ran")
	require.False(t, listed, "no mark is owed, so no fork block is listed")
	require.Zero(t, ba.skippedForkMarkWait, "nothing is backed off")

	// A recheck that fails is the pass's one attempt, counted and backed off.
	ba.settings.BlockAssembly.ReconcileInterval = 0
	ba.skippedForkRecheck = map[chainhash.Hash]struct{}{*y.TxIDChainHash(): {}}
	ba.skippedForkMarkRan = false
	before := testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_unfinished"))
	client.bestCalls, client.failBestCall = 0, 1

	ba.runOwedSkippedForkWork(t.Context())
	require.Len(t, ba.skippedForkRecheck, 1, "the recheck stays owed")
	require.Equal(t, before+1, testutil.ToFloat64(prometheusBlockAssemblyProcessingStuck.WithLabelValues("skipped_fork_mark_unfinished")))
	require.Equal(t, skippedForkMarkRetryBase, ba.skippedForkMarkWait)
	require.False(t, ba.reconcileDue(time.Now()), "the idle wake waits for the back-off")
}

// TestMarkSkippedForkTxs_BestChainReads: the best-chain read stays within the header request
// limit, and a page whose headers and metadata disagree is an error.
func TestMarkSkippedForkTxs_BestChainReads(t *testing.T) {
	t.Run("one header per read", func(t *testing.T) {
		items, client, _, y := skippedForkSetup(t, true, true, func(s *settings.Settings) {
			s.BlockChain.MaxBlockHeadersPerRequest = 1
		})

		client.maxHeadersAll = 1
		require.NoError(t, items.blockAssembler.markSkippedForkTxs(t.Context(), false))
		require.NotZero(t, unminedSince(t, items, y))
	})

	t.Run("headers without their metadata", func(t *testing.T) {
		items, client, _, _ := skippedForkSetup(t, true, true)

		best, _, err := items.blockchainClient.GetBestBlockHeader(t.Context())
		require.NoError(t, err)

		// The first page, read from the best tip, is the one refused.
		client.mismatchMetas = true
		require.ErrorContains(t, items.blockAssembler.markSkippedForkTxs(t.Context(), false), "metas from "+best.Hash().String())
	})

	t.Run("each fork block beats", func(t *testing.T) {
		items, client, _, _ := skippedForkSetup(t, true, true)
		ba := items.blockAssembler

		ba.heartbeat.Beat()

		client.afterList = func() {
			ba.heartbeat.SetLastBeatForTest(time.Now().Add(-time.Hour))
		}

		require.NoError(t, ba.markSkippedForkTxs(t.Context(), false))
		require.Less(t, ba.heartbeat.Age(), time.Minute, "the mark beat after the listing")
	})

	t.Run("a fork block block validation has not finished beats", func(t *testing.T) {
		items, client, f, _ := skippedForkSetup(t, true, false)
		ba := items.blockAssembler
		ctx := t.Context()

		coinbase, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
		require.NoError(t, err)

		parent, _, err := items.blockchainClient.GetBlockHeader(ctx, f.HashPrevBlock)
		require.NoError(t, err)

		g := buildChain(parent, 1, 103000)[0]
		require.NoError(t, items.blockchainClient.AddBlock(ctx, &model.Block{Header: g, CoinbaseTx: coinbase, TransactionCount: 1}, "", blockchainoptions.WithSubtreesSet(true), blockchainoptions.WithMinedSet(false)))

		// Of F and G, both only asked whether block validation finished them, the second is
		// asked after the first made the heartbeat old.
		ba.heartbeat.Beat()

		client.onIsMined = func() {
			client.onIsMined = nil
			ba.heartbeat.SetLastBeatForTest(time.Now().Add(-time.Hour))
		}

		var unprocessed *skippedForkUnprocessedError
		require.ErrorAs(t, ba.markSkippedForkTxs(ctx, false), &unprocessed)
		require.Equal(t, 2, unprocessed.count)
		require.Less(t, ba.heartbeat.Age(), time.Minute, "the mark beat for the second block")
	})
}

// TestRunOwedSkippedForkWork_RunsARecheckOffTheTip: a recheck alone does not wait for block
// assembly to reach the best tip, so it does not keep the idle wake due while block assembly is
// off it. An owed mark or reload does wait, and keeps the wake due to carry block assembly there.
func TestRunOwedSkippedForkWork_RunsARecheckOffTheTip(t *testing.T) {
	items, _, _, y := skippedForkSetup(t, true, true)
	ba := items.blockAssembler
	ba.settings.BlockAssembly.ReconcileInterval = 0
	ctx := t.Context()

	best, _, err := items.blockchainClient.GetBestBlockHeader(ctx)
	require.NoError(t, err)

	parent, parentMeta, err := items.blockchainClient.GetBlockHeader(ctx, best.HashPrevBlock)
	require.NoError(t, err)

	ba.setBestBlockHeader(parent, parentMeta.Height)
	ba.skippedForkRecheck = map[chainhash.Hash]struct{}{*y.TxIDChainHash(): {}}

	ba.runOwedSkippedForkWork(ctx)
	require.Empty(t, ba.skippedForkRecheck, "the recheck ran off the tip")
	require.False(t, ba.reconcileDue(time.Now()), "nothing is owed, so the idle wake is not due")
}

// stampingStore reads its store and adds markOwed to one record.
type stampingStore struct {
	utxo.Store
	stamped chainhash.Hash
}

func (s *stampingStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, requested ...fields.FieldName) error {
	if err := s.Store.BatchDecorate(ctx, items, requested...); err != nil {
		return err
	}

	for _, it := range items {
		if it.Hash == s.stamped && it.Err == nil && slices.Contains(requested, fields.MarkOwed) {
			if it.Data == nil {
				it.Data = &meta.Data{}
			}

			it.Data.MarkOwed = true
		}
	}

	return nil
}

// heldTxReorgSetup builds the case a missing fork subtree leaves to the pool. Block assembly is
// on A2 and holds Y. F2, a sibling of A2 whose subtree files are gone, was the best tip for a
// moment and block validation marked Y mined in it; C2 and C3 overtook it before block assembly
// looked. Following the best header is a reorg from A2 to C3 over a moved-back block, A2, whose
// transactions do not include Y, so the reorg's mark leaves Y marked mined. F2 is returned with
// the block assembler's client, which does not serve the best-tip order.
func heldTxReorgSetup(t *testing.T, opts ...func(*settings.Settings)) (*baTestItems, *noBestTipOrderClient, *model.BlockHeader, *model.BlockHeader, *bt.Tx) {
	t.Helper()
	initPrometheusMetrics()
	ctx := t.Context()

	items := setupBlockAssemblyTest(t, append([]func(*settings.Settings){withCoinbaseMaturity(testCoinbaseMaturity)}, opts...)...)
	ba := items.blockAssembler
	ba.subtreeProcessor.Stop(context.Background())
	stp, err := subtreeprocessor.NewSubtreeProcessor(ctx, ulogger.TestLogger{}, ba.settings, items.blobStore, items.blockchainClient, items.utxoStore, items.newSubtreeChan)
	require.NoError(t, err)
	ba.subtreeProcessor = stp
	stp.Start(ctx)

	genesis := genesisHeader(t, items)
	a1 := buildChain(genesis, 1, 130000)[0]
	addBlockWithMinedSet(ctx, t, items, a1)
	a2 := buildChain(a1, 1, 131000)[0]
	addBlockWithMinedSet(ctx, t, items, a2)

	ba.setBestBlockHeader(a2, 2)
	stp.InitCurrentBlockHeader(a2)

	funding := replayPoolTx(&chainhash.Hash{}, 100)
	y := replayPoolTx(funding.TxIDChainHash(), 97)
	for _, tx := range []*bt.Tx{funding, y} {
		_, err = items.utxoStore.(*utxosql.Store).Create(ctx, tx, 1)
		require.NoError(t, err)
	}

	_, genMeta, err := items.blockchainClient.GetBlockHeader(ctx, genesis.Hash())
	require.NoError(t, err)
	_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{funding.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: genMeta.ID, BlockHeight: 0, OnLongestChain: true})
	require.NoError(t, err)

	stp.AddBatch([]subtree.Node{{Hash: *y.TxIDChainHash(), Fee: 1, SizeInBytes: uint64(len(y.Bytes()))}}, []*subtree.TxInpoints{{}})
	require.Eventually(t, func() bool { return stp.GetCurrentTxMap().Exists(*y.TxIDChainHash()) }, 5*time.Second, 10*time.Millisecond, "Y is in block assembly")

	// F2's subtree is in neither the subtree store's subtree file nor its file still to be
	// checked.
	coinbase, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
	require.NoError(t, err)
	gone := chainhash.HashH([]byte("F2's subtree"))
	f2 := buildChain(a1, 1, 132000)[0]
	require.NoError(t, items.blockchainClient.AddBlock(ctx, &model.Block{Header: f2, CoinbaseTx: coinbase, TransactionCount: 2, Subtrees: []*chainhash.Hash{&gone}}, "", blockchainoptions.WithSubtreesSet(true), blockchainoptions.WithMinedSet(true)))

	_, f2Meta, err := items.blockchainClient.GetBlockHeader(ctx, f2.Hash())
	require.NoError(t, err)
	_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{y.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: f2Meta.ID, BlockHeight: 2, OnLongestChain: true})
	require.NoError(t, err)

	c := buildChain(a1, 2, 133000)
	for _, h := range c {
		addBlockWithMinedSet(ctx, t, items, h)
	}

	best, _, err := items.blockchainClient.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	require.Equal(t, c[1].Hash().String(), best.Hash().String(), "precondition: C3 is the best tip")

	for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeToCheck} {
		exists, err := items.blobStore.Exists(ctx, gone[:], fileType)
		require.NoError(t, err)
		require.False(t, exists, "precondition: F2's subtree is gone")
	}

	meta, err := items.utxoStore.Get(ctx, y.TxIDChainHash(), fields.BlockIDs, fields.UnminedSince)
	require.NoError(t, err)
	require.Equal(t, []uint32{f2Meta.ID}, meta.BlockIDs, "precondition: only F2 mined Y")
	require.Zero(t, meta.UnminedSince, "precondition: Y is marked mined")

	client := &noBestTipOrderClient{ClientI: items.blockchainClient}
	ba.blockchainClient = client

	return items, client, f2, c[1], y
}

// TestFollowBestHeader_MissingForkSubtreePreservesHeldTxAfterReorg: a fork block whose subtree
// is gone cannot say which transactions it mined, but block assembly still holds the ones it
// had. Following the best header reorgs from A2 to C3; the mark that follows gives F2 up and
// marks Y, which block assembly holds, off the longest chain, so a restart loads it again.
func TestFollowBestHeader_MissingForkSubtreePreservesHeldTxAfterReorg(t *testing.T) {
	items, _, f2, c3, y := heldTxReorgSetup(t)
	ba := items.blockAssembler
	ctx := t.Context()

	reorgs := testutil.ToFloat64(prometheusBlockAssemblerReorg)

	ba.processNewBlockAnnouncement(ctx)

	requireBlockAssemblyTip(t, items, c3)
	require.Equal(t, reorgs+1, testutil.ToFloat64(prometheusBlockAssemblerReorg), "precondition: block assembly reorged from A2 to C3")
	require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "Y is still held")
	require.NotZero(t, unminedSince(t, items, y), "Y, which no block of the best chain holds, is marked unmined")
	require.Contains(t, ba.skippedForkBlocksMarked, *f2.Hash(), "F2 is given up once Y is repaired")
	require.False(t, ba.skippedForkWorkOwed())
	require.Empty(t, ba.skippedForkHeldRepair, "nothing is left to repair")

	record, err := items.blockchainClient.GetState(ctx, SkippedForkMarkStateKey)
	require.NoError(t, err)
	require.Equal(t, []byte{0}, record, "the record says the mark finished")

	ba.subtreeProcessor.Stop(context.Background())

	restarted, err := startBlockAssembler(t, items, ba.settings, nil)
	require.NoError(t, err)
	t.Cleanup(func() { restarted.subtreeProcessor.Stop(context.Background()) })

	require.True(t, restarted.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the restarted pool holds Y")
}

// TestMarkSkippedForkTxs_HeldRepairOfAGoneForkBlock covers the repair of the transactions block
// assembly holds that a fork block whose subtree is gone mined.
func TestMarkSkippedForkTxs_HeldRepairOfAGoneForkBlock(t *testing.T) {
	// W, which C3 on the best chain mined as well, stays mined.
	t.Run("a tx the best chain mined too", func(t *testing.T) {
		items, _, f2, c3, y := heldTxReorgSetup(t)
		ba := items.blockAssembler
		ctx := t.Context()

		w := replayPoolTx(y.TxIDChainHash(), 90)
		_, err := items.utxoStore.(*utxosql.Store).Create(ctx, w, 1)
		require.NoError(t, err)

		_, f2Meta, err := items.blockchainClient.GetBlockHeader(ctx, f2.Hash())
		require.NoError(t, err)
		_, c3Meta, err := items.blockchainClient.GetBlockHeader(ctx, c3.Hash())
		require.NoError(t, err)
		for _, id := range []uint32{f2Meta.ID, c3Meta.ID} {
			_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{w.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: id, BlockHeight: 2, OnLongestChain: true})
			require.NoError(t, err)
		}

		ba.subtreeProcessor.AddBatch([]subtree.Node{{Hash: *w.TxIDChainHash(), Fee: 1, SizeInBytes: uint64(len(w.Bytes()))}}, []*subtree.TxInpoints{{}})
		require.Eventually(t, func() bool { return ba.subtreeProcessor.GetCurrentTxMap().Exists(*w.TxIDChainHash()) }, 5*time.Second, 10*time.Millisecond)

		ba.processNewBlockAnnouncement(ctx)

		requireBlockAssemblyTip(t, items, c3)
		require.NotZero(t, unminedSince(t, items, y))
		require.Zero(t, unminedSince(t, items, w), "W, mined on the best chain, stays mined")
	})

	// D, extending C3, mines Y between the repair's selection and its write; the check after
	// the write marks Y mined again.
	t.Run("the best tip moves during the repair", func(t *testing.T) {
		items, client, _, c3, y := heldTxReorgSetup(t)
		ba := items.blockAssembler
		ctx := t.Context()

		d := buildChain(c3, 1, 134000)[0]
		ba.utxoStore = &partialWriteUtxoStore{Store: items.utxoStore, failRemark: true, beforeWrite: func() {
			addBlockWithMinedSet(ctx, t, items, d)
			_, dMeta, err := items.blockchainClient.GetBlockHeader(ctx, d.Hash())
			require.NoError(t, err)
			_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{y.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: dMeta.ID, BlockHeight: dMeta.Height, OnLongestChain: true})
			require.NoError(t, err)
		}}

		ba.processNewBlockAnnouncement(ctx)
		require.True(t, ba.skippedForkWorkOwed(), "the check after the write failed")

		ba.utxoStore = items.utxoStore
		ba.blockchainClient = client
		ba.processNewBlockAnnouncement(ctx)

		requireBlockAssemblyTip(t, items, d)
		require.Zero(t, unminedSince(t, items, y), "Y, mined in D on the best chain, is mined")
		require.False(t, ba.skippedForkWorkOwed())
	})

	// V, which only an invalid fork block mined, is not a transaction of F2 and is left alone.
	t.Run("a tx only another fork block mined", func(t *testing.T) {
		items, _, _, c3, y := heldTxReorgSetup(t)
		ba := items.blockAssembler
		ctx := t.Context()

		v := replayPoolTx(y.TxIDChainHash(), 80)
		_, err := items.utxoStore.(*utxosql.Store).Create(ctx, v, 1)
		require.NoError(t, err)

		a1, _, err := items.blockchainClient.GetBlockHeader(ctx, c3.HashPrevBlock)
		require.NoError(t, err)
		a1, _, err = items.blockchainClient.GetBlockHeader(ctx, a1.HashPrevBlock)
		require.NoError(t, err)

		coinbase, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
		require.NoError(t, err)
		x := buildChain(a1, 1, 135000)[0]
		require.NoError(t, items.blockchainClient.AddBlock(ctx, &model.Block{Header: x, CoinbaseTx: coinbase, TransactionCount: 1, Subtrees: []*chainhash.Hash{}}, "", blockchainoptions.WithInvalid(true), blockchainoptions.WithMinedSet(true)))

		_, xMeta, err := items.blockchainClient.GetBlockHeader(ctx, x.Hash())
		require.NoError(t, err)
		_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{v.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: xMeta.ID, BlockHeight: 2, OnLongestChain: true})
		require.NoError(t, err)

		ba.subtreeProcessor.AddBatch([]subtree.Node{{Hash: *v.TxIDChainHash(), Fee: 1, SizeInBytes: uint64(len(v.Bytes()))}}, []*subtree.TxInpoints{{}})
		require.Eventually(t, func() bool { return ba.subtreeProcessor.GetCurrentTxMap().Exists(*v.TxIDChainHash()) }, 5*time.Second, 10*time.Millisecond)

		ba.processNewBlockAnnouncement(ctx)

		requireBlockAssemblyTip(t, items, c3)
		require.NotZero(t, unminedSince(t, items, y))
		require.Zero(t, unminedSince(t, items, v), "V is no transaction of a fork block whose subtree is gone")
	})

	// At lanes Z, held and stamped, cannot be judged, and its recheck record cannot be written. Y is
	// still repaired, and Z stays on the recheck for the next tip write.
	t.Run("at lanes the recheck record of an undecided held tx is refused", func(t *testing.T) {
		items, client, f2, c3, y := heldTxReorgSetup(t, withLaneMigration(settings.LaneMigrationLanes))
		ba := items.blockAssembler
		ctx := t.Context()

		z := replayPoolTx(y.TxIDChainHash(), 70)
		_, err := items.utxoStore.(*utxosql.Store).Create(ctx, z, 1)
		require.NoError(t, err)

		ba.subtreeProcessor.AddBatch([]subtree.Node{{Hash: *z.TxIDChainHash(), Fee: 1, SizeInBytes: uint64(len(z.Bytes()))}}, []*subtree.TxInpoints{{}})
		require.Eventually(t, func() bool { return ba.subtreeProcessor.GetCurrentTxMap().Exists(*z.TxIDChainHash()) }, 5*time.Second, 10*time.Millisecond)

		ba.utxoStore = &stampingStore{Store: items.utxoStore, stamped: *z.TxIDChainHash()}
		ba.blockchainClient = &countingStateClient{ClientI: client, failRecheck: true}
		ba.skippedForkBlocksMarked = map[chainhash.Hash]uint32{}

		_, f2Meta, err := items.blockchainClient.GetBlockHeader(ctx, f2.Hash())
		require.NoError(t, err)

		require.NoError(t, ba.repairHeldTxsOfGoneBlocks(ctx, []blockHeaderWithMeta{{header: f2, meta: f2Meta}}, c3))
		require.NotZero(t, unminedSince(t, items, y), "Y is repaired although Z's record cannot be written")
		require.Contains(t, ba.skippedForkRecheck, *z.TxIDChainHash())
	})

	// A read of the pool cut short is not an empty pool.
	t.Run("the pool read is cancelled", func(t *testing.T) {
		items, _, f2, c3, _ := heldTxReorgSetup(t)
		ba := items.blockAssembler

		_, f2Meta, err := items.blockchainClient.GetBlockHeader(t.Context(), f2.Hash())
		require.NoError(t, err)

		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		require.Error(t, ba.repairHeldTxsOfGoneBlocks(ctx, []blockHeaderWithMeta{{header: f2, meta: f2Meta}}, c3))
	})

	// The pending byte is recorded and the reorg from A2 to C3 completes, but every write of the
	// record that lists Y fails. Y is written anyway, so once written nothing is left to record,
	// and a restart loads it.
	t.Run("the record of the held txs is refused", func(t *testing.T) {
		items, client, f2, c3, y := heldTxReorgSetup(t)
		ba := items.blockAssembler
		ctx := t.Context()

		client.failListSave = true
		ba.processNewBlockAnnouncement(ctx)

		requireBlockAssemblyTip(t, items, c3)
		require.NotZero(t, unminedSince(t, items, y), "Y is written without its record")
		require.Contains(t, ba.skippedForkBlocksMarked, *f2.Hash(), "and F2 given up")
		require.Empty(t, ba.skippedForkHeldRepair)
		require.False(t, ba.skippedForkWorkOwed())

		ba.subtreeProcessor.Stop(context.Background())

		restarted, err := startBlockAssembler(t, items, ba.settings, nil)
		require.NoError(t, err)
		t.Cleanup(func() { restarted.subtreeProcessor.Stop(context.Background()) })

		require.True(t, restarted.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the restarted pool holds Y")
	})

	// The record lists Y before its write starts, so a restart during the write repairs Y.
	t.Run("the record of the held txs comes before their write", func(t *testing.T) {
		items, _, _, _, y := heldTxReorgSetup(t)
		ba := items.blockAssembler
		ctx := t.Context()

		var atWrite []byte

		ba.utxoStore = &partialWriteUtxoStore{Store: items.utxoStore, succeed: true, beforeWrite: func() {
			if atWrite == nil {
				var err error
				atWrite, err = items.blockchainClient.GetState(ctx, SkippedForkMarkStateKey)
				require.NoError(t, err)
			}
		}}
		ba.processNewBlockAnnouncement(ctx)

		require.Equal(t, append([]byte{1}, y.TxIDChainHash()[:]...), atWrite, "the record lists Y when its write starts")
		require.NotZero(t, unminedSince(t, items, y))
	})

	// The write fails too: Y stays in memory, F2 is not given up, and the next run writes Y.
	t.Run("the record and the write of the held txs fail", func(t *testing.T) {
		items, client, f2, c3, y := heldTxReorgSetup(t)
		ba := items.blockAssembler
		ctx := t.Context()

		client.failListSave = true
		ba.utxoStore = &failingUtxoStore{Store: items.utxoStore, fail: "MarkTransactionsOnLongestChain"}
		ba.processNewBlockAnnouncement(ctx)

		require.Zero(t, unminedSince(t, items, y), "precondition: the write failed")
		require.Equal(t, []chainhash.Hash{*y.TxIDChainHash()}, ba.skippedForkHeldRepair, "Y is kept for the next run")
		require.NotContains(t, ba.skippedForkBlocksMarked, *f2.Hash())
		require.True(t, ba.skippedForkMarkPending)

		ba.utxoStore = items.utxoStore
		ba.skippedForkMarkRetryAt = time.Time{}
		ba.processNewBlockAnnouncement(ctx)

		requireBlockAssemblyTip(t, items, c3)
		require.NotZero(t, unminedSince(t, items, y), "the next run writes Y")
		require.Contains(t, ba.skippedForkBlocksMarked, *f2.Hash())
		require.False(t, ba.skippedForkWorkOwed())
	})

	// Z, which F2 mined but not on the longest chain, is unmined already and not written again;
	// nor is it when a restart applies a recorded list.
	t.Run("an unmined tx is not written again", func(t *testing.T) {
		items, _, f2, c3, y := heldTxReorgSetup(t)
		ba := items.blockAssembler
		ctx := t.Context()

		z := replayPoolTx(y.TxIDChainHash(), 70)
		_, err := items.utxoStore.(*utxosql.Store).Create(ctx, z, 1)
		require.NoError(t, err)

		_, f2Meta, err := items.blockchainClient.GetBlockHeader(ctx, f2.Hash())
		require.NoError(t, err)
		_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{z.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: f2Meta.ID, BlockHeight: 2, OnLongestChain: false})
		require.NoError(t, err)
		require.NotZero(t, unminedSince(t, items, z), "precondition: Z is unmined")

		ba.subtreeProcessor.AddBatch([]subtree.Node{{Hash: *z.TxIDChainHash(), Fee: 1, SizeInBytes: uint64(len(z.Bytes()))}}, []*subtree.TxInpoints{{}})
		require.Eventually(t, func() bool { return ba.subtreeProcessor.GetCurrentTxMap().Exists(*z.TxIDChainHash()) }, 5*time.Second, 10*time.Millisecond)

		// The record carries only Y.
		ba.utxoStore = &failingUtxoStore{Store: items.utxoStore, fail: "MarkTransactionsOnLongestChain"}
		ba.processNewBlockAnnouncement(ctx)

		record, err := items.blockchainClient.GetState(ctx, SkippedForkMarkStateKey)
		require.NoError(t, err)
		require.Equal(t, append([]byte{1}, y.TxIDChainHash()[:]...), record, "only Y is recorded")

		store := &recordingUtxoStore{Store: items.utxoStore}
		ba.utxoStore = store
		ba.skippedForkMarkRetryAt = time.Time{}
		ba.processNewBlockAnnouncement(ctx)

		requireBlockAssemblyTip(t, items, c3)
		require.Equal(t, [][]chainhash.Hash{{*y.TxIDChainHash()}}, store.markedOff, "only Y is written")

		// The list a restart reads.
		require.NoError(t, items.utxoStore.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*y.TxIDChainHash()}, true))
		store.markedOff, store.reads = nil, nil
		ba.skippedForkHeldRepair = []chainhash.Hash{*y.TxIDChainHash(), *z.TxIDChainHash()}

		_, err = ba.applyHeldRepair(ctx, c3)
		require.NoError(t, err)
		require.Equal(t, [][]chainhash.Hash{{*y.TxIDChainHash()}}, store.markedOff, "only Y is written")
		require.NotEmpty(t, store.askedFor(fields.UnminedSince), "below lanes unmined_since is read")
		require.Empty(t, store.askedFor(fields.Creating), "and creating is not")
	})

	// A step of the run that fails before the fork blocks are read does not keep Y from being
	// repaired first: a restart before the next run finds Y unmined. Here an owed recheck fails.
	for _, stale := range []bool{false, true} {
		t.Run(map[bool]string{false: "an earlier failure in the run", true: "an earlier failure behind a stale header cache"}[stale], func(t *testing.T) {
			items, client, f2, _, y := heldTxReorgSetup(t)
			ba := items.blockAssembler
			ctx := t.Context()

			// The header reads say mined_set is not set, so F2 is asked whether it is finished.
			client.staleMinedSet = stale

			ba.skippedForkRecheck = map[chainhash.Hash]struct{}{chainhash.HashH([]byte("owed recheck")): {}}
			client.onBestCall = func(n int) {
				if calledFrom("recheckSkippedForkMarks") {
					client.failBestCall = n
				}
			}

			ba.processNewBlockAnnouncement(ctx)
			require.True(t, ba.skippedForkMarkPending, "precondition: the run did not finish")
			require.NotZero(t, unminedSince(t, items, y), "Y is repaired before the step that fails")
			require.Contains(t, ba.skippedForkBlocksMarked, *f2.Hash(), "and F2 given up")

			ba.subtreeProcessor.Stop(context.Background())

			restarted, err := startBlockAssembler(t, items, ba.settings, nil)
			require.NoError(t, err)
			t.Cleanup(func() { restarted.subtreeProcessor.Stop(context.Background()) })

			require.True(t, restarted.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the restarted pool holds Y")
		})
	}

	// D, extending C3, mines Y between the repair's selection and its write, and the check after
	// the write marks it mined again: F2 is checked again on a later run.
	t.Run("a held tx joins the best chain during the repair", func(t *testing.T) {
		items, _, f2, c3, y := heldTxReorgSetup(t)
		ba := items.blockAssembler
		ctx := t.Context()

		d := buildChain(c3, 1, 136000)[0]
		ba.utxoStore = &partialWriteUtxoStore{Store: items.utxoStore, succeed: true, beforeWrite: func() {
			addBlockWithMinedSet(ctx, t, items, d)
			_, dMeta, err := items.blockchainClient.GetBlockHeader(ctx, d.Hash())
			require.NoError(t, err)
			_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{y.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: dMeta.ID, BlockHeight: dMeta.Height, OnLongestChain: true})
			require.NoError(t, err)
		}}

		ba.processNewBlockAnnouncement(ctx)

		require.Zero(t, unminedSince(t, items, y), "Y, mined in D on the best chain, is mined")
		require.NotContains(t, ba.skippedForkBlocksMarked, *f2.Hash(), "F2 is checked again on a later run")
	})

	// A list an earlier run left joins the one this run finds: V, which block assembly no longer
	// holds, and Y are both repaired.
	t.Run("an earlier list is kept", func(t *testing.T) {
		items, _, f2, c3, y := heldTxReorgSetup(t)
		ba := items.blockAssembler
		ctx := t.Context()

		v := replayPoolTx(y.TxIDChainHash(), 60)
		_, err := items.utxoStore.(*utxosql.Store).Create(ctx, v, 1)
		require.NoError(t, err)

		_, f2Meta, err := items.blockchainClient.GetBlockHeader(ctx, f2.Hash())
		require.NoError(t, err)
		_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{v.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: f2Meta.ID, BlockHeight: 2, OnLongestChain: true})
		require.NoError(t, err)

		ba.skippedForkHeldRepair = []chainhash.Hash{*v.TxIDChainHash()}
		ba.utxoStore = &failingUtxoStore{Store: items.utxoStore, fail: "MarkTransactionsOnLongestChain"}
		ba.processNewBlockAnnouncement(ctx)

		record, err := items.blockchainClient.GetState(ctx, SkippedForkMarkStateKey)
		require.NoError(t, err)
		require.Equal(t, append(append([]byte{1}, v.TxIDChainHash()[:]...), y.TxIDChainHash()[:]...), record, "the record carries V and Y")

		ba.utxoStore = items.utxoStore
		ba.skippedForkMarkRetryAt = time.Time{}
		ba.processNewBlockAnnouncement(ctx)

		requireBlockAssemblyTip(t, items, c3)
		require.NotZero(t, unminedSince(t, items, v))
		require.NotZero(t, unminedSince(t, items, y))
		require.Contains(t, ba.skippedForkBlocksMarked, *f2.Hash(), "F2 is given up once both are repaired")
	})

	// F2's files are still reported there when the run starts and gone when it reads the block.
	t.Run("files gone during the run", func(t *testing.T) {
		items, _, f2, _, y := heldTxReorgSetup(t)
		ba := items.blockAssembler

		ba.subtreeStore = &vanishingSubtreeStore{Store: items.blobStore, existsFor: 1}
		ba.processNewBlockAnnouncement(t.Context())

		require.NotZero(t, unminedSince(t, items, y))
		require.Contains(t, ba.skippedForkBlocksMarked, *f2.Hash())
	})

	// With no fork block left to read, a recorded list that cannot be written keeps the run
	// pending and stays in the record.
	t.Run("a recorded list with no fork block left", func(t *testing.T) {
		items, _, f2, _, y := heldTxReorgSetup(t)
		ba := items.blockAssembler
		ctx := t.Context()

		ba.skippedForkBlocksMarked = map[chainhash.Hash]uint32{*f2.Hash(): 2}
		ba.skippedForkHeldRepair = []chainhash.Hash{*y.TxIDChainHash()}
		ba.utxoStore = &failingUtxoStore{Store: items.utxoStore, fail: "MarkTransactionsOnLongestChain"}

		require.Error(t, ba.markSkippedForkTxs(ctx, true))
		require.True(t, ba.skippedForkMarkPending)

		record, err := items.blockchainClient.GetState(ctx, SkippedForkMarkStateKey)
		require.NoError(t, err)
		require.Equal(t, append([]byte{1}, y.TxIDChainHash()[:]...), record, "the record keeps Y")
	})

	// The repair's write fails: F2 is not given up, and the next pass repairs Y.
	t.Run("a failed write is retried", func(t *testing.T) {
		items, _, f2, _, y := heldTxReorgSetup(t)
		ba := items.blockAssembler
		ctx := t.Context()

		ba.utxoStore = &failingUtxoStore{Store: items.utxoStore, fail: "MarkTransactionsOnLongestChain"}
		ba.processNewBlockAnnouncement(ctx)

		require.Zero(t, unminedSince(t, items, y))
		require.NotContains(t, ba.skippedForkBlocksMarked, *f2.Hash(), "F2 is not given up before Y is repaired")
		require.True(t, ba.skippedForkMarkPending)

		ba.utxoStore = items.utxoStore
		ba.skippedForkMarkRetryAt = time.Time{}
		ba.processNewBlockAnnouncement(ctx)

		require.NotZero(t, unminedSince(t, items, y))
		require.Contains(t, ba.skippedForkBlocksMarked, *f2.Hash())
		require.False(t, ba.skippedForkWorkOwed())
	})

	// The repair's write fails and block assembly restarts: its pool is gone and F2 still
	// cannot say what it mined, so the record carries Y, and the start repairs it before it
	// loads the unmined transactions.
	t.Run("a failed write survives a restart", func(t *testing.T) {
		items, _, _, _, y := heldTxReorgSetup(t)
		ba := items.blockAssembler
		ctx := t.Context()

		ba.utxoStore = &failingUtxoStore{Store: items.utxoStore, fail: "MarkTransactionsOnLongestChain"}
		ba.processNewBlockAnnouncement(ctx)
		require.Zero(t, unminedSince(t, items, y), "precondition: the repair did not write")

		record, err := items.blockchainClient.GetState(ctx, SkippedForkMarkStateKey)
		require.NoError(t, err)
		require.Equal(t, append([]byte{1}, y.TxIDChainHash()[:]...), record, "the record carries Y")

		ba.subtreeProcessor.Stop(context.Background())

		// The start must not wait on a pool that is not running yet.
		startCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()

		restarted, err := NewBlockAssembler(startCtx, ulogger.TestLogger{}, ba.settings, gocore.NewStat("test"), items.utxoStore, items.blobStore, items.blockchainClient, make(chan subtreeprocessor.NewSubtreeRequest, 10))
		require.NoError(t, err)
		restarted.SetSkipWaitForPendingBlocks(true)
		t.Cleanup(func() { restarted.subtreeProcessor.Stop(context.Background()) })
		require.NoError(t, restarted.Start(startCtx), "the start finishes")

		require.NotZero(t, unminedSince(t, items, y))
		require.True(t, restarted.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the restarted pool holds Y")

		record, err = items.blockchainClient.GetState(ctx, SkippedForkMarkStateKey)
		require.NoError(t, err)
		require.Equal(t, []byte{0}, record)
	})
}

// orderServingClient is noBestTipOrderClient with the best-tip order served, so the replay works.
type orderServingClient struct {
	*noBestTipOrderClient
}

func (c *orderServingClient) BlocksBetterThan(ctx context.Context, pos model.BestTipKey, from *model.BestTipKey, floor, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, bool, error) {
	return c.ClientI.BlocksBetterThan(ctx, pos, from, floor, limit)
}

// TestSkippedForkReloadOnly_IdleRetryAfterFailedReset: a pool reload is the only work a finished
// mark owes, and the reset that would do it fails before it rotates the pool. Nothing else is
// owed: no mark, no recheck, no reset recovery, no history, and the reconcile timer is off. The
// owed reload alone wakes the idle tick once its back-off is over, and that pass reloads Y.
func TestSkippedForkReloadOnly_IdleRetryAfterFailedReset(t *testing.T) {
	items, client, _, y := skippedForkSetup(t, true, true)
	ba := items.blockAssembler
	ba.settings.BlockAssembly.ReconcileInterval = 0
	ctx := t.Context()

	best, bestMeta, err := items.blockchainClient.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	startReplayAt(t, items, best, bestMeta.Height)

	served := &orderServingClient{noBestTipOrderClient: client}
	ba.blockchainClient = served

	// The mark before a reset leaves the reload to the reset.
	require.NoError(t, ba.markSkippedForkTxs(ctx, true))
	require.NotZero(t, unminedSince(t, items, y), "Y is marked")
	require.False(t, ba.skippedForkMarkPending)
	require.True(t, ba.skippedForkReloadPending)
	require.Empty(t, ba.skippedForkRecheck)

	// The reset's own read of the best header fails, before it rotates the pool.
	failed := false
	client.onBestCall = func(n int) {
		if !failed && calledFrom("resetWithResponse") {
			failed = true
			client.failBestCall = n
		}
	}
	client.headerIDsCalls = 0

	answer := make(chan error, 1)
	ba.handleResetRequests(ctx, resetRequest{ErrCh: answer})
	require.ErrorContains(t, <-answer, "error getting best block header", "the reset fails reading the best header")
	require.True(t, failed)
	require.Zero(t, client.headerIDsCalls, "nothing was reloaded")
	require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "Y is not in the pool")

	require.False(t, ba.skippedForkMarkPending, "no mark is owed")
	require.True(t, ba.skippedForkReloadPending, "the reload is owed")
	require.Empty(t, ba.skippedForkRecheck, "no recheck is owed")
	require.False(t, ba.bestTipResetReplayPending.Load(), "no reset recovery is pending")
	require.False(t, ba.bestTipResetIncomplete.Load(), "no reset is incomplete")
	requireBlockAssemblyTip(t, items, best)

	client.onBestCall, client.failBestCall = nil, 0

	require.False(t, ba.reconcileDue(time.Now()), "not woken before the back-off")

	ba.skippedForkMarkRetryAt = time.Now().Add(-time.Millisecond)
	require.True(t, ba.reconcileDue(time.Now()), "the owed reload is due with the timer off")
	require.True(t, ba.idleReconcileNeeded(ctx), "the idle tick wakes a pass for it")

	// The idle tick's dispatch, and the pass it wakes.
	ba.wakeIdleReconcile(ctx)

	select {
	case <-ba.reconcileCh:
	default:
		require.Fail(t, "the idle tick did not wake a pass")
	}

	ba.processNewBlockAnnouncement(ctx)

	require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the reload put Y in the pool")
	require.Equal(t, 1, client.headerIDsCalls, "one reload")
	require.False(t, ba.skippedForkWorkOwed())
	require.False(t, ba.reconcileDue(time.Now()), "no further idle work")
}

// calledFrom reports whether a function named name is on the caller's stack.
func calledFrom(name string) bool {
	pcs := make([]uintptr, 64)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])

	for {
		frame, more := frames.Next()
		if strings.HasSuffix(frame.Function, "."+name) {
			return true
		}

		if !more {
			return false
		}
	}
}

// recordingUtxoStore records the hashes of each mark as not on the longest chain, and the fields
// each BatchDecorate asks for, with its callers.
type recordingUtxoStore struct {
	utxo.Store
	markedOff [][]chainhash.Hash
	mu        sync.Mutex
	reads     []recordedRead
}

type recordedRead struct {
	callers string
	fields  []fields.FieldName
}

func (s *recordingUtxoStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, requested ...fields.FieldName) error {
	read := recordedRead{fields: append([]fields.FieldName(nil), requested...)}
	for _, item := range items {
		read.fields = append(read.fields, item.Fields...)
	}

	pcs := make([]uintptr, 4)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])

	for more := true; more; {
		var frame runtime.Frame

		frame, more = frames.Next()
		read.callers += frame.Function[strings.LastIndex(frame.Function, ".")+1:] + " "
	}

	s.mu.Lock()
	s.reads = append(s.reads, read)
	s.mu.Unlock()

	return s.Store.BatchDecorate(ctx, items, requested...)
}

// askedFor returns the callers of each read that asked for field.
func (s *recordingUtxoStore) askedFor(field fields.FieldName) string {
	s.mu.Lock()
	defer s.mu.Unlock()

	var callers []string

	for _, read := range s.reads {
		if slices.Contains(read.fields, field) {
			callers = append(callers, read.callers)
		}
	}

	return strings.Join(callers, "\n")
}

// Unwrap lets utxo.As find the lane window reader and the other interfaces beneath it.
func (s *recordingUtxoStore) Unwrap() utxo.Store {
	return s.Store
}

func (s *recordingUtxoStore) MarkTransactionsOnLongestChain(ctx context.Context, hashes []chainhash.Hash, onLongestChain bool) error {
	if !onLongestChain {
		s.markedOff = append(s.markedOff, append([]chainhash.Hash(nil), hashes...))
	}

	return s.Store.MarkTransactionsOnLongestChain(ctx, hashes, onLongestChain)
}

// vanishingSubtreeStore says every file exists for its first existsFor existence checks, and
// answers the store's truth after that.
type vanishingSubtreeStore struct {
	blob.Store
	existsFor int
}

func (s *vanishingSubtreeStore) Exists(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...blobopts.FileOption) (bool, error) {
	if s.existsFor > 0 {
		s.existsFor--
		return true, nil
	}

	return s.Store.Exists(ctx, key, fileType, opts...)
}

// TestMarkSkippedForkTxs_LeavesAnUnfinishedForkBlockWithoutSubtree: a fork block block validation
// has not finished marked nothing mined, and its subtree may still come; it is neither taken
// for one whose subtree is gone nor given up, but waited for.
func TestMarkSkippedForkTxs_LeavesAnUnfinishedForkBlockWithoutSubtree(t *testing.T) {
	items, _, f, _ := skippedForkSetup(t, false, false)
	ba := items.blockAssembler

	var unprocessed *skippedForkUnprocessedError
	require.ErrorAs(t, ba.markSkippedForkTxs(t.Context(), false), &unprocessed)
	require.NotContains(t, ba.skippedForkBlocksMarked, *f.Hash(), "F is read again once block validation finished it")
}

// TestHandleResetRequests_RefusedResetIsRetried: a reset refused because the mark it would owe
// cannot be recorded is not dropped. The heartbeat took the request that raised it, so nothing
// would ask again: a storage-triggered reset is owed as one that failed before the rotation,
// and any other, after a failed queue drain or a manual one, is queued again by the heartbeat
// once the back-off allows.
func TestHandleResetRequests_RefusedResetIsRetried(t *testing.T) {
	t.Run("storage-triggered", func(t *testing.T) {
		items, client, _, _ := skippedForkSetup(t, true, true)
		ba := items.blockAssembler
		client.failMarkSave = true

		answer := make(chan error, 1)
		ba.handleResetRequests(t.Context(), resetRequest{ErrCh: answer, StorageTriggered: true})
		require.Error(t, <-answer)
		require.True(t, ba.diskTxMapResetPending, "the heartbeat retries the storage-triggered reset")
	})

	t.Run("after a failed drain or a manual one", func(t *testing.T) {
		items, client, _, y := skippedForkSetup(t, true, true)
		ba := items.blockAssembler
		ctx := t.Context()
		client.failMarkSave = true

		answer := make(chan error, 1)
		ba.handleResetRequests(ctx, resetRequest{ErrCh: answer, FullReset: true})
		require.Error(t, <-answer)

		// Not queued again before the back-off is over.
		require.NotNil(t, ba.resetOwed)
		ba.requeueRefusedReset()
		require.NotNil(t, ba.resetOwed, "not retried at once")

		// A mark that keeps failing for another reason pushes its own back-off out; it does not
		// hold the owed reset back.
		client.failMarkSave = false
		ba.skippedForkMarkRetryAt = time.Now().Add(time.Hour)
		ba.resetOwedRetryAt = time.Now().Add(-time.Millisecond)
		ba.requeueRefusedReset()

		var req resetRequest
		require.Eventually(t, func() bool {
			select {
			case req = <-ba.resetCh:
				return true
			default:
				return false
			}
		}, 5*time.Second, 10*time.Millisecond, "the refused reset is queued again")
		require.True(t, req.FullReset, "with the options it was asked with")

		// The requeue's sender waits for the answer on req.ErrCh.
		ba.handleResetRequests(ctx, req)
		require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the reset ran")
	})

	// The heartbeat's retry arrives as a new request, with resetOwed already cleared. Refused
	// again, it backs off twice as long; a retry that runs ends the streak.
	t.Run("a refused retry backs off twice as long", func(t *testing.T) {
		items, client, _, _ := skippedForkSetup(t, true, true)
		ba := items.blockAssembler
		ctx := t.Context()
		client.failMarkSave = true

		refuse := func() {
			answer := make(chan error, 1)
			ba.handleResetRequests(ctx, resetRequest{ErrCh: answer, FullReset: true})
			require.Error(t, <-answer)
		}

		retry := func() {
			ba.resetOwedRetryAt = time.Now().Add(-time.Millisecond)
			ba.requeueRefusedReset()
			require.Nil(t, ba.resetOwed, "precondition: the retry took the owed reset")

			var req resetRequest
			require.Eventually(t, func() bool {
				select {
				case req = <-ba.resetCh:
					return true
				default:
					return false
				}
			}, 5*time.Second, 10*time.Millisecond, "the refused reset is queued again")

			ba.handleResetRequests(ctx, req)
		}

		refuse()
		require.Equal(t, skippedForkMarkRetryBase, ba.resetOwedWait)

		retry()
		require.NotNil(t, ba.resetOwed, "the retry is refused and owed again")
		require.Equal(t, skippedForkMarkRetryBase<<1, ba.resetOwedWait, "the refused retry backs off twice as long")

		client.failMarkSave = false
		retry()
		require.Nil(t, ba.resetOwed, "the retry ran")

		client.failMarkSave = true
		refuse()
		require.Equal(t, skippedForkMarkRetryBase, ba.resetOwedWait, "a refusal after a reset that ran starts the back-off over")
	})

	// A batch of a storage-triggered request and another is owed both ways.
	t.Run("a mixed batch", func(t *testing.T) {
		items, client, _, _ := skippedForkSetup(t, true, true)
		ba := items.blockAssembler
		client.failMarkSave = true

		answer, queued := make(chan error, 1), make(chan error, 1)
		ba.resetCh <- resetRequest{ErrCh: queued, FullReset: true}
		ba.handleResetRequests(t.Context(), resetRequest{ErrCh: answer, StorageTriggered: true})
		require.Error(t, <-answer)
		require.Error(t, <-queued)

		require.True(t, ba.diskTxMapResetPending, "the storage-triggered reset is owed")
		require.NotNil(t, ba.resetOwed)
		require.True(t, ba.resetOwed.FullReset, "and the other one, with its options")
	})

	// A second refusal, of a storage-triggered reset alone, keeps the reset owed before it, and
	// backs the retry off twice as long.
	t.Run("a second refusal keeps it", func(t *testing.T) {
		items, client, _, _ := skippedForkSetup(t, true, true)
		ba := items.blockAssembler
		ctx := t.Context()
		client.failMarkSave = true

		for i, req := range []resetRequest{{FullReset: true}, {StorageTriggered: true}} {
			req.ErrCh = make(chan error, 1)
			ba.handleResetRequests(ctx, req)
			require.Error(t, <-req.ErrCh)
			require.Equal(t, skippedForkMarkRetryBase<<i, ba.resetOwedWait, "refusal %d", i+1)
		}

		require.NotNil(t, ba.resetOwed)
		require.True(t, ba.resetOwed.FullReset, "the first refused reset is still owed")
	})

	// The reset that takes an owed one in runs with its options: a full reset's consistency scan,
	// and the input validation of the unmined transactions it loads.
	t.Run("a later reset runs with its options", func(t *testing.T) {
		for _, owed := range []bool{false, true} {
			items, client, _, y := skippedForkSetup(t, true, true)
			ba := items.blockAssembler
			ctx := t.Context()

			z := replayPoolTx(y.TxIDChainHash(), 50)
			_, err := items.utxoStore.(*utxosql.Store).Create(ctx, z, 1)
			require.NoError(t, err)

			if owed {
				client.failMarkSave = true

				refused := make(chan error, 1)
				ba.handleResetRequests(ctx, resetRequest{ErrCh: refused, FullReset: true, ValidateInputs: true})
				require.Error(t, <-refused)

				client.failMarkSave = false
			}

			store := &resetOptionsStore{Store: items.utxoStore}
			ba.utxoStore = store

			answer := make(chan error, 1)
			ba.handleResetRequests(ctx, resetRequest{ErrCh: answer})
			require.NoError(t, <-answer)

			if owed {
				require.NotZero(t, store.scans.Load(), "the owed full reset's consistency scan ran")
				require.NotZero(t, store.inputChecks.Load(), "the owed reset validated inputs")
			} else {
				require.Zero(t, store.scans.Load(), "precondition: a plain reset runs no consistency scan")
				require.Zero(t, store.inputChecks.Load(), "precondition: a plain reset validates no inputs")
			}
		}
	})

	// A reset that runs while one is owed takes it in, so it does not run again.
	t.Run("a later reset takes it in", func(t *testing.T) {
		items, client, _, _ := skippedForkSetup(t, true, true)
		ba := items.blockAssembler
		ctx := t.Context()
		client.failMarkSave = true

		refusedAnswer := make(chan error, 1)
		ba.handleResetRequests(ctx, resetRequest{ErrCh: refusedAnswer, FullReset: true})
		require.Error(t, <-refusedAnswer)
		require.NotNil(t, ba.resetOwed)

		client.failMarkSave = false

		answer := make(chan error, 1)
		ba.handleResetRequests(ctx, resetRequest{ErrCh: answer})
		require.NoError(t, <-answer)
		require.Nil(t, ba.resetOwed, "the owed reset ran with this one")
	})
}

// TestMarkSkippedForkTxs_ReadsAForkAboveTheBestTip: a fork of less work can reach above the best
// tip. F2 and F3 extend A1 and F3 was the best tip, so block validation marked Y mined in it;
// C2, a single block of more work, overtook it. The best tip is at height 2 and F3 at 3, so the
// listing has to read past the best tip's height to find it, here one height at a time.
func TestMarkSkippedForkTxs_ReadsAForkAboveTheBestTip(t *testing.T) {
	initPrometheusMetrics()
	ctx := t.Context()

	items := setupBlockAssemblyTest(t, withCoinbaseMaturity(testCoinbaseMaturity), func(s *settings.Settings) {
		s.BlockChain.MaxBlockHeadersPerRequest = 1
	})
	ba := items.blockAssembler
	ba.subtreeProcessor.Stop(context.Background())
	stp, err := subtreeprocessor.NewSubtreeProcessor(ctx, ulogger.TestLogger{}, ba.settings, items.blobStore, items.blockchainClient, items.utxoStore, items.newSubtreeChan)
	require.NoError(t, err)
	ba.subtreeProcessor = stp
	stp.Start(ctx)

	genesis := genesisHeader(t, items)
	a1 := buildChain(genesis, 1, 140000)[0]
	addBlockWithMinedSet(ctx, t, items, a1)
	ba.setBestBlockHeader(a1, 1)
	stp.InitCurrentBlockHeader(a1)

	funding := replayPoolTx(&chainhash.Hash{}, 100)
	y := replayPoolTx(funding.TxIDChainHash(), 97)
	for _, tx := range []*bt.Tx{funding, y} {
		_, err := items.utxoStore.(*utxosql.Store).Create(ctx, tx, 1)
		require.NoError(t, err)
	}

	_, genMeta, err := items.blockchainClient.GetBlockHeader(ctx, genesis.Hash())
	require.NoError(t, err)
	_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{funding.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: genMeta.ID, BlockHeight: 0, OnLongestChain: true})
	require.NoError(t, err)

	tree, err := subtree.NewTreeByLeafCount(2)
	require.NoError(t, err)
	require.NoError(t, tree.AddCoinbaseNode())
	require.NoError(t, tree.AddNode(*y.TxIDChainHash(), 1, uint64(len(y.Bytes()))))
	treeBytes, err := tree.Serialize()
	require.NoError(t, err)
	require.NoError(t, items.blobStore.Set(ctx, tree.RootHash()[:], fileformat.FileTypeSubtree, treeBytes))

	fork := buildChain(a1, 2, 141000)
	addBlockWithMinedSet(ctx, t, items, fork[0])

	coinbase, err := bt.NewTxFromString("02000000010000000000000000000000000000000000000000000000000000000000000000ffffffff03510101ffffffff0100f2052a01000000232103656065e6886ca1e947de3471c9e723673ab6ba34724476417fa9fcef8bafa604ac00000000")
	require.NoError(t, err)
	require.NoError(t, items.blockchainClient.AddBlock(ctx, &model.Block{Header: fork[1], CoinbaseTx: coinbase, TransactionCount: 2, Subtrees: []*chainhash.Hash{tree.RootHash()}}, "", blockchainoptions.WithSubtreesSet(true), blockchainoptions.WithMinedSet(true)))

	_, f3Meta, err := items.blockchainClient.GetBlockHeader(ctx, fork[1].Hash())
	require.NoError(t, err)
	_, err = items.utxoStore.SetMinedMulti(ctx, []*chainhash.Hash{y.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: f3Meta.ID, BlockHeight: 3, OnLongestChain: true})
	require.NoError(t, err)

	harder, err := model.NewNBitFromString("1c00ffff")
	require.NoError(t, err)

	c2 := buildChain(a1, 1, 142000)[0]
	c2.Bits = *harder
	addBlockWithMinedSet(ctx, t, items, c2)

	best, bestMeta, err := items.blockchainClient.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	require.Equal(t, c2.Hash().String(), best.Hash().String(), "precondition: C2, of more work, is the best tip")
	require.Less(t, bestMeta.Height, f3Meta.Height, "precondition: F3 is above the best tip")

	ba.blockchainClient = &noBestTipOrderClient{ClientI: items.blockchainClient}
	ba.processNewBlockAnnouncement(ctx)

	requireBlockAssemblyTip(t, items, c2)
	require.NotZero(t, unminedSince(t, items, y), "Y, which only F3 above the best tip mined, is marked not on the longest chain")
}

// TestRestampStaleBranch_FailedResetKeepsTheReloadOwed: the restamp writes the stale branch's
// transactions unmined, then reloads the pool by a reset. When that reset fails, the reload stays
// owed: a mark that runs later finds those transactions unmined already and would not know the
// pool lacks them. The failed reset is the pass's one attempt, backed off like the mark's.
func TestRestampStaleBranch_FailedResetKeepsTheReloadOwed(t *testing.T) {
	items, client, f, y := skippedForkSetup(t, true, true)
	ba := items.blockAssembler
	ctx := t.Context()

	best, _, err := items.blockchainClient.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	_, fMeta, err := items.blockchainClient.GetBlockHeader(ctx, f.Hash())
	require.NoError(t, err)

	// A failed write of the restamp is backed off too.
	ba.utxoStore = &failingUtxoStore{Store: items.utxoStore, fail: "MarkTransactionsOnLongestChain"}
	require.Error(t, ba.restampStaleBranch(ctx, []blockHeaderWithMeta{{header: f, meta: fMeta}}, best))
	require.True(t, ba.skippedForkReloadPending)
	require.Equal(t, skippedForkMarkRetryBase, ba.skippedForkMarkWait, "the failed write is backed off")
	require.True(t, ba.skippedForkMarkRan, "the failed write is the pass's one attempt")

	ba.utxoStore = items.utxoStore
	ba.noteSkippedForkMarkSuccess()

	client.fail = "GetBlockHeaderIDs"
	require.Error(t, ba.restampStaleBranch(ctx, []blockHeaderWithMeta{{header: f, meta: fMeta}}, best))

	require.NotZero(t, unminedSince(t, items, y), "the restamp wrote Y unmined")
	require.False(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "precondition: the reload did not run")
	require.True(t, ba.skippedForkReloadPending, "the reload stays owed")
	require.True(t, ba.skippedForkMarkRan, "the failed reset is the pass's one attempt")
	require.Equal(t, skippedForkMarkRetryBase, ba.skippedForkMarkWait)

	// The next pass's owed work reloads Y.
	client.fail = ""
	ba.skippedForkMarkRan = false
	ba.runOwedSkippedForkWork(ctx)

	require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the owed reload put Y in the pool")
	require.False(t, ba.skippedForkWorkOwed())
}

// resetOptionsStore counts what only a reset's options cause: the consistency scan of a full
// reset, and the input reads of a reset that validates inputs.
type resetOptionsStore struct {
	utxo.Store
	scans       atomic.Int64
	inputChecks atomic.Int64
}

func (s *resetOptionsStore) ScanInconsistentUnminedTxs() (utxo.ConsistencyScanIterator, error) {
	s.scans.Add(1)
	return s.Store.ScanInconsistentUnminedTxs()
}

func (s *resetOptionsStore) Get(ctx context.Context, hash *chainhash.Hash, f ...fields.FieldName) (*meta.Data, error) {
	if slices.Contains(f, fields.TxInpoints) && slices.Contains(f, fields.Conflicting) {
		s.inputChecks.Add(1)
	}

	return s.Store.Get(ctx, hash, f...)
}

// laneLog keeps every line a block assembler and its subtree processor log, so a test can tell
// which route a move took.
type laneLog struct {
	mu    sync.Mutex
	lines []string
}

func (capture *laneLog) add(level, format string, args ...any) {
	capture.mu.Lock()
	defer capture.mu.Unlock()

	capture.lines = append(capture.lines, level+" "+fmt.Sprintf(format, args...))
}

// dump logs the last limit lines that are not debug lines.
func (capture *laneLog) dump(t *testing.T, limit int) {
	t.Helper()

	capture.mu.Lock()
	defer capture.mu.Unlock()

	var kept []string

	for _, line := range capture.lines {
		if !strings.HasPrefix(line, "DEBUG") {
			kept = append(kept, line)
		}
	}

	kept = kept[max(0, len(kept)-limit):]
	t.Logf("last %d log lines:\n%s", len(kept), strings.Join(kept, "\n"))
}

// count is how many lines contain part.
func (capture *laneLog) count(part string) int {
	capture.mu.Lock()
	defer capture.mu.Unlock()

	found := 0

	for _, line := range capture.lines {
		if strings.Contains(line, part) {
			found++
		}
	}

	return found
}

func (capture *laneLog) LogLevel() int                                   { return 0 }
func (capture *laneLog) SetLogLevel(string)                              {}
func (capture *laneLog) New(string, ...ulogger.Option) ulogger.Logger    { return capture }
func (capture *laneLog) Duplicate(...ulogger.Option) ulogger.Logger      { return capture }
func (capture *laneLog) WithTraceContext(context.Context) ulogger.Logger { return capture }
func (capture *laneLog) Debugf(format string, args ...any)               { capture.add("DEBUG", format, args...) }
func (capture *laneLog) Infof(format string, args ...any)                { capture.add("INFO", format, args...) }
func (capture *laneLog) Warnf(format string, args ...any)                { capture.add("WARN", format, args...) }
func (capture *laneLog) Errorf(format string, args ...any)               { capture.add("ERROR", format, args...) }
func (capture *laneLog) Fatalf(format string, args ...any)               { capture.add("FATAL", format, args...) }

// laneStoreOpener opens the UTXO store a laneProof runs on, built with the test's settings.
type laneStoreOpener interface {
	open(t *testing.T, tSettings *settings.Settings) laneProofStore
}

// laneProofStore is a UTXO store a laneProof can run on.
type laneProofStore interface {
	utxo.Store
	Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, error)
}

// laneUtxoset opens a utxoset store on a database of its own in the shared Postgres container, with
// every lane column, as after prepare-lane-schema and a restart.
type laneUtxoset struct{}

func (laneUtxoset) open(t *testing.T, tSettings *settings.Settings) laneProofStore {
	t.Helper()

	dsn, cleanup, err := tpostgres.SetupTestPostgresContainer()
	test.SkipIfContainerUnavailable(t, err)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cleanup() })

	storeURL, err := url.Parse(dsn)
	require.NoError(t, err)

	// The lane schema is prepared with the node stopped, at shadow; lanes refuses to open without it.
	shadow := *tSettings
	shadow.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	store, err := utxoset.New(context.Background(), ulogger.TestLogger{}, &shadow, storeURL)
	require.NoError(t, err)
	require.NoError(t, store.PrepareLaneSchema(context.Background()))
	require.NoError(t, store.Close(context.Background()))

	store, err = utxoset.New(context.Background(), ulogger.TestLogger{}, tSettings, storeURL)
	require.NoError(t, err)

	t.Cleanup(func() { _ = store.Close(context.Background()) })

	return store
}

// laneAerospike is one Aerospike container for a test, opened as a UTXO store on a set of its own
// for each call.
type laneAerospike struct {
	once sync.Once
	url  *url.URL
	err  error
	stop func() error
	sets int
}

// newLaneAerospike returns the container's holder; the container starts on the first open and stops
// when the test ends.
func newLaneAerospike(t *testing.T) *laneAerospike {
	t.Helper()

	aero := &laneAerospike{}

	t.Cleanup(func() {
		if aero.stop != nil {
			_ = aero.stop()
		}
	})

	return aero
}

// open returns a UTXO store on a set no other store of the container uses, built with tSettings.
func (aero *laneAerospike) open(t *testing.T, tSettings *settings.Settings) laneProofStore {
	t.Helper()

	aero.once.Do(func() {
		var raw string

		raw, aero.stop, aero.err = testAerospike.InitAerospikeContainer()
		if aero.err == nil {
			aero.url, aero.err = url.Parse(raw)
		}
	})

	test.SkipIfContainerUnavailable(t, aero.err)
	require.NoError(t, aero.err)

	aero.sets++

	storeURL := *aero.url
	query := storeURL.Query()
	query.Set("set", fmt.Sprintf("laneproof%d", aero.sets))
	storeURL.RawQuery = query.Encode()

	var (
		store *utxoaerospike.Store
		err   error
	)

	// The namespace can refuse writes for a few seconds after the port opens.
	require.Eventually(t, func() bool {
		store, err = utxoaerospike.New(t.Context(), ulogger.TestLogger{}, tSettings, &storeURL)

		return err == nil
	}, time.Minute, 250*time.Millisecond, "open the aerospike store: %v", err)

	store.SetExternalStore(blob_memory.New())

	return store
}

// laneProof is block assembly at utxostore_laneMigration lanes on a real Aerospike UTXO store, with
// the lane index followed from the real blockchain store and a lane row stored for every block the
// test adds. Nothing writes a mined state onto a UTXO record: a record's only mined state is the
// lane position its block's row takes.
type laneProof struct {
	items     *baTestItems
	store     laneProofStore
	stp       *subtreeprocessor.SubtreeProcessor
	log       *laneLog
	blobs     *laneBlobStore
	reader    *lanereader.Reader
	positions map[chainhash.Hash]uint64
	coinbases map[chainhash.Hash]*bt.Tx
	// rows are the lane rows insertRows stored, by block hash.
	rows map[chainhash.Hash]lane.BlockRows
}

// blockReadCounter counts the reads of each block from its blockchain client.
type blockReadCounter struct {
	blockchain.ClientI
	mu    sync.Mutex
	reads map[chainhash.Hash]int
}

func (client *blockReadCounter) GetBlock(ctx context.Context, hash *chainhash.Hash) (*model.Block, error) {
	client.mu.Lock()
	if client.reads == nil {
		client.reads = map[chainhash.Hash]int{}
	}

	client.reads[*hash]++
	client.mu.Unlock()

	return client.ClientI.GetBlock(ctx, hash)
}

func (client *blockReadCounter) readsOf(header *model.BlockHeader) int {
	client.mu.Lock()
	defer client.mu.Unlock()

	return client.reads[*header.Hash()]
}

// markOffWritesNothingStore is a UTXO store whose mark off the longest chain writes nothing, as
// utxoset's does at lanes, so a record's last-update time stays what it was.
type markOffWritesNothingStore struct {
	utxo.Store
}

func (store *markOffWritesNothingStore) MarkTransactionsOnLongestChain(ctx context.Context, txHashes []chainhash.Hash, onLongestChain bool) error {
	if !onLongestChain {
		return nil
	}

	return store.Store.MarkTransactionsOnLongestChain(ctx, txHashes, onLongestChain)
}

// Unwrap lets utxo.As find the lane window reader and the other interfaces beneath it.
func (store *markOffWritesNothingStore) Unwrap() utxo.Store {
	return store.Store
}

// markWritesNothing makes block assembly's mark off the longest chain write nothing, as utxoset's does
// at lanes, and caps the reload's window so that it starts after the records the fixture wrote: the
// window does not return Y, and a reload reads it only by hash. It returns the wrapped store, for a
// restart (restartOn).
func (proof *laneProof) markWritesNothing() utxo.Store {
	store := &markOffWritesNothingStore{Store: proof.items.blockAssembler.utxoStore}
	proof.items.blockAssembler.utxoStore = store
	proof.items.blockAssembler.settings.UtxoStore.UnminedTxRetention = 1

	return store
}

// pageOnlyWindowStore is a UTXO store whose window read returns a pagination record with hash's txid
// in place of its master record, and keeps the by-hash reads it is asked for.
type pageOnlyWindowStore struct {
	utxo.Store
	hash      chainhash.Hash
	onlyReads [][]chainhash.Hash
}

func (store *pageOnlyWindowStore) ReadLaneWindow(ctx context.Context, w utxo.LaneWindow, fn func([]utxo.LaneWindowRecord) error) (utxo.LaneWindowStats, error) {
	inner, ok := utxo.As[utxo.LaneWindowReader](store.Store)
	if !ok {
		return utxo.LaneWindowStats{}, errors.NewProcessingError("no lane window reader under the test store")
	}

	if len(w.Only) > 0 {
		store.onlyReads = append(store.onlyReads, slices.Clone(w.Only))

		return inner.ReadLaneWindow(ctx, w, fn)
	}

	return inner.ReadLaneWindow(ctx, w, func(batch []utxo.LaneWindowRecord) error {
		for i := range batch {
			if batch[i].Hash == store.hash && !batch[i].NotMaster {
				batch[i] = utxo.LaneWindowRecord{Hash: store.hash, NotMaster: true}
			}
		}

		return fn(batch)
	})
}

// Unwrap lets utxo.As find the interfaces beneath it.
func (store *pageOnlyWindowStore) Unwrap() utxo.Store {
	return store.Store
}

// laneBlobStore is the subtree processor's subtree store. With failFirstDel set, the first delete
// of a saved reorg-deleted-txs file fails once.
type laneBlobStore struct {
	blob.Store
	failFirstDel atomic.Bool
}

func (store *laneBlobStore) Del(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...blobopts.FileOption) error {
	if fileType == fileformat.FileTypeReorgDeletedTxs && store.failFirstDel.CompareAndSwap(true, false) {
		return errors.NewStorageError("injected")
	}

	return store.Store.Del(ctx, key, fileType, opts...)
}

// withoutRecentRuleChange starts the chain under the latest consensus rules. At lanes a reload near a
// rule change leaves out a waiting transaction that nothing dates after it.
func withoutRecentRuleChange(tSettings *settings.Settings) {
	params := *tSettings.ChainCfgParams
	params.GenesisActivationHeight, params.ChronicleActivationHeight = 0, 0
	tSettings.ChainCfgParams = &params
}

// newLaneProof builds the fixture: block assembly and its subtree processor at lanes on a store of
// aero, and the lane index following the blockchain store's best block. opts adjust the settings
// before any store is built.
func newLaneProof(t *testing.T, aero laneStoreOpener, opts ...func(*settings.Settings)) *laneProof {
	t.Helper()
	initPrometheusMetrics()
	ctx := t.Context()

	items := setupBlockAssemblyTest(t, append([]func(*settings.Settings){
		withLaneMigration(settings.LaneMigrationLanes),
		func(tSettings *settings.Settings) {
			tSettings.BlockAssembly.StoreTxInpointsForSubtreeMeta = true
			tSettings.GlobalBlockHeightRetention = 50
		},
		withoutRecentRuleChange,
	}, opts...)...)
	ba := items.blockAssembler
	ba.subtreeProcessor.Stop(context.Background())

	store := aero.open(t, ba.settings)
	items.utxoStore = store
	ba.utxoStore = store

	logger := &laneLog{}
	ba.logger = logger

	blobs := &laneBlobStore{Store: items.blobStore}

	stp, err := subtreeprocessor.NewSubtreeProcessor(ctx, logger, ba.settings, blobs, items.blockchainClient, store, items.newSubtreeChan)
	require.NoError(t, err)
	ba.subtreeProcessor = stp
	stp.Start(ctx)

	reader := lanereader.Start(ctx, ulogger.TestLogger{}, ba.settings, items.blockchainClient)
	require.NotNil(t, reader)
	t.Cleanup(func() { lanereader.Start(context.Background(), nil, test.CreateBaseTestSettings(t), nil) })

	t.Cleanup(func() {
		if t.Failed() {
			logger.dump(t, 150)
		}
	})

	return &laneProof{items: items, store: store, stp: stp, log: logger, blobs: blobs, reader: reader, positions: map[chainhash.Hash]uint64{}, coinbases: map[chainhash.Hash]*bt.Tx{}, rows: map[chainhash.Hash]lane.BlockRows{}}
}

// create stores tx at lane position pos, spending its inputs when spend is set.
func (proof *laneProof) create(t *testing.T, tx *bt.Tx, height uint32, pos uint64, spend bool) {
	t.Helper()

	proof.positions[*tx.TxIDChainHash()] = pos

	if spend {
		_, _, err := proof.store.SpendAndCreate(t.Context(), tx, height, utxo.WithLanePosition(pos))
		require.NoError(t, err)

		return
	}

	_, err := proof.store.Create(t.Context(), tx, height, utxo.WithLanePosition(pos))
	require.NoError(t, err)
}

// storeBlock adds a block on parent holding txs, each created already, with a coinbase of its own
// and real subtree files. The block's lane rows go in before its mined_set, as the mined step does:
// the coinbase position and the positions of txs.
func (proof *laneProof) storeBlock(t *testing.T, parent *model.BlockHeader, nonce uint32, txs ...*bt.Tx) *model.BlockHeader {
	t.Helper()

	header := proof.addBlock(t, parent, nonce, txs...)
	proof.insertRows(t, header, txs...)
	setBlockMinedSetAtCurrentGeneration(t.Context(), t, proof.items, header.Hash())

	return header
}

// storeBlockWithoutRows adds a block as storeBlock does, but its lane rows are not stored yet, so
// the lane index cannot judge a position on a chain that ends at it. insertRows stores them later.
func (proof *laneProof) storeBlockWithoutRows(t *testing.T, parent *model.BlockHeader, nonce uint32, txs ...*bt.Tx) *model.BlockHeader {
	t.Helper()

	header := proof.addBlock(t, parent, nonce, txs...)
	setBlockMinedSetAtCurrentGeneration(t.Context(), t, proof.items, header.Hash())

	return header
}

// addBlock adds a block on parent holding txs, each created already, with a coinbase of its own and
// real subtree files, and no lane rows.
func (proof *laneProof) addBlock(t *testing.T, parent *model.BlockHeader, nonce uint32, txs ...*bt.Tx) *model.BlockHeader {
	t.Helper()
	ctx := t.Context()

	header := buildChain(parent, 1, nonce)[0]
	block := &model.Block{Header: header, CoinbaseTx: coinbaseTxForHeader(t, header), TransactionCount: uint64(len(txs)) + 1, Subtrees: []*chainhash.Hash{}}

	if len(txs) > 0 {
		leaves := 2
		for leaves < len(txs)+1 {
			leaves *= 2
		}

		tree, err := subtree.NewTreeByLeafCount(leaves)
		require.NoError(t, err)
		require.NoError(t, tree.AddCoinbaseNode())

		for _, tx := range txs {
			require.NoError(t, tree.AddNode(*tx.TxIDChainHash(), 1, uint64(len(tx.Bytes()))))
		}

		treeBytes, err := tree.Serialize()
		require.NoError(t, err)
		require.NoError(t, proof.items.blobStore.Set(ctx, tree.RootHash()[:], fileformat.FileTypeSubtree, treeBytes))

		subtreeMeta := subtree.NewSubtreeMeta(tree)
		for _, tx := range txs {
			require.NoError(t, subtreeMeta.SetTxInpointsFromTx(tx))
		}

		metaBytes, err := subtreeMeta.Serialize()
		require.NoError(t, err)
		require.NoError(t, proof.items.blobStore.Set(ctx, tree.RootHash()[:], fileformat.FileTypeSubtreeMeta, metaBytes))

		block.Subtrees = []*chainhash.Hash{tree.RootHash()}
	}

	require.NoError(t, proof.items.blockchainClient.AddBlock(ctx, block, "", blockchainoptions.WithSubtreesSet(true), blockchainoptions.WithMinedSet(false)))
	proof.coinbases[*header.Hash()] = block.CoinbaseTx

	return header
}

// insertRows stores the lane rows of the block header: the coinbase position and the positions of
// txs.
func (proof *laneProof) insertRows(t *testing.T, header *model.BlockHeader, txs ...*bt.Tx) {
	t.Helper()
	ctx := t.Context()

	_, meta, err := proof.items.blockchainClient.GetBlockHeader(ctx, header.Hash())
	require.NoError(t, err)

	bitmaps := lane.LaneBitmaps{}

	for _, tx := range txs {
		pos, known := proof.positions[*tx.TxIDChainHash()]
		require.True(t, known, "the tx has a lane position")

		laneNum, within := lane.Unpack(pos)
		if bitmaps[laneNum] == nil {
			bitmaps[laneNum] = roaring64.New()
		}

		bitmaps[laneNum].Add(within)
	}

	rows, err := lane.BuildBlockRows([]lane.LaneBitmaps{bitmaps, lane.CoinbaseLaneBitmaps(meta.ID)})
	require.NoError(t, err)
	require.NoError(t, proof.items.blockchainClient.InsertLaneMapRows(ctx, header.Hash(), rows.Rows))
	proof.rows[*header.Hash()] = rows
}

// installBlockByBlockIndex makes the process's lane index one built from the rows of chain, block by
// block and not from genesis. Such an index cannot judge a position of a lane none of its rows
// holds (IndexSnapshot.BeforeStart), though it judges the lanes it holds.
func (proof *laneProof) installBlockByBlockIndex(t *testing.T, chain ...*model.BlockHeader) {
	t.Helper()

	idx := lane.NewIndex(proof.reader.FoldDepth())

	for _, header := range chain {
		_, meta, err := proof.items.blockchainClient.GetBlockHeader(t.Context(), header.Hash())
		require.NoError(t, err)

		// The genesis block has no rows, and holds only its coinbase.
		block := lane.IndexBlock{ID: meta.ID, Height: meta.Height, Hash: *header.Hash(), Parent: *header.HashPrevBlock}
		if len(proof.rows[*header.Hash()].Rows) == 0 {
			block.TxCount = 1
		}

		require.NoError(t, idx.AddBlock(block, proof.rows[*header.Hash()].Rows))
	}

	require.NoError(t, idx.SetTip(*chain[len(chain)-1].Hash()))
	lanereader.InstallIndex(ulogger.TestLogger{}, idx)
}

// requireJudgement asserts what the process's lane index says of tx's position on the chain ending
// at tip: whether it judges it, and when it does, that no row of the chain takes it.
func (proof *laneProof) requireJudgement(t *testing.T, tx *bt.Tx, tip *model.BlockHeader, wantJudged bool) {
	t.Helper()

	snap := lanereader.Current().Snapshot()
	require.NotNil(t, snap)

	view, held := snap.ViewFrom(*tip.Hash())
	require.True(t, held, "precondition: the lane index holds the block %s", tip.Hash())

	taken, judged := lanereader.JudgeTaken(snap, view, proof.positions[*tx.TxIDChainHash()])
	require.Equal(t, wantJudged, judged, "precondition: the lane index judging the position")
	require.False(t, taken, "precondition: no row of the chain takes the position")
}

// waitForIndexTip waits for the lane index to hold tip as its tip, with a row for every block of
// its main chain.
func (proof *laneProof) waitForIndexTip(t *testing.T, tip *model.BlockHeader) {
	t.Helper()

	_, meta, err := proof.items.blockchainClient.GetBlockHeader(t.Context(), tip.Hash())
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		snap := proof.reader.Snapshot()

		return snap != nil && snap.TipID() == meta.ID && snap.MainBlocksWithoutRows() == 0
	}, 30*time.Second, 25*time.Millisecond, "the lane index follows the best block %s", tip.Hash())
}

// requireLaneMined asserts what lanes leaves of a tx the block miner took: no block IDs, a valid
// lane position, and the lane index judging, on the chain ending at miner, that a row took the
// position. It is the precondition of a test that no write of a mined state exists.
func (proof *laneProof) requireLaneMined(t *testing.T, tx *bt.Tx, miner *model.BlockHeader) {
	t.Helper()

	data, err := proof.store.Get(t.Context(), tx.TxIDChainHash(), fields.BlockIDs, fields.LanePosition)
	require.NoError(t, err)
	require.Empty(t, data.BlockIDs, "precondition: no block ID is written")
	require.True(t, lane.Valid(data.LanePosition), "precondition: the lane position is valid")

	snap := proof.reader.Snapshot()
	require.NotNil(t, snap)

	view, held := snap.ViewFrom(*miner.Hash())
	require.True(t, held, "precondition: the lane index holds the block %s", miner.Hash())

	taken, judged := lanereader.JudgeTaken(snap, view, data.LanePosition)
	require.True(t, judged, "precondition: the lane index judges the position on the chain of %s", miner.Hash())
	require.True(t, taken, "precondition: a row of the chain of %s takes the position", miner.Hash())
}

// requireLaneNotTaken asserts the lane index judges that no row of the chain ending at tip takes tx's
// position.
func (proof *laneProof) requireLaneNotTaken(t *testing.T, tx *bt.Tx, tip *model.BlockHeader) {
	t.Helper()

	snap := proof.reader.Snapshot()
	require.NotNil(t, snap)

	view, held := snap.ViewFrom(*tip.Hash())
	require.True(t, held, "precondition: the lane index holds the block %s", tip.Hash())

	taken, judged := lanereader.JudgeTaken(snap, view, proof.positions[*tx.TxIDChainHash()])
	require.True(t, judged, "precondition: the lane index judges the position on the chain of %s", tip.Hash())
	require.False(t, taken, "precondition: no row of the chain of %s takes the position", tip.Hash())
}

// moveTo runs announcement passes until block assembly is on target.
func (proof *laneProof) moveTo(t *testing.T, target *model.BlockHeader) {
	t.Helper()

	for range 6 {
		if tip, _ := proof.items.blockAssembler.CurrentBlock(); tip.Hash().IsEqual(target.Hash()) {
			return
		}

		proof.items.blockAssembler.processNewBlockAnnouncement(t.Context())
	}

	requireBlockAssemblyTip(t, proof.items, target)
}

// restart starts a new block assembler on the same stores, as a restart does, after stopping the
// old one's subtree processor, and returns it with its log.
func (proof *laneProof) restart(t *testing.T) (*BlockAssembler, *laneLog) {
	t.Helper()

	return proof.restartOn(t, proof.store)
}

// restartOn is restart on store, which a test wraps to change what the stores write.
func (proof *laneProof) restartOn(t *testing.T, store utxo.Store) (*BlockAssembler, *laneLog) {
	t.Helper()

	proof.items.blockAssembler.subtreeProcessor.Stop(context.Background())

	logger := &laneLog{}

	restarted, err := NewBlockAssembler(t.Context(), logger, proof.items.blockAssembler.settings, gocore.NewStat("test"), store, proof.items.blobStore, proof.items.blockchainClient, make(chan subtreeprocessor.NewSubtreeRequest, 10))
	require.NoError(t, err)
	restarted.SetSkipWaitForPendingBlocks(true)

	t.Cleanup(func() { restarted.subtreeProcessor.Stop(context.Background()) })
	require.NoError(t, restarted.Start(t.Context()))

	return restarted, logger
}

// addFillerTxs adds count txs that spend nothing the stores hold to the pool, so the pool's subtrees
// before them are complete: a mining candidate holds only complete subtrees.
func (proof *laneProof) addFillerTxs(t *testing.T, count int) {
	t.Helper()

	nodes := make([]subtree.Node, count)
	inpoints := make([]*subtree.TxInpoints, count)

	for index := range count {
		nodes[index] = subtree.Node{Hash: chainhash.HashH([]byte(fmt.Sprintf("filler %d", index))), Fee: 1, SizeInBytes: 250}
		inpoints[index] = &subtree.TxInpoints{}
	}

	proof.stp.AddBatch(nodes, inpoints)

	require.Eventually(t, func() bool {
		return proof.stp.GetCurrentTxMap().Exists(nodes[count-1].Hash)
	}, 5*time.Second, 10*time.Millisecond, "the pool holds the filler txs")
}

// addToPool puts tx in block assembly's pool at its lane position and waits until the pool holds it.
func (proof *laneProof) addToPool(t *testing.T, tx *bt.Tx) {
	t.Helper()

	inpoints, err := subtree.NewTxInpointsFromTx(tx)
	require.NoError(t, err)
	require.Equal(t, subtreeprocessor.Admitted, proof.stp.AddPositionedBatchBounded([]subtree.Node{{Hash: *tx.TxIDChainHash(), Fee: 1, SizeInBytes: uint64(len(tx.Bytes()))}}, []*subtree.TxInpoints{&inpoints}, false, nil, []uint64{proof.positions[*tx.TxIDChainHash()]}))
	require.Eventually(t, func() bool { return proof.inPool(tx) }, 5*time.Second, 10*time.Millisecond, "precondition: block assembly holds the tx")
}

// inPool reports whether block assembly's pool holds tx.
func (proof *laneProof) inPool(tx *bt.Tx) bool {
	return proof.items.blockAssembler.subtreeProcessor.GetCurrentTxMap().Exists(*tx.TxIDChainHash())
}

// laneSkippedFork is block assembly on A1 at lanes. F, a block on A1, took Y, which block assembly
// never held; F was the best tip for a moment, then C2 and C3 on A1, without Y, overtook it.
type laneSkippedFork struct {
	*laneProof
	genesis, a1, f, c2, c3 *model.BlockHeader
	y                      *bt.Tx
	// shared is a tx both F and C2 took, and stamped a creating record F took, when the shape asks.
	shared, stamped, late *bt.Tx
}

// laneForkShape varies the chain skippedForkAtLanesShaped builds.
type laneForkShape struct {
	// indexBehind stores C3 with its lane rows missing, so the lane index cannot judge a position
	// on the best chain until landRows stores them.
	indexBehind bool
	// shared adds a tx that both F and C2 took.
	shared bool
	// neverBest stores F after C3, so F never was the best tip.
	neverBest bool
	// otherLane puts Y in lane 2 instead of lane 1.
	otherLane bool
	// stamped adds a creating record that F took, stamped markOwed; stampedOnBest has C2 take it too;
	// unstamped leaves it without the stamp.
	stamped, stampedOnBest, unstamped bool
	// lateTx adds a tx only F took, which a block that joins the best chain later can take.
	lateTx bool
}

// skippedForkAtLanesShaped builds that chain as shape asks. By default Y's only mined state is a lane
// row of F, and Y spends the funding tx, which A1's row took.
func skippedForkAtLanesShaped(t *testing.T, aero laneStoreOpener, shape laneForkShape) *laneSkippedFork {
	t.Helper()
	ctx := t.Context()

	proof := newLaneProof(t, aero)
	genesis := genesisHeader(t, proof.items)

	funding := laneTestTx(t, 7001)
	proof.create(t, funding, 1, lane.Pack(1, 5), false)

	yPosition := lane.Pack(1, 9)
	if shape.otherLane {
		yPosition = lane.Pack(2, 9)
	}

	y := laneTestChild(t, funding)
	proof.create(t, y, 1, yPosition, true)

	a1Txs, forkTxs, rivalTxs := []*bt.Tx{funding}, []*bt.Tx{y}, []*bt.Tx(nil)
	fork := &laneSkippedFork{laneProof: proof, y: y, genesis: genesis}

	if shape.shared {
		fork.shared = laneTestTx(t, 7003)
		proof.create(t, fork.shared, 1, lane.Pack(1, 11), false)

		forkTxs, rivalTxs = append(forkTxs, fork.shared), append(rivalTxs, fork.shared)
	}

	if shape.stamped {
		parent := laneTestTx(t, 7002)
		proof.create(t, parent, 1, lane.Pack(1, 6), false)

		fork.stamped = proof.createCreating(t, parent, lane.Pack(1, 10), !shape.unstamped)
		a1Txs, forkTxs = append(a1Txs, parent), append(forkTxs, fork.stamped)

		if shape.stampedOnBest {
			rivalTxs = append(rivalTxs, fork.stamped)
		}
	}

	if shape.lateTx {
		fork.late = laneTestTx(t, 7004)
		proof.create(t, fork.late, 1, lane.Pack(1, 12), false)

		forkTxs = append(forkTxs, fork.late)
	}

	fork.a1 = proof.storeBlock(t, genesis, 100000, a1Txs...)
	proof.waitForIndexTip(t, fork.a1)

	if !shape.neverBest {
		fork.f = proof.storeBlock(t, fork.a1, 101000, forkTxs...)
		proof.waitForIndexTip(t, fork.f)
		proof.requireLaneMined(t, y, fork.f)
	}

	fork.c2 = proof.storeBlock(t, fork.a1, 102000, rivalTxs...)

	if shape.indexBehind {
		fork.c3 = proof.storeBlockWithoutRows(t, fork.c2, 102001)
	} else {
		fork.c3 = proof.storeBlock(t, fork.c2, 102001)
	}

	if shape.neverBest {
		fork.f = proof.storeBlock(t, fork.a1, 101000, forkTxs...)
	}

	best, _, err := proof.items.blockchainClient.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	require.Equal(t, fork.c3.Hash().String(), best.Hash().String(), "precondition: C3 is the best tip")

	if !shape.indexBehind {
		proof.waitForIndexTip(t, fork.c3)
		proof.requireLaneNotTaken(t, y, fork.c3)
	}

	if !shape.neverBest {
		proof.requireLaneMined(t, y, fork.f)
	}

	require.NoError(t, proof.store.SetBlockHeight(2))

	proof.items.blockAssembler.setBestBlockHeader(fork.a1, 1)
	proof.stp.InitCurrentBlockHeader(fork.a1)

	require.False(t, proof.inPool(y), "precondition: block assembly never held Y")

	return fork
}

// landRows stores the lane rows of C3 that indexBehind left out, and waits for the lane index to
// hold them.
func (fork *laneSkippedFork) landRows(t *testing.T) {
	t.Helper()

	fork.insertRows(t, fork.c3)
	fork.waitForIndexTip(t, fork.c3)
	fork.requireLaneNotTaken(t, fork.y, fork.c3)
}

// followFromGenesis makes the process's lane index one that follows the chain from genesis, and
// waits for it to hold tip.
func (fork *laneSkippedFork) followFromGenesis(t *testing.T, tip *model.BlockHeader) {
	t.Helper()

	_, meta, err := fork.items.blockchainClient.GetBlockHeader(t.Context(), tip.Hash())
	require.NoError(t, err)

	lanereader.Start(t.Context(), ulogger.TestLogger{}, fork.items.blockAssembler.settings, fork.items.blockchainClient)
	require.Eventually(t, func() bool {
		snap := lanereader.Current().Snapshot()

		return snap != nil && snap.TipID() == meta.ID && snap.MainBlocksWithoutRows() == 0
	}, 30*time.Second, 25*time.Millisecond, "the lane index follows the chain to %s", tip.Hash())
}

// createCreating stores a creating record that spends parent's first output. With stamp set, it
// stamps it markOwed the way a mark on does for one whose only input a rival took.
func (proof *laneProof) createCreating(t *testing.T, parent *bt.Tx, pos uint64, stamp bool) *bt.Tx {
	t.Helper()
	ctx := t.Context()

	stuck := laneTestChild(t, parent)
	proof.positions[*stuck.TxIDChainHash()] = pos

	store, ok := proof.store.(*utxoaerospike.Store)
	require.True(t, ok, "creating records are the Aerospike store's")

	created, err := store.Create(ctx, stuck, 1, utxo.WithCreating(true), utxo.WithLanePosition(pos))
	require.NoError(t, err)

	if stamp {
		rival := laneTestChild(t, parent)
		rival.Outputs[0].Satoshis = 400

		_, err = store.Spend(ctx, rival, 2, utxo.IgnoreFlags{SkipUTXOHashCheck: true})
		require.NoError(t, err)
		require.NoError(t, proof.store.ReleaseSpendLease(ctx, stuck.TxIDChainHash(), created.Attempt, created.Attempt))
		require.Error(t, proof.store.MarkTransactionsOnLongestChain(ctx, []chainhash.Hash{*stuck.TxIDChainHash()}, true))
	}

	require.Equal(t, stamp, proof.stampOf(t, stuck).MarkOwed, "precondition: the creating record is stamped as asked")

	return stuck
}

// stampOf reads the creating state of tx.
func (proof *laneProof) stampOf(t *testing.T, tx *bt.Tx) *meta.Data {
	t.Helper()

	data, err := proof.store.Get(t.Context(), tx.TxIDChainHash(), fields.MarkOwed, fields.Creating, fields.UnminedSince)
	require.NoError(t, err)

	return data
}

// At lanes a tx only a skipped fork block took has no mined write to undo and no unmined_since to
// clear, so it reaches the pool by the replay moving onto the block and back, or by a reset or a
// restart loading it by the rows.
func TestFollowBestHeader_AtLanesPoolsTheTxOnlyASkippedTipTook(t *testing.T) {
	aero := newLaneAerospike(t)

	for _, tc := range []struct {
		name  string
		shape laneForkShape
		// orderServed leaves the blockchain client serving the best-tip order, with the replay
		// position on A1, so the replay moves onto F and back.
		orderServed bool
		// then is what runs after the pass: "" nothing, "reset" a reset, "full reset" a reset that
		// also runs the full reset's consistency scan, "restart" a new block assembler on the stores.
		then string
		// markWritesNothing makes the mark off the longest chain write nothing, as utxoset's does at
		// lanes, and caps the reload's window so it starts after Y's record was written: the window does
		// not return Y, and the reload reads it by hash.
		markWritesNothing bool
		// windowPagesY makes the window read return a pagination record with Y's hash, as Aerospike
		// does for a paged record, instead of Y's master: the reload must still read Y by hash.
		windowPagesY bool
		// utxoset runs the pass on a real utxoset store, whose mark off writes nothing.
		utxoset bool
	}{
		{name: "best-tip order not served"},
		{name: "replay moves onto the tip and back", orderServed: true},
		{name: "reset after the pass", then: "reset"},
		{name: "full reset after the pass", then: "full reset"},
		{name: "restart after the pass", then: "restart"},
		{name: "fork block that never was the best tip", shape: laneForkShape{neverBest: true}},
		{name: "mark writes nothing and the window misses Y", markWritesNothing: true},
		{name: "window returns only a pagination record of Y", windowPagesY: true},
		{name: "utxoset store", utxoset: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var opener laneStoreOpener = aero
			if tc.utxoset {
				opener = laneUtxoset{}
			}

			fork := skippedForkAtLanesShaped(t, opener, tc.shape)
			items := fork.items
			ba := items.blockAssembler
			ctx := t.Context()
			loadsBefore := fork.log.count("reading the lane window")

			if tc.markWritesNothing {
				fork.markWritesNothing()
			}

			paged := &pageOnlyWindowStore{Store: ba.utxoStore, hash: *fork.y.TxIDChainHash()}
			if tc.windowPagesY {
				ba.utxoStore = paged
			}

			if tc.orderServed {
				startReplayAt(t, items, fork.a1, 1)
			} else {
				ba.blockchainClient = &noBestTipOrderClient{ClientI: items.blockchainClient}
			}

			ba.processNewBlockAnnouncement(ctx)

			_, marked := ba.skippedForkBlocksMarked[*fork.f.Hash()]
			t.Logf("after the pass: skippedForkReloadPending=%v skippedForkMarkPending=%v F in skippedForkBlocksMarked=%v Y in the pool=%v", ba.skippedForkReloadPending, ba.skippedForkMarkPending, marked, fork.inPool(fork.y))

			requireBlockAssemblyTip(t, items, fork.c3)
			require.Empty(t, ba.skippedForkRecheck, "the lane index judged every tx, none is left for the recheck")

			if tc.orderServed {
				require.Positive(t, fork.log.count("replaying best tip change"), "the replay moved onto the skipped block")
			}

			if tc.then == "" {
				require.True(t, fork.inPool(fork.y), "the pool holds Y, which only F took")

				if tc.windowPagesY {
					require.Equal(t, [][]chainhash.Hash{{*fork.y.TxIDChainHash()}}, paged.onlyReads, "the reload read Y by hash")
					require.False(t, ba.skippedForkWorkOwed(), "nothing is owed")
					require.Empty(t, ba.skippedForkPoolable, "the load that read Y by hash cleared it")
				}

				if tc.utxoset {
					require.False(t, ba.skippedForkWorkOwed(), "nothing is owed")
					require.Empty(t, ba.skippedForkPoolable, "the load that read Y cleared it")
				}

				if tc.markWritesNothing {
					require.Equal(t, 1, fork.log.count("the lane window did not return 1 transactions of skipped fork blocks"), "the window missed Y and the reload read it by hash")
					require.False(t, ba.skippedForkWorkOwed(), "nothing is owed")
					require.Empty(t, ba.skippedForkPoolable, "the load that read Y by hash cleared it")
				}

				// A fork block that never was the best tip is read as one that was, at the cost of a reload.
				if tc.shape.neverBest {
					require.Equal(t, 1, fork.log.count("reading the lane window")-loadsBefore, "the pass reloaded the pool once")
					require.Contains(t, ba.skippedForkBlocksMarked, *fork.f.Hash(), "F is recorded")
				}

				return
			}

			pool, loads := ba, fork.log

			switch tc.then {
			case "reset", "full reset":
				answer := make(chan error, 1)
				ba.handleResetRequests(ctx, resetRequest{FullReset: tc.then == "full reset", ErrCh: answer})
				require.NoError(t, <-answer)
			case "restart":
				pool, loads = fork.restart(t)
			}

			require.Positive(t, loads.count("reading the lane window"), "the load of the unmined transactions read the lane window")

			if tc.then == "full reset" {
				require.Positive(t, loads.count("fixUnminedSinceInconsistencies] not run at utxostore_laneMigration=lanes"), "the full reset's consistency scan stands down at lanes")
			}

			require.Empty(t, pool.skippedForkRecheck, "the lane index judged every tx, none is left for the recheck")
			require.True(t, pool.subtreeProcessor.GetCurrentTxMap().Exists(*fork.y.TxIDChainHash()), "the pool holds Y after the %s", tc.then)
		})
	}
}

// While the lane index lacks C3's rows the pass cannot judge F's tx: it keeps F for a later run and
// leaves the mark pending. Then a run once the rows land pools Y, and so does a restart, which loses
// the in-memory list of what waits; F's subtree going first gives F up and drops its entry.
func TestFollowBestHeader_AtLanesIndexBehindKeepsTheForkBlockForALaterRun(t *testing.T) {
	aero := newLaneAerospike(t)

	for _, then := range []string{"run", "restart", "subtree gone", "below the floor"} {
		t.Run(then, func(t *testing.T) {
			fork := skippedForkAtLanesShaped(t, aero, laneForkShape{indexBehind: true})
			items := fork.items
			ba := items.blockAssembler
			ctx := t.Context()

			// Where F is given up for good, the window does not hold Y's record, so the reload it owes must read Y by hash.
			givenUp := then == "subtree gone" || then == "below the floor"
			if givenUp {
				fork.markWritesNothing()
			}

			ba.blockchainClient = &noBestTipOrderClient{ClientI: items.blockchainClient}
			ba.processNewBlockAnnouncement(ctx)

			requireBlockAssemblyTip(t, items, fork.c3)

			_, marked := ba.skippedForkBlocksMarked[*fork.f.Hash()]
			require.False(t, marked, "F is not recorded, so a later run reads it again")
			require.True(t, ba.skippedForkMarkPending, "the mark is still owed")
			require.Contains(t, ba.skippedForkRecheck, *fork.y.TxIDChainHash(), "the index could not judge Y")
			require.Equal(t, []chainhash.Hash{*fork.y.TxIDChainHash()}, ba.skippedForkUnjudged[*fork.f.Hash()].hashes, "F keeps Y, the tx that waits for the index")
			require.False(t, fork.inPool(fork.y), "Y waits for the index")

			if then == "subtree gone" {
				block, err := items.blockchainClient.GetBlock(ctx, fork.f.Hash())
				require.NoError(t, err)
				require.Len(t, block.Subtrees, 1)
				require.NoError(t, items.blobStore.Del(ctx, block.Subtrees[0][:], fileformat.FileTypeSubtree))

				// F is given up for good, so the reload the pass owes pools Y, which the index judges once its rows land.
				fork.landRows(t)

				ba.skippedForkMarkRetryAt = time.Time{}
				ba.processNewBlockAnnouncement(ctx)

				require.Contains(t, ba.skippedForkBlocksMarked, *fork.f.Hash(), "F is given up")
				require.NotContains(t, ba.skippedForkUnjudged, *fork.f.Hash(), "F's entry is dropped with it")
				require.True(t, fork.inPool(fork.y), "the pool holds Y")
				require.Equal(t, 1, fork.log.count("the lane window did not return 1 transactions of skipped fork blocks"), "the window missed Y and the reload read it by hash")
				require.False(t, ba.skippedForkWorkOwed(), "nothing is owed")
				require.Empty(t, ba.skippedForkPoolable, "the load that read Y by hash cleared it")

				return
			}

			// F falls below the floor of the mark, which then reads it no more: the reload it owes
			// pools Y, which the index judges once its rows land.
			if then == "below the floor" {
				ba.settings.SubtreeValidation.BlockHeightRetentionAdjustment = 2 - int32(ba.settings.GlobalBlockHeightRetention) //nolint:gosec // a test retention
				require.Equal(t, uint32(3), ba.skippedForkMarkFloor(3), "precondition: F, at height 2, is below the floor")
			}

			fork.landRows(t)

			if then == "below the floor" {
				ba.skippedForkMarkRetryAt = time.Time{}
				ba.processNewBlockAnnouncement(ctx)

				require.True(t, fork.inPool(fork.y), "the pool holds Y")
				require.Equal(t, 1, fork.log.count("the lane window did not return 1 transactions of skipped fork blocks"), "the window missed Y and the reload read it by hash")
				require.False(t, ba.skippedForkWorkOwed(), "nothing is owed")
				require.Empty(t, ba.skippedForkUnjudged, "nothing waits for the index")

				return
			}

			if then == "restart" {
				ba, _ = fork.restart(t)
			} else {
				ba.skippedForkMarkRetryAt = time.Time{}
				ba.processNewBlockAnnouncement(ctx)
			}

			_, marked = ba.skippedForkBlocksMarked[*fork.f.Hash()]
			require.True(t, marked, "F is recorded once the index judged its txs")
			require.False(t, ba.skippedForkMarkPending, "nothing is owed")
			require.False(t, ba.skippedForkReloadPending, "no pool reload is owed")
			require.Empty(t, ba.skippedForkRecheck, "the index judged every tx")
			require.Empty(t, ba.skippedForkUnjudged, "nothing waits for the index")
			require.True(t, ba.subtreeProcessor.GetCurrentTxMap().Exists(*fork.y.TxIDChainHash()), "the pool holds Y, which only F took")
		})
	}
}

// While the lane index cannot judge one position of F, a later pass looks up only that tx and does
// not read F's subtrees again. Z, which it judges, is creating and never pooled.
func TestFollowBestHeader_AtLanesPartlyJudgedForkBlockIsLookedUpWithoutReadingItsSubtreesAgain(t *testing.T) {
	aero := newLaneAerospike(t)
	fork := skippedForkAtLanesShaped(t, aero, laneForkShape{stamped: true, otherLane: true})
	items := fork.items
	ba := items.blockAssembler
	ctx := t.Context()

	const reload = "reading the lane window"

	// Z is in lane 1, which the index holds, and Y in lane 2, which it holds nothing of.
	fork.installBlockByBlockIndex(t, fork.genesis, fork.a1, fork.c2, fork.c3)
	fork.requireJudgement(t, fork.stamped, fork.c3, true)
	fork.requireJudgement(t, fork.y, fork.c3, false)

	reads := &blockReadCounter{ClientI: items.blockchainClient}
	ba.blockchainClient = &noBestTipOrderClient{ClientI: reads}
	loadsBefore := fork.log.count(reload)

	ba.processNewBlockAnnouncement(ctx)

	for range 2 {
		readsBefore := reads.readsOf(fork.f)
		ba.skippedForkMarkRetryAt = time.Time{}
		ba.processNewBlockAnnouncement(ctx)

		// One read checks that F's subtree files are there; listing F's txs would take a second.
		require.Equal(t, readsBefore+1, reads.readsOf(fork.f), "a later pass did not read F's txs again")
	}

	requireBlockAssemblyTip(t, items, fork.c3)
	require.Zero(t, fork.log.count(reload)-loadsBefore, "nothing is poolable: Z is creating and Y is unjudged")
	require.NotContains(t, ba.skippedForkBlocksMarked, *fork.f.Hash(), "F is not recorded")
	require.True(t, ba.skippedForkMarkPending, "the mark is still owed")
	require.Equal(t, []chainhash.Hash{*fork.y.TxIDChainHash()}, ba.skippedForkUnjudged[*fork.f.Hash()].hashes, "F keeps Y")
	require.False(t, fork.inPool(fork.stamped), "the pool does not hold a creating record")

	// A lane index that follows the chain from genesis judges Y.
	lanereader.Start(ctx, ulogger.TestLogger{}, ba.settings, items.blockchainClient)
	require.Eventually(t, func() bool {
		snap := lanereader.Current().Snapshot()

		return snap != nil && snap.MainBlocksWithoutRows() == 0 && snap.TipID() != 0
	}, 30*time.Second, 25*time.Millisecond, "the lane index follows the chain")
	fork.requireJudgement(t, fork.y, fork.c3, true)

	ba.skippedForkMarkRetryAt = time.Time{}
	ba.processNewBlockAnnouncement(ctx)

	require.Contains(t, ba.skippedForkBlocksMarked, *fork.f.Hash(), "F is recorded once Y is judged")
	require.Empty(t, ba.skippedForkUnjudged, "nothing waits for the index")
	require.False(t, ba.skippedForkMarkPending, "nothing is owed")
	require.True(t, fork.inPool(fork.y), "the pool holds Y, which only F took")
	require.Equal(t, 1, fork.log.count(reload)-loadsBefore, "the pool was reloaded once, for Y")
}

// A tx both F and the best chain took is not pooled by the pass, and the pass reloads the pool once
// for the tx only F took, not again on a further pass.
func TestFollowBestHeader_AtLanesPassPoolsOnlyWhatTheBestChainLacksAndReloadsOnce(t *testing.T) {
	aero := newLaneAerospike(t)
	fork := skippedForkAtLanesShaped(t, aero, laneForkShape{shared: true})
	items := fork.items
	ba := items.blockAssembler
	ctx := t.Context()

	const reload = "reading the lane window"

	ba.blockchainClient = &noBestTipOrderClient{ClientI: items.blockchainClient}
	loadsBefore := fork.log.count(reload)

	ba.processNewBlockAnnouncement(ctx)

	requireBlockAssemblyTip(t, items, fork.c3)
	require.True(t, fork.inPool(fork.y), "the pool holds Y, which only F took")
	require.False(t, fork.inPool(fork.shared), "C2 took the shared tx too, so the pool does not hold it")
	require.Equal(t, 1, fork.log.count(reload)-loadsBefore, "the pass reloaded the pool once")

	ba.skippedForkMarkRetryAt = time.Time{}
	ba.processNewBlockAnnouncement(ctx)
	require.NoError(t, ba.markSkippedForkTxs(ctx, false))

	require.Equal(t, 1, fork.log.count(reload)-loadsBefore, "a further pass did not reload the pool")
	require.True(t, fork.inPool(fork.y), "the pool still holds Y")
	require.False(t, fork.inPool(fork.shared), "the pool still lacks the shared tx")
}

// A creating record F took is left alone by the pass, stamped or not: its stamp is the creating
// sweep's, and the pool never holds it. With Y unjudged, only a creating record could owe a reload.
func TestFollowBestHeader_AtLanesPassLeavesACreatingRecordAndItsStampAlone(t *testing.T) {
	aero := newLaneAerospike(t)

	for _, tc := range []struct {
		name  string
		shape laneForkShape
		// yUnjudged leaves Y, in lane 2, to an index that cannot judge it.
		yUnjudged bool
		// rowsLand stores C3's rows after the first pass, and runs a second. The recheck of a record
		// the index could not judge then finishes its mark off, which removes the stamp (stampGone).
		rowsLand, stampGone bool
	}{
		{name: "a row of the best chain also takes it", shape: laneForkShape{stamped: true, stampedOnBest: true}},
		{name: "the index cannot judge it", shape: laneForkShape{stamped: true, indexBehind: true}, rowsLand: true, stampGone: true},
		{name: "no row of the best chain takes it", shape: laneForkShape{stamped: true}},
		{name: "it carries no stamp", shape: laneForkShape{stamped: true, unstamped: true, otherLane: true}, yUnjudged: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fork := skippedForkAtLanesShaped(t, aero, tc.shape)
			items := fork.items
			ba := items.blockAssembler
			ctx := t.Context()
			wantStamp := !tc.shape.unstamped

			if tc.yUnjudged {
				fork.installBlockByBlockIndex(t, fork.genesis, fork.a1, fork.c2, fork.c3)
				fork.requireJudgement(t, fork.stamped, fork.c3, true)
				fork.requireJudgement(t, fork.y, fork.c3, false)
			}

			ba.blockchainClient = &noBestTipOrderClient{ClientI: items.blockchainClient}
			loadsBefore := fork.log.count("reading the lane window")
			reads := &recordingUtxoStore{Store: ba.utxoStore}
			ba.utxoStore = reads

			ba.processNewBlockAnnouncement(ctx)

			requireBlockAssemblyTip(t, items, fork.c3)

			after := fork.stampOf(t, fork.stamped)
			require.Equal(t, wantStamp, after.MarkOwed, "the stamp after the pass")
			require.True(t, after.Creating, "the record is still creating")
			require.False(t, fork.inPool(fork.stamped), "the pool does not hold a creating record")

			// Y is judged in the other rows and owes the pool its one reload there.
			if tc.yUnjudged {
				require.Zero(t, fork.log.count("reading the lane window")-loadsBefore, "no reload for a creating record")
				require.False(t, ba.skippedForkReloadPending, "no pool reload is owed for it")
			}

			if tc.rowsLand {
				fork.landRows(t)
				ba.skippedForkMarkRetryAt = time.Time{}
				ba.processNewBlockAnnouncement(ctx)

				after = fork.stampOf(t, fork.stamped)
				require.Equal(t, wantStamp && !tc.stampGone, after.MarkOwed, "the stamp after the pass that follows the rows")
				require.True(t, after.Creating, "the record is still creating")
				require.False(t, fork.inPool(fork.stamped), "the pool does not hold a creating record")
			}

			require.Empty(t, reads.askedFor(fields.UnminedSince), "at lanes no read of a pass asks for unmined_since")
			require.Contains(t, reads.askedFor(fields.Creating), "markSkippedForkTxs", "the mark read F's records")
		})
	}
}

// A fork block that joins the best chain during the mark and also holds a tx the lane index cannot
// judge stays owed: once the index judges the tx, the next run pools it.
func TestFollowBestHeader_AtLanesForkBlockJoiningTheBestChainStillOwesItsUnjudgedTx(t *testing.T) {
	aero := newLaneAerospike(t)
	fork := skippedForkAtLanesShaped(t, aero, laneForkShape{lateTx: true, otherLane: true})
	items := fork.items
	ba := items.blockAssembler
	ctx := t.Context()

	// The late tx is in lane 1, which the index holds, and Y in lane 2, which it holds nothing of.
	fork.installBlockByBlockIndex(t, fork.genesis, fork.a1, fork.c2, fork.c3)
	fork.requireJudgement(t, fork.late, fork.c3, true)
	fork.requireJudgement(t, fork.y, fork.c3, false)

	// The mark's check against the best chain after its write finds a block on C3 that took the late tx.
	client := &noBestTipOrderClient{ClientI: items.blockchainClient}
	ba.blockchainClient = client

	var top *model.BlockHeader

	client.onBestCall = func(int) {
		if top == nil && calledFrom("remarkOnBestChain") {
			top = fork.storeBlock(t, fork.c3, 103000, fork.late)
			fork.installBlockByBlockIndex(t, fork.genesis, fork.a1, fork.c2, fork.c3, top)
		}
	}

	ba.processNewBlockAnnouncement(ctx)

	require.NotNil(t, top, "a block that took the late tx joined the best chain during the mark")
	require.NotContains(t, ba.skippedForkBlocksMarked, *fork.f.Hash(), "F is not recorded")
	require.True(t, ba.skippedForkMarkPending, "the mark is still owed, for Y")
	require.False(t, fork.inPool(fork.y), "Y waits for the index")

	// A lane index that follows the chain from genesis judges Y.
	client.onBestCall = nil
	fork.followFromGenesis(t, top)

	ba.skippedForkMarkRetryAt = time.Time{}
	ba.processNewBlockAnnouncement(ctx)

	requireBlockAssemblyTip(t, items, top)
	require.Contains(t, ba.skippedForkBlocksMarked, *fork.f.Hash(), "F is recorded once Y is judged")
	require.False(t, ba.skippedForkMarkPending, "nothing is owed")
	require.True(t, fork.inPool(fork.y), "the pool holds Y, which only F took")
	require.False(t, fork.inPool(fork.late), "the block that took the late tx keeps it out of the pool")
}

// A fork block whose run ends because a block that joined the best chain took one of the txs waiting
// for the lane index drops that list, so a later run reads the block in full.
func TestFollowBestHeader_AtLanesForkBlockJoiningTheBestChainDropsItsWaitingList(t *testing.T) {
	aero := newLaneAerospike(t)
	fork := skippedForkAtLanesShaped(t, aero, laneForkShape{indexBehind: true, lateTx: true})
	items := fork.items
	ba := items.blockAssembler
	ctx := t.Context()

	client := &noBestTipOrderClient{ClientI: items.blockchainClient}
	ba.blockchainClient = client
	ba.processNewBlockAnnouncement(ctx)

	requireBlockAssemblyTip(t, items, fork.c3)
	require.ElementsMatch(t, []chainhash.Hash{*fork.y.TxIDChainHash(), *fork.late.TxIDChainHash()}, ba.skippedForkUnjudged[*fork.f.Hash()].hashes, "precondition: F waits for the index with both txs")

	// The rows land, and during the mark a block on C3 that took the late tx joins the best chain.
	fork.landRows(t)

	var top *model.BlockHeader

	client.onBestCall = func(int) {
		if top == nil && calledFrom("remarkOnBestChain") {
			top = fork.storeBlock(t, fork.c3, 103000, fork.late)
			fork.waitForIndexTip(t, top)
		}
	}

	ba.skippedForkMarkRetryAt = time.Time{}
	ba.processNewBlockAnnouncement(ctx)

	require.NotNil(t, top, "a block that took the late tx joined the best chain during the mark")
	require.NotContains(t, ba.skippedForkBlocksMarked, *fork.f.Hash(), "F is read in full on a later run")
	require.NotContains(t, ba.skippedForkUnjudged, *fork.f.Hash(), "F's list of waiting txs is dropped")
}

// A mark run that ended before its pool load, as one before a reset or a crash does, leaves a record
// that a restart repeats the mark by, so the start's load reads Y by hash where its window does not.
func TestMarkSkippedForkTxs_AtLanesRunEndedBeforeItsLoadIsRepeatedByARestart(t *testing.T) {
	aero := newLaneAerospike(t)
	fork := skippedForkAtLanesShaped(t, aero, laneForkShape{})
	ba := fork.items.blockAssembler
	store := fork.markWritesNothing()

	// Block assembly is on C3 with its state saved, as after a pass, and its pool lacks Y.
	require.NoError(t, fork.store.SetBlockHeight(3))
	ba.setBestBlockHeader(fork.c3, 3)
	fork.stp.InitCurrentBlockHeader(fork.c3)
	require.NoError(t, ba.SetState(t.Context()))

	require.NoError(t, ba.markSkippedForkTxs(t.Context(), true))
	require.Contains(t, ba.skippedForkPoolable, *fork.y.TxIDChainHash(), "precondition: the load still has to read Y")
	require.False(t, fork.inPool(fork.y), "precondition: the run ended before the load")

	restarted, _ := fork.restartOn(t, store)

	require.True(t, restarted.subtreeProcessor.GetCurrentTxMap().Exists(*fork.y.TxIDChainHash()), "the restarted pool holds Y")
	require.False(t, restarted.skippedForkWorkOwed(), "nothing is owed")

	// The start load read Y, so the record says finished and a further restart marks nothing again.
	state, err := fork.items.blockchainClient.GetState(t.Context(), SkippedForkMarkStateKey)
	require.NoError(t, err)
	require.Equal(t, []byte{0}, state, "the mark's record is written as finished after the load")
}

// A tx a run before a reload marked off the longest chain, or could not judge yet, is read by hash by
// that reload and judged by the rows, whether or not the pool holds it: the window lacks its record.
func TestMarkSkippedForkTxs_AtLanesTxBeforeAReloadIsReadByHashWhetherOrNotThePoolHoldsIt(t *testing.T) {
	aero := newLaneAerospike(t)

	for _, tc := range []struct {
		name string
		// held puts Y in the pool before the run: a reload rebuilds the pool from the window, so it
		// reads Y by hash although the pool holds it.
		held bool
		// judged leaves Y judged by the lane index at the run, as against not yet.
		judged bool
	}{
		{name: "the pool lacks Y"},
		{name: "the pool holds Y", held: true},
		{name: "the pool holds Y, judged at the run", held: true, judged: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fork := skippedForkAtLanesShaped(t, aero, laneForkShape{indexBehind: !tc.judged})
			ba := fork.items.blockAssembler
			ctx := t.Context()

			ba.blockchainClient = &noBestTipOrderClient{ClientI: fork.items.blockchainClient}
			fork.markWritesNothing()

			if tc.held {
				fork.addToPool(t, fork.y)
			}

			require.NoError(t, ba.markSkippedForkTxs(ctx, true))

			if !tc.judged {
				fork.landRows(t)
			}

			answer := make(chan error, 1)
			ba.handleResetRequests(ctx, resetRequest{ErrCh: answer})
			require.NoError(t, <-answer)

			require.True(t, fork.inPool(fork.y), "the pool holds Y")
			require.False(t, ba.skippedForkWorkOwed(), "nothing is owed")
		})
	}
}

// A reload owed for a tx the index cannot judge yet survives a reset that fails before it rotates the
// pool, unless the pool holds the tx already; the pass that follows the rows then has the tx pooled.
func TestFollowBestHeader_AtLanesIndexBehindReloadSurvivesAFailedReset(t *testing.T) {
	aero := newLaneAerospike(t)

	for _, tc := range []struct {
		name string
		// held puts Y in the pool before the reset, so no reload is owed for it.
		held bool
	}{
		{name: "the pool lacks Y"},
		{name: "the pool holds Y", held: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fork := skippedForkAtLanesShaped(t, aero, laneForkShape{indexBehind: true})
			items := fork.items
			ba := items.blockAssembler
			ctx := t.Context()

			client := &noBestTipOrderClient{ClientI: items.blockchainClient}
			ba.blockchainClient = client
			ba.processNewBlockAnnouncement(ctx)

			requireBlockAssemblyTip(t, items, fork.c3)
			require.True(t, ba.skippedForkMarkPending, "precondition: the mark waits for the index")
			require.False(t, fork.inPool(fork.y), "precondition: Y waits for the index")

			if tc.held {
				fork.addToPool(t, fork.y)
			}

			// The reset's own read of the best header fails, before it rotates the pool.
			failed := false
			client.onBestCall = func(n int) {
				if !failed && calledFrom("resetWithResponse") {
					failed = true
					client.failBestCall = n
				}
			}

			answer := make(chan error, 1)
			ba.handleResetRequests(ctx, resetRequest{ErrCh: answer})
			require.ErrorContains(t, <-answer, "error getting best block header", "the reset fails reading the best header")
			require.True(t, failed)
			require.Equal(t, tc.held, fork.inPool(fork.y), "the failed reset left the pool as it was")
			require.Equal(t, !tc.held, ba.skippedForkReloadPending, "a reload is owed only for a tx the pool lacks")

			client.onBestCall, client.failBestCall = nil, 0

			fork.landRows(t)

			ba.skippedForkMarkRetryAt = time.Now().Add(-time.Millisecond)
			ba.processNewBlockAnnouncement(ctx)

			require.True(t, fork.inPool(fork.y), "the pool holds Y")
			require.False(t, ba.skippedForkWorkOwed(), "nothing is owed")
		})
	}
}

// At lanes a tx block assembly holds, which only a fork block whose subtree file is gone took, is
// still in the pool of a restarted block assembler, and a creating record of the best chain keeps its stamp.
func TestFollowBestHeader_AtLanesHeldTxOfAGoneForkBlockSurvivesARestart(t *testing.T) {
	aero := newLaneAerospike(t)
	proof := newLaneProof(t, aero)
	items := proof.items
	ba := items.blockAssembler
	ctx := t.Context()

	genesis := genesisHeader(t, items)

	funding := laneTestTx(t, 7001)
	proof.create(t, funding, 1, lane.Pack(1, 5), false)

	y := laneTestChild(t, funding)
	proof.create(t, y, 1, lane.Pack(1, 9), true)

	// old is a record F2 mined before the switch: it alone carries F2's block ID.
	oldParent := laneTestTx(t, 7005)
	proof.create(t, oldParent, 1, lane.Pack(1, 7), false)
	old := laneTestChild(t, oldParent)
	proof.create(t, old, 1, lane.Pack(1, 11), true)

	// stamped is a creating record the best chain's block C2 took.
	parent := laneTestTx(t, 7002)
	proof.create(t, parent, 1, lane.Pack(1, 6), false)
	stamped := proof.createCreating(t, parent, lane.Pack(1, 10), true)

	a1 := proof.storeBlock(t, genesis, 130000, funding, parent, oldParent)
	proof.waitForIndexTip(t, a1)

	// F2 is stored before A2, so it is the best tip, and the lane index holds it.
	f2 := proof.storeBlock(t, a1, 132000, y)
	proof.waitForIndexTip(t, f2)
	proof.requireLaneMined(t, y, f2)

	a2 := proof.storeBlock(t, a1, 131000)

	c2 := proof.storeBlock(t, a1, 133000, stamped)
	c3 := proof.storeBlock(t, c2, 133001)
	proof.waitForIndexTip(t, c3)
	proof.requireLaneMined(t, y, f2)
	proof.requireLaneMined(t, stamped, c3)
	proof.requireLaneNotTaken(t, y, c3)
	proof.requireLaneNotTaken(t, old, c3)

	_, f2Meta, err := items.blockchainClient.GetBlockHeader(ctx, f2.Hash())
	require.NoError(t, err)
	_, err = proof.store.SetMinedMulti(ctx, []*chainhash.Hash{old.TxIDChainHash()}, utxo.MinedBlockInfo{BlockID: f2Meta.ID, BlockHeight: 2, OnLongestChain: true})
	require.NoError(t, err)

	// F2's subtree file is gone, though its row is there.
	block, err := items.blockchainClient.GetBlock(ctx, f2.Hash())
	require.NoError(t, err)
	require.Len(t, block.Subtrees, 1)
	require.NoError(t, items.blobStore.Del(ctx, block.Subtrees[0][:], fileformat.FileTypeSubtree))

	// Block assembly is on A2 and holds Y.
	require.NoError(t, proof.store.SetBlockHeight(2))
	ba.setBestBlockHeader(a2, 2)
	proof.stp.InitCurrentBlockHeader(a2)

	inpoints, err := subtree.NewTxInpointsFromTx(y)
	require.NoError(t, err)
	require.Equal(t, subtreeprocessor.Admitted, proof.stp.AddPositionedBatchBounded([]subtree.Node{{Hash: *y.TxIDChainHash(), Fee: 1, SizeInBytes: uint64(len(y.Bytes()))}}, []*subtree.TxInpoints{&inpoints}, false, nil, []uint64{proof.positions[*y.TxIDChainHash()]}))
	require.Eventually(t, func() bool { return proof.inPool(y) }, 5*time.Second, 10*time.Millisecond, "precondition: block assembly holds Y")
	proof.addToPool(t, old)

	ba.blockchainClient = &noBestTipOrderClient{ClientI: items.blockchainClient}
	reads := &recordingUtxoStore{Store: ba.utxoStore}
	ba.utxoStore = reads

	ba.processNewBlockAnnouncement(ctx)

	requireBlockAssemblyTip(t, items, c3)
	require.Empty(t, ba.skippedForkRecheck, "the lane index judged every tx, none is left for the recheck")
	t.Logf("after the pass: Y in the pool=%v F2 in skippedForkBlocksMarked=%v skippedForkMarkPending=%v", proof.inPool(y), ba.skippedForkBlocksMarked[*f2.Hash()] != 0, ba.skippedForkMarkPending)
	require.Positive(t, proof.log.count("has no subtree in the subtree store"), "the mark found F2's subtree gone")
	require.Equal(t, 1, proof.log.count("marked 1 held transactions of fork blocks whose subtree is gone"), "the held repair marked old")
	require.Empty(t, reads.askedFor(fields.UnminedSince), "at lanes no read of a pass asks for unmined_since")
	require.Contains(t, reads.askedFor(fields.Creating), "applyHeldRepair", "and the held repair read the record")
	require.True(t, proof.inPool(y), "the pool still holds Y after the pass")
	require.True(t, proof.stampOf(t, stamped).MarkOwed, "the creating record the best chain took keeps its stamp")

	restarted, loads := proof.restart(t)

	require.Positive(t, loads.count("reading the lane window"), "the restart read the lane window")
	require.Empty(t, restarted.skippedForkRecheck, "the lane index judged every tx, none is left for the recheck")
	require.True(t, restarted.subtreeProcessor.GetCurrentTxMap().Exists(*y.TxIDChainHash()), "the restarted pool holds Y")
}
