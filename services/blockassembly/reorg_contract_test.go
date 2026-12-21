// Package blockassembly — adversarial tests for the Chain-Tip and Reorg Contract.
//
// These tests target BA-REORG-NNN in services/blockassembly/spec.md and focus on
// scenarios the existing suite (block_assembler_catchup_test.go) does not cover.
// They are written to break the orchestration layer in BlockAssembler.go against
// the spec, not to re-test the subtree-processor internals (BA-REORG-010/011),
// which are covered under subtreeprocessor/.
//
// Coverage map:
//   - TestHandleReorg_DeepReorgResetNeedsHeightAboveThousand  -> BA-REORG-006 (height term)
//   - TestHandleReorg_ResetsWhenDepthReachesCoinbaseMaturity -> BA-REORG-006 (depth boundary)
//   - TestProcessNewBlockAnnouncement_FailureLeavesRunningAndTip -> BA-REORG-007, BA-REORG-008, BA-STATE-002
//     (best-tip read, linear move-up, catch-up, and competing-fork reorg + fallback reset failures)
//   - TestProcessNewBlockAnnouncement_RepeatedWakeUpsAreIdempotent -> BA-REORG-009
package blockassembly

import (
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly/subtreeprocessor"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// newReorgMockStp installs a MockSubtreeProcessor with the reorg-decision methods
// stubbed to succeed: the in-place Reorg path (Reorg) and the full-reset path
// (WaitForPendingBlocks + Reset) both no-op. Stubbing BOTH lets a test assert which
// branch handleReorg's deep-reorg gate actually took (via AssertCalled/AssertNotCalled)
// instead of crashing with an unexpected-call panic when the branch differs from
// expectation.
func newReorgMockStp(t *testing.T, items *baTestItems) *subtreeprocessor.MockSubtreeProcessor {
	t.Helper()

	mockStp := &subtreeprocessor.MockSubtreeProcessor{}
	mockStp.On("Reorg", mock.Anything, mock.Anything).Return(nil)
	mockStp.On("Reset", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Return(subtreeprocessor.ResetResponse{})
	mockStp.On("WaitForPendingBlocks", mock.Anything).Return(nil)
	injectMockStp(t, items, mockStp)

	return mockStp
}

// runReorgDecision builds the canonical single-block competing fork and drives
// handleReorg directly, returning the mock STP (to inspect Reorg-vs-Reset) and the
// error handleReorg produced.
//
// Fixture: genesis->a1 (BA's chain) and genesis->b1 (competing tip). Both a1 and b1
// are at real height 1, so getReorgBlockHeaders computes startingHeight = min(cached,1)
// = 1 and the block locators resolve against the real store even though the cached
// height is spoofed to arm the >1000 gate. moveBack=[a1] (depth 1), moveForward=[b1]
// (depth 1). This is the same fixture the existing "large reorg triggers reset" test
// uses; only cachedHeight and CoinbaseMaturity vary.
func runReorgDecision(t *testing.T, cachedHeight uint32, coinbaseMaturity uint16) (*subtreeprocessor.MockSubtreeProcessor, error) {
	t.Helper()

	// CoinbaseMaturity is set through the setup option, before the blockchain store starts
	// its background repair loop, which reads it from the same params object.
	items := setupBlockAssemblyTest(t, withCoinbaseMaturity(coinbaseMaturity))
	genesis := genesisHeader(t, items)

	a1 := buildChain(genesis, 1, 600)[0]
	b1 := buildChain(genesis, 1, 700)[0]
	require.NoError(t, items.addBlock(t.Context(), a1))
	require.NoError(t, items.addBlock(t.Context(), b1))

	mockStp := newReorgMockStp(t, items)

	// Park BA at a1 with a spoofed height to arm/disarm the >1000 gate.
	items.blockAssembler.setBestBlockHeader(a1, cachedHeight)

	// b1 is at real height 1; the cached height only feeds the deep-reorg gate.
	err := items.blockAssembler.handleReorg(t.Context(), b1, 1)

	return mockStp, err
}

// assertReorgedInPlace asserts the in-place Reorg path was taken and no full Reset fired.
func assertReorgedInPlace(t *testing.T, mockStp *subtreeprocessor.MockSubtreeProcessor, err error) {
	t.Helper()

	require.NoError(t, err, "must reorg in place, not reset")
	mockStp.AssertCalled(t, "Reorg", mock.Anything, mock.Anything)
	mockStp.AssertNotCalled(t, "Reset", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
}

// TestHandleReorg_DeepReorgResetNeedsHeightAboveThousand covers the negative branch
// of the maturity rule in BA-REORG-006: a full reset on depth >= coinbase maturity
// also requires the current chain height to be greater than 1000. Here the depth
// term is satisfied (CoinbaseMaturity=1, moveBack=1) but the height term is not, so
// handleReorg MUST reorg in place, never reset. The decision itself is unit-tested by
// TestReorgNeedsReset; this drives it through handleReorg.
func TestHandleReorg_DeepReorgResetNeedsHeightAboveThousand(t *testing.T) {
	initPrometheusMetrics()

	t.Run("deep depth but height 999 (< 1000) reorgs in place", func(t *testing.T) {
		mockStp, err := runReorgDecision(t, 999, 1)
		assertReorgedInPlace(t, mockStp, err)
	})

	// The spec says "greater than 1000"; at exactly 1000 the gate must NOT fire.
	t.Run("deep depth but height 1000 (==, not >) reorgs in place", func(t *testing.T) {
		mockStp, err := runReorgDecision(t, 1000, 1)
		assertReorgedInPlace(t, mockStp, err)
	})
}

// TestHandleReorg_ResetsWhenDepthReachesCoinbaseMaturity pins the depth boundary of
// BA-REORG-006 through handleReorg: above height 1000, a reorg whose deeper side is
// at least the coinbase-maturity threshold MUST take the full-reset path, and one
// below it MUST reorg in place.
func TestHandleReorg_ResetsWhenDepthReachesCoinbaseMaturity(t *testing.T) {
	initPrometheusMetrics()

	t.Run("depth below maturity reorgs in place", func(t *testing.T) {
		mockStp, err := runReorgDecision(t, 1001, 2)
		assertReorgedInPlace(t, mockStp, err)
	})

	// The spec says "at least the coinbase-maturity threshold", so depth == maturity
	// (moveBack=1, CoinbaseMaturity=1) at height 1001 resets.
	t.Run("depth equal to maturity resets", func(t *testing.T) {
		mockStp, err := runReorgDecision(t, 1001, 1)
		// moveToBlock branches on this error, so pin it rather than drop it.
		require.ErrorIs(t, err, errors.ErrBlockAssemblyReset)
		mockStp.AssertCalled(t, "Reset", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		mockStp.AssertNotCalled(t, "Reorg", mock.Anything, mock.Anything)
	})
}

// assertRunningAndTipUnchanged asserts the no-wedge (BA-REORG-008 / BA-STATE-002) and
// atomicity (BA-REORG-007) guarantees after a failed reconciliation cycle.
func assertRunningAndTipUnchanged(t *testing.T, ba *BlockAssembler, wantHeader *model.BlockHeader, wantHeight uint32) {
	t.Helper()

	require.Equal(t, StateRunning, ba.GetCurrentRunningState(),
		"BA-REORG-008: reconciliation must return to Running, never wedge in a transient state")

	h, ht := ba.CurrentBlock()
	require.Equal(t, wantHeader.Hash().String(), h.Hash().String(),
		"BA-REORG-007: best-block reference must be unchanged on partial failure")
	require.Equal(t, wantHeight, ht,
		"BA-REORG-007: best-block height must be unchanged on partial failure")
}

// TestProcessNewBlockAnnouncement_FailureLeavesRunningAndTip drives processNewBlockAnnouncement into
// five failures and asserts each leaves the service Running (BA-REORG-008) with the
// best-block reference untouched (BA-REORG-007): a failed best-tip read, a failed block
// fetch and a failed move-forward on a linear move-up, a failed catch-up, and a
// competing-fork reorg whose fallback reset fails too. The existing "catch-up mid-error"
// test checks the tip but never asserts the operational state.
func TestProcessNewBlockAnnouncement_FailureLeavesRunningAndTip(t *testing.T) {
	initPrometheusMetrics()

	// BA-REORG-003: a failed authoritative-state read must not advance or wedge.
	t.Run("GetBestBlockHeader error", func(t *testing.T) {
		items := setupBlockAssemblyTest(t)
		genesis := genesisHeader(t, items)
		items.blockAssembler.setBestBlockHeader(genesis, 0)

		mockBC := &blockchain.Mock{}
		mockBC.On("GetBestBlockHeader", mock.Anything).
			Return(nil, nil, errors.NewServiceError("blockchain unreachable"))
		items.blockAssembler.blockchainClient = mockBC

		items.blockAssembler.processNewBlockAnnouncement(t.Context())

		assertRunningAndTipUnchanged(t, items.blockAssembler, genesis, 0)
		mockBC.AssertCalled(t, "GetBestBlockHeader", mock.Anything)
	})

	// Linear move-up (gap=1) where fetching the successor block fails.
	t.Run("GetBlock error on linear move-up", func(t *testing.T) {
		items := setupBlockAssemblyTest(t)
		genesis := genesisHeader(t, items)
		items.blockAssembler.setBestBlockHeader(genesis, 0)

		// child's PreviousHash == genesis == BA tip => classified as linear move-up.
		child := buildChain(genesis, 1, 300)[0]

		mockBC := &blockchain.Mock{}
		mockBC.On("GetBestBlockHeader", mock.Anything).
			Return(child, &model.BlockHeaderMeta{Height: 1}, nil)
		mockBC.On("GetBlock", mock.Anything, mock.Anything).
			Return(nil, errors.NewServiceError("block not available"))
		mockBC.On("SetState", mock.Anything, mock.Anything, mock.Anything).Return(nil)
		items.blockAssembler.blockchainClient = mockBC

		items.blockAssembler.processNewBlockAnnouncement(t.Context())

		assertRunningAndTipUnchanged(t, items.blockAssembler, genesis, 0)
		mockBC.AssertCalled(t, "GetBlock", mock.Anything, mock.Anything)
	})

	// BA-REORG-007: a move-forward failure must leave the best-block reference unchanged.
	t.Run("MoveForwardBlock error on linear move-up", func(t *testing.T) {
		items := setupBlockAssemblyTest(t)
		genesis := genesisHeader(t, items)

		chain := buildChain(genesis, 1, 210)
		addChain(t, items, chain)

		mockStp := &subtreeprocessor.MockSubtreeProcessor{}
		mockStp.On("MoveForwardBlock", mock.Anything).
			Return(errors.NewProcessingError("move forward failed"))
		injectMockStp(t, items, mockStp)

		items.blockAssembler.setBestBlockHeader(genesis, 0)

		items.blockAssembler.processNewBlockAnnouncement(t.Context())

		assertRunningAndTipUnchanged(t, items.blockAssembler, genesis, 0)
	})

	// Catch-up (moveBack=0, gap>=2) where the subtree-processor reconciliation fails.
	t.Run("Reorg error on catch-up", func(t *testing.T) {
		items := setupBlockAssemblyTest(t)
		genesis := genesisHeader(t, items)

		chain := buildChain(genesis, 3, 820)
		addChain(t, items, chain)

		mockStp := &subtreeprocessor.MockSubtreeProcessor{}
		mockStp.On("Reorg", mock.Anything, mock.Anything).
			Return(errors.NewProcessingError("reorg failed"))
		injectMockStp(t, items, mockStp)

		items.blockAssembler.setBestBlockHeader(genesis, 0)

		items.blockAssembler.processNewBlockAnnouncement(t.Context())

		assertRunningAndTipUnchanged(t, items.blockAssembler, genesis, 0)
	})

	// Competing fork (moveBack=1): the only case here that enters the reorg state. The
	// in-place Reorg fails, handleReorg falls back to a full reset, and the reset fails
	// too. Block assembly must stay on its own tip a1 and return to Running.
	t.Run("Reorg and fallback Reset both fail on a competing fork", func(t *testing.T) {
		items := setupBlockAssemblyTest(t)
		genesis := genesisHeader(t, items)

		// genesis->a1 is block assembly's chain; genesis->b1->b2 is longer and wins.
		a1 := buildChain(genesis, 1, 900)[0]
		addChain(t, items, []*model.BlockHeader{a1})
		addChain(t, items, buildChain(genesis, 2, 950))

		mockStp := &subtreeprocessor.MockSubtreeProcessor{}
		mockStp.On("Reorg", mock.Anything, mock.Anything).
			Return(errors.NewProcessingError("reorg failed"))
		mockStp.On("WaitForPendingBlocks", mock.Anything).Return(nil)
		mockStp.On("Reset", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			Return(subtreeprocessor.ResetResponse{Err: errors.NewProcessingError("reset failed")})
		// The failed reset leaves the subtree processor where it was, on a1.
		mockStp.On("GetCurrentBlockHeader").Return(a1)
		injectMockStp(t, items, mockStp)

		items.blockAssembler.setBestBlockHeader(a1, 1)

		items.blockAssembler.processNewBlockAnnouncement(t.Context())

		mockStp.AssertCalled(t, "Reorg", mock.Anything, mock.Anything)
		mockStp.AssertCalled(t, "Reset", mock.Anything, mock.Anything, mock.Anything, mock.Anything, mock.Anything)
		assertRunningAndTipUnchanged(t, items.blockAssembler, a1, 1)
	})
}

// TestProcessNewBlockAnnouncement_RepeatedWakeUpsAreIdempotent: repeated wake-ups apply a
// move once, through the best-tip replay (BA-REORG-009).
func TestProcessNewBlockAnnouncement_RepeatedWakeUpsAreIdempotent(t *testing.T) {
	initPrometheusMetrics()

	// Firing the reconcile three times for a single-block advance must apply the
	// move-forward exactly once; later passes find nothing left to replay and no-op.
	t.Run("repeated wake-ups advance exactly once", func(t *testing.T) {
		items := setupBlockAssemblyTest(t)
		genesis := genesisHeader(t, items)

		chain := buildChain(genesis, 1, 410)
		addChain(t, items, chain)

		mockStp := &subtreeprocessor.MockSubtreeProcessor{}
		mockStp.On("MoveForwardBlock", mock.Anything).Return(nil)
		injectMockStp(t, items, mockStp)

		items.blockAssembler.setBestBlockHeader(genesis, 0)

		for i := 0; i < 3; i++ {
			items.blockAssembler.processNewBlockAnnouncement(t.Context())
		}

		mockStp.AssertNumberOfCalls(t, "MoveForwardBlock", 1)

		h, ht := items.blockAssembler.CurrentBlock()
		require.Equal(t, chain[0].Hash().String(), h.Hash().String(),
			"BA must be parked on the observed tip after the first pass")
		require.Equal(t, uint32(1), ht)
	})

	// BA already at the chain's best tip: a repeated wake-up is a redundant no-op.
	t.Run("wake-up while already at tip is a no-op", func(t *testing.T) {
		items := setupBlockAssemblyTest(t)
		genesis := genesisHeader(t, items)

		mockStp := &subtreeprocessor.MockSubtreeProcessor{}
		injectMockStp(t, items, mockStp)

		// Blockchain best is still genesis (nothing added); BA is already there.
		items.blockAssembler.setBestBlockHeader(genesis, 0)

		items.blockAssembler.processNewBlockAnnouncement(t.Context())

		mockStp.AssertNotCalled(t, "MoveForwardBlock", mock.Anything)
		mockStp.AssertNotCalled(t, "Reorg", mock.Anything, mock.Anything)

		h, _ := items.blockAssembler.CurrentBlock()
		require.Equal(t, genesis.Hash().String(), h.Hash().String(),
			"redundant wake-up must not change the tip")
	})
}

// handleReorg hands the processor when the running announcement pass started, and nothing when
// no pass runs (issue 2269): without it tip_to_start_ms never reports.
func TestHandleReorg_PassesTheAnnouncementPassStartToTheProcessor(t *testing.T) {
	initPrometheusMetrics()

	t.Run("outside a pass it passes no time", func(t *testing.T) {
		mockStp, err := runReorgDecision(t, 1, 100)
		require.NoError(t, err)

		seen, ok := mockStp.ReorgTipSeenAt()
		require.True(t, ok)
		require.True(t, seen.IsZero())
	})

	t.Run("inside a pass it passes the pass start and clears it afterwards", func(t *testing.T) {
		items := setupBlockAssemblyTest(t)
		genesis := genesisHeader(t, items)

		a1 := buildChain(genesis, 1, 600)[0]
		b1 := buildChain(genesis, 1, 700)[0]
		b2 := buildChain(b1, 1, 800)[0]
		require.NoError(t, items.addBlock(t.Context(), a1))
		require.NoError(t, items.addBlock(t.Context(), b1))
		require.NoError(t, items.addBlock(t.Context(), b2))

		mockStp := newReorgMockStp(t, items)
		items.blockAssembler.setBestBlockHeader(a1, 1)

		before := time.Now()
		items.blockAssembler.processNewBlockAnnouncement(t.Context())
		after := time.Now()

		mockStp.AssertCalled(t, "Reorg", mock.Anything, mock.Anything)

		seen, ok := mockStp.ReorgTipSeenAt()
		require.True(t, ok)
		require.False(t, seen.Before(before))
		require.False(t, seen.After(after))
		require.True(t, items.blockAssembler.tipSeenAt.IsZero())
	})
}

// laneCoinbaseSpend is block assembly at lanes on M, the tip of A1, H, B3, M. M holds X, which
// spends the coinbase of H and has only a lane row of M to say it is mined.
type laneCoinbaseSpend struct {
	*laneProof
	a1, h, b3, m *model.BlockHeader
	x            *bt.Tx
}

// coinbaseSpendAtLanes builds that chain at a coinbase maturity of 2, far below height 1000, so a
// reorg is incremental. Block assembly walks to H, which creates its coinbase, X is created
// spending it, and block assembly walks on to M. failFirstDel makes the first delete of a saved
// reorg-deleted-txs file fail.
func coinbaseSpendAtLanes(t *testing.T, aero *laneAerospike, failFirstDel bool) *laneCoinbaseSpend {
	t.Helper()
	ctx := t.Context()

	proof := newLaneProof(t, aero, withCoinbaseMaturity(2))
	proof.blobs.failFirstDel.Store(failFirstDel)
	items := proof.items

	genesis := genesisHeader(t, items)
	a1 := proof.storeBlock(t, genesis, 200000)
	h := proof.storeBlock(t, a1, 201000)
	proof.waitForIndexTip(t, h)

	require.NoError(t, proof.store.SetBlockHeight(2))
	startReplayAt(t, items, a1, 1)
	proof.stp.InitCurrentBlockHeader(a1)
	proof.moveTo(t, h)

	coinbase := proof.coinbases[*h.Hash()]
	_, hMeta, err := items.blockchainClient.GetBlockHeader(ctx, h.Hash())
	require.NoError(t, err)

	record, err := proof.store.Get(ctx, coinbase.TxIDChainHash(), fields.LanePosition)
	require.NoError(t, err)
	require.Equal(t, lane.CoinbasePosition(hMeta.ID), record.LanePosition, "precondition: the coinbase of H is in the coinbase lane")

	// M is at height 4, the first height at which the coinbase of H, at height 2, can be spent.
	x := laneTestChild(t, coinbase)
	proof.create(t, x, 4, lane.Pack(1, 9), true)

	b3 := proof.storeBlock(t, h, 202000)
	m := proof.storeBlock(t, b3, 203000, x)
	proof.waitForIndexTip(t, m)
	proof.requireLaneMined(t, x, m)
	proof.moveTo(t, m)
	require.False(t, proof.inPool(x), "precondition: block assembly's pool does not hold X, which M took")

	return &laneCoinbaseSpend{laneProof: proof, a1: a1, h: h, b3: b3, m: m, x: x}
}

// storeChain adds count coinbase-only blocks on parent and returns the last.
func (proof *laneProof) storeChain(t *testing.T, parent *model.BlockHeader, nonce uint32, count int) *model.BlockHeader {
	t.Helper()

	tip := parent
	for offset := range count {
		tip = proof.storeBlock(t, tip, nonce+uint32(offset)) //nolint:gosec // a small test count
	}

	return tip
}

// A tx spending the coinbase of H is deleted when H is moved back and put back in the pool when H
// returns. When M, which took the tx, returns too, its move forward must take the tx out of the pool
// again at lanes, where the recreated record says nothing about being mined.
func TestReorgDeletedTxs_AtLanesATxItsBlockMinedIsNotPooledWhenTheBranchReturns(t *testing.T) {
	aero := newLaneAerospike(t)

	for _, tc := range []struct {
		name string
		// withM makes the branch that wins again go through M; without it the branch goes through H
		// and then blocks that do not hold X.
		withM bool
		// failFirstDel fails the first delete of the saved file, so the retry finds X in the store.
		failFirstDel bool
		wantXInPool  bool
	}{
		{name: "the branch that returns holds M", withM: true},
		{name: "the branch that returns does not hold M", wantXInPool: true},
		{name: "the saved file cannot be deleted at first and the branch holds M", withM: true, failFirstDel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spend := coinbaseSpendAtLanes(t, aero, tc.failFirstDel)
			items := spend.items
			ba := items.blockAssembler
			ctx := t.Context()

			// A longer fork from A1 wins, and block assembly reorgs: H is moved back, which deletes X.
			forkTip := spend.storeChain(t, spend.a1, 300000, 4)
			spend.waitForIndexTip(t, forkTip)
			spend.moveTo(t, forkTip)

			require.Equal(t, 1, spend.log.count("handling reorg, moveBackBlocks: 3, moveForwardBlocks: 4"), "the move was an incremental reorg")
			require.Zero(t, spend.log.count("large reorg detected"), "the move was not a reset")
			require.Zero(t, spend.log.count("restamping"), "the move was not a restamp")
			require.Zero(t, spend.log.count("error doing reorg"), "the reorg did not fall back to a reset")

			_, err := spend.store.Get(ctx, spend.x.TxIDChainHash(), fields.Tx)
			require.True(t, errors.Is(err, errors.ErrTxNotFound), "X is gone from the store, got %v", err)

			saved, err := items.blobStore.Exists(ctx, spend.h.Hash()[:], fileformat.FileTypeReorgDeletedTxs)
			require.NoError(t, err)
			require.True(t, saved, "the saved file of H is there")
			require.False(t, spend.inPool(spend.x))

			// H's branch wins again by more blocks.
			var returnTip *model.BlockHeader

			if tc.withM {
				returnTip = spend.storeChain(t, spend.m, 310000, 3)
			} else {
				returnTip = spend.storeChain(t, spend.h, 320000, 5)
			}

			spend.waitForIndexTip(t, returnTip)
			spend.moveTo(t, returnTip)

			require.Equal(t, 1, spend.log.count("recreated 1 txs deleted when the block was moved back and skipped 0"), "restoreReorgDeletedTxs recreated X")

			wantFallbacks := 0
			if tc.failFirstDel {
				wantFallbacks = 1
			}

			require.Equal(t, wantFallbacks, spend.log.count("error doing reorg, will reset instead"), "only the injected failure sent a reorg to a reset")

			_, err = spend.store.Get(ctx, spend.x.TxIDChainHash(), fields.Tx)
			require.NoError(t, err, "X is back in the store")

			saved, err = items.blobStore.Exists(ctx, spend.h.Hash()[:], fileformat.FileTypeReorgDeletedTxs)
			require.NoError(t, err)
			require.False(t, saved, "the saved file of H is deleted")

			require.Equal(t, tc.wantXInPool, spend.inPool(spend.x), "X in the pool")

			// The candidate block's subtrees hold X exactly when the pool does. The filler txs, added after
			// X, complete the subtree X would be in.
			spend.addFillerTxs(t, 6)

			candidate, subtrees, err := ba.GetMiningCandidate(ctx)
			require.NoError(t, err)
			require.NotNil(t, candidate)

			inCandidate, nodes := false, 0

			for _, candidateSubtree := range subtrees {
				for _, node := range candidateSubtree.Nodes {
					nodes++

					inCandidate = inCandidate || node.Hash == *spend.x.TxIDChainHash()
				}
			}

			t.Logf("mining candidate: %d subtrees, %d nodes, X in it: %v", len(subtrees), nodes, inCandidate)
			require.Equal(t, tc.wantXInPool, inCandidate, "X in the subtrees of the mining candidate")
		})
	}
}
