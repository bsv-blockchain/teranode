package netsync

import (
	"context"
	"net/url"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	blockchain2 "github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	blob_memory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// TestHeadersRoundLocator_UsesTheChain pins the change that ended a seven-hour
// mainnet stall. The locator it replaces was anchored at the back of a header
// list, far above what the node had committed, so a peer that had not reached
// that point recognised nothing in it. That list is gone now, along with
// everything that could anchor a locator on it; this pins that the chain's own
// locator is what goes out.
func TestHeadersRoundLocator_UsesTheChain(t *testing.T) {
	tip := chainhash.Hash{0x11}
	fromChain := []*chainhash.Hash{{0x22}, {0x33}}

	client := &blockchain2.Mock{}
	client.Mock.On("GetBlockLocator", mock.Anything, mock.Anything, mock.Anything).
		Return(fromChain, nil)

	sm := newRaceManager(t)
	sm.ctx = context.Background()
	sm.blockchainClient = client
	sm.settings.Legacy.MultiPeerBlockDownload = true

	got, err := sm.headersRoundLocator(&tip, 100)
	require.NoError(t, err)

	require.Len(t, got, 2, "the locator must come from the chain")
	require.Equal(t, fromChain[0], got[0])
}

// TestNew_BuildsAHeaderCache is a guard against the cache, or the unmined
// transaction gates' settings, being forgotten in the constructor. A nil cache is not a crash, because every method on it is
// nil safe. It is worse: a silently empty wanted range for ever.
//
// This calls the real constructor rather than a helper that pokes the field in
// afterwards. The earlier version of this test called newRaceManagerWithCache,
// which set sm.headerCache itself and then asserted that it was set — so it
// could not fail no matter what New did. Commenting out the constructor's own
// "sm.headerCache = newHeaderCache()" line left the whole package green, which
// is how the reviewer caught it.
func TestNew_BuildsAHeaderCache(t *testing.T) {
	// Cancellable rather than context.Background(): New starts a goroutine
	// (startKafkaListeners) that polls sm.blockchainClient.IsFSMCurrentState
	// once a second for as long as ctx is alive, and this test's mock has
	// nothing else it needs to keep answering once the test is done.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	bestHeader := &model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}

	client := &blockchain2.Mock{}
	client.Mock.On("GetBestBlockHeader", mock.Anything).
		Return(bestHeader, &model.BlockHeaderMeta{Height: 800_000}, nil)
	// startKafkaListeners' ticker goroutine calls this every second regardless
	// of what this test is pinning; without a stub the mock panics the whole
	// test binary the first time it fires.
	client.Mock.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(false, nil)
	// New seeds the block-size tracker from the last blocks of the chain (seedBlockSizes).
	client.Mock.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil)
	// Each gate reads the best header when it is built, and the checks below
	// read the state.
	running := blockchain2.FSMStateRUNNING
	client.Mock.On("GetFSMCurrentState", mock.Anything).Return(&running, nil)

	config := &Config{
		ChainParams: &chaincfg.MainNetParams,
		// Checkpoints are irrelevant to this test and pull in a real header walk
		// against bestHeader, which is a bare stand-in and not a chain the
		// checkpoint tables know about.
		DisableCheckpoints: true,
	}

	// A netting store with a checkpoint, so each gate's checkpoint rule is on
	// only if New hands it these settings.
	gateParams := chaincfg.MainNetParams
	gateParams.Checkpoints = []chaincfg.Checkpoint{{Height: 100}}
	tSettings := &settings.Settings{ChainCfgParams: &gateParams}
	tSettings.UtxoStore.UtxoStore = &url.URL{Scheme: utxo.NettingStoreScheme, Host: "localhost"}

	sm, err := New(
		ctx,
		ulogger.TestLogger{},
		tSettings,
		Dependencies{
			BlockchainClient:  client,
			ValidationClient:  &validator.MockValidator{},
			UtxoStore:         &utxo.MockUtxostore{},
			SubtreeStore:      blob_memory.New(),
			TempStore:         parkTempStore(t, tSettings),
			SubtreeValidation: &subtreevalidation.MockSubtreeValidation{},
			BlockValidation:   &blockvalidation.MockBlockValidation{},
			BlockAssembly:     blockassembly.NewMock(),
		},
		config,
	)
	require.NoError(t, err)

	require.NotNil(t, sm.headerCache, "the manager must start with a cache to fill")

	for _, tt := range []struct {
		gate  *blockchain2.UnminedTxGate
		route string
	}{
		{sm.txGate, blockchain2.UnminedTxRouteLegacyTx},
		{sm.orphanGate, blockchain2.UnminedTxRouteLegacyOrphan},
		{sm.orphanEvictionGate, blockchain2.UnminedTxRouteLegacyOrphanEviction},
	} {
		require.Equal(t, tt.route, tt.gate.Route())
		require.Equal(t, uint32(100), tt.gate.CheckpointHeight(), tt.route)
		require.Eventually(t, func() bool { return !tt.gate.Refuses(ctx, nil) }, 3*time.Second, 10*time.Millisecond,
			"%s: the gate's own read at construction finds the tip past the checkpoint", tt.route)
	}
}

// newHeaderCacheManager builds a manager with a header cache ready to fill —
// the state New leaves it in — without paying for New's other eleven
// dependencies. Whether a blockchain mock is also installed (so committedTip
// answers with something) is each test's own call, since the no-client case is
// one of the three behaviours under test below.
func newHeaderCacheManager(t *testing.T) *SyncManager {
	t.Helper()

	sm := newRaceManager(t)
	sm.ctx = context.Background()
	sm.headerCache = newHeaderCache()

	return sm
}

// TestFillHeaderCache_ABatchThatLinksToTheCommittedTipIsAccepted is the ordinary
// case: a batch whose first header names the committed tip as its parent lands
// in the cache at the heights just above it.
func TestFillHeaderCache_ABatchThatLinksToTheCommittedTipIsAccepted(t *testing.T) {
	sm := newHeaderCacheManager(t)

	tipHash := mockCommittedTip(t, sm, 100, 0)

	peer, _, _ := connectRacePeer(t, 210, 1000)

	var nonce uint32
	msg, hashes := linkedHeaders(tipHash, 3, &nonce)

	sm.fillHeaderCache(peer, msg)

	for i, want := range hashes {
		height := int32(101 + i) //nolint:gosec // i is bounded by the 3 headers built above
		got, ok := sm.headerCache.At(height)
		require.True(t, ok, "height %d must be named", height)
		require.Equal(t, want, got)
	}
}

// TestFillHeaderCache_ABatchThatDoesNotLinkIsDroppedAndThePeerKeepsItsConnection
// is the headline behaviour of the whole task. A peer that answers honestly
// from an ancestor older than this node's committed tip is not a peer to
// punish — the 2026-09-11 stall was exactly a disconnect on this path, taken
// against a peer that had told the truth.
func TestFillHeaderCache_ABatchThatDoesNotLinkIsDroppedAndThePeerKeepsItsConnection(t *testing.T) {
	sm := newHeaderCacheManager(t)
	mockCommittedTip(t, sm, 100, 0)

	peer, _, _ := connectRacePeer(t, 211, 1000)

	var nonce uint32
	// Hangs off a parent that is not the committed tip: an older shared
	// ancestor, not a doctored chain.
	msg, _ := linkedHeaders(chainhash.Hash{0x77}, 3, &nonce)

	sm.fillHeaderCache(peer, msg)

	_, ok := sm.headerCache.Top()
	require.False(t, ok, "a batch that does not link must not be cached")

	require.True(t, peer.Connected(),
		"an honest reply from an older shared ancestor must not cost the peer its connection")
}

// TestFillHeaderCache_ABatchArrivingWithNoCommittedTipIsDroppedWithoutDisconnecting
// covers the state before the first seed or commit, now that fillHeaderCache no
// longer asks the blockchain service for the tip and so has no RPC failure to
// report: an unset tip reads the same as any other batch that cannot be
// checked, dropped with nobody blamed for it.
func TestFillHeaderCache_ABatchArrivingWithNoCommittedTipIsDroppedWithoutDisconnecting(t *testing.T) {
	sm := newHeaderCacheManager(t)
	// No blockchain client installed on purpose: committedTip() reports ok=false.

	peer, _, _ := connectRacePeer(t, 212, 1000)

	var nonce uint32
	msg, _ := linkedHeaders(chainhash.Hash{0x88}, 3, &nonce)

	sm.fillHeaderCache(peer, msg)

	_, ok := sm.headerCache.Top()
	require.False(t, ok, "nothing can be cached before the committed tip is known")

	require.True(t, peer.Connected(), "an unset tip must not cost the peer its connection either")
}

// TestFillHeaderCache_ASameHeightReorgIsFollowed pins the fix for the wedge
// found on mainnet: fillHeaderCache used to read a stored, atomically-swapped
// tip whose update refused any height not strictly greater than the one it
// already held. A reorg that replaces the tip with a different block at the
// SAME height can never produce a strictly greater height, so that stored
// hash could never be replaced — and every future batch, answered honestly
// from the new chain, failed to link to a hash no peer would ever repeat,
// wedging the node until it was restarted.
//
// Reading the chain directly, as committedTip now does, has no such floor:
// the mock simply answers with whatever height and hash the test tells it to,
// and fillHeaderCache judges linkage against that, live, every time.
func TestFillHeaderCache_ASameHeightReorgIsFollowed(t *testing.T) {
	sm := newHeaderCacheManager(t)

	// The block "commits": the chain's tip is height 100, this hash.
	oldHash := mockCommittedTip(t, sm, 100, 0)

	peer, _, _ := connectRacePeer(t, 213, 1000)

	var nonce uint32
	oldMsg, oldHashes := linkedHeaders(oldHash, 3, &nonce)

	sm.fillHeaderCache(peer, oldMsg)

	for i, want := range oldHashes {
		height := int32(101 + i) //nolint:gosec // i is bounded by the 3 headers built above
		got, ok := sm.headerCache.At(height)
		require.True(t, ok, "height %d must be named", height)
		require.Equal(t, want, got)
	}

	// The reorg: the chain now reports a DIFFERENT block at the SAME height.
	// The old stored-and-monotonic tip could never observe this at all.
	newHash := mockCommittedTip(t, sm, 100, 1)
	require.NotEqual(t, oldHash, newHash, "sanity: the reorg must actually change the reported hash")

	newMsg, newHashes := linkedHeaders(newHash, 3, &nonce)

	sm.fillHeaderCache(peer, newMsg)

	for i, want := range newHashes {
		height := int32(101 + i) //nolint:gosec // i is bounded by the 3 headers built above
		got, ok := sm.headerCache.At(height)
		require.True(t, ok, "the cache must accept a batch anchored on the new chain's tip, not refuse it forever")
		require.Equal(t, want, got)
	}

	require.True(t, peer.Connected(), "an honest reply from the new chain must not cost the peer its connection")
}

// TestFillHeaderCache_AHeaderWithoutWorkDisconnectsTheSender is the handler
// side of Fill's proof-of-work check: a batch refused for a header that does not
// meet proof of work costs the sender its connection, the way a wrong hash at a
// checkpoint height does, because nobody paid for it. SV Node scores the same
// header high-hash with DoS(50) (validation.cpp, CheckBlockHeader). The honest
// refusal beside it, a batch that does not link, still keeps the peer
// (TestFillHeaderCache_ABatchThatDoesNotLinkIsDroppedAndThePeerKeepsItsConnection).
func TestFillHeaderCache_AHeaderWithoutWorkDisconnectsTheSender(t *testing.T) {
	sm := newHeaderCacheManager(t)
	sm.headerCache = newHeaderCache().WithPowLimit(model.PowLimitCeiling(&chaincfg.MainNetParams))

	tipHash := mockCommittedTip(t, sm, 100, 0)

	peer, _, _ := connectRacePeer(t, 214, 1000)

	var nonce uint32
	// Mainnet difficulty-1 headers that nobody mined: they link to the tip and
	// fail nothing but the work.
	msg, _ := linkedHeaders(tipHash, 3, &nonce)

	require.False(t, sm.fillHeaderCache(peer, msg), "a batch with a header that does not meet proof of work is refused")
	require.Zero(t, sm.headerCache.Len(), "and nothing is cached")
	require.False(t, peer.Connected(), "the sender of a header nobody paid for loses the connection")
}

// TestFillHeaderCache_ClassifiesARefusalWithTheCacheOwnCeiling pins that the
// disconnect above is explained by the ceiling Fill actually used: a cache
// built without one, as every test that only cares about heights builds it,
// must never have an honest refusal (here, a batch that does not link) blamed
// on a proof-of-work check Fill did not run.
func TestFillHeaderCache_ClassifiesARefusalWithTheCacheOwnCeiling(t *testing.T) {
	sm := newHeaderCacheManager(t)
	require.Nil(t, sm.headerCache.PowLimit(), "sanity: the harness cache has no ceiling")
	mockCommittedTip(t, sm, 100, 0)

	peer, _, _ := connectRacePeer(t, 215, 1000)

	var nonce uint32
	msg, _ := linkedHeaders(chainhash.Hash{0x79}, 3, &nonce)

	require.False(t, sm.fillHeaderCache(peer, msg))
	require.True(t, peer.Connected(), "an unmined header is not the reason a ceiling-less cache refused this batch")
}

// TestNew_WiresThePowLimitIntoTheHeaderCache is the guard against the ceiling
// being forgotten in the constructor, in the shape of TestNew_BuildsAHeaderCache:
// the real New, the real field, and a Fill that must refuse an unmined run.
func TestNew_WiresThePowLimitIntoTheHeaderCache(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	bestHeader := &model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}

	client := &blockchain2.Mock{}
	client.Mock.On("GetBestBlockHeader", mock.Anything).
		Return(bestHeader, &model.BlockHeaderMeta{Height: 800_000}, nil)
	client.Mock.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(false, nil)
	// New seeds the block-size tracker from the last blocks of the chain (seedBlockSizes).
	client.Mock.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil)

	config := &Config{
		ChainParams:        &chaincfg.MainNetParams,
		DisableCheckpoints: true,
	}

	tSettings := &settings.Settings{}

	sm, err := New(
		ctx,
		ulogger.TestLogger{},
		tSettings,
		Dependencies{
			BlockchainClient:  client,
			ValidationClient:  &validator.MockValidator{},
			UtxoStore:         &utxo.MockUtxostore{},
			SubtreeStore:      blob_memory.New(),
			TempStore:         parkTempStore(t, tSettings),
			SubtreeValidation: &subtreevalidation.MockSubtreeValidation{},
			BlockValidation:   &blockvalidation.MockBlockValidation{},
			BlockAssembly:     blockassembly.NewMock(),
		},
		config,
	)
	require.NoError(t, err)

	want := model.PowLimitCeiling(&chaincfg.MainNetParams)
	require.NotNil(t, want)
	require.NotNil(t, sm.headerCache.PowLimit(), "the constructor must hand the cache the chain's ceiling")
	require.Zero(t, want.Cmp(sm.headerCache.PowLimit()), "and it must be model.PowLimitCeiling's answer for the chain")

	var nonce uint32
	msg, _ := linkedHeaders(*bestHeader.Hash(), 3, &nonce)
	require.False(t, sm.headerCache.Fill(*bestHeader.Hash(), 800_001, msg.Headers), "an unmined run is refused by the cache New built")
}
