package netsync

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/stretchr/testify/require"
)

// TestPipelineSink_ParentInHeaderCache_IsTheOrdinaryCase is FIX 2's core claim.
//
// A parent that is only in the in-flight header cache — not yet committed to
// the blockchain store — is the ordinary out-of-order case on this node:
// measured at roughly 91% of blocks. Before this fix, pipelineBlockSink asked
// only sm.blockchainClient.GetBlockHeader, which answers only for a committed
// block, so every one of these returned a BlockInvalidError. That error
// propagates out of the sink, out of readBlockMessage
// (services/legacy/peer/wire_streaming.go), out of streamingBlockHandler, and
// reaches peer.go's shouldHandleReadError, which treats ANY non-nil error
// other than an exact io.EOF, io.ErrUnexpectedEOF or non-temporary
// net.OpError as a malformed message: PushRejectMsg("malformed", ...) and
// DisconnectWithWarning("malformed message"). The delivering peer was
// disconnected for a message it did nothing wrong to send.
//
// This test proves the ordinary case now resolves a height from the header
// cache and lets the block through — no error, subtrees written — using a
// height taken from an in-flight cache entry the blockchain store was never
// told about.
func TestPipelineSink_ParentInHeaderCache_IsTheOrdinaryCase(t *testing.T) {
	ctx := t.Context()

	store := memory.New()
	sm := newPipelineParkManager(t, store, 8)

	blk := wireBlockWithTxs(t, 20, false)
	pipelineHeaderFixture(t, sm, blk) // computes a correct merkle root using genesis as a scratch parent

	// Point the block at a parent the fresh blockchain store has never heard
	// of, so a successful run can only have come from the header cache, not
	// from sm.blockchainClient.GetBlockHeader. The parent is a REAL header's
	// hash, not an arbitrary preimage: a header cannot be made to hash to a
	// chosen value, so the placeholder header is built first and its actual
	// hash is what blk links to.
	grandparent := chainhash.HashH([]byte("fix2-header-cache-only-grandparent"))
	parentHeader := wire.BlockHeader{PrevBlock: grandparent, Timestamp: time.Now()}
	parent := parentHeader.BlockHash()
	blk.MsgBlock().Header.PrevBlock = parent

	// Install that parent in the in-flight header cache via the real Fill, at
	// height 41, so the block under test — its child — must resolve to height
	// 42. This also pins a checkpoint at blk's own (height, hash) so the run is
	// PROVEN (GHSA-gggq-8f59-4jm9), the production shape of a header-walked
	// block; the proof does not change the structure file type.
	hash := *blk.Hash()
	sm.chainParams.Checkpoints = []chaincfg.Checkpoint{{Height: 42, Hash: &hash}}
	sm.headerCache = newHeaderCache().WithCheckpoints(sm.chainParams.Checkpoints)
	require.True(t, sm.headerCache.Fill(grandparent, 41, []*wire.BlockHeader{&parentHeader, &blk.MsgBlock().Header}))
	require.True(t, sm.headerCache.Proven(hash), "sanity: the installed run must actually prove this hash")

	body := blockBodyBytes(t, blk)

	converted, err := sm.pipelineBlockSink(*blk.Hash(), &blk.MsgBlock().Header, bytes.NewReader(body), sinkPayloadLen(body))
	require.NoError(t, err, "a parent only in the in-flight header cache must not be treated as a fault")
	require.True(t, converted, "a parent resolved from the header cache must let the block convert, not fall back")

	got, err := sm.blockPark.ReadConverted(ctx, *blk.Hash())
	require.NoError(t, err, "the converted record for a header-cache-only parent must read back cleanly")
	require.NotNil(t, got, "the block must actually be converted, not merely accepted")

	hashes := got.Subtrees
	require.NotEmpty(t, hashes, "the block must actually be converted, not merely accepted")

	require.Equal(t, uint32(42), got.Height, "height must come from the header-cache parent (41+1), proving the committed store was not what resolved it")

	for _, h := range hashes {
		exists, existsErr := store.Exists(ctx, h[:], fileformat.FileTypeSubtreeToCheck)
		require.NoError(t, existsErr)
		require.True(t, exists, "every subtree the sink reported must be in the store")
	}
}

// TestPipelineSink_UnresolvableParent_StillConverts is task 13's core claim:
// an unknown parent height no longer stops conversion. FIX 2 (below) already
// established that pipelineParentHeight not resolving is a genuine miss
// beyond the ordinary out-of-order case; task 13 removes the decline that
// used to sit behind that miss. The height feeds the delete-at-height, which
// has a safe answer without one — see pipelineBlockSink's own doc comment —
// so this asserts the record's height is the 0 sentinel, and that the
// structure files are FileTypeSubtreeToCheck and never FileTypeSubtree, the
// same as for every resolved height: the sink does not choose the type.
func TestPipelineSink_UnresolvableParent_StillConverts(t *testing.T) {
	ctx := t.Context()

	store := memory.New()
	sm := newPipelineParkManager(t, store, 8)

	blk := wireBlockWithTxs(t, 20, false)
	pipelineHeaderFixture(t, sm, blk)

	// A parent nobody has ever heard of: not in the committed store (a fresh
	// store only has genesis) and not in the header cache (left empty).
	parent := chainhash.HashH([]byte("task13-nobody-has-heard-of-this-parent"))
	blk.MsgBlock().Header.PrevBlock = parent

	body := blockBodyBytes(t, blk)

	converted, err := sm.pipelineBlockSink(*blk.Hash(), &blk.MsgBlock().Header, bytes.NewReader(body), sinkPayloadLen(body))
	require.NoError(t, err, "an unresolvable parent must not surface as an error: any non-nil error here is what peer.shouldHandleReadError classifies as malformed and disconnects the peer over")
	require.True(t, converted, "an unresolvable parent must still convert, not fall back to a whole-body write")

	got, err := sm.blockPark.ReadConverted(ctx, *blk.Hash())
	require.NoError(t, err, "the converted record for an unresolved-height block must read back cleanly")
	require.NotNil(t, got, "the block must actually be converted, not merely accepted")
	require.Zero(t, got.Height, "height must be pipelineParentHeight's own unresolved sentinel, never a guessed real height")

	hashes := got.Subtrees
	require.NotEmpty(t, hashes, "the block must actually be converted, not merely accepted")

	for _, h := range hashes {
		toCheck, existsErr := store.Exists(ctx, h[:], fileformat.FileTypeSubtreeToCheck)
		require.NoError(t, existsErr)
		require.True(t, toCheck, "an unresolved height must take the conservative .subtreeToCheck form")

		quick, existsErr := store.Exists(ctx, h[:], fileformat.FileTypeSubtree)
		require.NoError(t, existsErr)
		require.False(t, quick, "an unresolved height must never write .subtree — that would assert no validation is owed, which is the one unsafe outcome in this task")
	}
}

// TestPipelineSink_NilParentMetaIsUnresolved: a blockchain client that answers
// GetBlockHeader with a nil meta and a nil error must leave the parent height
// unresolved, not panic the streaming receive path on meta.Height. The real
// sqlitememory store never answers that way, so this drives the sink through
// nilMetaClient, which overrides only that one call on the real client; the end state asserted is the same as for any unresolvable
// parent: the block converts at the 0 sentinel height with .subtreeToCheck files.
func TestPipelineSink_NilParentMetaIsUnresolved(t *testing.T) {
	ctx := t.Context()

	store := memory.New()
	sm := newPipelineParkManager(t, store, 8)

	blk := wireBlockWithTxs(t, 20, false)
	pipelineHeaderFixture(t, sm, blk)

	parent := chainhash.HashH([]byte("nil-meta-parent"))
	blk.MsgBlock().Header.PrevBlock = parent

	sm.blockchainClient = nilMetaClient{ClientI: sm.blockchainClient}

	height, ok := sm.pipelineParentHeight(parent)
	require.False(t, ok, "a nil meta must leave the parent height unresolved")
	require.Zero(t, height)

	body := blockBodyBytes(t, blk)

	converted, err := sm.pipelineBlockSink(*blk.Hash(), &blk.MsgBlock().Header, bytes.NewReader(body), sinkPayloadLen(body))
	require.NoError(t, err)
	require.True(t, converted)

	got, err := sm.blockPark.ReadConverted(ctx, *blk.Hash())
	require.NoError(t, err)
	require.NotNil(t, got)
	require.Zero(t, got.Height, "height must be the unresolved sentinel")
	require.NotEmpty(t, got.Subtrees)

	for _, h := range got.Subtrees {
		toCheck, existsErr := store.Exists(ctx, h[:], fileformat.FileTypeSubtreeToCheck)
		require.NoError(t, existsErr)
		require.True(t, toCheck, "an unresolved height must take the conservative .subtreeToCheck form")
	}
}

// nilMetaClient answers GetBlockHeader with a nil header, a nil meta and a nil
// error, and passes every other call through to the real client it wraps.
type nilMetaClient struct {
	blockchain.ClientI
}

func (nilMetaClient) GetBlockHeader(context.Context, *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	return nil, nil, nil
}

// TestPipelineSink_NotUnifiedRouteStillConverts is task 13's second claim:
// legacyUnified is no longer consulted by the sink at all, so a below-checkpoint
// block converts whether or not the operator's unified flag is on. Before this
// task, pipelineBlockSink declined here and fell back to streamingBlockSink;
// see FIX 2/task-3's history in this file's git blame for why that fallback
// existed and why it is gone: Step 1 of task 13 established that blockID 0 is
// the universal "assign server-side" convention on every route, not only the
// unified one, so there is nothing left for legacyUnified to gate here.
//
// The structure file is the second half. With the unified flag off this block
// takes full validation, and CheckBlockSubtrees skips every subtree that already
// has a .subtree file (check_block_subtrees.go, the Exists(FileTypeSubtree)
// gate), so a .subtree written here would mean no transaction of this block is
// ever created. The sink therefore writes .subtreeToCheck, proven or not, and
// only the component that validates promotes it.
func TestPipelineSink_NotUnifiedRouteStillConverts(t *testing.T) {
	ctx := t.Context()
	store := memory.New()
	sm := newPipelineParkManager(t, store, 8)
	sm.settings.BlockValidation.QuickValidateBelowCheckpoint = false

	blk := wireBlockWithTxs(t, 20, false)
	pipelineHeaderFixture(t, sm, blk)
	// Proven, so the fixture is the production shape a header-walked block has.
	// The proof used to be what made the sink write .subtree; it no longer
	// changes the file type, which is the point of the assertion below.
	proveBlockOrigin(t, sm, blk)
	body := blockBodyBytes(t, blk)

	converted, err := sm.pipelineBlockSink(*blk.Hash(), &blk.MsgBlock().Header, bytes.NewReader(body), sinkPayloadLen(body))
	require.NoError(t, err)
	require.True(t, converted, "a below-checkpoint block must convert regardless of legacyUnified")

	got, err := sm.blockPark.ReadConverted(ctx, *blk.Hash())
	require.NoError(t, err)
	require.NotNil(t, got)
	require.NotZero(t, got.Height, "sanity: this block's parent resolves via the header fixture, so its height must be real")
	require.NotEmpty(t, got.Subtrees, "sanity: a 20-transaction block at 8 per subtree must produce subtrees, or this test asserts nothing")

	for _, h := range got.Subtrees {
		toCheck, existsErr := store.Exists(ctx, h[:], fileformat.FileTypeSubtreeToCheck)
		require.NoError(t, existsErr)
		require.True(t, toCheck, "with the unified route off the block is fully validated, and full validation only validates subtrees it finds as FileTypeSubtreeToCheck")

		promoted, existsErr := store.Exists(ctx, h[:], fileformat.FileTypeSubtree)
		require.NoError(t, existsErr)
		require.False(t, promoted, "a .subtree file from netsync would make CheckBlockSubtrees skip this subtree's transactions without anything having created them")
	}
}

// newPipelineManagerWithPark builds on newPipelineManager
// (pipeline_sink_test.go) with a real blockPark wired in, needed only by
// FIX 2's fallback test: the unresolvable-parent case defers to
// streamingBlockSink, which requires a park to write into.
func newPipelineManagerWithPark(t *testing.T, subtreeStore, parkStore blob.Store, maxItems int) *SyncManager {
	t.Helper()

	sm := newPipelineManager(t, subtreeStore, maxItems)
	sm.blockPark = &blockPark{
		logger:       ulogger.TestLogger{},
		store:        parkStore,
		storeTimeout: 5 * time.Second,
		entries:      make(map[chainhash.Hash]*parkedBlock),
		children:     make(map[chainhash.Hash][]chainhash.Hash),
	}

	return sm
}

// TestPipelineSink_UnresolvedParentDAHFromCoinbaseHeight: with the parent's height unknown, the
// files' delete-at-height comes from a bounded coinbase height, else the fallback, and the record
// keeps the zero height. With no readable tip the copy is refused as this node's fault.
func TestPipelineSink_UnresolvedParentDAHFromCoinbaseHeight(t *testing.T) {
	const bip34Height = 10

	coinbaseHeightScript := func(height uint32) []byte {
		return append(util.EncodeCoinbaseHeightPush(height), 0x01)
	}

	tests := []struct {
		name          string
		activation    int32 // BIP34 activation height when not bip34Height
		tipUnreadable bool
		scriptSig     func(window uint32) []byte
		wantHeight    func(window uint32) (uint32, bool) // the height the DAH is taken from, or false for the fallback
	}{
		{
			name:       "height just above the tip",
			scriptSig:  func(uint32) []byte { return coinbaseHeightScript(bip34Height + 2) },
			wantHeight: func(uint32) (uint32, bool) { return bip34Height + 2, true },
		},
		{
			// The top of the window itself stamps the same value as the fallback, so one below it.
			name:       "height just inside the read-ahead window",
			scriptSig:  func(window uint32) []byte { return coinbaseHeightScript(bip34Height + window - 1) },
			wantHeight: func(window uint32) (uint32, bool) { return bip34Height + window - 1, true },
		},
		{
			name:       "height past the read-ahead window",
			scriptSig:  func(window uint32) []byte { return coinbaseHeightScript(bip34Height + window + 1) },
			wantHeight: func(uint32) (uint32, bool) { return 0, false },
		},
		{
			name:       "height at the committed tip",
			scriptSig:  func(uint32) []byte { return coinbaseHeightScript(bip34Height) },
			wantHeight: func(uint32) (uint32, bool) { return 0, false },
		},
		{
			name:       "height below BIP34 activation",
			activation: bip34Height + 5,
			scriptSig:  func(uint32) []byte { return coinbaseHeightScript(bip34Height + 2) },
			wantHeight: func(uint32) (uint32, bool) { return 0, false },
		},
		{
			name:       "height exactly at BIP34 activation",
			activation: bip34Height + 2,
			scriptSig:  func(uint32) []byte { return coinbaseHeightScript(bip34Height + 2) },
			wantHeight: func(uint32) (uint32, bool) { return bip34Height + 2, true },
		},
		{
			name:       "no canonical height push",
			scriptSig:  func(uint32) []byte { return []byte{0xf4, 0x01} },
			wantHeight: func(uint32) (uint32, bool) { return 0, false },
		},
		{
			name:          "committed tip unreadable",
			tipUnreadable: true,
			scriptSig:     func(uint32) []byte { return coinbaseHeightScript(bip34Height + 2) },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			store, scheduler := dahCapturingFileStore(t)
			sm := newPipelineParkManager(t, store, 8)
			sm.chainParams.BIP0034Height = bip34Height
			if tc.activation != 0 {
				sm.chainParams.BIP0034Height = tc.activation
			}
			sm.blockchainClient = fixedTipClient{ClientI: sm.blockchainClient, height: bip34Height, fail: tc.tipUnreadable}
			sm.settings.Legacy.BlockDownloadWindow = 50

			const window = uint32(50)
			retention := sm.settings.GetSubtreeValidationBlockHeightRetention()

			blk := wireBlockWithTxs(t, 20, false)
			blk.MsgBlock().Transactions[0].TxIn[0].SignatureScript = tc.scriptSig(window)
			pipelineHeaderFixture(t, sm, blk)

			// A parent neither the store nor the header cache holds, as for a block whose parent
			// another route is still validating.
			blk.MsgBlock().Header.PrevBlock = chainhash.HashH([]byte("parent-still-validating-elsewhere"))

			body := blockBodyBytes(t, blk)

			converted, err := sm.pipelineBlockSink(*blk.Hash(), &blk.MsgBlock().Header, bytes.NewReader(body), sinkPayloadLen(body))
			if tc.tipUnreadable {
				require.Error(t, err)
				require.True(t, isLocalSinkFault(err), "an unreadable tip is this node's fault, so the block is asked for again: %v", err)
				require.False(t, converted)

				_, readErr := sm.blockPark.ReadConverted(ctx, *blk.Hash())
				require.ErrorIs(t, readErr, errors.ErrNotFound, "a refused copy must leave no record")

				return
			}

			require.NoError(t, err)
			require.True(t, converted)

			got, err := sm.blockPark.ReadConverted(ctx, *blk.Hash())
			require.NoError(t, err)
			require.NotNil(t, got)
			require.Zero(t, got.Height, "a coinbase claim must never reach the record, whose height decides the validation route")
			require.NotEmpty(t, got.Subtrees)

			want := uint32(bip34Height) + window + retention // the fallback: committed tip + window + retention
			if height, ok := tc.wantHeight(window); ok {
				want = height + retention
			}

			for _, h := range got.Subtrees {
				require.Equal(t, want, scheduler.dahFor(t, h[:], fileformat.FileTypeSubtreeData))
			}
		})
	}
}

// fixedTipClient reports the real store's best header at a height the test chooses, or fails
// the read, so the committed tip can sit where a test needs it without seeding a chain.
type fixedTipClient struct {
	blockchain.ClientI
	height uint32
	fail   bool
}

func (c fixedTipClient) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	if c.fail {
		return nil, nil, errors.NewServiceError("best block header unavailable")
	}

	header, meta, err := c.ClientI.GetBestBlockHeader(ctx)
	if err != nil {
		return nil, nil, err
	}

	atHeight := *meta
	atHeight.Height = c.height

	return header, &atHeight, nil
}
