package netsync

import (
	"bytes"
	"context"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	bec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/legacy/bsvutil"
	"github.com/bsv-blockchain/teranode/settings"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxoaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	testAerospike "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/require"
)

// seamSubsidy is regtest's block subsidy at height 1.
const seamSubsidy = 5_000_000_000

// seamFixture is one regtest block at height 1 over genesis: a coinbase and ten
// fee-paying transactions whose parents sit in the UTXO store, written so the
// body has both shapes quick validation partitions on. Seven transactions spend
// a stored parent and nothing else; c1 spends the eighth parent output and c2
// and c3 chain off it, so the in-block-parent wave runs too. At four merkle
// items per subtree the eleven transactions make three subtrees, so every
// subtree boundary the sink and the reader agree on is crossed at least twice.
type seamFixture struct {
	block *bsvutil.Block
	hash  chainhash.Hash
	// parents are the four stored transactions the block spends from, two
	// 10,000 satoshi P2PKH outputs each.
	parents []*bt.Tx
	// spends is every non-coinbase transaction in block order.
	spends []*bt.Tx
	// spentBy maps each spent outpoint to the transaction that spent it.
	spentBy map[seamOutpoint]*bt.Tx
	// feeOf is each spend's fee: the parent output it spends less its own output.
	feeOf map[chainhash.Hash]uint64
	fees  uint64
}

type seamOutpoint struct {
	txid chainhash.Hash
	vout uint32
}

// newSeamFixture builds the block and its parents from keys alone, before any
// store exists, so the block's hash is known before the checkpoint that proves
// it has to be pinned. s is read for the subtree size and the chain parameters.
func newSeamFixture(t *testing.T, s *settingsForSeam) *seamFixture {
	t.Helper()

	priv, pub := bec.PrivateKeyFromBytes([]byte("SEAM_PARENT_KEY"))

	payTo, err := bscript.NewP2PKHFromPubKeyBytes(pub.Compressed())
	require.NoError(t, err)

	f := &seamFixture{spentBy: make(map[seamOutpoint]*bt.Tx), feeOf: make(map[chainhash.Hash]uint64)}

	// Four non-coinbase parents. Not coinbases on purpose: the full route enforces
	// coinbase maturity, and a parent stored at height 0 would be a hundred blocks
	// too young to spend.
	for seed := byte(1); seed <= 4; seed++ {
		f.parents = append(f.parents, newSeamParent(t, seed, payTo, 2))
	}

	spend := func(parent *bt.Tx, vout uint32, sats uint64) *bt.Tx {
		tx := transactions.Create(t,
			transactions.WithPrivateKey(priv),
			transactions.WithInput(parent, vout),
			transactions.WithP2PKHOutputs(1, sats, pub),
		)
		f.spentBy[seamOutpoint{txid: *parent.TxIDChainHash(), vout: vout}] = tx
		f.fees += parent.Outputs[vout].Satoshis - sats
		f.feeOf[*tx.TxIDChainHash()] = parent.Outputs[vout].Satoshis - sats

		return tx
	}

	// Seven independent spends: parents 0..2 both outputs, parent 3 output 0.
	for i := 0; i < 7; i++ {
		f.spends = append(f.spends, spend(f.parents[i/2], uint32(i%2), 9_000)) //nolint:gosec // small loop index
	}

	c1 := spend(f.parents[3], 1, 9_000)
	c2 := spend(c1, 0, 8_000)
	c3 := spend(c2, 0, 7_000)
	f.spends = append(f.spends, c1, c2, c3)

	// The miner claims the subsidy and every fee, the honest shape. On the full
	// route the reward check reads the fees from the promoted .subtree, which
	// subtree validation rebuilt from transaction meta; netsync wrote none.
	coinbase := transactions.Create(t,
		transactions.WithCoinbaseData(1, "/seam/"),
		transactions.WithP2PKHOutputs(1, seamSubsidy+f.fees, pub),
	)

	f.block = newSeamBlock(t, s, *s.params.GenesisHash, 1, time.Now().Truncate(time.Second), append([]*bt.Tx{coinbase}, f.spends...))
	f.hash = *f.block.Hash()

	return f
}

// newSeamParent is a non-coinbase transaction with a fabricated input and outputs of 10,000
// satoshis to payTo. Its input is extended with the value it spends, so a store that computes the
// parent's fee on create (Aerospike) can; the txid does not cover those fields.
func newSeamParent(t *testing.T, seed byte, payTo *bscript.Script, outputs int) *bt.Tx {
	t.Helper()

	parent := bt.NewTx()
	in := &bt.Input{PreviousTxOutIndex: 0, SequenceNumber: 0xffffffff, UnlockingScript: bscript.NewFromBytes([]byte{0x00}), PreviousTxSatoshis: 20_000, PreviousTxScript: payTo}
	require.NoError(t, in.PreviousTxIDAdd(&chainhash.Hash{seed}))
	parent.Inputs = append(parent.Inputs, in)

	for range outputs {
		parent.Outputs = append(parent.Outputs, &bt.Output{Satoshis: 10_000, LockingScript: payTo})
	}

	return parent
}

// newSeamBlock builds a regtest block at height on prev from txs, coinbase first, with its merkle
// root computed by the builder the sink drives and its proof of work met.
func newSeamBlock(t *testing.T, s *settingsForSeam, prev chainhash.Hash, height uint32, timestamp time.Time, txs []*bt.Tx) *bsvutil.Block {
	t.Helper()

	msgBlock := &wire.MsgBlock{Header: wire.BlockHeader{Version: 1, Timestamp: timestamp, Bits: s.params.PowLimitBits}}

	for _, tx := range txs {
		msgTx := wire.NewMsgTx(1)
		require.NoError(t, msgTx.Deserialize(bytes.NewReader(tx.Bytes())))
		msgBlock.Transactions = append(msgBlock.Transactions, msgTx)
	}

	block := bsvutil.NewBlock(msgBlock)
	block.SetHeight(int32(height)) //nolint:gosec // small test height

	// pipelineHeaderFixture runs over a throwaway manager carrying only what it reads, and points
	// the block at genesis, so prev is set after it.
	pipelineHeaderFixture(t, &SyncManager{logger: ulogger.TestLogger{}, settings: s.settings, chainParams: s.params}, block)
	block.MsgBlock().Header.PrevBlock = prev
	mineRegtestPoW(t, block)

	return block
}

// settingsForSeam is the settings and chain-params pair every seam subtest
// starts from. params is a copy of regtest, so pinning a checkpoint on it
// leaks nowhere, and s.ChainCfgParams points at that same copy.
type settingsForSeam struct {
	settings *settings.Settings
	params   *chaincfg.Params
}

func newSettingsForSeam(t *testing.T, route seamRoute) *settingsForSeam {
	t.Helper()

	s := test.CreateBaseTestSettings(t)
	params := chaincfg.RegressionNetParams
	s.ChainCfgParams = &params
	s.BlockValidation.OptimisticMining = false
	s.BlockValidation.IsParentMinedRetryMaxRetry = 1
	s.BlockAssembly.Disabled = true
	s.BlockAssembly.MaximumMerkleItemsPerSubtree = 4
	s.GlobalBlockHeightRetention = 1000
	s.BlockValidation.OutpointOnlyBelowCheckpoint = route.outpointOnly
	s.BlockValidation.QuickValidateBelowCheckpoint = route.quick

	return &settingsForSeam{settings: s, params: &params}
}

// seamRoute is one way block validation can take a proven legacy block below the checkpoint:
// full validation, or quick validation reading parent outputs (the default) or spending by
// outpoint (the opt-in, on SQL and on an Aerospike server that proved the skip).
type seamRoute struct {
	quick, outpointOnly bool

	// aerospike runs the stack on an Aerospike UTXO store instead of the SQL one.
	aerospike bool
}

// openSeamAerospike opens an Aerospike UTXO store on a fresh container, over the seam's settings.
// It skips the test when no container runtime is available.
func openSeamAerospike(t *testing.T, s *settings.Settings) utxo.Store {
	t.Helper()

	aerospikeURL, cleanup, err := testAerospike.InitAerospikeContainer()
	test.SkipIfContainerUnavailable(t, err)
	require.NoError(t, err)

	t.Cleanup(func() { _ = cleanup() })

	u, err := url.Parse(aerospikeURL)
	require.NoError(t, err)

	var store *utxoaerospike.Store

	// The namespace can refuse writes for a few seconds after the port opens.
	require.Eventually(t, func() bool {
		store, err = utxoaerospike.New(context.Background(), ulogger.TestLogger{}, s, u)

		return err == nil
	}, time.Minute, time.Second, "open the aerospike store")

	store.SetExternalStore(blobmemory.New())
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	return store
}

// TestSeam_AConvertedMultiSubtreeBlockCommitsThroughRealBlockValidation streams a block through
// netsync's sink and commits it through the real block validation server, once per route and
// store, and checks the route taken and the transactions, fees and spends left in the store.
func TestSeam_AConvertedMultiSubtreeBlockCommitsThroughRealBlockValidation(t *testing.T) {
	t.Run("full validation", func(t *testing.T) { runSeam(t, seamRoute{}) })
	t.Run("quick validation reading parents", func(t *testing.T) { runSeam(t, seamRoute{quick: true}) })
	t.Run("quick validation, outpoint-only", func(t *testing.T) { runSeam(t, seamRoute{quick: true, outpointOnly: true}) })
	t.Run("quick validation on aerospike", func(t *testing.T) { runSeam(t, seamRoute{quick: true, outpointOnly: true, aerospike: true}) })
}

func runSeam(t *testing.T, route seamRoute) {
	t.Helper()

	cfg := newSettingsForSeam(t, route)
	f := newSeamFixture(t, cfg)

	// Pin the block as the checkpoint, before the stack and the manager read the
	// params: the header cache copies the checkpoint list when it is built, and
	// the blockvalidation server reads it on every route decision.
	cfg.params.Checkpoints = []chaincfg.Checkpoint{{Height: 1, Hash: &f.hash}}

	var stack *legacyValidationStack
	if route.aerospike {
		stack = newLegacyValidationStack(t, cfg.settings, openSeamAerospike(t, cfg.settings))
	} else {
		stack = newLegacyValidationStack(t, cfg.settings)
	}

	ctx := stack.ctx

	// The parents are stamped as mined in genesis, block id 0. The full route's
	// parent-on-chain check (model.Block.checkParentExistsOnChain) takes the
	// genesis shortcut for that id; a parent with no block id at all fails it.
	for _, parent := range f.parents {
		_, _, err := stack.utxos.SpendAndCreate(ctx, parent, 0, utxo.WithCreateOnly(),
			utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: model.GenesisBlockID, BlockHeight: 0}),
			utxo.WithSkipExtendedInputs(true))
		require.NoError(t, err)
	}

	sm := newLegacySyncManager(t, stack, cfg.settings, cfg.params)

	// A genuine header-cache proof: the one-header run from genesis ends at the
	// pinned hash, so the block is header-proven the way production proves it.
	require.True(t, sm.headerCache.Fill(*cfg.params.GenesisHash, 1, []*wire.BlockHeader{&f.block.MsgBlock().Header}))
	require.True(t, sm.blockOrigin(f.hash).headerProven, "the fixture must be proven, or neither route is the one under test")
	require.Equal(t, route.quick, sm.unifiedRoute(1), "the settings must select the route this subtest names")

	body := blockBodyBytes(t, f.block)

	converted, err := sm.pipelineBlockSink(f.hash, &f.block.MsgBlock().Header, bytes.NewReader(body), sinkPayloadLen(body))
	require.NoError(t, err)
	require.True(t, converted)

	record, err := sm.blockPark.ReadConverted(ctx, f.hash)
	require.NoError(t, err)
	require.Len(t, record.Subtrees, 3, "eleven transactions at four per subtree make three subtrees")

	for _, root := range record.Subtrees {
		requireSeamFile(t, stack, *root, fileformat.FileTypeSubtreeToCheck, true, "netsync writes the unvalidated name")
		requireSeamFile(t, stack, *root, fileformat.FileTypeSubtreeData, true, "the transactions travel beside the structure")
		requireSeamFile(t, stack, *root, fileformat.FileTypeSubtree, false, "only block validation promotes a subtree")
	}

	quickBefore := quickCommits(t)
	outpointOnlyBefore := outpointOnlyBlocks(t)

	require.True(t, sm.commitParkedBlock(parkedBlock{hash: f.hash, prevBlock: *cfg.params.GenesisHash}),
		"the converted record must commit through the real server")

	// The route the server actually took. Both routes end with the block in the
	// chain, so that alone cannot say which one ran; only the quick route counts
	// the block on entry.
	wantQuick, wantOutpointOnly := uint64(0), 0.0
	if route.quick {
		wantQuick = 1
	}

	// Aerospike spends by outpoint only where its server proved the skip at start-up.
	spendsByOutpoint := route.quick && route.outpointOnly && utxo.OutpointOnlySpendReady(stack.utxos)
	if spendsByOutpoint {
		wantOutpointOnly = 1
	}

	require.Equal(t, quickBefore+wantQuick, quickCommits(t), "the quick route must commit through quick validation once, and full validation never")
	require.Equal(t, outpointOnlyBefore+wantOutpointOnly, outpointOnlyBlocks(t), "only the outpoint-only mode spends by outpoint")

	// End state on the chain.
	exists, err := stack.chain.GetBlockExists(ctx, &f.hash)
	require.NoError(t, err)
	require.True(t, exists, "the block must be in the chain")

	_, meta, err := stack.chain.GetBlockHeader(ctx, &f.hash)
	require.NoError(t, err)
	require.Equal(t, uint32(1), meta.Height)
	require.False(t, meta.Invalid, "a valid block must carry no invalid mark")

	best, bestMeta, err := stack.chain.GetBestBlockHeader(ctx)
	require.NoError(t, err)
	require.Equal(t, f.hash.String(), best.Hash().String(), "the block must be the tip")
	require.Equal(t, uint32(1), bestMeta.Height)

	// Quick validation commits with mined_set and stamps the block id at create;
	// the full route leaves both to block validation's setMined worker, which the
	// helper drives. Either way the block ends mined and its transactions carry
	// its id, which is what lets the next block spend them.
	requireBlockMinedByValidation(t, stack, f.hash)

	// End state in the UTXO store: every transaction created and stamped with
	// this block, every input spent by the transaction that carries it.
	for _, tx := range f.spends {
		md, err := stack.utxos.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs, fields.Fee)
		require.NoError(t, err, "%s must have been created by block validation", tx.TxIDChainHash())
		require.Contains(t, md.BlockIDs, meta.ID, "%s must be stamped with the block that mined it", tx.TxIDChainHash())

		if spendsByOutpoint {
			require.Zero(t, md.Fee, "%s: the outpoint-only mode reads no parent, so it records fee 0", tx.TxIDChainHash())
		} else {
			require.Equal(t, f.feeOf[*tx.TxIDChainHash()], md.Fee, "%s: reading the parents records the real fee", tx.TxIDChainHash())
		}
	}

	for outpoint, spender := range f.spentBy {
		resp, err := stack.utxos.GetSpend(ctx, &utxo.Spend{TxID: &outpoint.txid, Vout: outpoint.vout})
		require.NoError(t, err)
		require.NotNil(t, resp.SpendingData, "output %d of %s must be spent", outpoint.vout, outpoint.txid)
		require.Equal(t, spender.TxIDChainHash().String(), resp.SpendingData.TxID.String(),
			"output %d of %s must be spent by %s", outpoint.vout, outpoint.txid, spender.TxIDChainHash())
	}

	// End state on disk: the record is gone with the entry, the structure files
	// were promoted by block validation, and netsync's own files remain until
	// pipelineBlockDelete or their delete-at-height.
	requireSeamFile(t, stack, f.hash, fileformat.FileTypeBlock, false, "the committed disposition deletes the record")

	for _, root := range record.Subtrees {
		requireSeamFile(t, stack, *root, fileformat.FileTypeSubtree, true, "block validation promotes the subtree after validating it")
		requireSeamFile(t, stack, *root, fileformat.FileTypeSubtreeToCheck, true, "the unvalidated file stays beside the promoted one")
	}
}

func requireSeamFile(t *testing.T, stack *legacyValidationStack, key chainhash.Hash, fileType fileformat.FileType, want bool, why string) {
	t.Helper()

	got, err := stack.subtrees.Exists(stack.ctx, key[:], fileType)
	require.NoError(t, err)
	require.Equal(t, want, got, "%s under %s: %s", fileType, key, why)
}

// seamChain is a run of regtest blocks over genesis in which each block spends the one before:
// block 1 spends a stored parent, and every later block's one transaction spends the previous
// block's, so each block reads outputs the block before it created.
type seamChain struct {
	blocks []*bsvutil.Block
	hashes []chainhash.Hash
	// parent is the stored transaction block 1 spends, one 10,000 satoshi P2PKH output.
	parent *bt.Tx
	// spends[i] is the non-coinbase transaction of block i+1.
	spends []*bt.Tx
}

func newSeamChain(t *testing.T, s *settingsForSeam, length int) *seamChain {
	t.Helper()

	priv, pub := bec.PrivateKeyFromBytes([]byte("SEAM_CHAIN_KEY"))

	payTo, err := bscript.NewP2PKHFromPubKeyBytes(pub.Compressed())
	require.NoError(t, err)

	parent := newSeamParent(t, 0x51, payTo, 1)
	c := &seamChain{parent: parent}
	start := time.Now().Truncate(time.Second)

	prevTx, prevHash, sats := parent, *s.params.GenesisHash, uint64(10_000)

	for height := uint32(1); height <= uint32(length); height++ { //nolint:gosec // small test length
		sats -= 1_000

		spend := transactions.Create(t,
			transactions.WithPrivateKey(priv),
			transactions.WithInput(prevTx, 0),
			transactions.WithP2PKHOutputs(1, sats, pub),
		)
		coinbase := transactions.Create(t,
			transactions.WithCoinbaseData(height, "/seam-chain/"),
			transactions.WithP2PKHOutputs(1, seamSubsidy+1_000, pub),
		)

		block := newSeamBlock(t, s, prevHash, height, start.Add(time.Duration(height)*time.Second), []*bt.Tx{coinbase, spend})

		c.blocks = append(c.blocks, block)
		c.hashes = append(c.hashes, *block.Hash())
		c.spends = append(c.spends, spend)

		prevTx, prevHash = spend, *block.Hash()
	}

	return c
}

// isMinedCountingChain counts netsync's GetBlockIsMined calls, which only its parent-mined wait
// makes on the commit path.
type isMinedCountingChain struct {
	blockchain.ClientI
	calls atomic.Int64
}

func (c *isMinedCountingChain) GetBlockIsMined(ctx context.Context, hash *chainhash.Hash) (bool, error) {
	c.calls.Add(1)

	return c.ClientI.GetBlockIsMined(ctx, hash)
}

// Three blocks that each spend the one before commit through netsync and the real block validation
// server. The last two cases split Legacy's and Block Validation's route setting, which BV-QUICK-028
// forbids, to pin what that costs.
func TestSeam_DependentBlocksCommitThroughRealBlockValidation(t *testing.T) {
	tests := []struct {
		name                         string
		legacyQuick, validationQuick bool
		aerospike                    bool
	}{
		{name: "quick validation on aerospike", legacyQuick: true, validationQuick: true, aerospike: true},
		{name: "full validation"},
		{name: "legacy on, block validation off", legacyQuick: true},
		{name: "legacy off, block validation on", validationQuick: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			const length = 3

			cfg := newSettingsForSeam(t, seamRoute{quick: tt.validationQuick})
			chain := newSeamChain(t, cfg, length)

			// The last block is the checkpoint, so one header run proves all three.
			cfg.params.Checkpoints = []chaincfg.Checkpoint{{Height: length, Hash: &chain.hashes[length-1]}}

			var stack *legacyValidationStack
			if tt.aerospike {
				stack = newLegacyValidationStack(t, cfg.settings, openSeamAerospike(t, cfg.settings))
			} else {
				stack = newLegacyValidationStack(t, cfg.settings)
			}

			ctx := stack.ctx

			_, _, err := stack.utxos.SpendAndCreate(ctx, chain.parent, 0, utxo.WithCreateOnly(),
				utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: model.GenesisBlockID, BlockHeight: 0}),
				utxo.WithSkipExtendedInputs(true))
			require.NoError(t, err)

			// Legacy's own copy of the settings, taken after the stack has filled in the addresses
			// both services need, so only the route setting can differ.
			legacySettings := *cfg.settings
			legacySettings.BlockValidation.QuickValidateBelowCheckpoint = tt.legacyQuick

			sm := newLegacySyncManager(t, stack, &legacySettings, cfg.params)
			isMined := &isMinedCountingChain{ClientI: stack.chain}
			sm.blockchainClient = isMined

			headers := make([]*wire.BlockHeader, 0, length)
			for _, block := range chain.blocks {
				headers = append(headers, &block.MsgBlock().Header)
			}

			require.True(t, sm.headerCache.Fill(*cfg.params.GenesisHash, 1, headers))

			quickBefore := quickCommits(t)
			prev := *cfg.params.GenesisHash
			// Full validation leaves the parent's stamping to the setMined worker, which this stack
			// runs only when told, so each block arrives before its parent is mined.
			parentLeftUnmined := !tt.validationQuick

			for i, block := range chain.blocks {
				height := uint32(i + 1) //nolint:gosec // small test height
				hash := chain.hashes[i]

				origin := sm.blockOrigin(hash)
				require.True(t, origin.headerProven, "every block must be proven, or the route is not the one under test")
				require.Equal(t, height > 1 && !tt.legacyQuick, sm.needsParentMinedWait(origin, height), "Legacy's copy of the setting decides the parent-mined wait")

				if parentLeftUnmined && i > 0 {
					mined, err := stack.chain.GetBlockIsMined(ctx, &prev)
					require.NoError(t, err)
					require.False(t, mined, "precondition: block %d arrives before its parent is mined", height)
				}

				body := blockBodyBytes(t, block)
				converted, err := sm.pipelineBlockSink(hash, &block.MsgBlock().Header, bytes.NewReader(body), sinkPayloadLen(body))
				require.NoError(t, err)
				require.True(t, converted)

				attempts := 1
				for !sm.commitParkedBlock(parkedBlock{hash: hash, prevBlock: prev}) {
					t.Logf("block %d: commit attempt %d failed", height, attempts)

					exists, err := stack.chain.GetBlockExists(ctx, &hash)
					require.NoError(t, err)
					require.False(t, exists, "block %d: a failed commit must store nothing, valid or invalid", height)

					_, err = sm.blockPark.ReadConverted(ctx, hash)
					require.NoError(t, err, "block %d: a failed commit must keep the record for the retry", height)

					if parentLeftUnmined && i > 0 {
						requireBlockMinedByValidation(t, stack, prev)
					}

					require.Less(t, attempts, 5, "block %d must commit on a retry", height)
					attempts++

					time.Sleep(100 * time.Millisecond)
				}

				t.Logf("block %d committed after %d attempt(s)", height, attempts)

				if parentLeftUnmined && i > 0 {
					if tt.legacyQuick {
						// Full validation asks Block Validation's setMined worker for the parent before it
						// gives up waiting, so the parent is mined by the time the block commits.
						require.Equal(t, 1, attempts, "block %d: Legacy does not wait, and full validation has its parent mined", height)

						mined, err := stack.chain.GetBlockIsMined(ctx, &prev)
						require.NoError(t, err)
						require.True(t, mined, "block %d's full validation must have had its parent mined", height)
					} else {
						require.Equal(t, 2, attempts, "block %d: Legacy's wait holds it, unvalidated, until its parent is mined", height)
					}
				}

				// The full route leaves the stamping to block validation's setMined worker, which
				// this stack has to be told to run; quick validation commits with mined_set. With
				// Legacy on and Block Validation off nothing runs it, so the next block meets a
				// parent that is not mined, and Legacy does not wait for it.
				if !parentLeftUnmined || i == length-1 {
					requireBlockMinedByValidation(t, stack, hash)
				}

				prev = hash
			}

			wantQuick := uint64(0)
			if tt.validationQuick {
				wantQuick = length
			}

			require.Equal(t, quickBefore+wantQuick, quickCommits(t), "Block Validation's copy of the setting decides the route")

			if tt.legacyQuick {
				require.Zero(t, isMined.calls.Load(), "a proven block on Legacy's quick route skips the parent-mined wait")
			} else {
				require.GreaterOrEqual(t, isMined.calls.Load(), int64(length-1), "every block above height 1 waits for its parent")
			}

			best, bestMeta, err := stack.chain.GetBestBlockHeader(ctx)
			require.NoError(t, err)
			require.Equal(t, chain.hashes[length-1].String(), best.Hash().String(), "the last block must be the tip")
			require.Equal(t, uint32(length), bestMeta.Height)

			spentOutputs := append([]*bt.Tx{chain.parent}, chain.spends[:length-1]...)

			for i, tx := range chain.spends {
				_, meta, err := stack.chain.GetBlockHeader(ctx, &chain.hashes[i])
				require.NoError(t, err)
				require.False(t, meta.Invalid, "block %d must carry no invalid mark", i+1)

				md, err := stack.utxos.Get(ctx, tx.TxIDChainHash(), fields.BlockIDs)
				require.NoError(t, err)
				require.Contains(t, md.BlockIDs, meta.ID, "block %d's transaction must be stamped with it", i+1)

				resp, err := stack.utxos.GetSpend(ctx, &utxo.Spend{TxID: spentOutputs[i].TxIDChainHash(), Vout: 0})
				require.NoError(t, err)
				require.NotNil(t, resp.SpendingData, "block %d must spend the output before it", i+1)
				require.Equal(t, tx.TxIDChainHash().String(), resp.SpendingData.TxID.String())
			}
		})
	}
}
