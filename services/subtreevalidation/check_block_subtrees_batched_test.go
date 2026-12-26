package subtreevalidation

import (
	"context"
	"encoding/binary"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation/subtreevalidation_api"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/txmetacache"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxoaerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/stores/utxo/tests"
	"github.com/bsv-blockchain/teranode/stores/utxo/utxoset"
	testaerospike "github.com/bsv-blockchain/teranode/test/utils/aerospike"
	tpostgres "github.com/bsv-blockchain/teranode/test/utils/postgres"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/kafka"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader/lanetest"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

const batchedTestHeight = uint32(20_000)

var opTrue = bscript.NewFromBytes([]byte{0x51})

// countingStore counts SpendAndCreateMulti calls, so a test can tell which path
// CheckBlockSubtrees took.
type countingStore struct {
	utxo.Store
	multiCalls atomic.Int64

	// callers are the callers the lists named, in order.
	mu      sync.Mutex
	callers []utxo.Caller

	// beforeFirstMulti, when set, runs once before the first list is written: another writer.
	beforeFirstMulti func()
	firstMulti       sync.Once
}

func (c *countingStore) SpendAndCreateMulti(ctx context.Context, txs []*bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) ([]utxo.SpendAndCreateMultiResult, error) {
	c.multiCalls.Add(1)

	if c.beforeFirstMulti != nil {
		c.firstMulti.Do(c.beforeFirstMulti)
	}

	if options, err := utxo.ParseCreateOptions(opts...); err == nil {
		c.mu.Lock()
		c.callers = append(c.callers, options.Caller)
		c.mu.Unlock()
	}

	return c.Store.SpendAndCreateMulti(ctx, txs, blockHeight, opts...)
}

// publishSpy is the local validator with PublishTxMeta counted, so a test can
// see the batch path publish txmeta for each created transaction.
type publishSpy struct {
	*validator.Validator
	mu        sync.Mutex
	published map[chainhash.Hash]bool
}

func (p *publishSpy) PublishTxMeta(txMeta *meta.Data, txHash *chainhash.Hash, inBlock bool, parentLanes []uint64) {
	p.mu.Lock()
	p.published[*txHash] = inBlock
	p.mu.Unlock()

	p.Validator.PublishTxMeta(txMeta, txHash, inBlock, parentLanes)
}

// spyChecker records which transactions reached the script check, and with heights set, the parent
// heights each was checked with.
type spyChecker struct {
	validator.BlockBatchChecker
	mu      sync.Mutex
	checked map[chainhash.Hash]bool
	heights map[chainhash.Hash][]uint32
}

func (s *spyChecker) CheckExtendedTransaction(ctx context.Context, tx *bt.Tx, blockHeight uint32, utxoHeights []uint32, opts *validator.Options) error {
	s.mu.Lock()
	s.checked[*tx.TxIDChainHash()] = true
	if s.heights != nil {
		s.heights[*tx.TxIDChainHash()] = append([]uint32(nil), utxoHeights...)
	}
	s.mu.Unlock()

	return s.BlockBatchChecker.CheckExtendedTransaction(ctx, tx, blockHeight, utxoHeights, opts)
}

type batchedFixture struct {
	server    *Server
	store     *countingStore
	txmeta    *kafka.KafkaAsyncProducerMock
	validator *validator.Validator
}

// newBatchedFixture builds a server with the real validator over a sqlitememory
// store, in the given FSM state, on regtest (no checkpoint) with CSV pushed above
// the test height so no median-time lookups are needed.
func newBatchedFixture(t *testing.T, state blockchain.FSMStateType) *batchedFixture {
	t.Helper()

	return newBatchedFixtureWithParams(t, state, func(params *chaincfg.Params) { params.CSVHeight = 1_000_000 }, fixtureWraps{})
}

// fixtureWraps lets a test wrap the server's blockchain client and validator before the server
// starts, so its background goroutines never see the clients change. A nil field wraps nothing.
type fixtureWraps struct {
	client    func(blockchain.ClientI) blockchain.ClientI
	validator func(*publishSpy) validator.Interface
	// store builds the UTXO store in place of the sqlitememory one.
	store func(t *testing.T) utxo.Store
	// logger is every service's logger in place of a TestLogger.
	logger ulogger.Logger
	// settings adjusts the settings before any service is built.
	settings func(*settings.Settings)
}

// newBatchedFixtureWithParams is newBatchedFixture with the regtest chain params adjusted by
// adjust instead of only pushing CSV above the test height, and the clients wrapped by wraps.
func newBatchedFixtureWithParams(t *testing.T, state blockchain.FSMStateType, adjust func(params *chaincfg.Params), wraps fixtureWraps) *batchedFixture {
	t.Helper()
	InitPrometheusMetrics()

	ctx := newCancelCtx(t)

	var logger ulogger.Logger = ulogger.TestLogger{}
	if wraps.logger != nil {
		logger = wraps.logger
	}

	tSettings := test.CreateBaseTestSettings(t)
	params := *tSettings.ChainCfgParams
	adjust(&params)
	tSettings.ChainCfgParams = &params
	tSettings.BlockAssembly.Disabled = true

	if wraps.settings != nil {
		wraps.settings(tSettings)
	}

	var base utxo.Store

	if wraps.store != nil {
		base = wraps.store(t)
	} else {
		storeURL, err := url.Parse("sqlitememory:///" + t.Name())
		require.NoError(t, err)

		sqlStore, err := sql.New(ctx, logger, tSettings, storeURL)
		require.NoError(t, err)

		base = sqlStore
	}

	require.NoError(t, base.SetBlockHeight(batchedTestHeight-1))
	require.NoError(t, base.SetMedianBlockTime(uint32(time.Now().Unix()))) //nolint:gosec

	store := &countingStore{Store: base}

	subtreeStore := blobmemory.New()

	localClient, err := blockchain.NewLocalClient(logger, tSettings, &blockchainstore.MockStore{}, subtreeStore, base)
	require.NoError(t, err)

	blockchainClient := &fsmStateOverrideClient{ClientI: localClient, state: state, tipHeight: batchedTestHeight - 1}

	txmeta := kafka.NewKafkaAsyncProducerMockWithBuffer(10_000)

	v, err := validator.New(ctx, logger, tSettings, base, txmeta, kafka.NewKafkaAsyncProducerMock(), nil, nil, nil)
	require.NoError(t, err)

	nilConsumer := &kafka.KafkaConsumerGroup{}
	spy := &publishSpy{Validator: v.(*validator.Validator), published: map[chainhash.Hash]bool{}}

	var (
		serverClient    blockchain.ClientI  = blockchainClient
		serverValidator validator.Interface = spy
	)

	if wraps.client != nil {
		serverClient = wraps.client(blockchainClient)
	}

	if wraps.validator != nil {
		serverValidator = wraps.validator(spy)
	}

	server, err := New(ctx, logger, tSettings, subtreeStore, blobmemory.New(), store, serverValidator, serverClient, nilConsumer, nilConsumer, nil, nil)
	require.NoError(t, err)

	return &batchedFixture{server: server, store: store, txmeta: txmeta, validator: v.(*validator.Validator)}
}

// opTrueTx spends the given outputs of parents and pays everything but a
// 100-satoshi fee to two OP_TRUE outputs.
func opTrueTx(t *testing.T, lockTime uint32, parents []*bt.Tx, vouts []uint32) *bt.Tx {
	t.Helper()

	tx := bt.NewTx()
	tx.LockTime = lockTime

	var in uint64

	for n, p := range parents {
		input := &bt.Input{PreviousTxOutIndex: vouts[n], UnlockingScript: bscript.NewFromBytes([]byte{}), SequenceNumber: 0xffffffff}
		require.NoError(t, input.PreviousTxIDAdd(p.TxIDChainHash()))
		tx.Inputs = append(tx.Inputs, input)
		in += p.Outputs[vouts[n]].Satoshis
	}

	half := (in - 100) / 2
	tx.AddOutput(&bt.Output{Satoshis: half, LockingScript: opTrue})
	tx.AddOutput(&bt.Output{Satoshis: in - 100 - half, LockingScript: opTrue})

	return tx
}

// storedRoot creates an outside parent, mined in an earlier block.
func storedRoot(t *testing.T, f *batchedFixture, seed uint32, script *bscript.Script) *bt.Tx {
	t.Helper()

	root := bt.NewTx()
	root.LockTime = seed

	input := &bt.Input{PreviousTxOutIndex: 0, UnlockingScript: bscript.NewFromBytes([]byte{0x00}), SequenceNumber: 0xffffffff}
	require.NoError(t, input.PreviousTxIDAdd(&chainhash.Hash{0xaa, byte(seed)}))
	// The parent output it names is never read; a store that prices a create (Aerospike) needs it.
	input.PreviousTxSatoshis = 3_000_000
	input.PreviousTxScript = script
	root.Inputs = append(root.Inputs, input)
	root.AddOutput(&bt.Output{Satoshis: 1_000_000, LockingScript: script})
	root.AddOutput(&bt.Output{Satoshis: 1_000_000, LockingScript: script})

	_, _, err := f.store.SpendAndCreate(context.Background(), root, batchedTestHeight-10, utxo.WithCreateOnly(), utxo.WithSkipExtendedInputs(true),
		utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: 5, BlockHeight: batchedTestHeight - 10}))
	require.NoError(t, err)

	return root
}

// chainedTxs builds `levels` levels of `width` transactions over roots, each
// spending output 0 of the transaction above it, and every third also output 1
// of its neighbour, so there are several parents in the block.
func chainedTxs(t *testing.T, roots []*bt.Tx, levels int) []*bt.Tx {
	t.Helper()

	var txs []*bt.Tx

	prev := roots

	for level := 0; level < levels; level++ {
		row := make([]*bt.Tx, len(prev))

		for i := range prev {
			parents := []*bt.Tx{prev[i]}
			vouts := []uint32{0}

			if i%3 == 0 && i+1 < len(prev) {
				parents = append(parents, prev[i+1])
				vouts = append(vouts, 1)
			}

			row[i] = opTrueTx(t, uint32(level*1000+i+1), parents, vouts) //nolint:gosec // test data
			txs = append(txs, row[i])
		}

		prev = row
	}

	return txs
}

// storeBlock writes one subtree holding a coinbase placeholder and txs, and
// returns a block whose header commits to it with a real coinbase. When
// doctor is set, the subtree the block lists differs from the one the header
// commits to.
func storeBlock(t *testing.T, f *batchedFixture, txs []*bt.Tx, doctor bool) *model.Block {
	t.Helper()

	return storeBlockBody(t, f, txs, doctor, false)
}

// storeBlockBody is storeBlock that, when dupLast is set, stores a
// CVE-2012-2459 duplicate-last mutation of the subtree under the honest
// subtree's hash: the node list and subtree data carry the last transaction
// twice, and the root, so the header's merkle root, is unchanged. That needs
// an odd node count (coinbase placeholder included), so len(txs) must be even.
func storeBlockBody(t *testing.T, f *batchedFixture, txs []*bt.Tx, doctor, dupLast bool) *model.Block {
	t.Helper()

	ctx := context.Background()

	leaves := nextPow2(len(txs) + 1)
	if dupLast {
		require.Zero(t, len(txs)%2, "a duplicate-last mutation keeps the root only over an odd node count")
		leaves = nextPow2(len(txs) + 2)
	}

	st, err := subtreepkg.NewTreeByLeafCount(leaves)
	require.NoError(t, err)
	require.NoError(t, st.AddCoinbaseNode())

	var data []byte

	for _, tx := range txs {
		require.NoError(t, st.AddNode(*tx.TxIDChainHash(), 100, uint64(tx.Size()))) //nolint:gosec
		data = append(data, tx.Bytes()...)
	}

	subtreeHash := *st.RootHash()

	if dupLast {
		last := txs[len(txs)-1]
		require.NoError(t, st.AddNode(*last.TxIDChainHash(), 100, uint64(last.Size()))) //nolint:gosec
		data = append(data, last.Bytes()...)

		require.Equal(t, subtreeHash, *st.RootHash(), "the mutation must keep the subtree root")
	}

	stBytes, err := st.Serialize()
	require.NoError(t, err)
	for fileType, content := range map[fileformat.FileType][]byte{fileformat.FileTypeSubtreeToCheck: stBytes, fileformat.FileTypeSubtreeData: data} {
		if err := f.server.subtreeStore.Set(ctx, subtreeHash[:], fileType, content); err != nil {
			require.ErrorIs(t, err, errors.ErrBlobAlreadyExists)
		}
	}

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)

	merkleRoot, err := st.RootHashWithReplaceRootNode(coinbase.TxIDChainHash(), 0, uint64(coinbase.Size())) //nolint:gosec
	require.NoError(t, err)

	if doctor {
		merkleRoot = &chainhash.Hash{0xde, 0xad}
	}

	bits, err := model.NewNBitFromString("207fffff")
	require.NoError(t, err)

	header := &model.BlockHeader{
		Version:        0x20000000,
		HashPrevBlock:  &chainhash.Hash{},
		HashMerkleRoot: merkleRoot,
		Timestamp:      uint32(time.Now().Unix()), //nolint:gosec
		Bits:           *bits,
	}

	block, err := model.NewBlock(header, coinbase, []*chainhash.Hash{&subtreeHash}, uint64(len(txs)+1), 1000, batchedTestHeight, 0) //nolint:gosec
	require.NoError(t, err)

	return block
}

func nextPow2(n int) int {
	p := 1
	for p < n {
		p <<= 1
	}

	return p
}

func checkBlock(t *testing.T, f *batchedFixture, block *model.Block) error {
	t.Helper()

	blockBytes, err := block.Bytes()
	require.NoError(t, err)

	_, err = f.server.CheckBlockSubtrees(context.Background(), &subtreevalidation_api.CheckBlockSubtreesRequest{
		Block:   blockBytes,
		BaseUrl: "legacy",
	})

	return err
}

func requireCreatedUnmined(t *testing.T, f *batchedFixture, txs []*bt.Tx) {
	t.Helper()

	for i, tx := range txs {
		md, err := f.store.Get(context.Background(), tx.TxIDChainHash())
		require.NoError(t, err, "tx %d must be in the store", i)
		require.Empty(t, md.BlockIDs, "tx %d is created unmined; the record-mined write adds the block later", i)
		require.False(t, md.Conflicting, "tx %d", i)
		require.False(t, md.Locked, "tx %d", i)
	}
}

func requireAbsent(t *testing.T, f *batchedFixture, txs []*bt.Tx) {
	t.Helper()

	for i, tx := range txs {
		_, err := f.store.Get(context.Background(), tx.TxIDChainHash())
		require.ErrorIs(t, err, errors.ErrTxNotFound, "tx %d must not be written", i)
	}
}

// Catch-up above the checkpoint writes the block through SpendAndCreateMulti, records unmined, with
// no block assembly hand-off. With lane positions on, a parent without one costs its children's
// txmeta entries their parent positions, or, under strict input, the block's batch path.
func TestCheckBlockSubtreesBatched_WritesThroughSpendAndCreateMulti(t *testing.T) {
	for _, tc := range []struct {
		name   string
		shadow bool
		strict bool
	}{
		{name: "lane positions off"},
		{name: "shadow, parents without positions", shadow: true},
		{name: "strict, parents without positions", strict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

			var roots []*bt.Tx

			for seed := uint32(1); seed <= 4; seed++ {
				roots = append(roots, storedRoot(t, f, seed, opTrue))
			}

			txs := chainedTxs(t, roots, 6)

			if tc.shadow {
				// The roots were stored without positions; what the block creates gets one.
				positions := make([]uint64, len(txs))
				for i := range positions {
					positions[i] = lane.Pack(2, uint64(i)+1) //nolint:gosec // i counts up from 0
				}

				source := f.store.Store.(interface {
					SetLanePositionSource(utxo.LanePositionSource)
				})
				source.SetLanePositionSource(tests.NewScriptedLanePositions(positions...))
				t.Cleanup(func() { source.SetLanePositionSource(nil) })

				f.server.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
				refusedBefore := strictRefusals(t, "validator", lane.StrictTxMetaSent, lane.StrictReasonParentMissing)

				require.NoError(t, checkBlock(t, f, storeBlock(t, f, txs, false)))
				require.Positive(t, f.store.multiCalls.Load(), "lenient shadow keeps the batch path")

				rootHashes := map[chainhash.Hash]bool{}
				for _, root := range roots {
					rootHashes[*root.TxIDChainHash()] = true
				}

				published := publishedTxMeta(t, f, txs)

				for i, tx := range txs {
					want := txmetacache.WireActionADDLane

					for _, in := range tx.Inputs {
						if rootHashes[*in.PreviousTxIDChainHash()] {
							want = txmetacache.WireActionADDOwn
						}
					}

					require.Equal(t, want, published[*tx.TxIDChainHash()].action, "tx %d: own position only when a parent has none", i)
				}

				require.InDelta(t, refusedBefore, strictRefusals(t, "validator", lane.StrictTxMetaSent, lane.StrictReasonParentMissing), 0, "nothing is refused while lane input is lenient")

				return
			}

			if tc.strict {
				f.server.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
				f.server.settings.UtxoStore.SetLaneConversionFinished(true)

				refusedBefore := strictParentRefusals(t)

				require.Error(t, checkBlock(t, f, storeBlock(t, f, txs, false)))
				require.Greater(t, strictParentRefusals(t), refusedBefore, "the per-transaction path's parent read refuses the positionless parent")
				require.Zero(t, f.store.multiCalls.Load(), "no transaction with a positionless parent is written by the batch path")
				requireAbsent(t, f, txs)

				return
			}

			require.NoError(t, checkBlock(t, f, storeBlock(t, f, txs, false)))
			require.Positive(t, f.store.multiCalls.Load(), "catch-up above the checkpoint must take the batch path")

			f.store.mu.Lock()
			for i, c := range f.store.callers {
				require.Equal(t, utxo.CallerSubtreeValidation, c, "list %d names subtree validation for the burned lane position counter", i)
			}
			f.store.mu.Unlock()

			requireCreatedUnmined(t, f, txs)

			spy := f.server.validatorClient.(*publishSpy)
			for i, tx := range txs {
				inBlock, ok := spy.published[*tx.TxIDChainHash()]
				require.True(t, ok, "txmeta must be published for created tx %d", i)
				require.True(t, inBlock, "published as in-block, as the validator publishes block transactions")
			}
		})
	}
}

// Under strict input a same-list parent another writer created after the pre-check has no position
// the batch path knows, and on SQLite its child's spend answers none: the child is written, its
// txmeta entry is refused, counted and not published.
func TestCheckBlockSubtreesBatched_StrictRefusesAParentCreatedByAnotherWriter(t *testing.T) {
	logger := &errorCaptureLogger{Logger: ulogger.TestLogger{}}
	f := newBatchedFixtureWithParams(t, blockchain.FSMStateCATCHINGBLOCKS,
		func(params *chaincfg.Params) { params.CSVHeight = 1_000_000 }, fixtureWraps{
			logger: logger,
			// No txmeta batcher: each entry is on the topic before PublishTxMeta returns.
			settings: func(s *settings.Settings) { s.Validator.TxMetaKafkaBatchSize = 0 },
		})

	positions := make([]uint64, 64)
	for i := range positions {
		positions[i] = lane.Pack(2, uint64(i)+1) //nolint:gosec // i counts up from 0
	}

	source := f.store.Store.(interface {
		SetLanePositionSource(utxo.LanePositionSource)
	})
	source.SetLanePositionSource(tests.NewScriptedLanePositions(positions...))
	t.Cleanup(func() { source.SetLanePositionSource(nil) })

	f.server.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	f.server.settings.UtxoStore.SetLaneConversionFinished(true)

	var roots []*bt.Tx
	for seed := uint32(1); seed <= 4; seed++ {
		roots = append(roots, storedRoot(t, f, seed, opTrue))
	}

	txs := chainedTxs(t, roots, 2)
	parent := txs[0]

	var children []*bt.Tx

	for _, tx := range txs {
		for _, in := range tx.Inputs {
			if in.PreviousTxIDChainHash().IsEqual(parent.TxIDChainHash()) {
				children = append(children, tx)
				break
			}
		}
	}

	require.NotEmpty(t, children)

	byHash := map[chainhash.Hash]*bt.Tx{}
	for _, tx := range append(slices.Clone(roots), txs...) {
		byHash[*tx.TxIDChainHash()] = tx
	}

	extended := parent.Clone()
	for _, in := range extended.Inputs {
		out := byHash[*in.PreviousTxIDChainHash()].Outputs[in.PreviousTxOutIndex]
		in.PreviousTxSatoshis = out.Satoshis
		in.PreviousTxScript = out.LockingScript
	}

	f.store.beforeFirstMulti = func() {
		_, _, err := f.store.Store.SpendAndCreate(context.Background(), extended, batchedTestHeight, utxo.WithCreateOnly())
		require.NoError(t, err)
	}

	refusedBefore := strictRefusals(t, "validator", lane.StrictTxMetaSent, lane.StrictReasonParentMissing)

	require.NoError(t, checkBlock(t, f, storeBlock(t, f, txs, false)))
	require.Positive(t, f.store.multiCalls.Load(), "the block takes the batch path")
	requireCreatedUnmined(t, f, children)
	require.InDelta(t, refusedBefore+float64(len(children)), strictRefusals(t, "validator", lane.StrictTxMetaSent, lane.StrictReasonParentMissing), 0, "each child's entry is refused once")

	var others []*bt.Tx

	for _, tx := range txs[1:] {
		if !slices.Contains(children, tx) {
			others = append(others, tx)
		}
	}

	published := map[chainhash.Hash]txmetaEntry{}
	for len(f.txmeta.PublishChannel()) > 0 {
		decodeTxMetaMessage(t, (<-f.txmeta.PublishChannel()).Value, published)
	}

	for _, other := range others {
		_, ok := published[*other.TxIDChainHash()]
		require.True(t, ok, "an entry with every parent position is published")
	}

	for _, child := range children {
		_, ok := published[*child.TxIDChainHash()]
		require.False(t, ok, "a refused entry is not published")
	}

	refusedLogs := 0

	for _, line := range logger.errorLines() {
		for _, child := range children {
			if strings.Contains(line, "failed to serialize/enqueue txmeta") && strings.Contains(line, child.TxIDChainHash().String()) {
				refusedLogs++
			}
		}
	}

	require.Equal(t, len(children), refusedLogs, "each refused entry is logged once at error")
}

// At shadow and under strict lane input the batch path publishes each created transaction's txmeta
// as ADDLane with every parent's position in TxInpoints order, whether the parent was read from the
// store, created in this or an earlier list, or stored before the block.
func TestCheckBlockSubtreesBatched_PublishesParentLanePositions(t *testing.T) {
	for _, backend := range []struct {
		name  string
		store func(t *testing.T) utxo.Store
	}{
		{"sqlite", nil},
		{"utxoset", batchedUtxosetStore},
		{"aerospike", batchedAerospikeStore},
	} {
		for _, strict := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/strict=%t", backend.name, strict), func(t *testing.T) {
				ctx := t.Context()

				f := newBatchedFixtureWithParams(t, blockchain.FSMStateCATCHINGBLOCKS,
					func(params *chaincfg.Params) { params.CSVHeight = 1_000_000 }, fixtureWraps{store: backend.store})

				positions := make([]uint64, 256)
				for i := range positions {
					positions[i] = lane.Pack(2, uint64(i)+1) //nolint:gosec // i counts up from 0
				}

				source := f.store.Store.(interface {
					SetLanePositionSource(utxo.LanePositionSource)
				})
				source.SetLanePositionSource(tests.NewScriptedLanePositions(positions...))
				t.Cleanup(func() { source.SetLanePositionSource(nil) })

				f.server.settings.UtxoStore.LaneMigration = settings.LaneMigrationShadow
				f.server.settings.UtxoStore.SetLaneConversionFinished(strict)
				// Lists of 5, so a parent can come from an earlier list.
				f.server.settings.SubtreeValidation.SpendAndCreateMultiMaxTxs = 5

				var roots []*bt.Tx
				for seed := uint32(1); seed <= 4; seed++ {
					roots = append(roots, storedRoot(t, f, seed, opTrue))
				}

				txs := chainedTxs(t, roots, 4)
				last := txs[len(txs)-1]
				txs = append(txs, opTrueTx(t, 9_001, []*bt.Tx{last, last, roots[3]}, []uint32{0, 1, 1}))

				// Stored before the block: the pre-check drops it, and its children name the position
				// the pre-check read. It spends output 0 of roots[1].
				stored := txs[1].Clone()
				stored.Inputs[0].PreviousTxSatoshis = roots[1].Outputs[0].Satoshis
				stored.Inputs[0].PreviousTxScript = roots[1].Outputs[0].LockingScript

				_, _, err := f.store.SpendAndCreate(ctx, stored, batchedTestHeight, utxo.WithIgnoreLocked(true))
				require.NoError(t, err)

				refusedBefore := strictRefusals(t, "validator", lane.StrictTxMetaSent, lane.StrictReasonParentMissing)

				require.NoError(t, checkBlock(t, f, storeBlock(t, f, txs, false)))
				require.Positive(t, f.store.multiCalls.Load(), "parents with positions keep the batch path")
				requireCreatedUnmined(t, f, txs)

				created := append([]*bt.Tx{txs[0]}, txs[2:]...)
				entries := publishedTxMeta(t, f, created)

				for i, tx := range created {
					entry := entries[*tx.TxIDChainHash()]
					require.Equal(t, txmetacache.WireActionADDLane, entry.action, "tx %d goes out in the lane encoding", i)

					var data meta.Data

					parents, err := meta.NewDataFromLaneMetaBytes(entry.content, &data)
					require.NoError(t, err)
					require.Equal(t, storedLanePosition(t, f, tx.TxIDChainHash()), data.LanePosition, "tx %d names its own position", i)
					require.Equal(t, storedParentPositions(t, f, tx), parents, "tx %d names each parent's position", i)
				}

				require.InDelta(t, refusedBefore, strictRefusals(t, "validator", lane.StrictTxMetaSent, lane.StrictReasonParentMissing), 0)
			})
		}
	}
}

// batchedUtxosetStore is a utxoset store at shadow on a database with every lane column, as after
// prepare-lane-schema and a restart, so a spend answers its parent's position.
func batchedUtxosetStore(t *testing.T) utxo.Store {
	t.Helper()

	dsn, cleanup, err := tpostgres.SetupTestPostgresContainer()
	test.SkipIfContainerUnavailable(t, err)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cleanup() })

	u, err := url.Parse(dsn)
	require.NoError(t, err)

	ts := test.CreateBaseTestSettings(t)
	ts.UtxoStore.LaneMigration = settings.LaneMigrationShadow

	prepare, err := utxoset.New(t.Context(), ulogger.TestLogger{}, ts, u)
	require.NoError(t, err)
	require.NoError(t, prepare.PrepareLaneSchema(t.Context()))
	require.NoError(t, prepare.Close(t.Context()))

	s, err := utxoset.New(t.Context(), ulogger.TestLogger{}, ts, u)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	return s
}

// batchedAerospikeStore is an Aerospike store at shadow that keeps one output on the master record,
// so every later output lives on a page record.
func batchedAerospikeStore(t *testing.T) utxo.Store {
	t.Helper()

	return shadowAerospikeStore(t, 1)
}

// defaultAerospikeStore is an Aerospike store at shadow with the default outputs per record.
func defaultAerospikeStore(t *testing.T) utxo.Store {
	t.Helper()

	return shadowAerospikeStore(t, test.CreateBaseTestSettings(t).UtxoStore.UtxoBatchSize)
}

// shadowAerospikeStore is an Aerospike store at shadow that keeps utxoBatchSize outputs per record.
func shadowAerospikeStore(t *testing.T, utxoBatchSize int) utxo.Store {
	t.Helper()

	aerospikeURL, cleanup, err := testaerospike.InitAerospikeContainer()
	test.SkipIfContainerUnavailable(t, err)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cleanup() })

	u, err := url.Parse(aerospikeURL)
	require.NoError(t, err)

	ts := test.CreateBaseTestSettings(t)
	ts.UtxoStore.LaneMigration = settings.LaneMigrationShadow
	ts.UtxoStore.UtxoBatchSize = utxoBatchSize

	s, err := utxoaerospike.New(t.Context(), ulogger.TestLogger{}, ts, u)
	require.NoError(t, err)

	return s
}

// storedLanePosition is the lane position the store holds for hash's record.
func storedLanePosition(t *testing.T, f *batchedFixture, hash *chainhash.Hash) uint64 {
	t.Helper()

	data, err := f.store.Get(t.Context(), hash, fields.LanePosition)
	require.NoError(t, err)
	require.True(t, lane.Valid(data.LanePosition), "%s has a position", hash)

	return data.LanePosition
}

// storedParentPositions is the stored lane position of each distinct parent of tx, in TxInpoints
// order: the order its inputs first name them.
func storedParentPositions(t *testing.T, f *batchedFixture, tx *bt.Tx) []uint64 {
	t.Helper()

	var (
		seen      []chainhash.Hash
		positions []uint64
	)

	for _, in := range tx.Inputs {
		parent := *in.PreviousTxIDChainHash()
		if slices.Contains(seen, parent) {
			continue
		}

		seen = append(seen, parent)
		positions = append(positions, storedLanePosition(t, f, &parent))
	}

	return positions
}

// publishedTxMeta reads the validator's txmeta messages, in the v1 batch format (txmetaMessage),
// until there is an entry for every one of txs, and returns the last entry for each hash.
func publishedTxMeta(t *testing.T, f *batchedFixture, txs []*bt.Tx) map[chainhash.Hash]txmetaEntry {
	t.Helper()

	entries := map[chainhash.Hash]txmetaEntry{}
	deadline := time.After(10 * time.Second)

	for {
		missing := 0

		for _, tx := range txs {
			if _, ok := entries[*tx.TxIDChainHash()]; !ok {
				missing++
			}
		}

		if missing == 0 {
			return entries
		}

		select {
		case msg := <-f.txmeta.PublishChannel():
			decodeTxMetaMessage(t, msg.Value, entries)
		case <-deadline:
			t.Fatalf("txmeta for %d of %d transactions was never published", missing, len(txs))
		}
	}
}

// decodeTxMetaMessage adds every entry of one v1 txmeta Kafka message to entries.
func decodeTxMetaMessage(t *testing.T, b []byte, entries map[chainhash.Hash]txmetaEntry) {
	t.Helper()
	require.GreaterOrEqual(t, len(b), 4)

	count := binary.LittleEndian.Uint32(b)
	b = b[4:]

	for range count {
		require.GreaterOrEqual(t, len(b), 37)

		hash := chainhash.Hash(b[:32])
		action := b[32]
		size := binary.LittleEndian.Uint32(b[33:37])
		b = b[37:]

		require.GreaterOrEqual(t, len(b), int(size))
		entries[hash] = txmetaEntry{hash: hash, action: action, content: b[:size]}
		b = b[size:]
	}
}

// The batch path hands nothing to block assembly, so a short catchup from RUNNING that keeps
// the hand-off on (issue 2067) takes the level path, and a request without the flag, as an
// older block validation sends, still takes the batch path.
func TestCheckBlockSubtreesBatched_KeptHandoffTakesLevelPath(t *testing.T) {
	for _, keep := range []bool{false, true} {
		t.Run(fmt.Sprintf("keep=%v", keep), func(t *testing.T) {
			f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

			roots := []*bt.Tx{storedRoot(t, f, 1, opTrue), storedRoot(t, f, 2, opTrue)}
			txs := chainedTxs(t, roots, 3)
			block := storeBlock(t, f, txs, false)

			blockBytes, err := block.Bytes()
			require.NoError(t, err)

			_, err = f.server.CheckBlockSubtrees(context.Background(), &subtreevalidation_api.CheckBlockSubtreesRequest{
				Block:                    blockBytes,
				BaseUrl:                  "legacy",
				KeepBlockAssemblyHandoff: keep,
			})
			require.NoError(t, err)

			if keep {
				require.Zero(t, f.store.multiCalls.Load(), "a kept hand-off must take the level path")
			} else {
				require.Positive(t, f.store.multiCalls.Load(), "without the flag catch-up above the checkpoint takes the batch path")
			}

			requireCreatedUnmined(t, f, txs)
		})
	}
}

// Outside catch-up, or at or below the checkpoint, the level path runs.
func TestCheckBlockSubtreesBatched_Gating(t *testing.T) {
	t.Run("RUNNING keeps the level path", func(t *testing.T) {
		f := newBatchedFixture(t, blockchain.FSMStateRUNNING)
		_, ok := f.server.batchChecker(blockchain.FSMStateRUNNING, batchedTestHeight)
		require.False(t, ok)
	})

	t.Run("at the checkpoint keeps the level path", func(t *testing.T) {
		f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)
		params := *f.server.settings.ChainCfgParams
		params.Checkpoints = append(params.Checkpoints, chaincfg.Checkpoint{Height: int32(batchedTestHeight), Hash: &chainhash.Hash{}})
		f.server.settings.ChainCfgParams = &params

		_, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
		require.False(t, ok)

		_, ok = f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight+1)
		require.True(t, ok)
	})

	t.Run("a remote validator keeps the level path", func(t *testing.T) {
		f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)
		f.server.validatorClient = &validator.MockValidator{}

		_, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
		require.False(t, ok)
	})
}

// Design test 8: a real header with a doctored subtree list writes nothing and
// is corrupt; the honest body then goes through.
func TestCheckBlockSubtreesBatched_DoctoredBodyWritesNothing(t *testing.T) {
	f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

	roots := []*bt.Tx{storedRoot(t, f, 1, opTrue), storedRoot(t, f, 2, opTrue)}
	txs := chainedTxs(t, roots, 3)

	err := checkBlock(t, f, storeBlock(t, f, txs, true))
	require.Error(t, err)
	require.True(t, errors.IsBlockCorrupt(err), "an unbound body is corrupt, got %v", err)
	require.Zero(t, f.store.multiCalls.Load())
	requireAbsent(t, f, txs)

	require.NoError(t, checkBlock(t, f, storeBlock(t, f, txs, false)))
	requireCreatedUnmined(t, f, txs)
}

// A CVE-2012-2459 duplicate-last mutation keeps the subtree root, so it passes
// the body-binding check. Its repeated transaction must make the block corrupt,
// as ValidateSubtreeInternal's duplicate scan does on the level path, never
// invalid: an invalid verdict would condemn an honest block hash. Nothing is
// written, and the honest body then goes through.
func TestCheckBlockSubtreesBatched_DuplicateLastMutationIsCorrupt(t *testing.T) {
	f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

	root := storedRoot(t, f, 1, opTrue)
	a := opTrueTx(t, 1, []*bt.Tx{root}, []uint32{0})
	b := opTrueTx(t, 2, []*bt.Tx{a}, []uint32{0})
	txs := []*bt.Tx{a, b}

	mutated := storeBlockBody(t, f, txs, false, true)

	err := checkBlock(t, f, mutated)
	require.Error(t, err)
	require.True(t, errors.IsBlockCorrupt(err), "a duplicate-last mutation is corrupt, got %v", err)
	require.False(t, errors.Is(err, errors.ErrBlockInvalid), "a duplicate-last mutation must never mark the block invalid, got %v", err)
	require.Zero(t, f.store.multiCalls.Load())
	requireAbsent(t, f, txs)

	// The mutated files sit under the honest subtree hash; drop them so the
	// honest body can be stored in their place, as a re-download would.
	for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtreeToCheck, fileformat.FileTypeSubtreeData} {
		require.NoError(t, f.server.subtreeStore.Del(context.Background(), mutated.Subtrees[0][:], fileType))
	}

	honest := storeBlock(t, f, txs, false)
	require.Equal(t, mutated.Header.HashMerkleRoot, honest.Header.HashMerkleRoot, "the mutation keeps the header's merkle root")
	require.NoError(t, checkBlock(t, f, honest))
	requireCreatedUnmined(t, f, txs)
}

// Design test 7, first half: a transaction carrying forged extended fields
// (an OP_TRUE script with an inflated value) for a parent whose real script is
// OP_FALSE must fail on the script the store holds.
func TestProcessTransactionsBatched_ForgedExtensionFails(t *testing.T) {
	f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

	root := storedRoot(t, f, 1, bscript.NewFromBytes([]byte{0x00}))
	forged := opTrueTx(t, 7, []*bt.Tx{root}, []uint32{0})
	forged.Inputs[0].PreviousTxScript = opTrue
	forged.Inputs[0].PreviousTxSatoshis = 21_000_000_00000000

	checker, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
	require.True(t, ok)

	err := f.server.processTransactionsBatched(context.Background(), checker, []*bt.Tx{forged}, chainhash.Hash{}, batchedTestHeight, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, nil)
	require.ErrorIs(t, err, errors.ErrTxInvalid)
	requireAbsent(t, f, []*bt.Tx{forged})
}

// Design test 7, second half: the coinbase that arrives with the subtree data is
// never a parent. A transaction spending it must not reach the script check with
// the coinbase's script; it goes through the per-transaction path, where the
// spend fails for want of a record.
func TestProcessTransactionsBatched_CoinbaseIsNeverAParent(t *testing.T) {
	f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

	coinbase, err := bt.NewTxFromString(model.CoinbaseHex)
	require.NoError(t, err)
	coinbase.Outputs = []*bt.Output{{Satoshis: 50_0000_0000, LockingScript: opTrue}}

	spender := opTrueTx(t, 9, []*bt.Tx{coinbase}, []uint32{0})

	inner, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
	require.True(t, ok)

	spy := &spyChecker{BlockBatchChecker: inner, checked: map[chainhash.Hash]bool{}}

	_ = f.server.processTransactionsBatched(context.Background(), spy, []*bt.Tx{coinbase, spender}, chainhash.Hash{}, batchedTestHeight, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, nil)

	require.False(t, spy.checked[*spender.TxIDChainHash()], "a spend of the subtree data's coinbase must not reach the batch script check")
	require.False(t, spy.checked[*coinbase.TxIDChainHash()])
	requireAbsent(t, f, []*bt.Tx{spender})
}

// Two transactions spending one outpoint, or a spend of a later transaction,
// fail the block before anything is written.
func TestProcessTransactionsBatched_InvalidBodiesFailBeforeWriting(t *testing.T) {
	f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

	checker, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
	require.True(t, ok)

	root := storedRoot(t, f, 1, opTrue)
	a := opTrueTx(t, 1, []*bt.Tx{root}, []uint32{0})
	b := opTrueTx(t, 2, []*bt.Tx{root}, []uint32{0})

	err := f.server.processTransactionsBatched(context.Background(), checker, []*bt.Tx{a, b}, chainhash.Hash{}, batchedTestHeight, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, nil)
	require.ErrorIs(t, err, errors.ErrBlockInvalid)

	child := opTrueTx(t, 3, []*bt.Tx{a}, []uint32{0})
	err = f.server.processTransactionsBatched(context.Background(), checker, []*bt.Tx{child, a}, chainhash.Hash{}, batchedTestHeight, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, nil)
	require.ErrorIs(t, err, errors.ErrBlockInvalid)

	require.Zero(t, f.store.multiCalls.Load())
	requireAbsent(t, f, []*bt.Tx{a, b, child})
}

// A spend the caller could not foresee (an unmined transaction already spent
// the outside parent) fails in the store; the transaction goes through today's
// path, which creates it as conflicting, and the rest of the block is written.
func TestProcessTransactionsBatched_FailedSpendGoesThroughTodaysPath(t *testing.T) {
	f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

	checker, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
	require.True(t, ok)

	roots := []*bt.Tx{storedRoot(t, f, 1, opTrue), storedRoot(t, f, 2, opTrue)}

	// An unmined transaction spends root 0's output 0 first.
	thief := opTrueTx(t, 99, []*bt.Tx{roots[0]}, []uint32{0})
	_, err := f.validator.Validate(context.Background(), thief, batchedTestHeight)
	require.NoError(t, err)

	loser := opTrueTx(t, 1, []*bt.Tx{roots[0]}, []uint32{0})
	winner := opTrueTx(t, 2, []*bt.Tx{roots[1]}, []uint32{0})
	child := opTrueTx(t, 3, []*bt.Tx{winner}, []uint32{0})

	err = f.server.processTransactionsBatched(context.Background(), checker, []*bt.Tx{loser, winner, child}, chainhash.Hash{}, batchedTestHeight, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, nil)
	require.NoError(t, err)
	require.Positive(t, f.store.multiCalls.Load())

	requireCreatedUnmined(t, f, []*bt.Tx{winner, child})

	md, err := f.store.Get(context.Background(), loser.TxIDChainHash())
	require.NoError(t, err)
	require.True(t, md.Conflicting, "the per-transaction path creates a double spend in a block as conflicting")
}

// At lanes the batch path takes each parent's height from the lane rows, by the per-transaction path's
// rule: a row's height reaches the check, and a parent the index cannot judge is neither checked nor
// written here, so the per-transaction path returns its error.
func TestProcessTransactionsBatched_LaneHeights(t *testing.T) {
	for _, tc := range []struct {
		name     string
		position uint64
		wantErr  string
	}{
		{name: "a row's height", position: lanetest.RowPos},
		{name: "a position the index cannot judge", position: lanetest.UnloadedPos, wantErr: "the lane index cannot say whether parent transaction"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)
			r := lanetest.Install(t, lanetest.Options{})

			source := f.store.Store.(interface {
				SetLanePositionSource(utxo.LanePositionSource)
			})
			source.SetLanePositionSource(tests.NewScriptedLanePositions(tc.position, lanetest.UnminedPos+1))
			t.Cleanup(func() { source.SetLanePositionSource(nil) })

			root := storedRoot(t, f, 1, opTrue)
			child := opTrueTx(t, 1, []*bt.Tx{root}, []uint32{0})

			f.server.settings.UtxoStore.LaneMigration = settings.LaneMigrationLanes

			checker, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
			require.True(t, ok)

			spy := &spyChecker{BlockBatchChecker: checker, checked: map[chainhash.Hash]bool{}, heights: map[chainhash.Hash][]uint32{}}

			err := f.server.processTransactionsBatched(context.Background(), spy, []*bt.Tx{child}, chainhash.Hash{}, batchedTestHeight, 0, 0, candidateForkMTPs{}, map[uint32]bool{},
				r.ParentJudge(context.Background(), lanetest.Hash(lanetest.Tip)))

			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
				require.False(t, spy.checked[*child.TxIDChainHash()], "the batch path did not check it")
				require.Zero(t, f.store.multiCalls.Load(), "nor write it")
				requireAbsent(t, f, []*bt.Tx{child})

				h, err := util.UTXOHashFromOutput(root.TxIDChainHash(), root.Outputs[0], 0)
				require.NoError(t, err)
				spend, err := f.store.GetSpend(context.Background(), &utxo.Spend{TxID: root.TxIDChainHash(), Vout: 0, UTXOHash: h})
				require.NoError(t, err)
				require.Nil(t, spend.SpendingData, "the parent's output is still unspent")

				return
			}

			require.NoError(t, err)
			require.Equal(t, []uint32{lanetest.RowHeight}, spy.heights[*child.TxIDChainHash()])
			require.Positive(t, f.store.multiCalls.Load(), "the batch path wrote it")
			requireCreatedUnmined(t, f, []*bt.Tx{child})

			h, err := util.UTXOHashFromOutput(root.TxIDChainHash(), root.Outputs[0], 0)
			require.NoError(t, err)
			spend, err := f.store.GetSpend(context.Background(), &utxo.Spend{TxID: root.TxIDChainHash(), Vout: 0, UTXOHash: h})
			require.NoError(t, err)
			require.NotNil(t, spend.SpendingData, "the parent's output is spent")
			require.Equal(t, *child.TxIDChainHash(), *spend.SpendingData.TxID)
		})
	}
}

// Lists are cut by the configured size, in block order, and a chain that spans
// lists is still written in order.
func TestProcessTransactionsBatched_CutsLists(t *testing.T) {
	f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)
	f.server.settings.SubtreeValidation.SpendAndCreateMultiMaxTxs = 4

	checker, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
	require.True(t, ok)

	roots := []*bt.Tx{storedRoot(t, f, 1, opTrue), storedRoot(t, f, 2, opTrue), storedRoot(t, f, 3, opTrue)}
	txs := chainedTxs(t, roots, 4)

	err := f.server.processTransactionsBatched(context.Background(), checker, txs, chainhash.Hash{}, batchedTestHeight, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, nil)
	require.NoError(t, err)
	require.Equal(t, int64(3), f.store.multiCalls.Load(), "12 transactions in lists of 4")
	requireCreatedUnmined(t, f, txs)
}

// levelPathValidator hides BlockBatchChecker, so CheckBlockSubtrees takes the
// level path with the same validator.
type levelPathValidator struct {
	validator.Interface
}

type recordView struct {
	Fee, Size    uint64
	Inpoints     string
	BlockIDs     []uint32
	UnminedSince uint32
	Locked       bool
	Conflicting  bool
	Spends       []string
}

func recordViews(t *testing.T, store utxo.Store, txs []*bt.Tx) []recordView {
	t.Helper()

	ctx := context.Background()
	views := make([]recordView, len(txs))

	for i, tx := range txs {
		md, err := store.Get(ctx, tx.TxIDChainHash())
		require.NoError(t, err)

		views[i] = recordView{
			Fee: md.Fee, Size: md.SizeInBytes, Inpoints: md.TxInpoints.String(), BlockIDs: md.BlockIDs,
			UnminedSince: md.UnminedSince, Locked: md.Locked, Conflicting: md.Conflicting,
		}

		for vout, out := range tx.Outputs {
			h, err := util.UTXOHashFromOutput(tx.TxIDChainHash(), out, uint32(vout)) //nolint:gosec
			require.NoError(t, err)

			resp, err := store.GetSpend(ctx, &utxo.Spend{TxID: tx.TxIDChainHash(), Vout: uint32(vout), UTXOHash: h}) //nolint:gosec
			require.NoError(t, err)

			spender := ""
			if resp.SpendingData != nil {
				spender = resp.SpendingData.TxID.String()
			}

			views[i].Spends = append(views[i].Spends, spender)
		}
	}

	return views
}

// The batch path leaves exactly the records the level path leaves for the same
// block, before and after the record-mined write.
func TestCheckBlockSubtreesBatched_SameRecordsAsLevelPath(t *testing.T) {
	build := func(t *testing.T, f *batchedFixture) []*bt.Tx {
		all := make([]*bt.Tx, 0, 3+3*5)
		all = append(all, storedRoot(t, f, 1, opTrue), storedRoot(t, f, 2, opTrue), storedRoot(t, f, 3, opTrue))
		txs := chainedTxs(t, all[:3], 5)
		require.NoError(t, checkBlock(t, f, storeBlock(t, f, txs, false)))

		return append(all, txs...)
	}

	var batchedViews, levelViews, batchedMined, levelMined []recordView

	t.Run("batch", func(t *testing.T) {
		f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)
		txs := build(t, f)
		require.Positive(t, f.store.multiCalls.Load())

		batchedViews = recordViews(t, f.store, txs)
		markMined(t, f.store, txs)
		batchedMined = recordViews(t, f.store, txs)
	})

	t.Run("level", func(t *testing.T) {
		f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)
		f.server.validatorClient = &levelPathValidator{Interface: f.server.validatorClient}
		txs := build(t, f)
		require.Zero(t, f.store.multiCalls.Load(), "the level path must not use SpendAndCreateMulti")

		levelViews = recordViews(t, f.store, txs)
		markMined(t, f.store, txs)
		levelMined = recordViews(t, f.store, txs)
	})

	require.NotEmpty(t, batchedViews)
	require.Equal(t, levelViews, batchedViews, "records before the record-mined write")
	require.Equal(t, levelMined, batchedMined, "records after the record-mined write")

	for i, v := range batchedViews[3:] {
		require.Equal(t, batchedTestHeight, v.UnminedSince, "tx %d: unmined since the block's height, as today", i)
	}
}

func markMined(t *testing.T, store utxo.Store, txs []*bt.Tx) {
	t.Helper()

	hashes := make([]*chainhash.Hash, 0, len(txs))
	for _, tx := range txs[3:] {
		hashes = append(hashes, tx.TxIDChainHash())
	}

	_, err := store.SetMinedMulti(context.Background(), hashes, utxo.MinedBlockInfo{BlockID: 77, BlockHeight: batchedTestHeight, SubtreeIdx: 0})
	require.NoError(t, err)
}

// faultyParentStore fails every parent-output read.
type faultyParentStore struct {
	*countingStore
}

func (f *faultyParentStore) ParentOutputsForValidation(_ context.Context, outpoints []utxo.Outpoint, _ ...utxo.ParentOutputOption) ([]utxo.ParentOutput, error) {
	answers := make([]utxo.ParentOutput, len(outpoints))
	for i := range answers {
		answers[i] = utxo.ParentOutput{Err: errors.NewStorageError("timeout")}
	}

	return answers, nil
}

// A store fault while reading parents is retryable, never a verdict on the
// block, and nothing is written.
func TestProcessTransactionsBatched_StoreFaultIsRetryable(t *testing.T) {
	f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

	roots := []*bt.Tx{storedRoot(t, f, 1, opTrue), storedRoot(t, f, 2, opTrue)}
	txs := chainedTxs(t, roots, 3)

	f.server.utxoStore = &faultyParentStore{countingStore: f.store}

	checker, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
	require.True(t, ok)

	err := f.server.processTransactionsBatched(context.Background(), checker, txs, chainhash.Hash{}, batchedTestHeight, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, nil)
	require.ErrorIs(t, err, errors.ErrProcessing)
	require.NotErrorIs(t, err, errors.ErrTxInvalid)
	require.NotErrorIs(t, err, errors.ErrBlockInvalid)
	require.Zero(t, f.store.multiCalls.Load())
	requireAbsent(t, f, txs)
}

// slowParentStore delays every parent-output read.
type slowParentStore struct {
	*countingStore
	delay time.Duration
}

func (s *slowParentStore) ParentOutputsForValidation(ctx context.Context, outpoints []utxo.Outpoint, opts ...utxo.ParentOutputOption) ([]utxo.ParentOutput, error) {
	time.Sleep(s.delay)

	return s.countingStore.ParentOutputsForValidation(ctx, outpoints, opts...)
}

// slowChecker delays every script check.
type slowChecker struct {
	validator.BlockBatchChecker
	delay time.Duration
}

func (s *slowChecker) CheckExtendedTransaction(ctx context.Context, tx *bt.Tx, blockHeight uint32, utxoHeights []uint32, opts *validator.Options) error {
	time.Sleep(s.delay)

	return s.BlockBatchChecker.CheckExtendedTransaction(ctx, tx, blockHeight, utxoHeights, opts)
}

func batchStepSum(t *testing.T, step string) float64 {
	t.Helper()

	return labeledHistogramSum(t, "teranode_subtreevalidation_batch_step", "step", step)
}

// The resolve and check steps overlap, so check_after_reads, the check time
// left once every parent read is back, is what tells slow reads from slow
// checks: near zero when the reads set the pace, at least the check time when
// the checks do.
func TestProcessTransactionsBatched_StepMetricsSeparateReadsFromChecks(t *testing.T) {
	const delay = 300 * time.Millisecond

	t.Run("slow reads", func(t *testing.T) {
		f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)
		root := storedRoot(t, f, 1, opTrue)
		tx := opTrueTx(t, 1, []*bt.Tx{root}, []uint32{0})

		f.server.utxoStore = &slowParentStore{countingStore: f.store, delay: delay}

		checker, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
		require.True(t, ok)

		resolveBefore, tailBefore := batchStepSum(t, "resolve"), batchStepSum(t, "check_after_reads")

		require.NoError(t, f.server.processTransactionsBatched(context.Background(), checker, []*bt.Tx{tx}, chainhash.Hash{}, batchedTestHeight, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, nil))

		require.GreaterOrEqual(t, batchStepSum(t, "resolve")-resolveBefore, delay.Seconds(), "resolve covers the parent reads")
		require.Less(t, batchStepSum(t, "check_after_reads")-tailBefore, delay.Seconds(), "a fast check leaves little after the reads")
	})

	t.Run("slow checks", func(t *testing.T) {
		f := newBatchedFixture(t, blockchain.FSMStateCATCHINGBLOCKS)
		root := storedRoot(t, f, 1, opTrue)
		tx := opTrueTx(t, 1, []*bt.Tx{root}, []uint32{0})

		inner, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
		require.True(t, ok)

		tailBefore := batchStepSum(t, "check_after_reads")

		require.NoError(t, f.server.processTransactionsBatched(context.Background(), &slowChecker{BlockBatchChecker: inner, delay: delay}, []*bt.Tx{tx}, chainhash.Hash{}, batchedTestHeight, 0, 0, candidateForkMTPs{}, map[uint32]bool{}, nil))

		require.GreaterOrEqual(t, batchStepSum(t, "check_after_reads")-tailBefore, delay.Seconds(), "a slow check shows after the reads")
	})
}

// forkAnswerClient serves a candidate branch (headers newest first, ending at the parent) to the
// header reads, reports metas from onChainFrom on as on the current chain, and passes other calls
// on. A real store cannot cheaply hold a chain at the fixture's height of 20,000.
type forkAnswerClient struct {
	blockchain.ClientI
	headers     []*model.BlockHeader
	metas       []*model.BlockHeaderMeta
	onChainFrom int
	pageErr     error // when set, GetBlockHeadersByParentLinks fails with it
}

func (c *forkAnswerClient) index(hash *chainhash.Hash) int {
	for i, h := range c.headers {
		if h.Hash().IsEqual(hash) {
			return i
		}
	}

	return -1
}

func (c *forkAnswerClient) GetBlockHeader(ctx context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	if i := c.index(hash); i >= 0 {
		return c.headers[i], c.metas[i], nil
	}

	return c.ClientI.GetBlockHeader(ctx, hash)
}

func (c *forkAnswerClient) GetBlockHeaders(ctx context.Context, hash *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if i := c.index(hash); i >= 0 {
		end := min(i+int(n), len(c.headers)) //nolint:gosec // test sizes are small

		return c.headers[i:end], c.metas[i:end], nil
	}

	return c.ClientI.GetBlockHeaders(ctx, hash, n)
}

func (c *forkAnswerClient) GetBlockHeadersByParentLinks(ctx context.Context, hash *chainhash.Hash, n uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	if c.pageErr != nil {
		return nil, nil, c.pageErr
	}

	if i := c.index(hash); i >= 0 {
		end := min(i+int(n), len(c.headers)) //nolint:gosec // test sizes are small

		return c.headers[i:end], c.metas[i:end], nil
	}

	return c.ClientI.GetBlockHeadersByParentLinks(ctx, hash, n)
}

func (c *forkAnswerClient) CheckBlockIsInCurrentChain(_ context.Context, blockIDs []uint32) (bool, error) {
	for _, id := range blockIDs {
		if int(id) >= c.onChainFrom {
			return true, nil
		}
	}

	return false, nil
}

// forkOptionsRecorder records the options of every transaction check the block paths send to
// the validator: ValidateWithOptions on the level path, CheckExtendedTransaction on the batch path.
type forkOptionsRecorder struct {
	*publishSpy

	mu         sync.Mutex
	seen       []*validator.Options
	levelCalls int // ValidateWithOptions calls, the level path's
}

func (r *forkOptionsRecorder) record(opts *validator.Options) {
	r.mu.Lock()
	r.seen = append(r.seen, opts)
	r.mu.Unlock()
}

func (r *forkOptionsRecorder) ValidateWithOptions(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts *validator.Options) (*meta.Data, error) {
	r.record(opts)
	r.mu.Lock()
	r.levelCalls++
	r.mu.Unlock()

	return r.publishSpy.ValidateWithOptions(ctx, tx, blockHeight, opts)
}

func (r *forkOptionsRecorder) CheckExtendedTransaction(ctx context.Context, tx *bt.Tx, blockHeight uint32, utxoHeights []uint32, opts *validator.Options) error {
	r.record(opts)

	return r.publishSpy.CheckExtendedTransaction(ctx, tx, blockHeight, utxoHeights, opts)
}

// forkCandidateFixture is a batched fixture enforcing BIP68 at the test height, whose candidate's
// parent and the two blocks below it are off the current chain, recording every transaction check.
type forkCandidateFixture struct {
	*batchedFixture
	recorder *forkOptionsRecorder
	client   *forkAnswerClient
	parent   *chainhash.Hash
	fork     candidateForkMTPs
}

func newForkCandidateFixture(t *testing.T, state blockchain.FSMStateType) *forkCandidateFixture {
	t.Helper()

	const n = 20

	timestamps := make([]uint32, n)
	metas := make([]*model.BlockHeaderMeta, n)

	for i := range timestamps {
		timestamps[i] = uint32(1_700_000_000 - 600*i)                                               //nolint:gosec // test data
		metas[i] = &model.BlockHeaderMeta{ID: uint32(i), Height: batchedTestHeight - 1 - uint32(i)} //nolint:gosec // test data
	}

	headers := makeChain(t, n, timestamps)

	var (
		recorder *forkOptionsRecorder
		client   *forkAnswerClient
	)

	f := newBatchedFixtureWithParams(t, state, func(params *chaincfg.Params) {
		params.CSVHeight = 0
		params.GenesisActivationHeight = batchedTestHeight + 1_000
	}, fixtureWraps{
		client: func(c blockchain.ClientI) blockchain.ClientI {
			client = &forkAnswerClient{ClientI: c, headers: headers, metas: metas, onChainFrom: 3}

			return client
		},
		validator: func(spy *publishSpy) validator.Interface {
			recorder = &forkOptionsRecorder{publishSpy: spy}

			return recorder
		},
	})

	fork, err := f.server.fetchCandidateForkMTPs(context.Background(), headers[0].Hash(), batchedTestHeight)
	require.NoError(t, err)
	require.Equal(t, batchedTestHeight-3, fork.start)
	require.Len(t, fork.mtps, 3)
	require.Equal(t, metas[3].ID, fork.baseID)

	return &forkCandidateFixture{batchedFixture: f, recorder: recorder, client: client, parent: headers[0].Hash(), fork: fork}
}

// requireBranchCoinTimes checks that transactions reached the validator and that every check
// carried the branch's coin times.
func (f *forkCandidateFixture) requireBranchCoinTimes(t *testing.T) {
	t.Helper()

	f.recorder.mu.Lock()
	defer f.recorder.mu.Unlock()

	require.NotEmpty(t, f.recorder.seen, "the block's transactions must reach the validator")

	for _, opts := range f.recorder.seen {
		require.Equal(t, f.fork.start, opts.CandidateForkStartHeight)
		require.Equal(t, f.fork.mtps, opts.CandidateForkMTPs)
		require.True(t, opts.CandidateBaseSet)
		require.Equal(t, f.fork.baseID, opts.CandidateBaseID)
	}
}

// TestCheckBlockSubtrees_ForkCandidateCarriesBranchCoinTimes checks that a block whose parent is
// off the current chain reaches the validator with its branch's coin times, on the level path
// (RUNNING) and on the batch path (catch-up).
func TestCheckBlockSubtrees_ForkCandidateCarriesBranchCoinTimes(t *testing.T) {
	for _, state := range []blockchain.FSMStateType{blockchain.FSMStateRUNNING, blockchain.FSMStateCATCHINGBLOCKS} {
		t.Run(state.String(), func(t *testing.T) {
			f := newForkCandidateFixture(t, state)

			roots := []*bt.Tx{storedRoot(t, f.batchedFixture, 1, opTrue), storedRoot(t, f.batchedFixture, 2, opTrue)}
			block := storeBlock(t, f.batchedFixture, chainedTxs(t, roots, 2), false)
			block.Header.HashPrevBlock = f.parent

			require.NoError(t, checkBlock(t, f.batchedFixture, block))
			f.requireBranchCoinTimes(t)
		})
	}
}

// TestCheckSubtreeFromBlock_ForkCandidateCarriesBranchCoinTimes checks the same through the legacy
// branch of CheckSubtreeFromBlock, whose options the peer branch shares.
func TestCheckSubtreeFromBlock_ForkCandidateCarriesBranchCoinTimes(t *testing.T) {
	// The peer row's transactions spend only stored roots: on this fixture a chain inside one
	// subtree fails the peer branch with bad-txns-unconfirmed-input-in-block.
	for _, tc := range []struct {
		baseURL string
		depth   int
	}{{"legacy", 2}, {"http://peer.invalid", 1}} {
		t.Run(tc.baseURL, func(t *testing.T) {
			f := newForkCandidateFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

			roots := []*bt.Tx{storedRoot(t, f.batchedFixture, 1, opTrue), storedRoot(t, f.batchedFixture, 2, opTrue)}
			block := storeBlock(t, f.batchedFixture, chainedTxs(t, roots, tc.depth), false)
			block.Header.HashPrevBlock = f.parent

			response, err := f.server.CheckSubtreeFromBlock(context.Background(), &subtreevalidation_api.CheckSubtreeFromBlockRequest{
				Hash:              block.Subtrees[0][:],
				BaseUrl:           tc.baseURL,
				BlockHeight:       batchedTestHeight,
				BlockHash:         block.Hash()[:],
				PreviousBlockHash: f.parent[:],
			})
			require.NoError(t, err)
			require.True(t, response.Blessed)
			f.requireBranchCoinTimes(t)
		})
	}
}

// TestProcessTransactionsBatched_FallbackCarriesBranchCoinTimes checks that a transaction the
// batch path hands back to the level path, after a failed spend, keeps the branch's coin times.
func TestProcessTransactionsBatched_FallbackCarriesBranchCoinTimes(t *testing.T) {
	f := newForkCandidateFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

	checker, ok := f.server.batchChecker(blockchain.FSMStateCATCHINGBLOCKS, batchedTestHeight)
	require.True(t, ok)

	roots := []*bt.Tx{storedRoot(t, f.batchedFixture, 1, opTrue), storedRoot(t, f.batchedFixture, 2, opTrue)}

	// An unmined transaction spends root 0's output 0 first, so the loser falls back.
	thief := opTrueTx(t, 99, []*bt.Tx{roots[0]}, []uint32{0})
	_, err := f.validator.Validate(context.Background(), thief, batchedTestHeight)
	require.NoError(t, err)

	f.recorder.mu.Lock()
	f.recorder.seen, f.recorder.levelCalls = nil, 0
	f.recorder.mu.Unlock()

	loser := opTrueTx(t, 1, []*bt.Tx{roots[0]}, []uint32{0})
	winner := opTrueTx(t, 2, []*bt.Tx{roots[1]}, []uint32{0})

	err = f.server.processTransactionsBatched(context.Background(), checker, []*bt.Tx{loser, winner}, chainhash.Hash{}, batchedTestHeight, 1_700_000_000, 1_700_000_000, f.fork, map[uint32]bool{}, nil)
	require.NoError(t, err)

	f.recorder.mu.Lock()
	levelCalls := f.recorder.levelCalls
	f.recorder.mu.Unlock()
	require.Positive(t, levelCalls, "the loser must go through the level path")
	f.requireBranchCoinTimes(t)
}

// TestForkCandidateWalkErrorFailsTheBlock checks that a failed walk of the candidate's branch
// fails the block on both entry points, rather than validating without the branch's coin times.
func TestForkCandidateWalkErrorFailsTheBlock(t *testing.T) {
	tests := []struct {
		name  string
		check func(t *testing.T, f *forkCandidateFixture, block *model.Block) error
	}{
		{name: "CheckBlockSubtrees", check: func(t *testing.T, f *forkCandidateFixture, block *model.Block) error {
			return checkBlock(t, f.batchedFixture, block)
		}},
		{name: "CheckSubtreeFromBlock", check: func(_ *testing.T, f *forkCandidateFixture, block *model.Block) error {
			_, err := f.server.CheckSubtreeFromBlock(context.Background(), &subtreevalidation_api.CheckSubtreeFromBlockRequest{
				Hash:              block.Subtrees[0][:],
				BaseUrl:           "legacy",
				BlockHeight:       batchedTestHeight,
				BlockHash:         block.Hash()[:],
				PreviousBlockHash: f.parent[:],
			})

			return err
		}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newForkCandidateFixture(t, blockchain.FSMStateCATCHINGBLOCKS)

			roots := []*bt.Tx{storedRoot(t, f.batchedFixture, 1, opTrue), storedRoot(t, f.batchedFixture, 2, opTrue)}
			block := storeBlock(t, f.batchedFixture, chainedTxs(t, roots, 2), false)
			block.Header.HashPrevBlock = f.parent

			f.client.pageErr = errors.NewServiceError("header store down")

			require.ErrorContains(t, tc.check(t, f, block), "candidate branch coin times")
			f.recorder.mu.Lock()
			defer f.recorder.mu.Unlock()
			require.Empty(t, f.recorder.seen, "no transaction may be checked without the branch's coin times")
		})
	}
}

// strictParentRefusals reads teranode_lane_strict_refusals_total for the validator's parent reads.
func strictParentRefusals(t *testing.T) float64 {
	t.Helper()

	return strictRefusals(t, "validator", lane.StrictStoreRead, lane.StrictReasonParentMissing)
}

// strictRefusals reads teranode_lane_strict_refusals_total{service, boundary, reason}.
func strictRefusals(t *testing.T, service, boundary, reason string) float64 {
	t.Helper()

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)

	for _, family := range families {
		if family.GetName() != "teranode_lane_strict_refusals_total" {
			continue
		}

		for _, m := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}

			if labels["service"] == service && labels["boundary"] == boundary && labels["reason"] == reason {
				return m.GetCounter().GetValue()
			}
		}
	}

	return 0
}

// shedRaceWait bounds every wait of TestShedDeleteAgainstBlockCheck.
const shedRaceWait = time.Minute

// shedRaceStore runs beforeDelete ahead of the unwind's delete and afterDecorate after read number
// fireOnRead of those that find txid, each once, so a block check can run at either point.
type shedRaceStore struct {
	utxo.Store
	txid chainhash.Hash

	mu            sync.Mutex
	beforeDelete  func()
	afterDecorate func()
	fireOnRead    int
	foundReads    int
	deleteErr     error
	reads         []string // one per BatchDecorate that asked for txid
}

// Unwrap lets the validators find the store's optional interfaces, such as its lane lease.
func (s *shedRaceStore) Unwrap() utxo.Store { return s.Store }

// take returns a hook and clears it.
func (s *shedRaceStore) take(hook *func()) func() {
	s.mu.Lock()
	defer s.mu.Unlock()

	taken := *hook
	*hook = nil

	return taken
}

func (s *shedRaceStore) DeleteCompleteAndUnspend(ctx context.Context, hash *chainhash.Hash, spends []*utxo.Spend, created bool) error {
	if f := s.take(&s.beforeDelete); f != nil {
		f()
	}

	err := s.Store.DeleteCompleteAndUnspend(ctx, hash, spends, created)

	s.mu.Lock()
	s.deleteErr = err
	s.mu.Unlock()

	return err
}

func (s *shedRaceStore) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, f ...fields.FieldName) error {
	err := s.Store.BatchDecorate(ctx, items, f...)

	found := false

	for _, item := range items {
		if item.Hash != s.txid {
			continue
		}

		answer := "missing"
		if item.Data != nil && item.Err == nil && !item.Data.Creating {
			answer, found = "found", true
		}

		s.mu.Lock()
		s.reads = append(s.reads, answer)
		s.mu.Unlock()
	}

	if !found {
		return err
	}

	s.mu.Lock()
	s.foundReads++
	due := s.foundReads == s.fireOnRead
	s.mu.Unlock()

	if due {
		if hook := s.take(&s.afterDecorate); hook != nil {
			hook()
		}
	}

	return err
}

// fullBlockAssembly is a block assembly that refuses every transaction because it is full.
type fullBlockAssembly struct{ blockassembly.ClientI }

func (fullBlockAssembly) Store(context.Context, *chainhash.Hash, uint64, uint64, subtreepkg.TxInpoints, uint32, uint64, []uint64) (bool, error) {
	return false, errors.NewThresholdExceededError("block assembly queue full")
}

func (fullBlockAssembly) GetBlockAssemblyQueueStats(context.Context) (blockassembly.QueueStats, error) {
	return blockassembly.QueueStats{}, nil
}

// startCall runs fn on its own goroutine and returns where its error arrives.
func startCall(fn func() error) <-chan error {
	done := make(chan error, 1)

	go func() { done <- fn() }()

	return done
}

// waitFor receives from ch, failing the test by name when nothing arrives in time. It may be
// called off the test goroutine.
func waitFor[V any](t *testing.T, ch <-chan V, what string) (V, bool) {
	t.Helper()

	select {
	case v := <-ch:
		return v, true
	case <-time.After(shedRaceWait):
		t.Errorf("timed out waiting for %s", what)

		var zero V

		return zero, false
	}
}

// requirePresent requires hash to have a complete record.
func requirePresent(t *testing.T, f *batchedFixture, hash *chainhash.Hash) {
	t.Helper()

	md, err := f.store.Get(context.Background(), hash)
	require.NoError(t, err, "T must be present")
	require.False(t, md.Creating, "T must not be left creating")
}

// requireSpentBy requires output vout of parent to be spent by spender.
func requireSpentBy(t *testing.T, f *batchedFixture, parent *bt.Tx, vout uint32, spender *chainhash.Hash, msg string) {
	t.Helper()

	utxoHash, err := util.UTXOHashFromOutput(parent.TxIDChainHash(), parent.Outputs[vout], vout)
	require.NoError(t, err)

	resp, err := f.store.GetSpend(context.Background(), &utxo.Spend{TxID: parent.TxIDChainHash(), Vout: vout, UTXOHash: utxoHash})
	require.NoError(t, err, msg)
	require.NotNil(t, resp.SpendingData, msg)
	require.Equal(t, *spender, *resp.SpendingData.TxID, msg)
}

type shedRoute int

const (
	shedRouteLevel shedRoute = iota
	shedRouteBatched
	shedRoutePeerSubtree
	shedRouteFromBlock // CheckSubtreeFromBlock, which ignores locks
	// shedRouteLevelOneByOne is the level path with BatchMissingTransactions off, which reads the
	// records one transaction at a time.
	shedRouteLevelOneByOne
)

type shedOrder int

const (
	shedCheckFirst shedOrder = iota
	shedDeleteBetween
	shedChildOnly
)

// A transaction that a block check accepted must survive the unwind of another validator that was
// refused by block assembly: deleted under an accepted block, the block cannot be recorded mined.
func TestShedDeleteAgainstBlockCheck(t *testing.T) {
	type shedCase struct {
		name  string
		store func(t *testing.T) utxo.Store
		route shedRoute
		order shedOrder
		read  int // which read that finds T releases the delete, in the delete-between order
		// held: the delete comes first and leaves a hold, which refuses an announced subtree.
		held bool
	}

	cases := make([]shedCase, 0, 19)

	for _, backend := range []struct {
		name  string
		store func(t *testing.T) utxo.Store
	}{
		{"utxoset", batchedUtxosetStore},
		{"aerospike", defaultAerospikeStore},
	} {
		for _, route := range []struct {
			name  string
			route shedRoute
		}{
			{"level path", shedRouteLevel},
			{"batched path", shedRouteBatched},
			{"peer subtree", shedRoutePeerSubtree},
		} {
			prefix := backend.name + "/" + route.name + "/"
			held := backend.name == "aerospike" && route.route == shedRoutePeerSubtree
			cases = append(cases,
				shedCase{prefix + "check before the delete", backend.store, route.route, shedCheckFirst, 0, false},
				shedCase{prefix + "delete between the check's read and its answer", backend.store, route.route, shedDeleteBetween, 1, held})

			// A block check of a whole block reads T a second time, subtree by subtree.
			if route.route != shedRoutePeerSubtree {
				cases = append(cases, shedCase{prefix + "delete between the check's second read and its answer", backend.store, route.route, shedDeleteBetween, 2, false})
			}
		}

		cases = append(cases, shedCase{backend.name + "/subtree from a block/child in a subtree without T", backend.store, shedRouteFromBlock, shedChildOnly, 0, false})
	}

	cases = append(cases,
		shedCase{"aerospike, extra records/level path/check before the delete", batchedAerospikeStore, shedRouteLevel, shedCheckFirst, 0, false},
		shedCase{"utxoset/level path, one by one/check before the delete", batchedUtxosetStore, shedRouteLevelOneByOne, shedCheckFirst, 0, false})

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			state := blockchain.FSMStateRUNNING
			if tc.route == shedRouteBatched {
				state = blockchain.FSMStateCATCHINGBLOCKS
			}

			var race *shedRaceStore

			f := newBatchedFixtureWithParams(t, state, func(params *chaincfg.Params) { params.CSVHeight = 1_000_000 }, fixtureWraps{
				store: func(t *testing.T) utxo.Store {
					race = &shedRaceStore{Store: tc.store(t)}

					return race
				},
				settings: func(s *settings.Settings) {
					s.SubtreeValidation.BatchMissingTransactions = tc.route != shedRouteLevelOneByOne
				},
			})

			shedSettings := *f.server.settings
			shedSettings.BlockAssembly.Disabled = false
			// Both hooks run inside the unwind's budget.
			shedSettings.Validator.ShedUnwindTimeout = 3 * shedRaceWait

			shedding, err := validator.New(t.Context(), ulogger.TestLogger{}, &shedSettings, race, kafka.NewKafkaAsyncProducerMock(),
				kafka.NewKafkaAsyncProducerMock(), nil, fullBlockAssembly{}, nil)
			require.NoError(t, err)

			root := storedRoot(t, f, 1, opTrue)
			shedTx := opTrueTx(t, 100, []*bt.Tx{root}, []uint32{0})
			shedTx.Inputs[0].PreviousTxSatoshis = root.Outputs[0].Satoshis
			shedTx.Inputs[0].PreviousTxScript = root.Outputs[0].LockingScript
			race.txid = *shedTx.TxIDChainHash()

			invalid := &mockKafkaProducer{}
			f.server.invalidSubtreeKafkaProducer = invalid
			race.fireOnRead = tc.read

			submit := func() error {
				_, err := shedding.Validate(context.Background(), shedTx, batchedTestHeight, validator.WithSkipPolicyChecks(true))

				return err
			}

			var (
				check       func() error
				child       *bt.Tx
				subtreeHash *chainhash.Hash
			)

			switch tc.route {
			case shedRoutePeerSubtree:
				subtreeHash = storeBlock(t, f, []*bt.Tx{shedTx}, false).Subtrees[0]

				peerURL, err := url.Parse("http://peer.invalid")
				require.NoError(t, err)

				check = func() error {
					return f.server.subtreesHandler(context.Background(), time.Now(), subtreeHash, peerURL, "peer-1")
				}
			case shedRouteFromBlock:
				child = opTrueTx(t, 101, []*bt.Tx{shedTx}, []uint32{0})
				block := storeBlock(t, f, []*bt.Tx{child}, false)
				blockHash := block.Hash()

				check = func() error {
					_, err := f.server.CheckSubtreeFromBlock(context.Background(), &subtreevalidation_api.CheckSubtreeFromBlockRequest{
						Hash:              block.Subtrees[0][:],
						BaseUrl:           "legacy",
						BlockHeight:       batchedTestHeight,
						BlockHash:         blockHash[:],
						PreviousBlockHash: block.Header.HashPrevBlock[:],
					})

					return err
				}
			default:
				// The block also holds a transaction the check has to write, which shows the path taken.
				// The one-by-one read fails the check on a record the store does not hold, so that
				// row's block holds T alone.
				held := []*bt.Tx{shedTx}
				if tc.route != shedRouteLevelOneByOne {
					held = append(held, opTrueTx(t, 102, []*bt.Tx{storedRoot(t, f, 2, opTrue)}, []uint32{0}))
				}

				blockBytes, err := storeBlock(t, f, held, false).Bytes()
				require.NoError(t, err)

				check = func() error {
					_, err := f.server.CheckBlockSubtrees(context.Background(), &subtreevalidation_api.CheckBlockSubtreesRequest{
						Block:   blockBytes,
						BaseUrl: "legacy",
					})

					return err
				}
			}

			var (
				checkErr, submitErr error
				checked             bool
			)

			if tc.order == shedDeleteBetween {
				atDelete, release, submitted := make(chan struct{}), make(chan struct{}), make(chan struct{})

				race.beforeDelete = func() {
					close(atDelete)
					waitFor(t, release, "the block check to read T")
				}
				race.afterDecorate = func() {
					close(release)
					waitFor(t, submitted, "the shedding Validate to finish")
				}

				go func() {
					submitErr = submit()
					close(submitted)
				}()

				_, ok := waitFor(t, atDelete, "the unwind to reach the delete")
				require.True(t, ok)

				checkErr, checked = waitFor(t, startCall(check), "the block check")
				require.Nil(t, race.take(&race.afterDecorate), "the block check must have found T %d time(s)", tc.read)

				_, ok = waitFor(t, submitted, "the shedding Validate to return")
				require.True(t, ok)
			} else {
				race.beforeDelete = func() {
					checkErr, checked = waitFor(t, startCall(check), "the block check run before the delete")
				}

				var ok bool

				submitErr, ok = waitFor(t, startCall(submit), "the shedding Validate")
				require.True(t, ok)
			}

			race.mu.Lock()
			t.Logf("block check: %v; delete: %v; reads of T: %v", checkErr, race.deleteErr, race.reads)
			race.mu.Unlock()

			require.ErrorIs(t, submitErr, errors.ErrThresholdExceeded, "block assembly refuses T")
			require.True(t, checked, "the block check must have run")

			if tc.held {
				require.True(t, errors.IsRetryableError(checkErr), "the announced subtree is refused for now: %v", checkErr)
				require.NotErrorIs(t, checkErr, errors.ErrTxInvalid)
				require.Empty(t, invalid.messages, "the peer is not reported")

				exists, err := f.server.subtreeStore.Exists(context.Background(), subtreeHash[:], fileformat.FileTypeSubtree)
				require.NoError(t, err)
				require.False(t, exists, "nothing is stored")

				md, err := f.store.Get(context.Background(), shedTx.TxIDChainHash())
				require.NoError(t, err)
				require.True(t, md.Hold, "T is a hold, not a stored transaction")

				// The block that follows.
				blockBytes, err := storeBlock(t, f, []*bt.Tx{shedTx}, false).Bytes()
				require.NoError(t, err)

				_, err = f.server.CheckBlockSubtrees(context.Background(), &subtreevalidation_api.CheckBlockSubtreesRequest{
					Block:   blockBytes,
					BaseUrl: "legacy",
				})
				require.NoError(t, err, "the block is accepted")
			} else {
				require.NoError(t, checkErr, "the block check")
			}

			if tc.order == shedChildOnly {
				_, err := f.store.Get(context.Background(), child.TxIDChainHash())
				require.NoError(t, err, "C must be stored")

				requirePresent(t, f, shedTx.TxIDChainHash())
				requireSpentBy(t, f, shedTx, 0, child.TxIDChainHash(), "T's output 0 must be spent by the stored child")

				return
			}

			switch tc.route {
			case shedRouteLevel, shedRouteLevelOneByOne:
				require.Zero(t, f.store.multiCalls.Load(), "RUNNING takes the level path")
			case shedRouteBatched:
				require.Positive(t, f.store.multiCalls.Load(), "catch-up above the checkpoint takes the batch path")
			case shedRoutePeerSubtree:
				require.Zero(t, f.store.multiCalls.Load())

				if tc.held {
					break
				}

				exists, err := f.server.subtreeStore.Exists(context.Background(), subtreeHash[:], fileformat.FileTypeSubtree)
				require.NoError(t, err)
				require.True(t, exists, "the peer subtree is stored as validated")
			}

			requirePresent(t, f, shedTx.TxIDChainHash())
			requireSpentBy(t, f, root, 0, shedTx.TxIDChainHash(), "the root's output 0 must be spent by T")

			_, err = f.store.SetMinedMulti(context.Background(), []*chainhash.Hash{shedTx.TxIDChainHash()},
				utxo.MinedBlockInfo{BlockID: 9, BlockHeight: batchedTestHeight, OnLongestChain: true})
			require.NoError(t, err, "the block records T mined")
		})
	}
}
