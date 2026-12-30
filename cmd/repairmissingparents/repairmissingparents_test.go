package repairmissingparents

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/memory"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	teranode_aerospike "github.com/bsv-blockchain/teranode/stores/utxo/aerospike"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	utxologger "github.com/bsv-blockchain/teranode/stores/utxo/logger"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	aeroTest "github.com/bsv-blockchain/testcontainers-aerospike-go"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

const payAddress = "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa"

// fixture is a parent with two outputs: output 0 spent by a mined child, output 1
// spent by an unmined child. Both spenders are extended transactions so the store
// can compute UTXO hashes from their inputs.
type fixture struct {
	parent       *bt.Tx
	minedChild   *bt.Tx
	unminedChild *bt.Tx
	blockHash    chainhash.Hash
	blockHeight  uint32
	blockID      uint32
}

func newFixture(t *testing.T, extra ...*bt.Output) *fixture {
	t.Helper()

	parent := bt.NewTx()
	require.NoError(t, parent.From(chainhash.HashH([]byte("grandparent")).String(), 0, "51", 20000))
	require.NoError(t, parent.PayToAddress(payAddress, 9000))
	require.NoError(t, parent.PayToAddress(payAddress, 9000))

	for _, o := range extra {
		parent.AddOutput(o)
	}

	minedChild := bt.NewTx()
	require.NoError(t, minedChild.From(parent.TxID(), 0, parent.Outputs[0].LockingScript.String(), parent.Outputs[0].Satoshis))
	require.NoError(t, minedChild.PayToAddress(payAddress, 8000))

	unminedChild := bt.NewTx()
	require.NoError(t, unminedChild.From(parent.TxID(), 1, parent.Outputs[1].LockingScript.String(), parent.Outputs[1].Satoshis))
	require.NoError(t, unminedChild.PayToAddress(payAddress, 8000))

	return &fixture{
		parent:       parent,
		minedChild:   minedChild,
		unminedChild: unminedChild,
		blockHash:    chainhash.HashH([]byte("block-965720")),
		blockHeight:  965720,
		blockID:      4242,
	}
}

// peer is a configurable fake asset service.
type peer struct {
	txs   map[string][]byte
	metas map[string]any
	utxos map[string]any
	// blocks maps a height to the block the peer holds there on its main chain.
	blocks map[uint32][]byte
}

// laneConversion registers whether the historical lane conversion is complete.
func laneConversion(chain *blockchain.Mock, finished bool, err error) {
	chain.On("LaneConversionFinished", mock.Anything).Return(finished, err)
}

// tipAbove is how far the best height is above a record's block in these tests.
const tipAbove = 1500

// tipBlock is the block bytes a peer on our chain serves at our tip height: the tip
// header, then a transaction count.
func tipBlock(header *model.BlockHeader) []byte {
	return append(header.Bytes(), 0)
}

// tipBlocksFor is a peer that follows our chain: it holds our tip at our tip height.
func tipBlocksFor(blockHeight uint32) map[uint32][]byte {
	return map[uint32][]byte{blockHeight + tipAbove: tipBlock(model.GenesisBlockHeader)}
}

// expectTip registers our best block header, the genesis header at the test tip height.
func expectTip(chain *blockchain.Mock, blockHeight uint32) {
	chain.On("GetBestBlockHeader", mock.Anything).
		Return(model.GenesisBlockHeader, &model.BlockHeaderMeta{Height: blockHeight + tipAbove}, nil)
}

func (f *fixture) peer(items []peerUTXO) *peer {
	return &peer{
		txs: map[string][]byte{
			f.parent.TxID():       f.parent.ExtendedBytes(),
			f.minedChild.TxID():   f.minedChild.ExtendedBytes(),
			f.unminedChild.TxID(): f.unminedChild.ExtendedBytes(),
		},
		metas:  map[string]any{f.parent.TxID(): f.meta()},
		utxos:  map[string]any{f.parent.TxID(): items},
		blocks: tipBlocksFor(f.blockHeight),
	}
}

func (f *fixture) meta() map[string]any {
	return map[string]any{
		"blockHeights":   []uint32{f.blockHeight},
		"blockHashes":    []string{f.blockHash.String()},
		"subtreeIdxs":    []int{3},
		"subtreeHashes":  []string{chainhash.HashH([]byte{3}).String()},
		"mainChainIndex": 0,
	}
}

// minedMeta is the peer's txmeta for a transaction mined in one block on its main chain.
func minedMeta(blockHash chainhash.Hash, height uint32) map[string]any {
	return map[string]any{
		"blockHeights":   []uint32{height},
		"blockHashes":    []string{blockHash.String()},
		"subtreeIdxs":    []int{0},
		"mainChainIndex": 0,
	}
}

// unminedMeta is the peer's txmeta for a transaction that is not mined.
func unminedMeta() map[string]any {
	return map[string]any{"blockHeights": []uint32{}, "blockHashes": []string{}, "subtreeIdxs": []int{}, "mainChainIndex": -1}
}

func (p *peer) serve(t *testing.T) *httptest.Server {
	t.Helper()

	mux := http.NewServeMux()

	mux.HandleFunc("/api/v1/tx/", func(w http.ResponseWriter, r *http.Request) {
		b, ok := p.txs[strings.TrimPrefix(r.URL.Path, "/api/v1/tx/")]
		if !ok {
			http.NotFound(w, r)
			return
		}

		_, _ = w.Write(b)
	})

	jsonHandler := func(prefix string, m map[string]any) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, prefix), "/json")

			v, ok := m[id]
			if !ok {
				http.NotFound(w, r)
				return
			}

			_ = json.NewEncoder(w).Encode(v)
		}
	}

	mux.HandleFunc("/api/v1/txmeta/", jsonHandler("/api/v1/txmeta/", p.metas))
	mux.HandleFunc("/api/v1/utxos/", jsonHandler("/api/v1/utxos/", p.utxos))

	mux.HandleFunc("/api/v1/block/height/", func(w http.ResponseWriter, r *http.Request) {
		height, err := strconv.ParseUint(strings.TrimPrefix(r.URL.Path, "/api/v1/block/height/"), 10, 32)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		b, ok := p.blocks[uint32(height)]
		if !ok {
			http.NotFound(w, r)
			return
		}

		_, _ = w.Write(b)
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	return srv
}

func (f *fixture) peerServer(t *testing.T, items []peerUTXO) *httptest.Server {
	t.Helper()

	return f.peer(items).serve(t)
}

func (f *fixture) spentItems() []peerUTXO {
	return []peerUTXO{
		{Vout: 0, Status: statusSpent, SpendingData: spend.NewSpendingData(f.minedChild.TxIDChainHash(), 0)},
		{Vout: 1, Status: statusSpent, SpendingData: spend.NewSpendingData(f.unminedChild.TxIDChainHash(), 0)},
	}
}

// minedChildMeta is the local record of minedChild, mined one block above the parent.
func (f *fixture) minedChildMeta() *meta.Data {
	return &meta.Data{BlockIDs: []uint32{f.blockID + 1}, BlockHeights: []uint32{f.blockHeight + 1}}
}

// matching is the record the store holds once the fixture parent is rebuilt correctly.
func (f *fixture) matching() *meta.Data {
	return &meta.Data{
		BlockIDs:     []uint32{f.blockID},
		BlockHeights: []uint32{f.blockHeight},
		SpendingDatas: []*spend.SpendingData{
			spend.NewSpendingData(f.minedChild.TxIDChainHash(), 0),
			spend.NewSpendingData(f.unminedChild.TxIDChainHash(), 0),
		},
	}
}

func hashPtr(h chainhash.Hash) any {
	want := h
	return mock.MatchedBy(func(p *chainhash.Hash) bool { return p != nil && p.IsEqual(&want) })
}

func txWithID(id string) any {
	return mock.MatchedBy(func(tx *bt.Tx) bool { return tx != nil && tx.TxID() == id })
}

// readsCreating matches a read that asks for the creating flag. The store leaves the flag
// false when it is not asked for, so a settle poll that omits it would misread it.
func readsCreating() any {
	return mock.MatchedBy(func(names []fields.FieldName) bool { return slices.Contains(names, fields.Creating) })
}

func spendOf(h chainhash.Hash, vout uint32) any {
	want := h
	return mock.MatchedBy(func(s *utxo.Spend) bool { return s != nil && s.TxID.IsEqual(&want) && s.Vout == vout })
}

// blockWithSubtrees is a block of four subtrees. The fixture parent is in the last one.
func blockWithSubtrees() *model.Block {
	block := &model.Block{}

	for i := range 4 {
		h := chainhash.HashH([]byte{byte(i)})
		block.Subtrees = append(block.Subtrees, &h)
	}

	return block
}

// chainFor is a blockchain client in FSM state whose one block is on the current chain.
func chainFor(state blockchain.FSMStateType, blockHash chainhash.Hash, blockID, height uint32) *blockchain.Mock {
	chain := &blockchain.Mock{}
	chain.On("GetFSMCurrentState", mock.Anything).Return(&state, nil)
	chain.On("GetBestHeightAndTime", mock.Anything).Return(int(height+tipAbove), 0, nil)
	expectTip(chain, height)
	laneConversion(chain, false, nil)
	chain.On("GetBlockHeader", mock.Anything, hashPtr(blockHash)).
		Return(&model.BlockHeader{}, &model.BlockHeaderMeta{ID: blockID, Height: height}, nil)
	chain.On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{blockID}).Return(true, nil)
	chain.On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{blockID + 1}).Return(true, nil)
	chain.On("GetBlock", mock.Anything, hashPtr(blockHash)).Return(blockWithSubtrees(), nil)

	return chain
}

func idleChainFor(blockHash chainhash.Hash, blockID, height uint32) *blockchain.Mock {
	return chainFor(blockchain.FSMStateIDLE, blockHash, blockID, height)
}

func idleChain(t *testing.T, f *fixture) *blockchain.Mock {
	t.Helper()

	return idleChainFor(f.blockHash, f.blockID, f.blockHeight)
}

// unminedIterator yields the given unmined transactions once, then ends.
func unminedIterator(txs ...*bt.Tx) *utxo.MockUnminedTxIterator {
	batch := make([]*utxo.UnminedTransaction, 0, len(txs))

	for _, tx := range txs {
		inpoints, err := subtree.NewTxInpointsFromTx(tx)
		if err != nil {
			panic(err)
		}

		batch = append(batch, &utxo.UnminedTransaction{Node: &subtree.Node{Hash: *tx.TxIDChainHash()}, TxInpoints: &inpoints})
	}

	iter := new(utxo.MockUnminedTxIterator)

	if len(batch) > 0 {
		iter.On("Next", mock.Anything).Return(batch, nil).Once()
	}

	iter.On("Next", mock.Anything).Return(nil, nil)
	iter.On("Close").Return(nil)

	return iter
}

// baseStore is a store with no unmined transactions, unless unmined is given.
func baseStore(unmined ...*bt.Tx) *utxo.MockUtxostore {
	store := new(utxo.MockUtxostore)
	store.On("SetBlockHeight", mock.Anything).Return(nil)
	store.On("GetUnminedTxIterator").Return(unminedIterator(unmined...), nil)

	return store
}

// missingParentStore is a store where the fixture parent is absent and both spenders
// are held locally (minedChild mined, unminedChild unmined).
func missingParentStore(f *fixture) *utxo.MockUtxostore {
	store := baseStore()
	store.On("Get", mock.Anything, hashPtr(*f.parent.TxIDChainHash()), mock.Anything).
		Return(nil, errors.NewTxNotFoundError("not found")).Once()

	return holdSpenders(store, f)
}

// holdSpenders makes the store hold both fixture spenders: minedChild mined, unminedChild unmined.
func holdSpenders(store *utxo.MockUtxostore, f *fixture) *utxo.MockUtxostore {
	store.On("Get", mock.Anything, hashPtr(*f.minedChild.TxIDChainHash()), mock.Anything).
		Return(f.minedChildMeta(), nil)
	store.On("Get", mock.Anything, hashPtr(*f.unminedChild.TxIDChainHash()), mock.Anything).
		Return(&meta.Data{}, nil)

	return store
}

func newRepairer(t *testing.T, store utxo.Store, chain blockchain.ClientI, peerURL string, opts Options) (*Repairer, *bytes.Buffer) {
	t.Helper()

	out := &bytes.Buffer{}
	opts.Stdout = out

	p := NewHTTPPeer(peerURL, nil)
	p.retryDelay = time.Millisecond

	return NewRepairer(ulogger.TestLogger{}, test.CreateBaseTestSettings(t), store, chain, p, opts), out
}

func runOne(t *testing.T, r *Repairer) Result {
	t.Helper()

	report, err := r.Run(context.Background())
	require.NoError(t, err)
	require.Len(t, report.Results, 1)

	return report.Results[0]
}

func assertNoWrites(t *testing.T, store *utxo.MockUtxostore) {
	t.Helper()

	store.AssertNotCalled(t, "SpendAndCreate", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	store.AssertNotCalled(t, "DeleteComplete", mock.Anything, mock.Anything)
}

func TestGateRefusesUnlessIdle(t *testing.T) {
	running := blockchain.FSMStateRUNNING

	tests := []struct {
		name  string
		state *blockchain.FSMStateType
		want  []string
	}{
		{"node is running", &running, []string{"RUNNING", "setfsmstate", "--force-live"}},
		{"state is unknown", nil, []string{"no FSM state"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)

			chain := &blockchain.Mock{}
			chain.On("GetFSMCurrentState", mock.Anything).Return(tt.state, nil)

			store := new(utxo.MockUtxostore)

			r, _ := newRepairer(t, store, chain, f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}})

			_, err := r.Run(context.Background())
			require.Error(t, err)

			for _, want := range tt.want {
				require.Contains(t, err.Error(), want)
			}

			assertNoWrites(t, store)
			store.AssertNotCalled(t, "Get", mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

func TestForceLiveOverridesGate(t *testing.T) {
	f := newFixture(t)

	chain := chainFor(blockchain.FSMStateRUNNING, f.blockHash, f.blockID, f.blockHeight)

	store := holdSpenders(baseStore(), f)
	store.On("Get", mock.Anything, hashPtr(*f.parent.TxIDChainHash()), mock.Anything).Return(f.matching(), nil)

	r, _ := newRepairer(t, store, chain, f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}, ForceLive: true})

	require.Equal(t, OutcomeAlreadyPresent, runOne(t, r).Outcome)
}

func TestAlreadyPresentMatchingPeerIsSkipped(t *testing.T) {
	f := newFixture(t)

	store := holdSpenders(baseStore(), f)
	store.On("Get", mock.Anything, hashPtr(*f.parent.TxIDChainHash()), mock.Anything).Return(f.matching(), nil)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}})

	res := runOne(t, r)
	require.Equal(t, OutcomeAlreadyPresent, res.Outcome, res.Detail)
	assertNoWrites(t, store)
}

// A record left by an interrupted run has outputs unspent that the peer records as
// spent. The rerun must report it, not trust its presence.
func TestAlreadyPresentDifferingFromPeerIsReported(t *testing.T) {
	f := newFixture(t)

	partial := f.matching()
	partial.SpendingDatas[1] = nil

	store := holdSpenders(baseStore(), f)
	store.On("Get", mock.Anything, hashPtr(*f.parent.TxIDChainHash()), mock.Anything).Return(partial, nil)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}})

	report, err := r.Run(context.Background())
	require.NoError(t, err)
	require.Equal(t, OutcomePresentMismatch, report.Results[0].Outcome)
	require.Contains(t, report.Results[0].Detail, "output 1 is unspent in the store")
	require.True(t, report.Failed())
	assertNoWrites(t, store)
}

func TestRepairsMissingParentWithExactSpentState(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := missingParentStore(f)

	var createOpts []utxo.CreateOption

	store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).
		Run(func(args mock.Arguments) { createOpts = args.Get(3).([]utxo.CreateOption) }).
		Return(&meta.Data{}, nil, nil).Once()

	// Verification read after the repair. Registered after the Once above so testify
	// falls through to it once the not-found expectation is exhausted.
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(f.matching(), nil)

	var replayOpts [][]utxo.CreateOption

	// A mined child is replayed at the height of its block, an unmined one at our tip.
	for child, height := range map[*bt.Tx]uint32{f.minedChild: f.blockHeight + 1, f.unminedChild: f.blockHeight + tipAbove} {
		store.On("SpendAndCreate", mock.Anything, txWithID(child.TxID()), height, mock.Anything).
			Run(func(args mock.Arguments) { replayOpts = append(replayOpts, args.Get(3).([]utxo.CreateOption)) }).
			Return(nil, []*utxo.Spend{}, nil).Once()
	}

	r, out := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	report, err := r.Run(context.Background())
	require.NoError(t, err)
	require.Len(t, report.Results, 1)

	res := report.Results[0]
	require.Equal(t, OutcomeRepaired, res.Outcome, res.Detail)
	require.Equal(t, []uint32{f.blockHeight}, res.BlockHeights)
	require.Equal(t, []uint32{f.blockID}, res.BlockIDs)
	require.Len(t, res.Spends, 2)
	require.False(t, report.Failed())

	co := &utxo.CreateOptions{}
	for _, o := range createOpts {
		o(co)
	}

	require.Len(t, co.MinedBlockInfos, 1)
	require.Equal(t, utxo.MinedBlockInfo{BlockID: f.blockID, BlockHeight: f.blockHeight, SubtreeIdx: 3, OnLongestChain: true}, co.MinedBlockInfos[0])
	require.NotNil(t, co.TxID)
	require.True(t, co.TxID.IsEqual(&parentHash))
	require.True(t, co.CreateOnly, "the parent's own inputs must not be re-spent")
	require.Nil(t, co.IsCoinbase, "the coinbase flag must come from the transaction, never from the peer")

	require.Len(t, replayOpts, 2)

	for _, opts := range replayOpts {
		ro := &utxo.CreateOptions{}
		for _, o := range opts {
			o(ro)
		}

		require.True(t, ro.SpendOnly)
		require.False(t, ro.IgnoreFlags.IgnoreConflicting, "the replay must keep the conflicting guard")
		require.False(t, ro.IgnoreFlags.IgnoreLocked, "the replay must keep the locked guard")
	}

	store.AssertExpectations(t)
	store.AssertNotCalled(t, "DeleteComplete", mock.Anything, mock.Anything)
	store.AssertNotCalled(t, "PreserveTransactions", mock.Anything, mock.Anything, mock.Anything)
	require.Contains(t, out.String(), "plan:")
	require.Contains(t, out.String(), parentHash.String())
	require.Contains(t, out.String(), string(OutcomeRepaired))
}

// The last replay stamps the parent's delete-at-height, so the highest spend goes last
// whatever the output order.
func TestReplaysRunInHeightOrder(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := baseStore()
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found")).Once()
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(f.matching(), nil)
	store.On("Get", mock.Anything, hashPtr(*f.minedChild.TxIDChainHash()), mock.Anything).Return(f.minedChildMeta(), nil)
	store.On("Get", mock.Anything, hashPtr(*f.unminedChild.TxIDChainHash()), mock.Anything).
		Return(&meta.Data{BlockIDs: []uint32{f.blockID}, BlockHeights: []uint32{f.blockHeight}}, nil)

	var heights []uint32

	store.On("SpendAndCreate", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		Run(func(args mock.Arguments) { heights = append(heights, args.Get(2).(uint32)) }).
		Return(&meta.Data{}, []*utxo.Spend{}, nil).Times(3)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeRepaired, res.Outcome, res.Detail)
	require.Equal(t, []uint32{f.blockHeight, f.blockHeight, f.blockHeight + 1}, heights, "create, then the replays by height")
}

// A spender's record can name blocks that are not on our chain. Its spend is replayed at
// the height of the block that is, and at our tip when none is, because it is then unmined.
func TestSpenderReplayHeight(t *testing.T) {
	f := newFixture(t)
	store := new(utxo.MockUtxostore)

	chain := &blockchain.Mock{}
	chain.On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{7}).Return(false, nil)
	chain.On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{8}).Return(true, nil)
	chain.On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{9}).Return(false, errors.NewServiceError("unavailable"))

	r, _ := newRepairer(t, store, chain, "http://peer", Options{})

	tests := []struct {
		name    string
		local   *meta.Data
		want    uint32
		wantErr string
	}{
		{"unmined", &meta.Data{}, 0, ""},
		{"fork block then our block", &meta.Data{BlockIDs: []uint32{7, 8}, BlockHeights: []uint32{100, 101}}, 101, ""},
		{"fork block only", &meta.Data{BlockIDs: []uint32{7}, BlockHeights: []uint32{100}}, 0, ""},
		{"heights missing", &meta.Data{BlockIDs: []uint32{8}}, 0, "0 block heights for 1 blocks"},
		{"chain check fails", &meta.Data{BlockIDs: []uint32{9}, BlockHeights: []uint32{100}}, 0, "unavailable"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := r.minedHeight(context.Background(), *f.minedChild.TxIDChainHash(), tt.local)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				return
			}

			require.NoError(t, err)
			require.Equal(t, tt.want, got)
		})
	}
}

// The read-back is the last line of defence: a store that ends up with a spent output
// unspent must fail the record and roll it back.
func TestVerifyMismatchFailsAndRollsBack(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&meta.Data{}, []*utxo.Spend{}, nil)

	wrong := f.matching()
	wrong.SpendingDatas[1] = nil
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(wrong, nil)
	store.On("DeleteComplete", mock.Anything, hashPtr(parentHash)).Return(nil).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "verify: ")
	require.Contains(t, res.Detail, "output 1 is unspent in the store")
	require.Contains(t, res.Detail, "record rolled back")
	store.AssertExpectations(t)
}

func TestVerifyRejectsWrongBlockIDs(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&meta.Data{}, []*utxo.Spend{}, nil)

	wrong := f.matching()
	wrong.BlockIDs = []uint32{f.blockID + 9}
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(wrong, nil)
	store.On("DeleteComplete", mock.Anything, hashPtr(parentHash)).Return(nil).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "block IDs")
	store.AssertExpectations(t)
}

func TestReplayFailureRollsBack(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()
	currentHeight := f.blockHeight + 1500

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).Return(&meta.Data{}, nil, nil).Once()
	store.On("SpendAndCreate", mock.Anything, txWithID(f.minedChild.TxID()), f.blockHeight+1, mock.Anything).Return(nil, []*utxo.Spend{}, nil).Maybe()
	store.On("SpendAndCreate", mock.Anything, txWithID(f.unminedChild.TxID()), currentHeight, mock.Anything).
		Return(nil, nil, errors.NewStorageError("DEVICE_OVERLOAD")).Maybe()
	store.On("DeleteComplete", mock.Anything, hashPtr(parentHash)).Return(nil).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "DEVICE_OVERLOAD")
	require.Contains(t, res.Detail, "record rolled back")
	store.AssertExpectations(t)
}

func TestRollbackFailureIsReported(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).Return(&meta.Data{}, nil, nil).Once()
	store.On("SpendAndCreate", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(nil, nil, errors.NewStorageError("timeout"))
	store.On("DeleteComplete", mock.Anything, hashPtr(parentHash)).Return(errors.NewStorageError("delete refused")).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "ROLLBACK FAILED")
	store.AssertExpectations(t)
}

func TestInconsistentSpenderIsReportedAndRolledBack(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()
	currentHeight := f.blockHeight + 1500

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).Return(&meta.Data{}, nil, nil).Once()
	store.On("SpendAndCreate", mock.Anything, txWithID(f.minedChild.TxID()), f.blockHeight+1, mock.Anything).Return(nil, []*utxo.Spend{}, nil).Maybe()
	store.On("SpendAndCreate", mock.Anything, txWithID(f.unminedChild.TxID()), currentHeight, mock.Anything).
		Return(nil, nil, errors.NewUtxoSpentError(parentHash, 1, chainhash.Hash{}, spend.NewSpendingData(&chainhash.Hash{0xff}, 0))).Maybe()
	store.On("DeleteComplete", mock.Anything, hashPtr(parentHash)).Return(nil).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	report, err := r.Run(context.Background())
	require.NoError(t, err)
	require.Equal(t, OutcomeInconsistentSpender, report.Results[0].Outcome)
	require.True(t, report.Failed())
	store.AssertExpectations(t)
}

func TestDryRunWritesNothing(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := missingParentStore(f)

	r, out := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}, DryRun: true})

	report, err := r.Run(context.Background())
	require.NoError(t, err)
	require.Len(t, report.Results, 1)
	require.Equal(t, OutcomePlanned, report.Results[0].Outcome)
	require.Len(t, report.Results[0].Spends, 2)
	require.False(t, report.Failed())

	assertNoWrites(t, store)
	require.Contains(t, out.String(), f.minedChild.TxID())
}

func TestPeerPrunedIsReported(t *testing.T) {
	f := newFixture(t)
	other := chainhash.HashH([]byte("unknown-to-peer"))

	store := baseStore()
	store.On("Get", mock.Anything, hashPtr(other), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{other}})

	report, err := r.Run(context.Background())
	require.NoError(t, err)
	require.Equal(t, OutcomePeerPruned, report.Results[0].Outcome)
	require.True(t, report.Failed())
	assertNoWrites(t, store)
}

// The peer must return the transaction that was asked for.
func TestPeerReturningAnotherTxIsRejected(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	p := f.peer(f.spentItems())
	p.txs[f.parent.TxID()] = f.minedChild.ExtendedBytes()

	store := missingParentStore(f)

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "for requested "+parentHash.String())
	assertNoWrites(t, store)
}

func TestNonExtendedParentIsRejected(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	p := f.peer(f.spentItems())
	p.txs[f.parent.TxID()] = f.parent.Bytes()

	store := missingParentStore(f)

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "parent from peer is not extended")
	assertNoWrites(t, store)
}

func TestNonExtendedSpenderIsRejected(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	p := f.peer(f.spentItems())
	p.txs[f.unminedChild.TxID()] = f.unminedChild.Bytes()

	store := missingParentStore(f)

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "is not extended")
	assertNoWrites(t, store)
}

// The seeder stores the blocks below its snapshot height without subtrees, so there is
// nothing to compare the peer's subtree with. A valid parent must not be refused for it.
func TestSeededBlockWithoutSubtreesIsAccepted(t *testing.T) {
	f := newFixture(t)

	chain := idleChain(t, f)
	chain.ExpectedCalls = slices.DeleteFunc(chain.ExpectedCalls, func(c *mock.Call) bool { return c.Method == "GetBlock" })
	chain.On("GetBlock", mock.Anything, hashPtr(f.blockHash)).Return(&model.Block{TransactionCount: 5000}, nil)

	r, _ := newRepairer(t, missingParentStore(f), chain, f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}, DryRun: true})

	res := runOne(t, r)
	require.Equal(t, OutcomePlanned, res.Outcome, res.Detail)
}

// The peer cannot confirm a present record that it has pruned itself. The report says the
// record is here, so the operator does not read it as a hole that cannot be rebuilt.
func TestPresentRecordPrunedAtThePeerSaysItIsPresent(t *testing.T) {
	f := newFixture(t)
	other := chainhash.HashH([]byte("unknown-to-peer"))

	store := baseStore()
	store.On("Get", mock.Anything, hashPtr(other), mock.Anything).Return(&meta.Data{}, nil)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{other}})

	res := runOne(t, r)
	require.Equal(t, OutcomePeerPruned, res.Outcome)
	require.Contains(t, res.Detail, "the record is present here but was not compared")
}

func TestChainMismatchAbortsRecord(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	// A definite answer is a mismatch. A case the peer or a lookup left undetermined is
	// a failure, which a rerun can resolve.
	tests := []struct {
		name    string
		chain   func(c *blockchain.Mock)
		meta    func(m map[string]any)
		detail  string
		outcome Outcome
	}{
		{
			name: "block unknown here",
			chain: func(c *blockchain.Mock) {
				c.On("GetBlockHeader", mock.Anything, hashPtr(f.blockHash)).Return(nil, nil, errors.NewNotFoundError("block not found"))
			},
			detail:  "is not in our blockchain",
			outcome: OutcomeChainMismatch,
		},
		{
			name: "block at a different height here",
			chain: func(c *blockchain.Mock) {
				c.On("GetBlockHeader", mock.Anything, hashPtr(f.blockHash)).
					Return(&model.BlockHeader{}, &model.BlockHeaderMeta{ID: f.blockID, Height: f.blockHeight + 1}, nil)
			},
			detail:  "is at height",
			outcome: OutcomeFailed,
		},
		{
			name: "block marked invalid here",
			chain: func(c *blockchain.Mock) {
				c.On("GetBlockHeader", mock.Anything, hashPtr(f.blockHash)).
					Return(&model.BlockHeader{}, &model.BlockHeaderMeta{ID: f.blockID, Height: f.blockHeight, Invalid: true}, nil)
			},
			detail:  "marked invalid",
			outcome: OutcomeChainMismatch,
		},
		{
			name: "block on a fork here",
			chain: func(c *blockchain.Mock) {
				c.On("GetBlockHeader", mock.Anything, hashPtr(f.blockHash)).
					Return(&model.BlockHeader{}, &model.BlockHeaderMeta{ID: f.blockID, Height: f.blockHeight}, nil)
				c.On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{f.blockID}).Return(false, nil)
			},
			detail:  "not on our current chain",
			outcome: OutcomeChainMismatch,
		},
		{
			name: "block lookup fails transiently",
			chain: func(c *blockchain.Mock) {
				c.On("GetBlockHeader", mock.Anything, hashPtr(f.blockHash)).Return(nil, nil, errors.NewServiceError("connection refused"))
			},
			detail:  "connection refused",
			outcome: OutcomeFailed,
		},
		{
			name:    "peer predates mainChainIndex",
			meta:    func(m map[string]any) { delete(m, "mainChainIndex") },
			detail:  "did not report mainChainIndex",
			outcome: OutcomeFailed,
		},
		{
			name:    "peer could not place the tx on its main chain",
			meta:    func(m map[string]any) { m["mainChainIndex"] = -1 },
			detail:  "mainChainIndex -1",
			outcome: OutcomeFailed,
		},
		{
			name:    "subtree indexes missing",
			meta:    func(m map[string]any) { m["subtreeIdxs"] = []int{} },
			detail:  "0 subtree indexes for 1 heights",
			outcome: OutcomeFailed,
		},
		{
			name:    "negative subtree index",
			meta:    func(m map[string]any) { m["subtreeIdxs"] = []int{-1} },
			detail:  "subtree index -1",
			outcome: OutcomeFailed,
		},
		{
			name:    "subtree index past the block's subtrees",
			meta:    func(m map[string]any) { m["subtreeIdxs"] = []int{4} },
			detail:  "has 4 subtrees here, peer says the transaction is in subtree 4",
			outcome: OutcomeFailed,
		},
		{
			name: "subtree hash differs from the block's",
			meta: func(m map[string]any) {
				m["subtreeHashes"] = []string{chainhash.HashH([]byte("other-subtree")).String()}
			},
			detail:  "subtree 3 of block",
			outcome: OutcomeFailed,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			chain := &blockchain.Mock{}
			idle := blockchain.FSMStateIDLE
			chain.On("GetFSMCurrentState", mock.Anything).Return(&idle, nil)
			chain.On("GetBestHeightAndTime", mock.Anything).Return(int(f.blockHeight+1500), 0, nil)
			expectTip(chain, f.blockHeight)
			laneConversion(chain, false, nil)

			if tt.chain != nil {
				tt.chain(chain)
			} else {
				chain.On("GetBlockHeader", mock.Anything, hashPtr(f.blockHash)).
					Return(&model.BlockHeader{}, &model.BlockHeaderMeta{ID: f.blockID, Height: f.blockHeight}, nil)
				chain.On("CheckBlockIsInCurrentChain", mock.Anything, []uint32{f.blockID}).Return(true, nil)
				chain.On("GetBlock", mock.Anything, hashPtr(f.blockHash)).Return(blockWithSubtrees(), nil)
			}

			p := f.peer(f.spentItems())
			m := f.meta()

			if tt.meta != nil {
				tt.meta(m)
			}

			p.metas[f.parent.TxID()] = m

			store := missingParentStore(f)

			r, _ := newRepairer(t, store, chain, p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

			res := runOne(t, r)
			require.Equal(t, tt.outcome, res.Outcome, res.Detail)
			require.Contains(t, res.Detail, tt.detail)
			assertNoWrites(t, store)
		})
	}
}

// A peer fork block we never received is dropped; only the main-chain entry is written.
func TestPeerForkBlockIsDropped(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()
	forkHash := chainhash.HashH([]byte("fork-block"))

	chain := idleChain(t, f)
	chain.On("GetBlockHeader", mock.Anything, hashPtr(forkHash)).Return(nil, nil, errors.NewNotFoundError("block not found"))

	p := f.peer(f.spentItems())
	p.metas[f.parent.TxID()] = map[string]any{
		"blockHeights":   []uint32{f.blockHeight, f.blockHeight},
		"blockHashes":    []string{forkHash.String(), f.blockHash.String()},
		"subtreeIdxs":    []int{1, 3},
		"mainChainIndex": 1,
	}

	store := missingParentStore(f)

	r, _ := newRepairer(t, store, chain, p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}, DryRun: true})

	res := runOne(t, r)
	require.Equal(t, OutcomePlanned, res.Outcome, res.Detail)
	require.Equal(t, []uint32{f.blockID}, res.BlockIDs)
	require.Contains(t, res.Detail, "dropped peer block")
}

func TestPeerOutputStateMustBeUnambiguous(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()
	spent := spend.NewSpendingData(f.minedChild.TxIDChainHash(), 0)

	tests := []struct {
		name   string
		items  []peerUTXO
		detail string
	}{
		{"frozen", []peerUTXO{{Vout: 0, Status: "FROZEN", SpendingData: spent}, {Vout: 1, Status: statusOK}}, `output 0 is "FROZEN"`},
		{"conflicting", []peerUTXO{{Vout: 0, Status: "CONFLICTING"}, {Vout: 1, Status: statusOK}}, `output 0 is "CONFLICTING"`},
		{"locked", []peerUTXO{{Vout: 0, Status: "LOCKED"}, {Vout: 1, Status: statusOK}}, `output 0 is "LOCKED"`},
		{"not found (peer lookup failed)", []peerUTXO{{Vout: 0, Status: statusNotFound}, {Vout: 1, Status: statusOK}}, `output 0 is "NOT_FOUND"`},
		{"spent without spending data", []peerUTXO{{Vout: 0, Status: statusSpent}, {Vout: 1, Status: statusOK}}, "SPENT without spending data"},
		{"unknown status", []peerUTXO{{Vout: 0, Status: "WHATEVER"}, {Vout: 1, Status: statusOK}}, `output 0 is "WHATEVER"`},
		{"control characters", []peerUTXO{{Vout: 0, Status: "X\x1b[2J\nfake"}, {Vout: 1, Status: statusOK}}, `output 0 is "X\x1b[2J\nfake"`},
		{"missing output", []peerUTXO{{Vout: 0, Status: statusOK}}, "state for 1 outputs, transaction has 2"},
		{"duplicate output", []peerUTXO{{Vout: 0, Status: statusOK}, {Vout: 0, Status: statusOK}}, "duplicate or out-of-range output 0"},
		{"out of range output", []peerUTXO{{Vout: 0, Status: statusOK}, {Vout: 7, Status: statusOK}}, "duplicate or out-of-range output 7"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store := missingParentStore(f)

			r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, tt.items).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

			res := runOne(t, r)
			require.Equal(t, OutcomePeerStateUnusable, res.Outcome)
			require.Contains(t, res.Detail, tt.detail)
			assertNoWrites(t, store)
		})
	}
}

// An OP_FALSE OP_RETURN output is never stored as a UTXO, so NOT_FOUND is its normal state.
func TestUnspendableOutputMayBeNotFound(t *testing.T) {
	dataScript, err := bscript.NewFromASM("OP_FALSE OP_RETURN 68656c6c6f")
	require.NoError(t, err)

	f := newFixture(t, &bt.Output{LockingScript: dataScript, Satoshis: 0})
	parentHash := *f.parent.TxIDChainHash()

	items := append(f.spentItems(), peerUTXO{Vout: 2, Status: statusNotFound})

	store := missingParentStore(f)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, items).URL, Options{TxIDs: []chainhash.Hash{parentHash}, DryRun: true})

	res := runOne(t, r)
	require.Equal(t, OutcomePlanned, res.Outcome, res.Detail)
}

func TestScanDiscoversParentsOfUnminedChildren(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := baseStore(f.unminedChild)
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))
	store.On("Get", mock.Anything, mock.Anything, mock.Anything).Return(&meta.Data{}, nil)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{Scan: true, DryRun: true})

	report, err := r.Run(context.Background())
	require.NoError(t, err)
	require.Len(t, report.Results, 1)
	require.True(t, report.Results[0].Parent.IsEqual(&parentHash))
	require.Equal(t, OutcomePlanned, report.Results[0].Outcome)
	require.Equal(t, 1, report.Scanned)
}

// secondParent returns a further parent that child also spends, at input 1.
func secondParent(t *testing.T, child *bt.Tx) *bt.Tx {
	t.Helper()

	parent2 := bt.NewTx()
	require.NoError(t, parent2.From(chainhash.HashH([]byte("grandparent-2")).String(), 0, "51", 5000))
	require.NoError(t, parent2.PayToAddress(payAddress, 4000))

	require.NoError(t, child.From(parent2.TxID(), 0, parent2.Outputs[0].LockingScript.String(), parent2.Outputs[0].Satoshis))

	return parent2
}

func TestSpenderWithAnotherMissingParentIsQueued(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	parent2 := secondParent(t, f.unminedChild)
	parent2Hash := *parent2.TxIDChainHash()

	store := missingParentStore(f)
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))
	store.On("Get", mock.Anything, hashPtr(parent2Hash), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}, DryRun: true})

	report, err := r.Run(context.Background())
	require.NoError(t, err)
	require.Len(t, report.Results, 2, "the second missing parent must be queued from the unmined spender's inputs")

	outcomes := map[chainhash.Hash]Outcome{}
	for _, res := range report.Results {
		outcomes[res.Parent] = res.Outcome
	}

	require.Equal(t, OutcomePlanned, outcomes[parentHash])
	// The peer server in this test does not know parent2, so it is reported as pruned.
	require.Equal(t, OutcomePeerPruned, outcomes[parent2Hash])
}

// Two named parents each queue a further parent, which an unmined child spends at an
// output the peer reports unspent. One more walk finds both children, so neither further
// parent is planned with its child's spend missing.
func TestFurtherParentsAreReconciledInOneMoreWalk(t *testing.T) {
	f := newFixture(t)

	// The data output, which is never stored, only makes the second fixture distinct.
	dataScript, err := bscript.NewFromASM("OP_FALSE OP_RETURN 68656c6c6f")
	require.NoError(t, err)

	g := newFixture(t, &bt.Output{LockingScript: dataScript})

	f2 := secondParent(t, f.unminedChild)
	g2 := bt.NewTx()
	require.NoError(t, g2.From(chainhash.HashH([]byte("grandparent-3")).String(), 0, "51", 5000))
	require.NoError(t, g2.PayToAddress(payAddress, 4000))
	require.NoError(t, g.unminedChild.From(g2.TxID(), 0, g2.Outputs[0].LockingScript.String(), g2.Outputs[0].Satoshis))

	p := f.peer(f.spentItems())
	gp := g.peer(append(g.spentItems(), peerUTXO{Vout: 2, Status: statusOK}))

	for id, b := range gp.txs {
		p.txs[id] = b
	}

	p.metas[g.parent.TxID()] = g.meta()
	p.utxos[g.parent.TxID()] = gp.utxos[g.parent.TxID()]

	store := new(utxo.MockUtxostore)
	store.On("SetBlockHeight", mock.Anything).Return(nil)
	store.On("GetUnminedTxIterator").Return(unminedIterator(f.unminedChild, g.unminedChild), nil).Once()
	store.On("GetUnminedTxIterator").Return(unminedIterator(f.unminedChild, g.unminedChild), nil).Once()
	holdSpenders(store, f)
	holdSpenders(store, g)

	for _, further := range []*bt.Tx{f2, g2} {
		p.txs[further.TxID()] = further.ExtendedBytes()
		p.metas[further.TxID()] = f.meta()
		p.utxos[further.TxID()] = []peerUTXO{{Vout: 0, Status: statusOK}}
	}

	store.On("Get", mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash(), *g.parent.TxIDChainHash()}, DryRun: true})

	report, err := r.Run(context.Background())
	require.NoError(t, err)
	require.Len(t, report.Results, 4)

	for _, res := range report.Results {
		want := OutcomePlanned
		if res.Parent.IsEqual(f2.TxIDChainHash()) || res.Parent.IsEqual(g2.TxIDChainHash()) {
			want = OutcomeLocalSpendConflict
		}

		require.Equal(t, want, res.Outcome, res.Detail)
	}

	store.AssertNumberOfCalls(t, "GetUnminedTxIterator", 2)
}

// countingPeer counts the transactions fetched from the peer.
type countingPeer struct {
	Peer
	txs map[chainhash.Hash]int
}

func (p *countingPeer) GetTx(ctx context.Context, hash *chainhash.Hash) (*bt.Tx, error) {
	p.txs[*hash]++
	return p.Peer.GetTx(ctx, hash)
}

// A consolidation can spend many missing parents. It is fetched once, not once per parent.
func TestSharedSpenderIsFetchedOnce(t *testing.T) {
	f := newFixture(t)
	parent2 := secondParent(t, f.unminedChild)

	p := f.peer(f.spentItems())
	p.txs[parent2.TxID()] = parent2.ExtendedBytes()
	p.metas[parent2.TxID()] = f.meta()
	p.utxos[parent2.TxID()] = []peerUTXO{{Vout: 0, Status: statusSpent, SpendingData: spend.NewSpendingData(f.unminedChild.TxIDChainHash(), 1)}}

	store := holdSpenders(baseStore(), f)
	store.On("Get", mock.Anything, mock.Anything, mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash(), *parent2.TxIDChainHash()}, DryRun: true})
	counting := &countingPeer{Peer: r.peer, txs: map[chainhash.Hash]int{}}
	r.peer = counting

	report, err := r.Run(context.Background())
	require.NoError(t, err)
	require.False(t, report.Failed(), report.Results)
	require.Equal(t, 1, counting.txs[*f.unminedChild.TxIDChainHash()])
}

// The peer has pruned a spender that this node still holds. The local copy is replayed.
func TestSpenderPrunedAtThePeerIsReadFromTheLocalStore(t *testing.T) {
	f := newFixture(t)

	p := f.peer(f.spentItems())
	delete(p.txs, f.minedChild.TxID())

	local := f.minedChildMeta()
	local.Tx = f.minedChild

	store := baseStore()
	store.On("Get", mock.Anything, hashPtr(*f.minedChild.TxIDChainHash()), mock.Anything).Return(local, nil)
	store.On("Get", mock.Anything, hashPtr(*f.unminedChild.TxIDChainHash()), mock.Anything).Return(&meta.Data{}, nil)
	store.On("Get", mock.Anything, hashPtr(*f.parent.TxIDChainHash()), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))

	opts := Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}, DryRun: true}

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, opts)

	res := runOne(t, r)
	require.Equal(t, OutcomePlanned, res.Outcome, res.Detail)

	// A seeded record has no inputs and a nil output for each one spent at the snapshot.
	// Neither it nor a record without the transaction can be replayed: the parent fails.
	seeded := bt.NewTx()
	seeded.Outputs = []*bt.Output{nil, f.minedChild.Outputs[0]}

	withNilOutput := bt.NewTx()
	withNilOutput.Inputs = f.minedChild.Inputs
	withNilOutput.Outputs = []*bt.Output{nil}

	for _, tx := range []*bt.Tx{nil, seeded, withNilOutput} {
		local.Tx = tx

		r, _ = newRepairer(t, store, idleChain(t, f), p.serve(t).URL, opts)

		res = runOne(t, r)
		require.Equal(t, OutcomeFailed, res.Outcome)
		require.Contains(t, res.Detail, f.minedChild.TxID())
	}
}

// A mined spender's other parent is absent because it was pruned by design; it is not a hole.
func TestMinedSpenderAbsentOtherParentIsNotQueued(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	parent2 := secondParent(t, f.minedChild)
	parent2Hash := *parent2.TxIDChainHash()

	store := missingParentStore(f)
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))
	store.On("Get", mock.Anything, hashPtr(parent2Hash), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}, DryRun: true})

	res := runOne(t, r)
	require.Equal(t, OutcomePlanned, res.Outcome, res.Detail)
}

// The spender also spends Q:0, which is unspent here. Replaying it would mark Q:0 spent
// as a side effect, so the parent is refused.
func TestSpenderTouchingAnUnspentOutputElsewhereIsRefused(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	q := secondParent(t, f.unminedChild)
	qHash := *q.TxIDChainHash()

	store := missingParentStore(f)
	store.On("Get", mock.Anything, hashPtr(qHash), mock.Anything).Return(&meta.Data{}, nil)
	store.On("GetSpend", mock.Anything, spendOf(qHash, 0)).Return(&utxo.SpendResponse{Status: int(utxo.Status_OK)}, nil)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeUnsafeSpender, res.Outcome)
	require.Contains(t, res.Detail, qHash.String()+":0, which is OK here")
	assertNoWrites(t, store)
}

func TestSpenderWithOtherInputSpentByAnotherTxIsRefused(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	q := secondParent(t, f.unminedChild)
	qHash := *q.TxIDChainHash()
	other := chainhash.HashH([]byte("someone-else"))

	store := missingParentStore(f)
	store.On("Get", mock.Anything, hashPtr(qHash), mock.Anything).Return(&meta.Data{}, nil)
	store.On("GetSpend", mock.Anything, spendOf(qHash, 0)).
		Return(&utxo.SpendResponse{Status: int(utxo.Status_SPENT), SpendingData: spend.NewSpendingData(&other, 0)}, nil)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeUnsafeSpender, res.Outcome)
	assertNoWrites(t, store)
}

// A spender that is mined on our chain but was pruned here cannot be replayed when it
// also spends another parent: the store refuses the re-spend of a deleted child on a
// surviving parent and cannot find a pruned one. The parent is refused before any write.
func TestPrunedSpenderWithOtherInputIsRefused(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	q := secondParent(t, f.unminedChild)
	qHash := *q.TxIDChainHash()

	store := unheldUnminedChildStore(f)
	store.On("Get", mock.Anything, hashPtr(qHash), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))

	p := f.peer(f.spentItems())
	p.metas[f.unminedChild.TxID()] = f.meta()

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	report, err := r.Run(context.Background())
	require.NoError(t, err)
	require.Len(t, report.Results, 1, "an absent parent of a pruned spender is not queued")
	require.Equal(t, OutcomePrunedSpender, report.Results[0].Outcome)
	require.Contains(t, report.Results[0].Detail, "outside this parent")
	assertNoWrites(t, store)
}

func TestSpenderWithOtherInputAlreadySpentByItIsReplayed(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	q := secondParent(t, f.unminedChild)
	qHash := *q.TxIDChainHash()

	store := missingParentStore(f)
	store.On("Get", mock.Anything, hashPtr(qHash), mock.Anything).Return(&meta.Data{}, nil)
	store.On("GetSpend", mock.Anything, spendOf(qHash, 0)).
		Return(&utxo.SpendResponse{Status: int(utxo.Status_SPENT), SpendingData: spend.NewSpendingData(f.unminedChild.TxIDChainHash(), 1)}, nil)
	store.On("SpendAndCreate", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&meta.Data{}, []*utxo.Spend{}, nil)
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(f.matching(), nil)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeRepaired, res.Outcome, res.Detail)
}

// The peer's vin must point at the input that actually spends the output.
func TestPeerSpendingVinMustMatchSpenderInput(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	items := f.spentItems()
	items[1].SpendingData = spend.NewSpendingData(f.unminedChild.TxIDChainHash(), 1)

	store := missingParentStore(f)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, items).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeUnsafeSpender, res.Outcome)
	assertNoWrites(t, store)
}

// A password with an unescaped reserved character makes the URL invalid. Neither the
// run's error nor the client's may print any part of it.
func TestInvalidPeerURLIsRefusedWithoutPrintingIt(t *testing.T) {
	tests := []struct {
		name string
		url  string
	}{
		{"bad percent escape", "http://user:pa%zzss@host:8090"},
		{"slash in password", "http://user:pa/zzss@host:8090"},
		{"slash after a numeric password prefix", "http://user:12/zzss@host:8090"},
		{"hash in password", "http://user:pa#zzss@host:8090"},
		{"hash after a numeric password prefix", "http://user:12#zzss@host:8090"},
		{"question mark after a numeric password prefix", "http://user:12?zzss@host:8090"},
		{"no scheme", "user:pazzss@host:8090"},
		{"wrong scheme", "ftp://user:pazzss@host:8090"},
		{"no host", "http://"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := Run(context.Background(), ulogger.TestLogger{}, test.CreateBaseTestSettings(t), Options{PeerURL: tt.url})
			require.ErrorContains(t, err, "--peer is not a valid URL")
			require.NotContains(t, err.Error(), "user")
			require.NotContains(t, err.Error(), "host:8090")
			require.NotContains(t, err.Error(), "zz")
		})
	}

	for _, ok := range []string{"http://peer:8090", "https://user:p%25ss@peer:8090/", "http://proxy/teranode"} {
		require.NoError(t, validatePeerURL(ok), ok)
	}

	_, err := NewHTTPPeer("http://user:pa%zzss@host:8090", nil).GetTx(context.Background(), &chainhash.Hash{})
	require.Error(t, err)
	require.NotContains(t, err.Error(), "zzss")
}

func TestHTTPPeerRetriesTransientFailures(t *testing.T) {
	// 429 is the asset service's rate limiter, which a scan of many parents reaches.
	for _, status := range []int{http.StatusNotFound, http.StatusTooManyRequests, http.StatusBadGateway} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			var calls atomic.Int32

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) < 3 {
					w.WriteHeader(status)
					return
				}

				_, _ = w.Write([]byte(`{"ok":true}`))
			}))
			t.Cleanup(srv.Close)

			p := NewHTTPPeer(srv.URL, nil)
			p.retryDelay = time.Millisecond

			body, err := p.get(context.Background(), "/x")
			require.NoError(t, err)
			require.Equal(t, `{"ok":true}`, string(body))
			require.Equal(t, int32(3), calls.Load())
		})
	}
}

func TestHTTPPeerPersistentNotFoundIsNotFound(t *testing.T) {
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.NotFound(w, r)
	}))
	t.Cleanup(srv.Close)

	p := NewHTTPPeer(srv.URL, nil)
	p.retryDelay = time.Millisecond

	_, err := p.get(context.Background(), "/x")
	require.Error(t, err)
	require.True(t, errors.Is(err, errors.ErrNotFound))
	require.Equal(t, int32(peerAttempts), calls.Load())
}

func TestHTTPPeerDoesNotRetryBadRequest(t *testing.T) {
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(srv.Close)

	p := NewHTTPPeer(srv.URL, nil)
	p.retryDelay = time.Millisecond

	_, err := p.get(context.Background(), "/x")
	require.Error(t, err)
	require.Equal(t, int32(1), calls.Load())
}

func TestHTTPPeerOversizedResponseIsAnExplicitError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write(bytes.Repeat([]byte{'x'}, 11))
	}))
	t.Cleanup(srv.Close)

	p := NewHTTPPeer(srv.URL, nil)
	p.maxBody = 10

	_, err := p.get(context.Background(), "/x")
	require.Error(t, err)
	require.Contains(t, err.Error(), "exceeds 10 bytes")
}

// The spender also spends an output the peer reports unspent, so the peer contradicts
// itself. The unspent output alone refuses the parent before any write.
func TestSpenderSpendingAnUnplannedParentOutputIsRefused(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	x := bt.NewTx()
	require.NoError(t, x.From(f.parent.TxID(), 0, f.parent.Outputs[0].LockingScript.String(), f.parent.Outputs[0].Satoshis))
	require.NoError(t, x.From(f.parent.TxID(), 1, f.parent.Outputs[1].LockingScript.String(), f.parent.Outputs[1].Satoshis))
	require.NoError(t, x.PayToAddress(payAddress, 17000))

	p := f.peer([]peerUTXO{
		{Vout: 0, Status: statusSpent, SpendingData: spend.NewSpendingData(x.TxIDChainHash(), 0)},
		{Vout: 1, Status: statusOK},
	})
	p.txs[x.TxID()] = x.ExtendedBytes()

	store := missingParentStore(f)
	store.On("Get", mock.Anything, hashPtr(*x.TxIDChainHash()), mock.Anything).Return(&meta.Data{}, nil)

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeUnexplainedSpender, res.Outcome)
	require.Contains(t, res.Detail, "output 1 is unspent at the peer")
	assertNoWrites(t, store)
}

// The peer names a spender for an output that the spender does not spend. The replay
// could never mark it spent, so the parent is refused before any write.
func TestPlannedSpendTheSpenderDoesNotMakeIsRefused(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	p := f.peer([]peerUTXO{
		{Vout: 0, Status: statusSpent, SpendingData: spend.NewSpendingData(f.minedChild.TxIDChainHash(), 0)},
		{Vout: 1, Status: statusSpent, SpendingData: spend.NewSpendingData(f.minedChild.TxIDChainHash(), 0)},
	})

	store := missingParentStore(f)

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeUnsafeSpender, res.Outcome)
	require.Contains(t, res.Detail, "peer records 2 outputs as spent by")
	assertNoWrites(t, store)
}

// The spender also spends an output the peer assigns to a different spender: a double
// spend of the parent. The parent is refused before any write.
func TestSpenderDoubleSpendingAnotherPlannedOutputIsRefused(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	x := bt.NewTx()
	require.NoError(t, x.From(f.parent.TxID(), 0, f.parent.Outputs[0].LockingScript.String(), f.parent.Outputs[0].Satoshis))
	require.NoError(t, x.From(f.parent.TxID(), 1, f.parent.Outputs[1].LockingScript.String(), f.parent.Outputs[1].Satoshis))
	require.NoError(t, x.PayToAddress(payAddress, 17000))

	p := f.peer([]peerUTXO{
		{Vout: 0, Status: statusSpent, SpendingData: spend.NewSpendingData(x.TxIDChainHash(), 0)},
		{Vout: 1, Status: statusSpent, SpendingData: spend.NewSpendingData(f.unminedChild.TxIDChainHash(), 0)},
	})
	p.txs[x.TxID()] = x.ExtendedBytes()

	store := missingParentStore(f)
	store.On("Get", mock.Anything, hashPtr(*x.TxIDChainHash()), mock.Anything).Return(&meta.Data{}, nil)

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeUnsafeSpender, res.Outcome)
	require.Contains(t, res.Detail, "input 1 spends output 1")
	assertNoWrites(t, store)
}

// localChildStore holds the fixture's unmined child in the unmined set, with the
// parent absent and both spenders held.
func localChildStore(f *fixture) *utxo.MockUtxostore {
	store := baseStore(f.unminedChild)
	store.On("Get", mock.Anything, hashPtr(*f.parent.TxIDChainHash()), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))

	return holdSpenders(store, f)
}

// A --txids run looks up only the named parents. An unrelated unmined transaction
// whose parent the store has no expectation for must not cause a lookup.
func TestTxidsRunDoesNotLookUpUnrelatedParents(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	unrelated := bt.NewTx()
	require.NoError(t, unrelated.From(chainhash.HashH([]byte("unrelated-parent")).String(), 0, "51", 5000))
	require.NoError(t, unrelated.PayToAddress(payAddress, 4000))

	store := baseStore(f.unminedChild, unrelated)
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))
	holdSpenders(store, f)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}, DryRun: true})

	report, err := r.Run(context.Background())
	require.NoError(t, err)
	require.Equal(t, 2, report.Scanned)
	require.Len(t, report.Results, 1)
	require.Equal(t, OutcomePlanned, report.Results[0].Outcome, report.Results[0].Detail)
	require.Len(t, r.localSpends, 1)
	require.Contains(t, r.localSpends, parentHash)
	store.AssertNotCalled(t, "Get", mock.Anything, hashPtr(*unrelated.Inputs[0].PreviousTxIDChainHash()), mock.Anything)
}

// skippingStore returns an unmined record whose external file is missing as a hash with no
// inputs, as the Aerospike store's skipping scan does. Its other scan fails on the record.
type skippingStore struct {
	*utxo.MockUtxostore
	child *bt.Tx
}

func (s skippingStore) GetUnminedTxIteratorSkippingMissingExternal() (utxo.UnminedTxIterator, error) {
	iter := new(utxo.MockUnminedTxIterator)
	iter.On("Next", mock.Anything).Return([]*utxo.UnminedTransaction{
		{Skip: true},
		{Skip: true, Node: &subtree.Node{Hash: *s.child.TxIDChainHash()}},
	}, nil).Once()
	iter.On("Next", mock.Anything).Return(nil, nil)
	iter.On("Close").Return(nil)

	return iter, nil
}

// One unmined record with a missing file must not stop the run while the peer can supply
// the transaction, and its spends must still be reconciled. Unknown spends stop the run.
func TestUnminedRecordWithAMissingFileIsReadFromThePeer(t *testing.T) {
	f := newFixture(t)
	items := f.spentItems()
	items[1] = peerUTXO{Vout: 1, Status: statusOK}

	mk := func(p *peer) *Repairer {
		inner := new(utxo.MockUtxostore)
		inner.On("SetBlockHeight", mock.Anything).Return(nil)
		inner.On("Get", mock.Anything, hashPtr(*f.parent.TxIDChainHash()), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))
		holdSpenders(inner, f)

		r, _ := newRepairer(t, skippingStore{inner, f.unminedChild}, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}, DryRun: true})

		return r
	}

	res := runOne(t, mk(f.peer(items)))
	require.Equal(t, OutcomeLocalSpendConflict, res.Outcome, res.Detail)
	require.Contains(t, res.Detail, f.unminedChild.TxID())

	p := f.peer(items)
	delete(p.txs, f.unminedChild.TxID())

	_, err := mk(p).Run(context.Background())
	require.ErrorContains(t, err, f.unminedChild.TxID())
	require.ErrorContains(t, err, "has no readable inputs here")
}

// The peer never saw the local child, so it reports the output unspent. Rebuilding it
// unspent would drop the child's spend and let any other spend of it through. This
// must hold for a --txids run too, not only for --scan.
func TestLocalChildSpendUnspentAtPeerIsRefused(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	items := f.spentItems()
	items[1] = peerUTXO{Vout: 1, Status: statusOK}

	store := localChildStore(f)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, items).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeLocalSpendConflict, res.Outcome)
	require.Contains(t, res.Detail, "output 1 is spent here by unmined "+f.unminedChild.TxID()+" but unspent at the peer")
	assertNoWrites(t, store)
}

// The peer records a competing spender. Replaying it would write that spend directly,
// so the local child would never be marked conflicting and would stay minable.
func TestLocalChildCompetingSpenderIsRefused(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()
	competitor := chainhash.HashH([]byte("competing-spender"))

	items := f.spentItems()
	items[1].SpendingData = spend.NewSpendingData(&competitor, 0)

	store := localChildStore(f)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, items).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeLocalSpendConflict, res.Outcome)
	require.Contains(t, res.Detail, "but by "+competitor.String()+" at the peer")
	assertNoWrites(t, store)
}

// The peer must hold our tip on its main chain. A peer behind our tip, or on another
// fork, can report unspent an output that a block here spends, and nothing is planned
// or written for it.
func TestPeerNotOnOurChainIsRefused(t *testing.T) {
	forkBlock := tipBlock(&model.BlockHeader{Version: 2, HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}})

	tests := []struct {
		name   string
		blocks func(f *fixture) map[uint32][]byte
		want   string
	}{
		{"peer behind our tip", func(*fixture) map[uint32][]byte { return map[uint32][]byte{} }, "or --peer is not the base URL of an asset service"},
		{"peer on another fork", func(f *fixture) map[uint32][]byte {
			return map[uint32][]byte{f.blockHeight + tipAbove: forkBlock}
		}, "the peer follows another chain"},
		{"peer returns a short body", func(f *fixture) map[uint32][]byte {
			return map[uint32][]byte{f.blockHeight + tipAbove: {1, 2, 3}}
		}, "byte block at height"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			parentHash := *f.parent.TxIDChainHash()

			p := f.peer(f.spentItems())
			p.blocks = tt.blocks(f)

			store := missingParentStore(f)

			r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

			_, err := r.Run(context.Background())
			require.Error(t, err)
			require.Contains(t, err.Error(), tt.want)
			assertNoWrites(t, store)
			store.AssertNotCalled(t, "Get", mock.Anything, mock.Anything, mock.Anything)
		})
	}
}

// movingPeer follows our chain when the run starts and another fork afterwards, or fails
// the later reads with err.
type movingPeer struct {
	Peer
	calls int
	err   error
}

func (p *movingPeer) GetBlockHashAtHeight(ctx context.Context, height uint32) (*chainhash.Hash, error) {
	p.calls++
	if p.calls > 1 {
		if p.err != nil {
			return nil, p.err
		}

		forked := chainhash.HashH([]byte("fork-tip"))
		return &forked, nil
	}

	return p.Peer.GetBlockHashAtHeight(ctx, height)
}

// A peer that reorgs while the parents are planned can report a competing spender of an
// output that our chain spends, and the plan would then leave that output unspent.
func TestPeerLeavingOurChainDuringPlanningIsRefused(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		t.Run(fmt.Sprintf("dry run %t", dryRun), func(t *testing.T) {
			f := newFixture(t)

			p := f.peer(f.spentItems())
			p.metas[f.unminedChild.TxID()] = unminedMeta()

			store := unheldUnminedChildStore(f)

			r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}, DryRun: dryRun})
			r.peer = &movingPeer{Peer: r.peer}

			_, err := r.Run(context.Background())
			require.ErrorContains(t, err, "the peer left our chain while the parents were planned")
			require.ErrorContains(t, err, "the peer follows another chain")
			assertNoWrites(t, store)
		})
	}
}

// An interrupt or a peer that fails at the second tip check says nothing about its chain.
func TestFailedSecondTipCheckDoesNotBlameThePeersChain(t *testing.T) {
	for _, cause := range []error{context.Canceled, errors.NewServiceError("peer returned status 503")} {
		t.Run(cause.Error(), func(t *testing.T) {
			f := newFixture(t)
			store := missingParentStore(f)

			r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}})
			r.peer = &movingPeer{Peer: r.peer, err: cause}

			_, err := r.Run(context.Background())
			require.ErrorIs(t, err, cause)
			require.ErrorContains(t, err, "could not check again that the peer is on our chain; nothing was written")
			require.NotContains(t, err.Error(), "the peer left our chain")
			assertNoWrites(t, store)
		})
	}
}

// The tip check also guards a dry run, whose plan would otherwise show a peer that
// disagrees with this node as a rebuild.
func TestPeerNotOnOurChainIsRefusedInDryRun(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	p := f.peer(f.spentItems())
	p.blocks = map[uint32][]byte{}

	r, _ := newRepairer(t, baseStore(), idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}, DryRun: true})

	_, err := r.Run(context.Background())
	require.ErrorContains(t, err, "the peer has no block at our tip height")
}

// At shadow or later the tool cannot get a lane position for a record, so it refuses
// to start.
func TestLaneMigrationMustBeOff(t *testing.T) {
	tSettings := test.CreateBaseTestSettings(t)

	tSettings.UtxoStore.LaneMigration = settings.LaneMigrationOff
	require.NoError(t, requireLaneMigrationOff(tSettings))

	for _, step := range []settings.LaneMigration{settings.LaneMigrationShadow, settings.LaneMigrationRows, settings.LaneMigrationLanes} {
		tSettings.UtxoStore.LaneMigration = step
		require.ErrorContains(t, requireLaneMigrationOff(tSettings), "requires utxostore_laneMigration=off")
	}
}

// Once the historical lane conversion is complete, a record without a lane position is one
// a later start at shadow would trust. The setting alone does not show that.
func TestFinishedLaneConversionIsRefused(t *testing.T) {
	tests := []struct {
		name     string
		finished bool
		err      error
		want     string
	}{
		{"complete", true, nil, "the historical lane conversion is complete"},
		{"cannot be read", false, errors.NewServiceError("unavailable"), "whether the historical lane conversion is complete"},
		{"service predates it", false, &blockchain.LaneConversionUnsupportedError{}, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)

			idle := blockchain.FSMStateIDLE
			chain := &blockchain.Mock{}
			chain.On("GetFSMCurrentState", mock.Anything).Return(&idle, nil)
			chain.On("GetBestHeightAndTime", mock.Anything).Return(int(f.blockHeight+tipAbove), 0, nil)
			expectTip(chain, f.blockHeight)
			laneConversion(chain, tt.finished, tt.err)

			store := baseStore()

			r, _ := newRepairer(t, store, chain, f.peerServer(t, f.spentItems()).URL, Options{Scan: true})

			_, err := r.Run(context.Background())
			if tt.want == "" {
				require.NoError(t, err)
				return
			}

			require.ErrorContains(t, err, tt.want)
			store.AssertNotCalled(t, "GetUnminedTxIterator")
		})
	}
}

// A cancelled create stays queued in the store and commits later. The rollback waits
// until the record is seen, deletes it, and confirms it is gone. A delete that ran
// before the write landed would find nothing and leave the record behind.
func TestCreateErrorRollsBack(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	ctx, cancel := context.WithCancel(context.Background())

	var events []string

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).
		Run(func(args mock.Arguments) {
			cancel()
			require.NoError(t, args.Get(0).(context.Context).Err(), "an interrupt must not cut the create short")
		}).
		Return(nil, nil, context.Canceled).Once()
	store.On("Get", mock.Anything, hashPtr(parentHash), readsCreating()).
		Run(func(mock.Arguments) { events = append(events, "poll-absent") }).
		Return(nil, errors.NewTxNotFoundError("not found")).Twice()
	store.On("Get", mock.Anything, hashPtr(parentHash), readsCreating()).
		Run(func(mock.Arguments) { events = append(events, "landed") }).
		Return(&meta.Data{}, nil).Once()
	store.On("DeleteComplete", mock.MatchedBy(func(c context.Context) bool { return c.Err() == nil }), hashPtr(parentHash)).
		Run(func(mock.Arguments) { events = append(events, "delete") }).
		Return(nil).Once()
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).
		Run(func(mock.Arguments) { events = append(events, "confirm-absent") }).
		Return(nil, errors.NewTxNotFoundError("not found")).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})
	r.settlePoll = time.Millisecond

	report, err := r.Run(ctx)
	require.NoError(t, err)
	require.Equal(t, OutcomeFailed, report.Results[0].Outcome)
	require.Contains(t, report.Results[0].Detail, "create: ")
	require.Contains(t, report.Results[0].Detail, "record rolled back")
	require.Equal(t, []string{"poll-absent", "poll-absent", "landed", "delete", "confirm-absent"}, events)
	store.AssertExpectations(t)
}

// A create that is not seen to finish inside the settle window may still write later.
// The tool deletes nothing and says the create is in flight.
func TestCreateOutcomeUnknownNeverLandsDeletesNothing(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).
		Return(nil, nil, context.DeadlineExceeded).Once()
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})
	r.settlePoll = time.Millisecond
	r.settleWait = 20 * time.Millisecond

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "CREATE STILL IN FLIGHT, nothing deleted")
	require.NotContains(t, res.Detail, "record rolled back")
	store.AssertNotCalled(t, "DeleteComplete", mock.Anything, mock.Anything)
}

// A paginated create keeps the master's creating flag set until its child records
// have landed. Deleting the master while the flag is set would let a queued child land
// afterwards with its flag cleared and every output unspent.
func TestCreateStillCreatingIsNotDeleted(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{"context error", context.DeadlineExceeded},
		{"batcher wait ran out", utxo.MarkCreateOutcomeUnknown(errors.NewServiceUnavailableError("aerospike store batch did not complete within 1s"))},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			parentHash := *f.parent.TxIDChainHash()

			store := missingParentStore(f)
			store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).
				Return(nil, nil, tt.err).Once()
			store.On("Get", mock.Anything, hashPtr(parentHash), readsCreating()).Return(&meta.Data{Creating: true}, nil)

			r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})
			r.settlePoll = time.Millisecond
			r.settleGrace = time.Millisecond
			r.settleWait = 20 * time.Millisecond

			res := runOne(t, r)
			require.Equal(t, OutcomeFailed, res.Outcome)
			require.Contains(t, res.Detail, "CREATE STILL IN FLIGHT, nothing deleted")
			store.AssertNotCalled(t, "DeleteComplete", mock.Anything, mock.Anything)
		})
	}
}

// The store can finish a create and still leave the creating flag set. Nothing clears it
// later, so the record is rolled back after a short grace instead of being left behind.
func TestCreateFinishedWithTheFlagSetIsRolledBack(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	deleted := false

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).
		Return(nil, nil, utxo.MarkCreateOutcomeUnknown(errors.NewStorageError("tx is stored but its creating flag was not cleared"))).Once()
	store.On("Get", mock.Anything, hashPtr(parentHash), readsCreating()).Return(&meta.Data{Creating: true}, nil)
	store.On("DeleteComplete", mock.Anything, hashPtr(parentHash)).Run(func(mock.Arguments) { deleted = true }).Return(nil).Once()
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found")).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})
	r.settlePoll = time.Millisecond
	r.settleGrace = 5 * time.Millisecond

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.True(t, deleted)
	require.Contains(t, res.Detail, "creating flag was not cleared")
	require.Contains(t, res.Detail, "record rolled back")
	require.NotContains(t, res.Detail, "IN FLIGHT")
	store.AssertExpectations(t)
}

// The delete waits for the creating flag to clear, then rolls back and confirms.
func TestCreateFinishingIsDeletedOnlyAfterFlagClears(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	var events []string

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).
		Return(nil, nil, context.DeadlineExceeded).Once()
	store.On("Get", mock.Anything, hashPtr(parentHash), readsCreating()).
		Run(func(mock.Arguments) { events = append(events, "creating") }).
		Return(&meta.Data{Creating: true}, nil).Twice()
	store.On("Get", mock.Anything, hashPtr(parentHash), readsCreating()).
		Run(func(mock.Arguments) { events = append(events, "done") }).
		Return(&meta.Data{}, nil).Once()
	store.On("DeleteComplete", mock.Anything, hashPtr(parentHash)).
		Run(func(mock.Arguments) { events = append(events, "delete") }).
		Return(nil).Once()
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).
		Run(func(mock.Arguments) { events = append(events, "confirm-absent") }).
		Return(nil, errors.NewTxNotFoundError("not found")).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})
	r.settlePoll = time.Millisecond

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "record rolled back")
	require.Equal(t, []string{"creating", "creating", "done", "delete", "confirm-absent"}, events)
	store.AssertExpectations(t)
}

// A record that is still present after the delete is reported as a failed rollback.
func TestCreateOutcomeUnknownRecordSurvivesDelete(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).
		Return(nil, nil, context.DeadlineExceeded).Once()
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(&meta.Data{}, nil)
	store.On("DeleteComplete", mock.Anything, hashPtr(parentHash)).Return(nil).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})
	r.settlePoll = time.Millisecond

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "ROLLBACK FAILED, record present after the delete")
	require.NotContains(t, res.Detail, "record rolled back")
}

// A create error that leaves no queued write is rolled back at once, without waiting.
func TestCreateKnownErrorRollsBackWithoutWaiting(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).
		Return(nil, nil, errors.NewStorageError("write refused")).Once()
	store.On("DeleteComplete", mock.Anything, hashPtr(parentHash)).Return(nil).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})
	r.settleWait = time.Hour

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "record rolled back")
	store.AssertExpectations(t)
}

// ErrTxExists means something else wrote the record after it was planned; it is not
// the tool's to delete.
func TestCreateTxExistsIsNotRolledBack(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).
		Return(nil, nil, errors.NewTxExistsError("exists")).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	store.AssertNotCalled(t, "DeleteComplete", mock.Anything, mock.Anything)
}

// unheldUnminedChildStore holds minedChild but not unminedChild, with the parent absent.
func unheldUnminedChildStore(f *fixture) *utxo.MockUtxostore {
	store := baseStore()
	store.On("Get", mock.Anything, hashPtr(*f.parent.TxIDChainHash()), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found")).Once()
	store.On("Get", mock.Anything, hashPtr(*f.minedChild.TxIDChainHash()), mock.Anything).Return(f.minedChildMeta(), nil)
	store.On("Get", mock.Anything, hashPtr(*f.unminedChild.TxIDChainHash()), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))

	return store
}

// A pruned parent had every output spent here. When the peer names a spender this node
// never had, or reports the output unspent, and no local child spends it, the real owner
// is unknown. An output rebuilt unspent could be spent again, so the parent is refused.
func TestUnexplainedSpenderIsRefused(t *testing.T) {
	ahead := chainhash.HashH([]byte("block-above-our-tip"))

	const unspentDetail = "output 1 is unspent at the peer, and no local unmined transaction spends it"

	tests := []struct {
		name   string
		meta   map[string]any
		status string
	}{
		{name: "spender not mined", meta: unminedMeta()},
		{name: "spender mined in a block unknown here", meta: minedMeta(ahead, 9_999_999)},
		{name: "unspent", status: statusOK},
		{name: "immature", status: statusImmature},
	}

	for _, tt := range tests {
		for _, dryRun := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, dry run %t", tt.name, dryRun), func(t *testing.T) {
				f := newFixture(t)

				chain := idleChain(t, f)
				chain.On("GetBlockHeader", mock.Anything, hashPtr(ahead)).Return(nil, nil, errors.NewBlockNotFoundError("block not found"))

				items := f.spentItems()
				detail := "output 1 is spent by " + f.unminedChild.TxID() + " at the peer"

				if tt.status != "" {
					items[1] = peerUTXO{Vout: 1, Status: tt.status}
					detail = unspentDetail
				}

				p := f.peer(items)
				if tt.meta != nil {
					p.metas[f.unminedChild.TxID()] = tt.meta
				}

				store := unheldUnminedChildStore(f)

				r, out := newRepairer(t, store, chain, p.serve(t).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}, DryRun: dryRun})

				report, err := r.Run(context.Background())
				require.NoError(t, err)
				require.Len(t, report.Results, 1)
				require.True(t, report.Failed())
				require.Equal(t, OutcomeUnexplainedSpender, report.Results[0].Outcome, report.Results[0].Detail)
				require.Contains(t, report.Results[0].Detail, detail)
				require.NotContains(t, report.Results[0].Detail, "output 0")
				require.Contains(t, out.String(), "spender unknown here")
				assertNoWrites(t, store)
			})
		}
	}
}

// A transient failure while placing the spender must never read as "not on our chain",
// or a spent output would be rebuilt unspent.
func TestUnheldSpenderUndeterminedChainFailsTheParent(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()
	spenderBlock := chainhash.HashH([]byte("spender-block"))

	tests := []struct {
		name  string
		meta  map[string]any
		chain func(c *blockchain.Mock)
	}{
		{
			name: "block lookup fails",
			meta: map[string]any{"blockHeights": []uint32{f.blockHeight}, "blockHashes": []string{spenderBlock.String()}, "subtreeIdxs": []int{0}, "mainChainIndex": 0},
			chain: func(c *blockchain.Mock) {
				c.On("GetBlockHeader", mock.Anything, hashPtr(spenderBlock)).Return(nil, nil, errors.NewServiceError("connection refused"))
			},
		},
		{
			name: "peer cannot place it on its main chain",
			meta: map[string]any{"blockHeights": []uint32{f.blockHeight}, "blockHashes": []string{spenderBlock.String()}, "subtreeIdxs": []int{0}, "mainChainIndex": -1},
			chain: func(c *blockchain.Mock) {
				c.On("GetBlockHeader", mock.Anything, hashPtr(spenderBlock)).Return(nil, nil, errors.NewBlockNotFoundError("block not found"))
			},
		},
		{
			name: "peer cannot resolve its main-chain block hash",
			meta: map[string]any{"blockHeights": []uint32{f.blockHeight}, "blockHashes": []string{""}, "subtreeIdxs": []int{0}, "mainChainIndex": 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			chain := idleChain(t, f)
			if tt.chain != nil {
				tt.chain(chain)
			}

			p := f.peer(f.spentItems())
			p.metas[f.unminedChild.TxID()] = tt.meta

			store := unheldUnminedChildStore(f)

			r, _ := newRepairer(t, store, chain, p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

			res := runOne(t, r)
			require.Equal(t, OutcomeFailed, res.Outcome)
			require.Contains(t, res.Detail, f.unminedChild.TxID())
			assertNoWrites(t, store)
		})
	}
}

// A spender that the peer has in a block off our chain and also in a block on our chain
// is on our chain. Judging it by the peer's main-chain block alone would drop its spend
// and rebuild the output unspent.
func TestUnheldSpenderOnOurChainThroughANonMainBlockIsKept(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()
	peerOnlyBlock := chainhash.HashH([]byte("peer-main-chain-block"))

	chain := idleChain(t, f)
	chain.On("GetBlockHeader", mock.Anything, hashPtr(peerOnlyBlock)).Return(nil, nil, errors.NewBlockNotFoundError("block not found"))

	p := f.peer(f.spentItems())
	p.metas[f.unminedChild.TxID()] = map[string]any{
		"blockHeights":   []uint32{f.blockHeight + 5, f.blockHeight},
		"blockHashes":    []string{peerOnlyBlock.String(), f.blockHash.String()},
		"subtreeIdxs":    []int{0, 0},
		"mainChainIndex": 0,
	}

	store := unheldUnminedChildStore(f)

	r, _ := newRepairer(t, store, chain, p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}, DryRun: true})

	res := runOne(t, r)
	require.Equal(t, OutcomePrunedSpender, res.Outcome, res.Detail)
	require.Contains(t, res.Detail, f.unminedChild.TxID())
}

// A block the peer cannot name leaves the placement open when no other block is on our
// chain: the spend is not dropped on a guess.
func TestUnheldSpenderWithAnUnnamedBlockFailsUnlessAnotherBlockIsOnOurChain(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()
	offChain := chainhash.HashH([]byte("off-chain-block"))

	chain := idleChain(t, f)
	chain.On("GetBlockHeader", mock.Anything, hashPtr(offChain)).Return(nil, nil, errors.NewBlockNotFoundError("block not found"))

	p := f.peer(f.spentItems())
	p.metas[f.unminedChild.TxID()] = map[string]any{
		"blockHeights":   []uint32{f.blockHeight + 5, f.blockHeight + 6},
		"blockHashes":    []string{offChain.String(), ""},
		"subtreeIdxs":    []int{0, 0},
		"mainChainIndex": 0,
	}

	store := unheldUnminedChildStore(f)

	r, _ := newRepairer(t, store, chain, p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "could not name its block")
	assertNoWrites(t, store)
}

// A spender held here as conflicting lost to another spender on our chain. Replaying it
// would record a spend that our chain rejected, so the parent is refused.
func TestLocalConflictingSpenderIsRefused(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := baseStore()
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found")).Once()
	store.On("Get", mock.Anything, hashPtr(*f.minedChild.TxIDChainHash()), mock.Anything).Return(f.minedChildMeta(), nil)
	store.On("Get", mock.Anything, hashPtr(*f.unminedChild.TxIDChainHash()), mock.Anything).Return(&meta.Data{Conflicting: true}, nil)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeLocalSpendConflict, res.Outcome)
	require.Contains(t, res.Detail, f.unminedChild.TxID())
	require.Contains(t, res.Detail, "held here as conflicting")
	assertNoWrites(t, store)
}

// A pruned spender is recorded as a deleted child, which only the Aerospike store can
// hold. On any other store the parent is refused.
func TestPrunedSpenderOnStoreWithoutDeletedChildrenIsRefused(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	p := f.peer(f.spentItems())
	p.metas[f.unminedChild.TxID()] = f.meta()

	store := unheldUnminedChildStore(f)

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomePrunedSpender, res.Outcome)
	require.Contains(t, res.Detail, "cannot record deleted children")
	assertNoWrites(t, store)
}

// On a present record, a spender that this node does not know is not a difference: the
// output is unspent here and the tool writes nothing.
func TestAlreadyPresentWithOffChainSpendLeftUnspentMatches(t *testing.T) {
	f := newFixture(t)

	p := f.peer(f.spentItems())
	p.metas[f.unminedChild.TxID()] = unminedMeta()

	rebuilt := f.matching()
	rebuilt.SpendingDatas[1] = nil

	store := baseStore()
	store.On("Get", mock.Anything, hashPtr(*f.parent.TxIDChainHash()), mock.Anything).Return(rebuilt, nil)
	store.On("Get", mock.Anything, hashPtr(*f.minedChild.TxIDChainHash()), mock.Anything).Return(f.minedChildMeta(), nil)
	store.On("Get", mock.Anything, hashPtr(*f.unminedChild.TxIDChainHash()), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found"))

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}})

	res := runOne(t, r)
	require.Equal(t, OutcomeAlreadyPresent, res.Outcome, res.Detail)
	require.Contains(t, res.Detail, "compared as unspent")
	assertNoWrites(t, store)
}

// Entry 0 of the peer's list is a fork block we do not hold, at another height. The
// create height must come from the main-chain entry, which was checked against our chain.
func TestCreateHeightComesFromTheMainChainEntry(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()
	currentHeight := f.blockHeight + 1500
	forkHash := chainhash.HashH([]byte("fork-block-below"))

	chain := idleChain(t, f)
	chain.On("GetBlockHeader", mock.Anything, hashPtr(forkHash)).Return(nil, nil, errors.NewBlockNotFoundError("block not found"))

	p := f.peer(f.spentItems())
	p.metas[f.parent.TxID()] = map[string]any{
		"blockHeights":   []uint32{f.blockHeight - 7, f.blockHeight},
		"blockHashes":    []string{forkHash.String(), f.blockHash.String()},
		"subtreeIdxs":    []int{1, 3},
		"mainChainIndex": 1,
	}

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, txWithID(f.parent.TxID()), f.blockHeight, mock.Anything).Return(&meta.Data{}, nil, nil).Once()
	store.On("SpendAndCreate", mock.Anything, txWithID(f.minedChild.TxID()), f.blockHeight+1, mock.Anything).Return(nil, []*utxo.Spend{}, nil).Once()
	store.On("SpendAndCreate", mock.Anything, txWithID(f.unminedChild.TxID()), currentHeight, mock.Anything).Return(nil, []*utxo.Spend{}, nil).Once()
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(f.matching(), nil)

	r, _ := newRepairer(t, store, chain, p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeRepaired, res.Outcome, res.Detail)
	store.AssertExpectations(t)
}

// preserveStore holds the fixture's unmined child both locally and in the unmined set,
// so the rebuilt parent has a local unmined child, and the rebuild reads back as planned.
func preserveStore(f *fixture) *utxo.MockUtxostore {
	store := baseStore(f.unminedChild)
	// Absent for the unmined walk and for planning, then present for the read-back.
	store.On("Get", mock.Anything, hashPtr(*f.parent.TxIDChainHash()), mock.Anything).Return(nil, errors.NewTxNotFoundError("not found")).Twice()
	store.On("Get", mock.Anything, hashPtr(*f.parent.TxIDChainHash()), mock.Anything).Return(f.matching(), nil)
	store.On("SpendAndCreate", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&meta.Data{}, []*utxo.Spend{}, nil)

	return holdSpenders(store, f)
}

// A rebuilt parent with local unmined children is all spent and mined, so it would get a
// delete-at-height and re-enter the race with the pruner. It is preserved like the
// pruner preserves the parents of old unmined transactions.
func TestRebuiltParentWithLocalChildIsPreserved(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := preserveStore(f)

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})
	require.NotZero(t, r.preserveBlocks)

	until := f.blockHeight + 1500 + r.preserveBlocks
	store.On("PreserveTransactions", mock.Anything, []chainhash.Hash{parentHash}, until).Return(nil).Once()

	res := runOne(t, r)
	require.Equal(t, OutcomeRepaired, res.Outcome, res.Detail)
	require.Contains(t, res.Detail, "preservation requested until height")
	store.AssertExpectations(t)
}

func TestPreserveFailureRollsBack(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := preserveStore(f)
	store.On("PreserveTransactions", mock.Anything, mock.Anything, mock.Anything).Return(errors.NewStorageError("preserve refused")).Once()
	store.On("DeleteComplete", mock.Anything, hashPtr(parentHash)).Return(nil).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "preserve: ")
	require.Contains(t, res.Detail, "record rolled back")
	store.AssertExpectations(t)
}

// cancelOnWrite cancels a context when the report line that precedes the writes is printed.
type cancelOnWrite struct {
	bytes.Buffer
	cancel  func()
	trigger string
}

func (c *cancelOnWrite) Write(b []byte) (int, error) {
	if strings.Contains(string(b), c.trigger) {
		c.cancel()
	}

	return c.Buffer.Write(b)
}

// An interrupt after the plan is printed stops the run before any parent is written.
func TestInterruptBeforeWriteWritesNothing(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	out := &cancelOnWrite{cancel: cancel, trigger: "result:"}
	store := missingParentStore(f)

	p := NewHTTPPeer(f.peerServer(t, f.spentItems()).URL, nil)
	r := NewRepairer(ulogger.TestLogger{}, test.CreateBaseTestSettings(t), store, idleChain(t, f), p, Options{TxIDs: []chainhash.Hash{parentHash}, Stdout: out})

	report, err := r.Run(ctx)
	require.NoError(t, err)
	require.Equal(t, OutcomeFailed, report.Results[0].Outcome)
	require.Contains(t, report.Results[0].Detail, "interrupted before write")
	require.True(t, report.Failed())
	assertNoWrites(t, store)
}

type wrappedStore struct {
	utxo.Store
	inner utxo.Store
}

func (w wrappedStore) Unwrap() utxo.Store { return w.inner }

type fakePaginated struct {
	*utxo.MockUtxostore
}

func (fakePaginated) GetUtxoBatchSize() int         { return 1 }
func (fakePaginated) GetClient() *uaerospike.Client { return nil }
func (fakePaginated) GetNamespace() string          { return "ns" }
func (fakePaginated) GetName() string               { return "set" }

func TestUnwrapStoreLooksThroughWrappers(t *testing.T) {
	inner := new(utxo.MockUtxostore)

	require.Same(t, inner, unwrapStore(wrappedStore{Store: new(utxo.MockUtxostore), inner: wrappedStore{Store: new(utxo.MockUtxostore), inner: inner}}))
	require.Same(t, inner, unwrapStore(inner))
}

func TestRequirePaginatedFailsInsteadOfSkipping(t *testing.T) {
	aero := test.CreateBaseTestSettings(t)
	aero.UtxoStore.UtxoStore = &url.URL{Scheme: "aerospike", Host: "localhost:3000"}

	other := test.CreateBaseTestSettings(t)
	other.UtxoStore.UtxoStore = &url.URL{Scheme: "sqlite", Host: "memory"}

	plain := new(utxo.MockUtxostore)
	paginated := fakePaginated{new(utxo.MockUtxostore)}

	err := requirePaginated(aero, wrappedStore{Store: plain, inner: plain})
	require.Error(t, err, "an aerospike URL with a store that is not one must fail")
	require.Contains(t, err.Error(), "stale pagination records")

	require.NoError(t, requirePaginated(aero, paginated))
	require.NoError(t, requirePaginated(aero, wrappedStore{Store: paginated, inner: paginated}), "a wrapped aerospike store is seen through")
	require.NoError(t, requirePaginated(other, plain), "a store that is not configured as aerospike needs no pagination view")
}

func TestHTTPPeerDefaultClientBoundsHeadersNotBody(t *testing.T) {
	p := NewHTTPPeer("http://peer", nil)

	require.Zero(t, p.client.Timeout, "a total client timeout would cut a large body read")
	require.Equal(t, peerHeaderTimeout, p.client.Transport.(*http.Transport).ResponseHeaderTimeout)
	require.Equal(t, peerRequestTimeout, p.reqTimeout)
}

func TestHTTPPeerStalledResponseTimesOut(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.(http.Flusher).Flush()
		<-r.Context().Done()
	}))
	t.Cleanup(srv.Close)

	p := NewHTTPPeer(srv.URL, nil)
	p.reqTimeout = 50 * time.Millisecond
	p.attempts = 1

	_, err := p.get(context.Background(), "/x")
	require.Error(t, err)
}

func TestHTTPPeerErrorBodyIsBoundedAndSingleLine(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(strings.Repeat("line\n", 5000)))
	}))
	t.Cleanup(srv.Close)

	p := NewHTTPPeer(srv.URL, nil)
	p.attempts = 1

	_, err := p.get(context.Background(), "/x")
	require.Error(t, err)
	require.Less(t, len(err.Error()), 800)
	require.NotContains(t, err.Error(), "\n")
}

func presentStore(f *fixture, rec *meta.Data) *utxo.MockUtxostore {
	store := holdSpenders(baseStore(), f)
	store.On("Get", mock.Anything, hashPtr(*f.parent.TxIDChainHash()), mock.Anything).Return(rec, nil)

	return store
}

// A present record is compared with the peer on blocks and on every output's spent state.
func TestPresentRecordIsComparedWithThePeer(t *testing.T) {
	f := newFixture(t)
	other := chainhash.HashH([]byte("another-spender"))

	tests := []struct {
		name   string
		items  []peerUTXO
		record func(m *meta.Data)
		detail string
	}{
		{
			name:   "output count",
			record: func(m *meta.Data) { m.SpendingDatas = m.SpendingDatas[:1] },
			detail: "state for 1 outputs, transaction has 2",
		},
		{
			name:   "planned block missing",
			record: func(m *meta.Data) { m.BlockIDs, m.BlockHeights = nil, nil },
			detail: "is missing",
		},
		{
			name:   "block at another height",
			record: func(m *meta.Data) { m.BlockHeights = []uint32{f.blockHeight + 1} },
			detail: "is missing",
		},
		{
			name:   "spent in the store, unspent at the peer",
			items:  []peerUTXO{{Vout: 0, Status: statusSpent, SpendingData: spend.NewSpendingData(f.minedChild.TxIDChainHash(), 0)}, {Vout: 1, Status: statusOK}},
			detail: "is spent by",
		},
		{
			name:   "spent by another transaction in the store",
			record: func(m *meta.Data) { m.SpendingDatas[1] = spend.NewSpendingData(&other, 0) },
			detail: "spent by " + other.String(),
		},
		{
			name:   "spent by the same transaction at another vin",
			record: func(m *meta.Data) { m.SpendingDatas[1] = spend.NewSpendingData(f.unminedChild.TxIDChainHash(), 5) },
			detail: "in the store",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec := f.matching()
			if tt.record != nil {
				tt.record(rec)
			}

			items := tt.items
			if items == nil {
				items = f.spentItems()
			}

			store := presentStore(f, rec)

			r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, items).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}})

			res := runOne(t, r)
			require.Equal(t, OutcomePresentMismatch, res.Outcome, res.Detail)
			require.Contains(t, res.Detail, tt.detail)
			assertNoWrites(t, store)
		})
	}
}

// A present record may carry more blocks than the peer's main-chain entry.
func TestPresentRecordWithExtraBlocksMatches(t *testing.T) {
	f := newFixture(t)

	rec := f.matching()
	rec.BlockIDs = append(rec.BlockIDs, 999)
	rec.BlockHeights = append(rec.BlockHeights, f.blockHeight+5)

	r, _ := newRepairer(t, presentStore(f, rec), idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}})

	res := runOne(t, r)
	require.Equal(t, OutcomeAlreadyPresent, res.Outcome, res.Detail)
}

func TestVerifyRejectsWrongBlockHeights(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	store := missingParentStore(f)
	store.On("SpendAndCreate", mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(&meta.Data{}, []*utxo.Spend{}, nil)

	wrong := f.matching()
	wrong.BlockHeights = []uint32{f.blockHeight + 3}
	store.On("Get", mock.Anything, hashPtr(parentHash), mock.Anything).Return(wrong, nil)
	store.On("DeleteComplete", mock.Anything, hashPtr(parentHash)).Return(nil).Once()

	r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeFailed, res.Outcome)
	require.Contains(t, res.Detail, "block heights")
	store.AssertExpectations(t)
}

// Another input of a spender must be SPENT by that spender at that vin. Matching the
// txid alone, the vin alone, or the data under a conflicting or locked status is not enough.
func TestOtherInputMustBeSpentByTheSpenderAtThatVin(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	q := secondParent(t, f.unminedChild)
	qHash := *q.TxIDChainHash()
	other := chainhash.HashH([]byte("someone-else"))
	child := f.unminedChild.TxIDChainHash()

	tests := []struct {
		name string
		resp utxo.SpendResponse
	}{
		{"same txid, other vin", utxo.SpendResponse{Status: int(utxo.Status_SPENT), SpendingData: spend.NewSpendingData(child, 0)}},
		{"other txid, same vin", utxo.SpendResponse{Status: int(utxo.Status_SPENT), SpendingData: spend.NewSpendingData(&other, 1)}},
		{"conflicting status with its data", utxo.SpendResponse{Status: int(utxo.Status_CONFLICTING), SpendingData: spend.NewSpendingData(child, 1)}},
		{"locked status with its data", utxo.SpendResponse{Status: int(utxo.Status_LOCKED), SpendingData: spend.NewSpendingData(child, 1)}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := tt.resp

			store := missingParentStore(f)
			store.On("Get", mock.Anything, hashPtr(qHash), mock.Anything).Return(&meta.Data{}, nil)
			store.On("GetSpend", mock.Anything, spendOf(qHash, 0)).Return(&resp, nil)

			r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, f.spentItems()).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

			res := runOne(t, r)
			require.Equal(t, OutcomeUnsafeSpender, res.Outcome, res.Detail)
			require.Contains(t, res.Detail, "the replay would change it")
			assertNoWrites(t, store)
		})
	}
}

// The spender's second input on the parent is planned for another spender but at the
// same vin, so only the spender identity tells them apart.
func TestSpenderInputPlannedForAnotherSpenderAtTheSameVinIsRefused(t *testing.T) {
	f := newFixture(t)
	parentHash := *f.parent.TxIDChainHash()

	x := bt.NewTx()
	require.NoError(t, x.From(f.parent.TxID(), 0, f.parent.Outputs[0].LockingScript.String(), f.parent.Outputs[0].Satoshis))
	require.NoError(t, x.From(f.parent.TxID(), 1, f.parent.Outputs[1].LockingScript.String(), f.parent.Outputs[1].Satoshis))
	require.NoError(t, x.PayToAddress(payAddress, 17000))

	p := f.peer([]peerUTXO{
		{Vout: 0, Status: statusSpent, SpendingData: spend.NewSpendingData(x.TxIDChainHash(), 0)},
		{Vout: 1, Status: statusSpent, SpendingData: spend.NewSpendingData(f.unminedChild.TxIDChainHash(), 1)},
	})
	p.txs[x.TxID()] = x.ExtendedBytes()

	store := missingParentStore(f)
	store.On("Get", mock.Anything, hashPtr(*x.TxIDChainHash()), mock.Anything).Return(&meta.Data{}, nil)

	r, _ := newRepairer(t, store, idleChain(t, f), p.serve(t).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

	res := runOne(t, r)
	require.Equal(t, OutcomeUnsafeSpender, res.Outcome)
	require.Contains(t, res.Detail, "which the peer does not record as spent by it there")
	assertNoWrites(t, store)
}

// An output the store never keeps as a UTXO may be OK or NOT_FOUND at the peer, nothing else.
func TestUnspendableOutputWithAnyOtherStateIsRefused(t *testing.T) {
	dataScript, err := bscript.NewFromASM("OP_FALSE OP_RETURN 68656c6c6f")
	require.NoError(t, err)

	f := newFixture(t, &bt.Output{LockingScript: dataScript, Satoshis: 0})
	parentHash := *f.parent.TxIDChainHash()

	for _, status := range []string{statusSpent, "FROZEN", "LOCKED"} {
		t.Run(status, func(t *testing.T) {
			store := missingParentStore(f)

			items := append(f.spentItems(), peerUTXO{Vout: 2, Status: status})

			r, _ := newRepairer(t, store, idleChain(t, f), f.peerServer(t, items).URL, Options{TxIDs: []chainhash.Hash{parentHash}})

			res := runOne(t, r)
			require.Equal(t, OutcomePeerStateUnusable, res.Outcome)
			require.Contains(t, res.Detail, "output 2 is unspendable but peer reports "+strconv.Quote(status))
			assertNoWrites(t, store)
		})
	}
}

const (
	aerospikeNamespace = "test"
	aerospikeSet       = "test"
)

// startAerospike starts a throwaway Aerospike container and returns a raw client and a
// teranode store on it. It skips the test when no container runtime is available.
func startAerospike(t *testing.T, tune ...func(*settings.Settings)) (*uaerospike.Client, *teranode_aerospike.Store) {
	t.Helper()
	teranode_aerospike.InitPrometheusMetrics()

	ctx := context.Background()

	container, err := aeroTest.RunContainer(ctx, aeroTest.WithTTLSupport(aerospikeNamespace))
	if err != nil {
		t.Skipf("Aerospike container not available: %v", err)
	}
	t.Cleanup(func() { _ = container.Terminate(ctx) })

	host, err := container.Host(ctx)
	require.NoError(t, err)
	port, err := container.ServicePort(ctx)
	require.NoError(t, err)

	client, aeroErr := uaerospike.NewClient(host, port)
	require.NoError(t, aeroErr)
	t.Cleanup(client.Close)

	// The namespace briefly rejects writes, or times out, after the port opens.
	probe, err := aerospike.NewKey(aerospikeNamespace, aerospikeSet, []byte("__readiness_probe__"))
	require.NoError(t, err)
	wp := aerospike.NewWritePolicy(0, 0)
	wp.RecordExistsAction = aerospike.REPLACE
	require.Eventually(t, func() bool {
		if putErr := client.Put(wp, probe, aerospike.BinMap{"ready": true}); putErr != nil {
			return false
		}

		_, _ = client.Delete(wp, probe)

		return true
	}, 15*time.Second, 200*time.Millisecond)

	tSettings := test.CreateBaseTestSettings(t)
	for _, fn := range tune {
		fn(tSettings)
	}

	storeURL, err := url.Parse(fmt.Sprintf("aerospike://%s:%d/%s?set=%s&externalStore=file://./data/externalStore", host, port, aerospikeNamespace, aerospikeSet))
	require.NoError(t, err)

	// A fresh container can still stall the first reads for longer than the read timeout.
	var store *teranode_aerospike.Store

	for range 3 {
		if store, err = teranode_aerospike.New(ctx, ulogger.NewErrorTestLogger(t), tSettings, storeURL); err == nil {
			break
		}
	}

	require.NoError(t, err)
	store.SetExternalStore(memory.New())

	return client, store
}

func readBins(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, hash *chainhash.Hash) aerospike.BinMap {
	t.Helper()

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), hash.CloneBytes())
	require.NoError(t, err)

	rec, err := client.Get(nil, key)
	require.NoError(t, err)

	return rec.Bins
}

// peerItemsFromStore builds the /utxos response the asset service would send for tx,
// from the store's own GetSpend, exactly as GetUTXOsByTXID does.
func peerItemsFromStore(t *testing.T, store utxo.Store, tx *bt.Tx) []peerUTXO {
	t.Helper()

	items := make([]peerUTXO, 0, len(tx.Outputs))

	for i, out := range tx.Outputs {
		vout := uint32(i) //nolint:gosec

		utxoHash, err := util.UTXOHash(tx.TxIDChainHash(), vout, out.LockingScript, out.Satoshis)
		require.NoError(t, err)

		item := peerUTXO{Vout: vout, Status: utxo.Status_NOT_FOUND.String()}

		res, _ := store.GetSpend(context.Background(), &utxo.Spend{TxID: tx.TxIDChainHash(), Vout: vout, UTXOHash: utxoHash})
		if res != nil && res.Status != int(utxo.Status_NOT_FOUND) {
			item.Status = utxo.Status(res.Status).String() //nolint:gosec
			item.SpendingData = res.SpendingData
		}

		items = append(items, item)
	}

	return items
}

func peerFor(txs []*bt.Tx, parent *bt.Tx, blockHash chainhash.Hash, height uint32, items []peerUTXO) *peer {
	p := &peer{
		txs:    map[string][]byte{},
		metas:  map[string]any{parent.TxID(): minedMeta(blockHash, height)},
		utxos:  map[string]any{parent.TxID(): items},
		blocks: tipBlocksFor(height),
	}

	for _, tx := range txs {
		p.txs[tx.TxID()] = tx.ExtendedBytes()
	}

	return p
}

func servePeer(t *testing.T, txs []*bt.Tx, parent *bt.Tx, blockHash chainhash.Hash, height uint32, items []peerUTXO) *httptest.Server {
	t.Helper()

	return peerFor(txs, parent, blockHash, height, items).serve(t)
}

func childRecordExists(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, parent *chainhash.Hash, n uint32) bool {
	t.Helper()

	key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySourceInternal(parent, n))
	require.NoError(t, err)

	exists, err := client.Exists(nil, key)
	require.NoError(t, err)

	return exists
}

func newIntegrationRepairer(t *testing.T, store utxo.Store, chain blockchain.ClientI, peerURL string, opts Options) (*Repairer, *bytes.Buffer) {
	t.Helper()

	out := &bytes.Buffer{}
	opts.Stdout = out

	return NewRepairer(ulogger.NewErrorTestLogger(t), test.CreateBaseTestSettings(t), store, chain, NewHTTPPeer(peerURL, nil), opts), out
}

// A mined parent with a mined and an unmined child is deleted, then rebuilt from a peer.
// The record must equal the original in every bin the pruner, the validator and block
// assembly read.
func TestIntegration_RepairRestoresPrunedParentExactly(t *testing.T) {
	client, store := startAerospike(t)
	ctx := context.Background()
	f := newFixture(t)

	require.NoError(t, store.SetBlockHeight(f.blockHeight))

	// Parent mined at blockHeight in block blockID.
	_, _, err := store.SpendAndCreate(ctx, f.parent, f.blockHeight, utxo.WithCreateOnly(), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{
		BlockID: f.blockID, BlockHeight: f.blockHeight, SubtreeIdx: 3, OnLongestChain: true,
	}))
	require.NoError(t, err)

	// Both children spend it. minedChild is then mined one block later; unminedChild stays unmined.
	_, _, err = store.SpendAndCreate(ctx, f.minedChild, f.blockHeight+1)
	require.NoError(t, err)
	_, _, err = store.SpendAndCreate(ctx, f.unminedChild, f.blockHeight+1)
	require.NoError(t, err)

	require.NoError(t, store.SetBlockHeight(f.blockHeight+1))
	_, err = store.SetMinedMulti(ctx, []*chainhash.Hash{f.minedChild.TxIDChainHash()}, utxo.MinedBlockInfo{
		BlockID: f.blockID + 1, BlockHeight: f.blockHeight + 1, OnLongestChain: true,
	})
	require.NoError(t, err)

	before := readBins(t, client, store, f.parent.TxIDChainHash())
	require.NotNil(t, before[fields.Utxos.String()])

	// The peer still holds the parent as it was; its /utxos answer comes from the real store.
	items := peerItemsFromStore(t, store, f.parent)
	require.Equal(t, f.spentItems(), items)

	// The damage: the parent is pruned while unminedChild still references it.
	require.NoError(t, store.Delete(ctx, f.parent.TxIDChainHash()))
	_, err = store.Get(ctx, f.parent.TxIDChainHash(), fields.BlockIDs)
	require.Error(t, err)

	peer := f.peerServer(t, items)
	chain := idleChainFor(f.blockHash, f.blockID, f.blockHeight)

	r, out := newIntegrationRepairer(t, store, chain, peer.URL, Options{Scan: true})

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Len(t, report.Results, 1, out.String())
	require.Equal(t, OutcomeRepaired, report.Results[0].Outcome, report.Results[0].Detail)
	require.False(t, report.Failed())
	require.Equal(t, 1, report.Scanned, "the unmined child must have been scanned")

	after := readBins(t, client, store, f.parent.TxIDChainHash())

	for _, bin := range []fields.FieldName{
		fields.Tx, fields.Utxos, fields.SpentUtxos, fields.RecordUtxos, fields.TotalExtraRecs,
		fields.BlockIDs, fields.BlockHeights, fields.SubtreeIdxs, fields.Fee, fields.SizeInBytes,
		fields.IsCoinbase, fields.Inputs, fields.External,
	} {
		require.Equal(t, before[bin.String()], after[bin.String()], "bin %s must be restored exactly", bin)
	}

	// The mined child's spend keeps its original height. The unmined child's is our tip.
	require.Equal(t, []uint32{f.blockHeight + 1, f.blockHeight + 1}, spendHeights(t, before))
	require.Equal(t, []uint32{f.blockHeight + 1, f.blockHeight + tipAbove}, spendHeights(t, after))

	require.Nil(t, after[fields.UnminedSince.String()], "a rebuilt mined parent must not look unmined")

	// The parent has a local unmined child, so it is preserved from the pruner.
	require.NotNil(t, after[fields.PreserveUntil.String()], "a parent with a local unmined child must be preserved")
	require.Nil(t, before[fields.PreserveUntil.String()])

	// The store's own read path agrees with the peer's spent state.
	got, err := store.Get(ctx, f.parent.TxIDChainHash(), fields.Utxos, fields.BlockIDs)
	require.NoError(t, err)
	require.Equal(t, []uint32{f.blockID}, got.BlockIDs)
	require.Len(t, got.SpendingDatas, 2)
	require.True(t, got.SpendingDatas[0].TxID.IsEqual(f.minedChild.TxIDChainHash()))
	require.True(t, got.SpendingDatas[1].TxID.IsEqual(f.unminedChild.TxIDChainHash()))

	// Running again is a no-op.
	report, err = r.Run(ctx)
	require.NoError(t, err)
	require.Len(t, report.Results, 0, "no missing parents remain after the repair")

	// Naming the repaired parent compares it with the peer and finds it matching.
	r2, _ := newIntegrationRepairer(t, store, chain, peer.URL, Options{TxIDs: []chainhash.Hash{*f.parent.TxIDChainHash()}})
	report, err = r2.Run(ctx)
	require.NoError(t, err)
	require.Equal(t, OutcomeAlreadyPresent, report.Results[0].Outcome, report.Results[0].Detail)

	// The mined child is pruned later. The store refuses its re-broadcast by the age of the
	// recorded spend, so a replay stamped with our tip would let it back in as unmined.
	require.NoError(t, store.Delete(ctx, f.minedChild.TxIDChainHash()))
	_, _, err = store.SpendAndCreate(ctx, f.minedChild, f.blockHeight+tipAbove+1)
	require.ErrorIs(t, err, errors.ErrUtxoSpendingTxPruned)
	_, err = store.Get(ctx, f.minedChild.TxIDChainHash(), fields.BlockIDs)
	require.ErrorIs(t, err, errors.ErrTxNotFound, "the pruned child must not come back")
}

// The peer reports an output unspent that no local child spends, so the parent is not
// rebuilt. The store's own preserve skips such a record without an error; preserve must
// write the bin itself.
func TestIntegration_ParentWithAnUnspentOutputIsRefused(t *testing.T) {
	client, store := startAerospike(t)
	ctx := context.Background()

	extra, err := bscript.NewP2PKHFromAddress(payAddress)
	require.NoError(t, err)

	f := newFixture(t, &bt.Output{Satoshis: 500, LockingScript: extra})

	require.NoError(t, store.SetBlockHeight(f.blockHeight))

	_, _, err = store.SpendAndCreate(ctx, f.parent, f.blockHeight, utxo.WithCreateOnly(), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{
		BlockID: f.blockID, BlockHeight: f.blockHeight, SubtreeIdx: 3, OnLongestChain: true,
	}))
	require.NoError(t, err)

	for _, child := range []*bt.Tx{f.minedChild, f.unminedChild} {
		_, _, err = store.SpendAndCreate(ctx, child, f.blockHeight+1)
		require.NoError(t, err)
	}

	items := peerItemsFromStore(t, store, f.parent)
	require.Equal(t, statusOK, items[2].Status)

	r, out := newIntegrationRepairer(t, store, idleChain(t, f), f.peerServer(t, items).URL, Options{Scan: true})

	until := f.blockHeight + tipAbove + r.preserveBlocks
	note, err := r.preserve(ctx, *f.parent.TxIDChainHash(), until)
	require.NoError(t, err)
	require.Contains(t, note, fmt.Sprintf("preserved until height %d", until))

	bins := readBins(t, client, store, f.parent.TxIDChainHash())
	require.EqualValues(t, until, bins[fields.PreserveUntil.String()])
	require.Nil(t, bins[fields.DeleteAtHeight.String()])

	require.NoError(t, store.Delete(ctx, f.parent.TxIDChainHash()))

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Len(t, report.Results, 1)
	require.Equal(t, OutcomeUnexplainedSpender, report.Results[0].Outcome, report.Results[0].Detail)
	require.Contains(t, report.Results[0].Detail, "output 2 is unspent at the peer")

	_, err = store.Get(ctx, f.parent.TxIDChainHash(), fields.BlockIDs)
	require.ErrorIs(t, err, errors.ErrTxNotFound, "the parent must stay absent")
}

// spendHeights decodes the spendHeights bin: four little-endian bytes per output.
func spendHeights(t *testing.T, bins aerospike.BinMap) []uint32 {
	t.Helper()

	raw, ok := bins[fields.SpendHeights.String()].([]byte)
	require.True(t, ok, "spendHeights bin is %T", bins[fields.SpendHeights.String()])

	heights := make([]uint32, 0, len(raw)/4)
	for i := 0; i+4 <= len(raw); i += 4 {
		heights = append(heights, binary.LittleEndian.Uint32(raw[i:]))
	}

	return heights
}

// TestIntegration_RepairRestoresPaginatedParent covers a parent whose outputs span the
// master record and extra pagination records (more outputs than utxoBatchSize). Spent
// state must land in the right record and the extra-record counters must be restored.
func TestIntegration_RepairRestoresPaginatedParent(t *testing.T) {
	const batchSize = 2

	client, store := startAerospike(t, func(s *settings.Settings) { s.UtxoStore.UtxoBatchSize = batchSize })
	ctx := context.Background()

	const height = uint32(500000)
	blockHash := chainhash.HashH([]byte("block-500000"))
	const blockID = uint32(77)

	require.NoError(t, store.SetBlockHeight(height))

	// Six outputs over three records (2 + 2 + 2); output 5 is OP_FALSE OP_RETURN data,
	// which the store never keeps as a UTXO.
	parent := bt.NewTx()
	require.NoError(t, parent.From(chainhash.HashH([]byte("gp-paginated")).String(), 0, "51", 60000))
	for i := 0; i < 5; i++ {
		require.NoError(t, parent.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 10000))
	}

	dataScript, err := bscript.NewFromASM("OP_FALSE OP_RETURN 68656c6c6f")
	require.NoError(t, err)
	parent.AddOutput(&bt.Output{LockingScript: dataScript, Satoshis: 0})

	_, _, err = store.SpendAndCreate(ctx, parent, height, utxo.WithCreateOnly(), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{
		BlockID: blockID, BlockHeight: height, OnLongestChain: true,
	}))
	require.NoError(t, err)

	// Spend every stored output, over the master record and both extra records.
	spenders := map[uint32]*bt.Tx{}
	for vout := range uint32(5) {
		child := bt.NewTx()
		require.NoError(t, child.From(parent.TxID(), vout, parent.Outputs[vout].LockingScript.String(), parent.Outputs[vout].Satoshis))
		require.NoError(t, child.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 9000))
		_, _, err = store.SpendAndCreate(ctx, child, height+1)
		require.NoError(t, err)
		spenders[vout] = child
	}

	masterBefore := readBins(t, client, store, parent.TxIDChainHash())
	require.Equal(t, 2, masterBefore[fields.TotalExtraRecs.String()])

	items := peerItemsFromStore(t, store, parent)

	require.NoError(t, store.Delete(ctx, parent.TxIDChainHash()))

	txs := make([]*bt.Tx, 0, 1+len(spenders))
	txs = append(txs, parent)

	for _, c := range spenders {
		txs = append(txs, c)
	}

	peer := servePeer(t, txs, parent, blockHash, height, items)
	chain := idleChainFor(blockHash, blockID, height)

	r, out := newIntegrationRepairer(t, store, chain, peer.URL, Options{TxIDs: []chainhash.Hash{*parent.TxIDChainHash()}})

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Len(t, report.Results, 1)
	require.Equal(t, OutcomeRepaired, report.Results[0].Outcome, report.Results[0].Detail)
	// Delete removed only the master, so both pagination records were stale leftovers.
	require.Contains(t, report.Results[0].Detail, "2 stale pagination record(s) removed")

	masterAfter := readBins(t, client, store, parent.TxIDChainHash())
	for _, bin := range []fields.FieldName{fields.Utxos, fields.SpentUtxos, fields.RecordUtxos, fields.TotalExtraRecs, fields.SpentExtraRecs, fields.BlockIDs, fields.BlockHeights, fields.Tx} {
		require.Equal(t, masterBefore[bin.String()], masterAfter[bin.String()], "master bin %s", bin)
	}

	got, err := store.Get(ctx, parent.TxIDChainHash(), fields.Utxos)
	require.NoError(t, err)
	require.Len(t, got.SpendingDatas, 6)
	for i := uint32(0); i < 6; i++ {
		if c, ok := spenders[i]; ok {
			require.NotNil(t, got.SpendingDatas[i], "output %d must be spent", i)
			require.True(t, got.SpendingDatas[i].TxID.IsEqual(c.TxIDChainHash()), "output %d spender", i)
		} else {
			require.Nil(t, got.SpendingDatas[i], "output %d must stay unspent", i)
		}
	}
}

// paginatedParent stores a mined five-output parent over three records (batch size 2)
// with every output spent, then deletes only its master, as a master-only prune does.
func paginatedParent(t *testing.T, store *teranode_aerospike.Store, seed string, height, blockID uint32) (*bt.Tx, []*bt.Tx, []peerUTXO) {
	t.Helper()

	ctx := context.Background()

	parent := bt.NewTx()
	require.NoError(t, parent.From(chainhash.HashH([]byte(seed)).String(), 0, "51", 60000))

	for i := 0; i < 5; i++ {
		require.NoError(t, parent.PayToAddress(payAddress, 10000))
	}

	_, _, err := store.SpendAndCreate(ctx, parent, height, utxo.WithCreateOnly(), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{
		BlockID: blockID, BlockHeight: height, OnLongestChain: true,
	}))
	require.NoError(t, err)

	spenders := make([]*bt.Tx, 0, 5)

	for vout := range uint32(5) {
		child := bt.NewTx()
		require.NoError(t, child.From(parent.TxID(), vout, parent.Outputs[vout].LockingScript.String(), parent.Outputs[vout].Satoshis))
		require.NoError(t, child.PayToAddress(payAddress, 9000))
		_, _, err = store.SpendAndCreate(ctx, child, height+1)
		require.NoError(t, err)

		spenders = append(spenders, child)
	}

	items := peerItemsFromStore(t, store, parent)

	require.NoError(t, store.Delete(ctx, parent.TxIDChainHash()))

	return parent, spenders, items
}

// failingReplayStore fails every spend replay after a successful create.
type failingReplayStore struct {
	*teranode_aerospike.Store
}

func (s failingReplayStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	o, err := utxo.ParseCreateOptions(opts...)
	if err == nil && o.SpendOnly {
		return nil, nil, errors.NewStorageError("injected replay failure")
	}

	return s.Store.SpendAndCreate(ctx, tx, blockHeight, opts...)
}

// A replay failure after the create must leave neither the master nor any pagination
// record behind, so a rerun starts from a clean hole instead of a partial record.
func TestIntegration_ReplayFailureRollsBackPaginatedParent(t *testing.T) {
	client, store := startAerospike(t, func(s *settings.Settings) { s.UtxoStore.UtxoBatchSize = 2 })
	ctx := context.Background()

	const height = uint32(600000)
	const blockID = uint32(88)
	blockHash := chainhash.HashH([]byte("block-600000"))

	require.NoError(t, store.SetBlockHeight(height))

	parent, spenders, items := paginatedParent(t, store, "gp-rollback", height, blockID)
	parentHash := parent.TxIDChainHash()

	peer := servePeer(t, append([]*bt.Tx{parent}, spenders...), parent, blockHash, height, items)
	chain := idleChainFor(blockHash, blockID, height)

	r, out := newIntegrationRepairer(t, failingReplayStore{store}, chain, peer.URL, Options{TxIDs: []chainhash.Hash{*parentHash}})

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Equal(t, OutcomeFailed, report.Results[0].Outcome)
	require.Contains(t, report.Results[0].Detail, "injected replay failure")
	require.Contains(t, report.Results[0].Detail, "record rolled back")

	_, err = store.Get(ctx, parentHash, fields.BlockIDs)
	require.Error(t, err, "the master must be gone after the rollback")
	require.False(t, childRecordExists(t, client, store, parentHash, 1), "pagination record 1 must be gone")
	require.False(t, childRecordExists(t, client, store, parentHash, 2), "pagination record 2 must be gone")

	// The rerun against a healthy store repairs it from scratch.
	r2, out2 := newIntegrationRepairer(t, store, chain, peer.URL, Options{TxIDs: []chainhash.Hash{*parentHash}})
	report, err = r2.Run(ctx)
	require.NoError(t, err, out2.String())
	require.Equal(t, OutcomeRepaired, report.Results[0].Outcome, report.Results[0].Detail)
}

// A dry run reports the stale pagination records but must not remove them.
func TestIntegration_DryRunLeavesStaleChildren(t *testing.T) {
	client, store := startAerospike(t, func(s *settings.Settings) { s.UtxoStore.UtxoBatchSize = 2 })
	ctx := context.Background()

	const height = uint32(610000)
	const blockID = uint32(89)
	blockHash := chainhash.HashH([]byte("block-610000"))

	require.NoError(t, store.SetBlockHeight(height))

	parent, spenders, items := paginatedParent(t, store, "gp-dryrun", height, blockID)
	parentHash := parent.TxIDChainHash()

	require.True(t, childRecordExists(t, client, store, parentHash, 1))

	peer := servePeer(t, append([]*bt.Tx{parent}, spenders...), parent, blockHash, height, items)

	r, out := newIntegrationRepairer(t, store, idleChainFor(blockHash, blockID, height), peer.URL, Options{TxIDs: []chainhash.Hash{*parentHash}, DryRun: true})

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Equal(t, OutcomePlanned, report.Results[0].Outcome, report.Results[0].Detail)
	require.Contains(t, report.Results[0].Detail, "2 stale pagination record(s) would be removed")

	require.True(t, childRecordExists(t, client, store, parentHash, 1), "a dry run must not remove pagination record 1")
	require.True(t, childRecordExists(t, client, store, parentHash, 2), "a dry run must not remove pagination record 2")

	_, err = store.Get(ctx, parentHash, fields.BlockIDs)
	require.Error(t, err, "a dry run must not create the master")
}

// The peer says P:0 is spent by X, which this node never received and which is not mined
// anywhere. X also spends the healthy Q:0. P is refused: it stays absent and Q:0 stays
// unspent.
func TestIntegration_UnexplainedSpenderChangesNothing(t *testing.T) {
	_, store := startAerospike(t)
	ctx := context.Background()

	const height = uint32(620000)
	const blockID = uint32(90)
	blockHash := chainhash.HashH([]byte("block-620000"))

	require.NoError(t, store.SetBlockHeight(height))

	mined := utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: height, OnLongestChain: true})

	q := bt.NewTx()
	require.NoError(t, q.From(chainhash.HashH([]byte("gp-q")).String(), 0, "51", 10000))
	require.NoError(t, q.PayToAddress(payAddress, 9000))
	_, _, err := store.SpendAndCreate(ctx, q, height, utxo.WithCreateOnly(), mined)
	require.NoError(t, err)

	p := bt.NewTx()
	require.NoError(t, p.From(chainhash.HashH([]byte("gp-p")).String(), 0, "51", 10000))
	require.NoError(t, p.PayToAddress(payAddress, 9000))

	x := bt.NewTx()
	require.NoError(t, x.From(p.TxID(), 0, p.Outputs[0].LockingScript.String(), p.Outputs[0].Satoshis))
	require.NoError(t, x.From(q.TxID(), 0, q.Outputs[0].LockingScript.String(), q.Outputs[0].Satoshis))
	require.NoError(t, x.PayToAddress(payAddress, 17000))

	items := []peerUTXO{{Vout: 0, Status: statusSpent, SpendingData: spend.NewSpendingData(x.TxIDChainHash(), 0)}}
	pr := peerFor([]*bt.Tx{p, x}, p, blockHash, height, items)
	pr.metas[x.TxID()] = unminedMeta()

	r, out := newIntegrationRepairer(t, store, idleChainFor(blockHash, blockID, height), pr.serve(t).URL, Options{TxIDs: []chainhash.Hash{*p.TxIDChainHash()}})

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Equal(t, OutcomeUnexplainedSpender, report.Results[0].Outcome, report.Results[0].Detail)

	qState := peerItemsFromStore(t, store, q)
	require.Equal(t, statusOK, qState[0].Status, "Q:0 must stay unspent")
	require.Nil(t, qState[0].SpendingData)

	_, err = store.Get(ctx, p.TxIDChainHash(), fields.BlockIDs)
	require.ErrorIs(t, err, errors.ErrTxNotFound, "P must stay absent")
}

// pruneSpender does what the pruner does when it deletes a mined spender: it records the
// spender in the deletedChildren bin of each record holding an output the spender spent,
// then deletes the spender.
func pruneSpender(t *testing.T, client *uaerospike.Client, store *teranode_aerospike.Store, spender *bt.Tx) {
	t.Helper()

	for _, in := range spender.Inputs {
		key, err := aerospike.NewKey(store.GetNamespace(), store.GetName(), uaerospike.CalculateKeySource(in.PreviousTxIDChainHash(), in.PreviousTxOutIndex, store.GetUtxoBatchSize()))
		require.NoError(t, err)

		_, aErr := client.Execute(nil, key, teranode_aerospike.LuaPackage, "addDeletedChildren", aerospike.NewValue([]interface{}{spender.TxID()}))
		require.NoError(t, aErr)
	}

	require.NoError(t, store.Delete(context.Background(), spender.TxIDChainHash()))
}

// A spender that is mined on our chain and that the pruner deleted is replayed and
// recorded as a deleted child, so a re-broadcast of it is refused instead of bringing it
// back as an unmined transaction.
func TestIntegration_PrunedSpenderIsRecordedAsDeletedChild(t *testing.T) {
	client, store := startAerospike(t)
	ctx := context.Background()

	const height = uint32(670000)
	const blockID = uint32(95)
	blockHash := chainhash.HashH([]byte("block-670000"))

	require.NoError(t, store.SetBlockHeight(height))

	p := bt.NewTx()
	require.NoError(t, p.From(chainhash.HashH([]byte("gp-pruned-spender")).String(), 0, "51", 10000))
	require.NoError(t, p.PayToAddress(payAddress, 9000))
	_, _, err := store.SpendAndCreate(ctx, p, height, utxo.WithCreateOnly(), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: height, OnLongestChain: true}))
	require.NoError(t, err)

	s := bt.NewTx()
	require.NoError(t, s.From(p.TxID(), 0, p.Outputs[0].LockingScript.String(), p.Outputs[0].Satoshis))
	require.NoError(t, s.PayToAddress(payAddress, 8000))
	_, _, err = store.SpendAndCreate(ctx, s, height+1)
	require.NoError(t, err)

	items := peerItemsFromStore(t, store, p)

	pruneSpender(t, client, store, s)
	require.NoError(t, store.Delete(ctx, p.TxIDChainHash()))

	pr := peerFor([]*bt.Tx{p, s}, p, blockHash, height, items)
	pr.metas[s.TxID()] = minedMeta(blockHash, height)

	r, out := newIntegrationRepairer(t, store, idleChainFor(blockHash, blockID, height), pr.serve(t).URL, Options{TxIDs: []chainhash.Hash{*p.TxIDChainHash()}})

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Equal(t, OutcomeRepaired, report.Results[0].Outcome, report.Results[0].Detail)
	require.Contains(t, report.Results[0].Detail, "recorded as a deleted child")

	pState := peerItemsFromStore(t, store, p)
	require.Equal(t, statusSpent, pState[0].Status)
	require.True(t, pState[0].SpendingData.TxID.IsEqual(s.TxIDChainHash()), "P:0 must be spent by S")

	bins := readBins(t, client, store, p.TxIDChainHash())
	dc, _ := bins[fields.DeletedChildren.String()].(map[interface{}]interface{})
	require.Equal(t, true, dc[s.TxID()], "S must be a deleted child of P")

	// A re-broadcast of S is refused and does not bring S back.
	_, _, err = store.SpendAndCreate(ctx, s, height+2)
	require.Error(t, err, "a re-broadcast of the pruned spender must be refused")

	_, err = store.Get(ctx, s.TxIDChainHash(), fields.BlockIDs)
	require.Error(t, err, "the pruned spender must not come back")
}

// The pruned spender is itself rebuilt in the same run, so it is not a deleted child: the
// marker would refuse a spend that belongs to a record the store holds again.
func TestIntegration_SpenderRebuiltInTheSameRunIsNotADeletedChild(t *testing.T) {
	client, store := startAerospike(t)
	ctx := context.Background()

	const height = uint32(675000)
	const blockID = uint32(98)
	blockHash := chainhash.HashH([]byte("block-675000"))

	require.NoError(t, store.SetBlockHeight(height))

	// The report order is by hash. P must sort before S, so writing in that order would
	// mark S before S is rebuilt.
	var p, s *bt.Tx

	for sats := uint64(9000); p == nil || p.TxID() > s.TxID(); sats-- {
		p = bt.NewTx()
		require.NoError(t, p.From(chainhash.HashH([]byte("gp-rebuilt-spender")).String(), 0, "51", 10000))
		require.NoError(t, p.PayToAddress(payAddress, sats))

		s = bt.NewTx()
		require.NoError(t, s.From(p.TxID(), 0, p.Outputs[0].LockingScript.String(), p.Outputs[0].Satoshis))
		require.NoError(t, s.PayToAddress(payAddress, 8000))
	}

	// S was pruned, so its output is spent too: by an unmined child that is held here.
	child := bt.NewTx()
	require.NoError(t, child.From(s.TxID(), 0, s.Outputs[0].LockingScript.String(), s.Outputs[0].Satoshis))
	require.NoError(t, child.PayToAddress(payAddress, 7000))
	_, _, err := store.SpendAndCreate(ctx, child, height+1, utxo.WithCreateOnly())
	require.NoError(t, err)

	pr := peerFor([]*bt.Tx{p, s, child}, p, blockHash, height, []peerUTXO{{Vout: 0, Status: statusSpent, SpendingData: spend.NewSpendingData(s.TxIDChainHash(), 0)}})
	pr.metas[s.TxID()] = minedMeta(blockHash, height)
	pr.utxos[s.TxID()] = []peerUTXO{{Vout: 0, Status: statusSpent, SpendingData: spend.NewSpendingData(child.TxIDChainHash(), 0)}}

	r, out := newIntegrationRepairer(t, store, idleChainFor(blockHash, blockID, height), pr.serve(t).URL, Options{TxIDs: []chainhash.Hash{*p.TxIDChainHash(), *s.TxIDChainHash()}})

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Len(t, report.Results, 2)
	require.False(t, report.Failed(), out.String())
	require.True(t, report.Results[0].Parent.IsEqual(p.TxIDChainHash()), "the report stays in hash order")

	require.Nil(t, readBins(t, client, store, p.TxIDChainHash())[fields.DeletedChildren.String()])
	require.Equal(t, statusSpent, peerItemsFromStore(t, store, p)[0].Status)
	require.Equal(t, statusSpent, peerItemsFromStore(t, store, s)[0].Status)
}

// A pruned spender that also spent another parent Q cannot be replayed: on the
// surviving Q the store refuses the re-spend of a deleted child. The parent is refused
// during planning, nothing is written, and Q is unchanged.
func TestIntegration_PrunedSpenderWithOtherParentIsRefused(t *testing.T) {
	client, store := startAerospike(t)
	ctx := context.Background()

	const height = uint32(680000)
	const blockID = uint32(96)
	blockHash := chainhash.HashH([]byte("block-680000"))

	require.NoError(t, store.SetBlockHeight(height))

	mined := utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: height, OnLongestChain: true})

	mk := func(seed string) *bt.Tx {
		tx := bt.NewTx()
		require.NoError(t, tx.From(chainhash.HashH([]byte(seed)).String(), 0, "51", 10000))
		require.NoError(t, tx.PayToAddress(payAddress, 9000))
		_, _, err := store.SpendAndCreate(ctx, tx, height, utxo.WithCreateOnly(), mined)
		require.NoError(t, err)

		return tx
	}

	p := mk("gp-p-pruned-two")
	q := mk("gp-q-pruned-two")

	s := bt.NewTx()
	require.NoError(t, s.From(p.TxID(), 0, p.Outputs[0].LockingScript.String(), p.Outputs[0].Satoshis))
	require.NoError(t, s.From(q.TxID(), 0, q.Outputs[0].LockingScript.String(), q.Outputs[0].Satoshis))
	require.NoError(t, s.PayToAddress(payAddress, 17000))
	_, _, err := store.SpendAndCreate(ctx, s, height+1)
	require.NoError(t, err)

	items := peerItemsFromStore(t, store, p)

	pruneSpender(t, client, store, s)
	require.NoError(t, store.Delete(ctx, p.TxIDChainHash()))

	pr := peerFor([]*bt.Tx{p, s}, p, blockHash, height, items)
	pr.metas[s.TxID()] = minedMeta(blockHash, height)

	r, out := newIntegrationRepairer(t, store, idleChainFor(blockHash, blockID, height), pr.serve(t).URL, Options{TxIDs: []chainhash.Hash{*p.TxIDChainHash()}})

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Equal(t, OutcomePrunedSpender, report.Results[0].Outcome, report.Results[0].Detail)

	_, err = store.Get(ctx, p.TxIDChainHash(), fields.BlockIDs)
	require.Error(t, err, "P must not be written")

	qState := peerItemsFromStore(t, store, q)
	require.Equal(t, statusSpent, qState[0].Status, "Q:0 must stay spent")
	require.True(t, qState[0].SpendingData.TxID.IsEqual(s.TxIDChainHash()), "Q:0 must stay spent by S")
}

// The txid does not cover extended input data. A spender with a wrong value on its P input
// fails the store's hash check, and the store's rollback would unspend its other input
// Q:0. The tool refuses before any write and Q:0 stays spent.
func TestIntegration_SpenderWithWrongInputDataIsRefused(t *testing.T) {
	_, store := startAerospike(t)
	ctx := context.Background()

	const height = uint32(630000)
	const blockID = uint32(91)
	blockHash := chainhash.HashH([]byte("block-630000"))

	require.NoError(t, store.SetBlockHeight(height))

	mined := utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{BlockID: blockID, BlockHeight: height, OnLongestChain: true})

	newParent := func(seed string) *bt.Tx {
		tx := bt.NewTx()
		require.NoError(t, tx.From(chainhash.HashH([]byte(seed)).String(), 0, "51", 10000))
		require.NoError(t, tx.PayToAddress(payAddress, 9000))
		_, _, err := store.SpendAndCreate(ctx, tx, height, utxo.WithCreateOnly(), mined)
		require.NoError(t, err)

		return tx
	}

	p := newParent("gp-p-wrongdata")
	q := newParent("gp-q-wrongdata")

	x := bt.NewTx()
	require.NoError(t, x.From(p.TxID(), 0, p.Outputs[0].LockingScript.String(), p.Outputs[0].Satoshis))
	require.NoError(t, x.From(q.TxID(), 0, q.Outputs[0].LockingScript.String(), q.Outputs[0].Satoshis))
	require.NoError(t, x.PayToAddress(payAddress, 17000))
	_, _, err := store.SpendAndCreate(ctx, x, height+1)
	require.NoError(t, err)

	items := peerItemsFromStore(t, store, p)
	require.NoError(t, store.Delete(ctx, p.TxIDChainHash()))

	tampered, err := bt.NewTxFromBytes(x.ExtendedBytes())
	require.NoError(t, err)
	tampered.Inputs[0].PreviousTxSatoshis++
	require.Equal(t, x.TxID(), tampered.TxID(), "the txid must not cover the extended input data")

	pr := peerFor([]*bt.Tx{p, x}, p, blockHash, height, items)
	pr.txs[x.TxID()] = tampered.ExtendedBytes()

	r, out := newIntegrationRepairer(t, store, idleChainFor(blockHash, blockID, height), pr.serve(t).URL, Options{TxIDs: []chainhash.Hash{*p.TxIDChainHash()}})

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Equal(t, OutcomeUnsafeSpender, report.Results[0].Outcome, report.Results[0].Detail)

	qState := peerItemsFromStore(t, store, q)
	require.Equal(t, statusSpent, qState[0].Status, "Q:0 must stay spent")
	require.True(t, qState[0].SpendingData.TxID.IsEqual(x.TxIDChainHash()), "Q:0 must stay spent by X")

	_, err = store.Get(ctx, p.TxIDChainHash(), fields.BlockIDs)
	require.Error(t, err, "P must not be written")
}

// A coinbase parent is rebuilt from its EF bytes with the coinbase flag and maturity
// height the store derives from the transaction, never from the peer.
func TestIntegration_RepairRestoresCoinbaseParent(t *testing.T) {
	client, store := startAerospike(t)
	ctx := context.Background()

	const height = uint32(640000)
	const blockID = uint32(92)
	blockHash := chainhash.HashH([]byte("block-640000"))

	coinbase, err := bt.NewTxFromString("01000000010000000000000000000000000000000000000000000000000000000000000000ffffffff17032dff0c2f71646c6e6b2f5e931c7f7b6199adf35e1300ffffffff01d15fa012000000001976a91417db35d440a673a218e70a5b9d07f895facf50d288ac00000000")
	require.NoError(t, err)
	require.True(t, coinbase.IsCoinbase())

	require.NoError(t, store.SetBlockHeight(height))
	_, _, err = store.SpendAndCreate(ctx, coinbase, height, utxo.WithCreateOnly(), utxo.WithMinedBlockInfo(utxo.MinedBlockInfo{
		BlockID: blockID, BlockHeight: height, OnLongestChain: true,
	}))
	require.NoError(t, err)

	// The coinbase is spent once it is mature, as every output of a pruned parent is.
	const matureHeight = height + 200

	require.NoError(t, store.SetBlockHeight(matureHeight))

	child := bt.NewTx()
	require.NoError(t, child.From(coinbase.TxID(), 0, coinbase.Outputs[0].LockingScript.String(), coinbase.Outputs[0].Satoshis))
	require.NoError(t, child.PayToAddress(payAddress, 9000))
	_, _, err = store.SpendAndCreate(ctx, child, matureHeight)
	require.NoError(t, err)

	before := readBins(t, client, store, coinbase.TxIDChainHash())
	require.Equal(t, true, before[fields.IsCoinbase.String()])
	require.NotNil(t, before[fields.SpendingHeight.String()], "a coinbase record carries its maturity height")

	items := peerItemsFromStore(t, store, coinbase)
	require.Equal(t, statusSpent, items[0].Status)

	require.NoError(t, store.Delete(ctx, coinbase.TxIDChainHash()))

	peer := servePeer(t, []*bt.Tx{coinbase, child}, coinbase, blockHash, height, items)

	r, out := newIntegrationRepairer(t, store, idleChainFor(blockHash, blockID, height), peer.URL, Options{TxIDs: []chainhash.Hash{*coinbase.TxIDChainHash()}})

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Equal(t, OutcomeRepaired, report.Results[0].Outcome, report.Results[0].Detail)

	after := readBins(t, client, store, coinbase.TxIDChainHash())
	for _, bin := range []fields.FieldName{fields.IsCoinbase, fields.SpendingHeight, fields.Utxos, fields.BlockIDs, fields.BlockHeights, fields.Tx} {
		require.Equal(t, before[bin.String()], after[bin.String()], "bin %s must be restored exactly", bin)
	}
}

// orphaningCreateStore makes the create fail after it has written the pagination
// records but not the master, the partial state a paginated create can leave.
type orphaningCreateStore struct {
	*teranode_aerospike.Store
}

func (s orphaningCreateStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	o, err := utxo.ParseCreateOptions(opts...)
	if err != nil || !o.CreateOnly {
		return s.Store.SpendAndCreate(ctx, tx, blockHeight, opts...)
	}

	if _, _, err := s.Store.SpendAndCreate(ctx, tx, blockHeight, opts...); err != nil {
		return nil, nil, err
	}

	if err := s.Delete(ctx, tx.TxIDChainHash()); err != nil {
		return nil, nil, err
	}

	return nil, nil, errors.NewStorageError("injected create failure after a partial write")
}

// A create that fails after a partial write is rolled back too, including pagination
// records whose master never landed, which DeleteComplete cannot find on its own.
func TestIntegration_CreateFailureSweepsOrphanedChildren(t *testing.T) {
	client, store := startAerospike(t, func(s *settings.Settings) { s.UtxoStore.UtxoBatchSize = 2 })
	ctx := context.Background()

	const height = uint32(650000)
	const blockID = uint32(93)
	blockHash := chainhash.HashH([]byte("block-650000"))

	require.NoError(t, store.SetBlockHeight(height))

	parent, spenders, items := paginatedParent(t, store, "gp-orphans", height, blockID)
	parentHash := parent.TxIDChainHash()

	peer := servePeer(t, append([]*bt.Tx{parent}, spenders...), parent, blockHash, height, items)

	r, out := newIntegrationRepairer(t, orphaningCreateStore{store}, idleChainFor(blockHash, blockID, height), peer.URL, Options{TxIDs: []chainhash.Hash{*parentHash}})

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Equal(t, OutcomeFailed, report.Results[0].Outcome)
	require.Contains(t, report.Results[0].Detail, "injected create failure")
	require.Contains(t, report.Results[0].Detail, "record rolled back")

	_, err = store.Get(ctx, parentHash, fields.BlockIDs)
	require.Error(t, err, "no master may remain")
	require.False(t, childRecordExists(t, client, store, parentHash, 1), "orphaned pagination record 1 must be swept")
	require.False(t, childRecordExists(t, client, store, parentHash, 2), "orphaned pagination record 2 must be swept")
}

// flagLeftStore finishes the create, then leaves the master as a failed clear does: with
// the creating flag set. With locked, another attempt still holds the creation lock.
type flagLeftStore struct {
	*teranode_aerospike.Store
	locked bool
}

func (s flagLeftStore) SpendAndCreate(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (*meta.Data, []*utxo.Spend, error) {
	if _, _, err := s.Store.SpendAndCreate(ctx, tx, blockHeight, opts...); err != nil {
		return nil, nil, err
	}

	put := func(source []byte, bin string) error {
		key, err := aerospike.NewKey(s.GetNamespace(), s.GetName(), source)
		if err != nil {
			return err
		}

		if err := s.GetClient().Put(nil, key, aerospike.BinMap{bin: true}); err != nil {
			return err
		}

		return nil
	}

	if err := put(tx.TxIDChainHash()[:], fields.Creating.String()); err != nil {
		return nil, nil, err
	}

	if s.locked {
		if err := put(uaerospike.CalculateKeySourceInternal(tx.TxIDChainHash(), teranode_aerospike.LockRecordIndex), "lock"); err != nil {
			return nil, nil, err
		}
	}

	return nil, nil, utxo.MarkCreateOutcomeUnknown(errors.NewStorageError("creating flag was not cleared"))
}

// A create that ended with the flag set is swept, pages included, unless a creation lock
// shows that another attempt may still be writing.
func TestIntegration_CreateThatLeftTheFlagSet(t *testing.T) {
	client, store := startAerospike(t, func(s *settings.Settings) { s.UtxoStore.UtxoBatchSize = 2 })
	ctx := context.Background()

	const height = uint32(655000)
	const blockID = uint32(94)
	blockHash := chainhash.HashH([]byte("block-655000"))

	require.NoError(t, store.SetBlockHeight(height))

	for _, locked := range []bool{false, true} {
		t.Run(fmt.Sprintf("locked %t", locked), func(t *testing.T) {
			parent, spenders, items := paginatedParent(t, store, fmt.Sprintf("gp-flag-%t", locked), height, blockID)
			parentHash := parent.TxIDChainHash()

			peer := servePeer(t, append([]*bt.Tx{parent}, spenders...), parent, blockHash, height, items)

			r, out := newIntegrationRepairer(t, flagLeftStore{store, locked}, idleChainFor(blockHash, blockID, height), peer.URL, Options{TxIDs: []chainhash.Hash{*parentHash}})
			r.settlePoll = 10 * time.Millisecond
			r.settleGrace = 50 * time.Millisecond
			r.settleWait = 500 * time.Millisecond

			report, err := r.Run(ctx)
			require.NoError(t, err, out.String())
			require.Equal(t, OutcomeFailed, report.Results[0].Outcome)

			if locked {
				require.Contains(t, report.Results[0].Detail, "CREATE STILL IN FLIGHT")
			} else {
				require.Contains(t, report.Results[0].Detail, "record rolled back")
			}

			_, err = store.Get(ctx, parentHash, fields.BlockIDs)
			require.Equal(t, locked, err == nil, "master present")
			require.Equal(t, locked, childRecordExists(t, client, store, parentHash, 1), "pagination record 1 present")
			require.Equal(t, locked, childRecordExists(t, client, store, parentHash, 2), "pagination record 2 present")
		})
	}
}

// ?logging=true wraps the store in the storelogger. The stale-record check must see
// through it, not skip silently.
func TestIntegration_StaleChildrenAreFoundThroughTheLoggerWrapper(t *testing.T) {
	client, store := startAerospike(t, func(s *settings.Settings) { s.UtxoStore.UtxoBatchSize = 2 })
	ctx := context.Background()

	const height = uint32(690000)
	const blockID = uint32(97)
	blockHash := chainhash.HashH([]byte("block-690000"))

	require.NoError(t, store.SetBlockHeight(height))

	parent, spenders, items := paginatedParent(t, store, "gp-wrapped", height, blockID)
	parentHash := parent.TxIDChainHash()

	peer := servePeer(t, append([]*bt.Tx{parent}, spenders...), parent, blockHash, height, items)
	wrapped := utxologger.New(ctx, ulogger.NewErrorTestLogger(t), store)

	r, out := newIntegrationRepairer(t, wrapped, idleChainFor(blockHash, blockID, height), peer.URL, Options{TxIDs: []chainhash.Hash{*parentHash}, DryRun: true})

	report, err := r.Run(ctx)
	require.NoError(t, err, out.String())
	require.Equal(t, OutcomePlanned, report.Results[0].Outcome, report.Results[0].Detail)
	require.Contains(t, report.Results[0].Detail, "2 stale pagination record(s) would be removed")
	require.True(t, childRecordExists(t, client, store, parentHash, 1))
}
