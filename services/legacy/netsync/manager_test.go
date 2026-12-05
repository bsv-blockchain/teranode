// Copyright (c) 2017 The btcsuite developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package netsync

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-batcher/v2"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	blockchain2 "github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation"
	"github.com/bsv-blockchain/teranode/services/legacy/bsvutil"
	"github.com/bsv-blockchain/teranode/services/legacy/peer"
	"github.com/bsv-blockchain/teranode/services/legacy/txscript"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blob_memory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/txmetacache"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/test/utils/transactions"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/kafka"
	kafkamessage "github.com/bsv-blockchain/teranode/util/kafka/kafka_message"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// nullTime is an empty time defined for convenience
var nullTime time.Time

type testConfig struct {
	dbName      string
	chainParams *chaincfg.Params
}

type testContext struct {
	cfg          testConfig
	peerNotifier *MockPeerNotifier
	syncManager  *SyncManager
}

func (tc *testContext) Setup(t *testing.T, config *testConfig) error {
	tc.cfg = *config

	tSettings := test.CreateBaseTestSettings(t)

	peerNotifier := NewMockPeerNotifier()

	storeURL, _ := url.Parse("sqlitememory://")

	blockchainStore, err := blockchainstore.NewStore(ulogger.TestLogger{}, storeURL, tSettings)
	if err != nil {
		return errors.NewServiceError("failed to create blockchain store", err)
	}

	blockchainClient, err := blockchain2.NewLocalClient(ulogger.TestLogger{}, tSettings, blockchainStore, nil, nil)
	if err != nil {
		return errors.NewServiceError("failed to create blockchain client", err)
	}

	blockAssemblyClient, err := blockassembly.NewClient(context.Background(), ulogger.TestLogger{}, tSettings)
	if err != nil {
		return errors.NewServiceError("failed to create block assembly client", err)
	}

	ctx := context.Background()

	logger := ulogger.TestLogger{}

	utxoStoreURL, err := url.Parse("sqlitememory:///test")
	if err != nil {
		return errors.NewServiceError("failed to create utxo store", err)
	}

	utxoStore, err := sql.New(ctx, logger, tSettings, utxoStoreURL)
	if err != nil {
		return errors.NewServiceError("failed to create utxo store", err)
	}

	validatorClient, err := validator.New(context.Background(), ulogger.TestLogger{}, tSettings, utxoStore, nil, nil, nil, blockAssemblyClient, nil)
	if err != nil {
		return errors.NewServiceError("failed to create validator client", err)
	}

	subtreeStore := blob_memory.New()

	// A real file-backed temp store, because the out-of-order block park needs a
	// store whose contents a restart could enumerate — anything else and the park
	// switches itself off.
	tempStoreURL, err := url.Parse("file://" + t.TempDir())
	if err != nil {
		return errors.NewServiceError("failed to parse temp store url", err)
	}

	tSettings.Legacy.TempStore = tempStoreURL

	tempStore, err := blob.NewStore(ulogger.TestLogger{}, tempStoreURL)
	if err != nil {
		return errors.NewServiceError("failed to create temp store", err)
	}

	subtreeValidation := &subtreevalidation.MockSubtreeValidation{}

	blockvalidationClient, err := blockvalidation.NewClient(context.Background(), ulogger.TestLogger{}, tSettings, "manager_test")
	if err != nil {
		return errors.NewServiceError("failed to create block validation client", err)
	}

	syncMgr, err := New(context.Background(),
		ulogger.TestLogger{},
		tSettings,
		Dependencies{
			BlockchainClient:  blockchainClient,
			ValidationClient:  validatorClient,
			UtxoStore:         utxoStore,
			SubtreeStore:      subtreeStore,
			TempStore:         tempStore,
			SubtreeValidation: subtreeValidation,
			BlockValidation:   blockvalidationClient,
			BlockAssembly:     nil,
		},
		&Config{
			PeerNotifier: peerNotifier,
			ChainParams:  tc.cfg.chainParams,
			MaxPeers:     8,
		})
	if err != nil {
		return errors.NewServiceError("failed to create SyncManager", err)
	}

	tc.syncManager = syncMgr
	tc.peerNotifier = peerNotifier

	return nil
}

func (tc *testContext) Teardown() {
}

// TestPeerConnections tests that the SyncManager tracks the set of connected
// peers.
func TestPeerConnections(t *testing.T) {
	chainParams := &chaincfg.MainNetParams

	var ctx testContext

	err := ctx.Setup(t, &testConfig{
		dbName:      "TestPeerConnections",
		chainParams: chainParams,
	})
	if err != nil {
		t.Fatal(err)
	}

	defer ctx.Teardown()

	syncMgr := ctx.syncManager
	syncMgr.Start()

	peerCfg := peer.Config{
		Listeners:        peer.MessageListeners{},
		UserAgentName:    "btcdtest",
		UserAgentVersion: "1.0",
		ChainParams:      chainParams,
		Services:         0,
	}

	_, localNode1, err := MakeConnectedPeers(t, peerCfg, peerCfg, 0)
	if err != nil {
		t.Fatal(err)
	}

	// Used to synchronize with calls to SyncManager
	syncChan := make(chan struct{})

	// Register the peer with the sync manager. SyncManager should not start
	// syncing from this peer because it is not a full node.
	syncMgr.NewPeer(localNode1, syncChan)
	select {
	case <-syncChan:
	case <-time.After(30 * time.Second):
		t.Fatalf("Timeout waiting for sync manager to register peer %d",
			localNode1.ID())
	}

	if syncMgr.SyncPeerID() != 0 {
		t.Fatalf("Sync manager is syncing from an unexpected peer %d",
			syncMgr.SyncPeerID())
	}

	// Now connect the SyncManager to a full node, which it should start syncing
	// from.
	peerCfg.Services = wire.SFNodeNetwork

	_, localNode2, err := MakeConnectedPeers(t, peerCfg, peerCfg, 1)
	if err != nil {
		t.Fatal(err)
	}

	localNode2.UpdateLastBlockHeight(100)

	syncMgr.NewPeer(localNode2, syncChan)
	select {
	case <-syncChan:
	case <-time.After(time.Second):
		t.Fatalf("Timeout waiting for sync manager to register peer %d",
			localNode2.ID())
	}

	if syncMgr.SyncPeerID() != localNode2.ID() {
		t.Fatalf("Expected sync manager to be syncing from peer %d got %d",
			localNode2.ID(), syncMgr.SyncPeerID())
	}

	// Register another full node peer with the manager. Even though the new
	// peer is a valid sync peer, manager should not change from the first one.
	_, localNode3, err := MakeConnectedPeers(t, peerCfg, peerCfg, 2)
	if err != nil {
		t.Fatal(err)
	}

	localNode3.UpdateLastBlockHeight(100)

	syncMgr.NewPeer(localNode3, syncChan)
	select {
	case <-syncChan:
	case <-time.After(time.Second):
		t.Fatalf("Timeout waiting for sync manager to register peer %d",
			localNode3.ID())
	}

	if syncMgr.SyncPeerID() != localNode2.ID() {
		t.Fatalf("Sync manager is syncing from an unexpected peer %d; "+
			"expected %d", syncMgr.SyncPeerID(), localNode2.ID())
	}

	// SyncManager should unregister peer when it is done. When sync peer drops,
	// manager should start syncing from another valid peer.
	syncMgr.DonePeer(localNode2, syncChan)
	select {
	case <-syncChan:
	case <-time.After(time.Second):
		t.Fatalf("Timeout waiting for sync manager to unregister peer %d",
			localNode2.ID())
	}

	if syncMgr.SyncPeerID() != localNode3.ID() {
		t.Fatalf("Expected sync manager to be syncing from peer %d",
			localNode3.ID())
	}

	// Expect SyncManager to stop syncing when last valid peer is disconnected.
	syncMgr.DonePeer(localNode3, syncChan)
	select {
	case <-syncChan:
	case <-time.After(time.Second):
		t.Fatalf("Timeout waiting for sync manager to unregister peer %d",
			localNode3.ID())
	}

	if syncMgr.SyncPeerID() != 0 {
		t.Fatalf("Expected sync manager to stop syncing after peer disconnect")
	}

	err = syncMgr.Stop()
	if err != nil {
		t.Fatalf("failed to stop SyncManager: %v", err)
	}
}

func TestSyncManager_QueueInv(t *testing.T) {
	t.Run("empty message - no kafka", func(t *testing.T) {
		msgChan := make(chan interface{})
		sm := SyncManager{
			msgChan: msgChan,
		}

		wg := sync.WaitGroup{}
		wg.Add(1)

		go func() {
			msg := <-msgChan
			invMsg, ok := msg.(*invMsg)
			require.True(t, ok)
			assert.Len(t, invMsg.inv.InvList, 0)
			wg.Done()
		}()

		sm.QueueInv(&wire.MsgInv{}, nil)

		wg.Wait()
	})

	t.Run("tx message", func(t *testing.T) {
		msgChan, legacyKafkaInvCh, sm, smPeer := setupQueueInvTests()

		wg := sync.WaitGroup{}
		wg.Add(1)

		go func() {
			// no message should be sent here
			msg := <-msgChan
			require.Nil(t, msg)
		}()

		go func() {
			msg := <-legacyKafkaInvCh

			var value kafkamessage.KafkaInvTopicMessage
			err := proto.Unmarshal(msg.Value, &value)
			require.NoError(t, err)

			wireInvMsg, err := sm.newInvFromKafkaMessage(&value)
			require.NoError(t, err)
			assert.Len(t, wireInvMsg.inv.InvList, 2)
			wg.Done()
		}()

		inv := &wire.MsgInv{}
		err := inv.AddInvVect(&wire.InvVect{Type: wire.InvTypeTx, Hash: chainhash.Hash{}})
		require.NoError(t, err)
		err = inv.AddInvVect(&wire.InvVect{Type: wire.InvTypeTx, Hash: chainhash.Hash{}})
		require.NoError(t, err)

		sm.QueueInv(inv, smPeer)

		wg.Wait()
	})

	t.Run("block message", func(t *testing.T) {
		msgChan, legacyKafkaInvCh, sm, smPeer := setupQueueInvTests()

		wg := sync.WaitGroup{}
		wg.Add(1)

		go func() {
			msg := <-msgChan
			wireInvMsg, ok := msg.(*invMsg)
			require.True(t, ok)
			assert.Len(t, wireInvMsg.inv.InvList, 2)
			wg.Done()
		}()

		go func() {
			msg := <-legacyKafkaInvCh
			require.Nil(t, msg)
		}()

		inv := &wire.MsgInv{}
		err := inv.AddInvVect(&wire.InvVect{Type: wire.InvTypeBlock, Hash: chainhash.Hash{}})
		require.NoError(t, err)
		err = inv.AddInvVect(&wire.InvVect{Type: wire.InvTypeBlock, Hash: chainhash.Hash{}})
		require.NoError(t, err)

		sm.QueueInv(inv, smPeer)

		wg.Wait()
	})

	t.Run("mixed message", func(t *testing.T) {
		msgChan, legacyKafkaInvCh, sm, smPeer := setupQueueInvTests()

		wg := sync.WaitGroup{}
		wg.Add(2)

		go func() {
			// no message should be sent here
			msg := <-msgChan
			wireInvMsg, ok := msg.(*invMsg)
			require.True(t, ok)
			assert.Len(t, wireInvMsg.inv.InvList, 1)
			wg.Done()
		}()

		go func() {
			msg := <-legacyKafkaInvCh

			var value kafkamessage.KafkaInvTopicMessage
			err := proto.Unmarshal(msg.Value, &value)
			require.NoError(t, err)

			wireInvMsg, err := sm.newInvFromKafkaMessage(&value)
			require.NoError(t, err)
			assert.Len(t, wireInvMsg.inv.InvList, 1)
			wg.Done()
		}()

		inv := &wire.MsgInv{}
		err := inv.AddInvVect(&wire.InvVect{Type: wire.InvTypeBlock, Hash: chainhash.Hash{}})
		require.NoError(t, err)
		err = inv.AddInvVect(&wire.InvVect{Type: wire.InvTypeTx, Hash: chainhash.Hash{}})
		require.NoError(t, err)

		sm.QueueInv(inv, smPeer)

		wg.Wait()
	})
}

func setupQueueInvTests() (chan interface{}, chan *kafka.Message, *SyncManager, *peer.Peer) {
	msgChan := make(chan interface{})
	legacyKafkaInvCh := make(chan *kafka.Message)

	sm := SyncManager{
		msgChan:          msgChan,
		legacyKafkaInvCh: legacyKafkaInvCh,
		logger:           ulogger.TestLogger{},
		peerStates:       txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
	}

	smPeer := &peer.Peer{}
	sm.peerStates.Set(smPeer, &peerSyncState{})

	return msgChan, legacyKafkaInvCh, &sm, smPeer
}

func TestSendDuringShutdown(t *testing.T) {
	t.Run("open channel delivers", func(t *testing.T) {
		ch := make(chan int, 1)
		require.True(t, sendDuringShutdown(ch, 7))
		require.Equal(t, 7, <-ch)
	})

	t.Run("closed channel drops without panic", func(t *testing.T) {
		ch := make(chan int)
		close(ch)
		require.NotPanics(t, func() {
			require.False(t, sendDuringShutdown(ch, 1))
		})
	})
}

// TestQueueInv_NoPanicWhenChannelsClosedDuringShutdown reproduces the shutdown
// race that previously crashed the process: inv delivery runs on a peer
// goroutine (OnInv -> QueueInv) while teardown closes the target channels — the
// kafka async producer closes legacyKafkaInvCh in its Stop(), and the block
// handler stops draining msgChan. QueueInv's shutdown-flag check cannot make the
// subsequent send atomic against that close, so a late inv hit a closed channel
// and panicked. The send must now drop the inv instead.
func TestQueueInv_NoPanicWhenChannelsClosedDuringShutdown(t *testing.T) {
	t.Run("tx inv after legacyKafkaInvCh closed", func(t *testing.T) {
		_, legacyKafkaInvCh, sm, smPeer := setupQueueInvTests()
		close(legacyKafkaInvCh)

		inv := &wire.MsgInv{}
		require.NoError(t, inv.AddInvVect(&wire.InvVect{Type: wire.InvTypeTx, Hash: chainhash.Hash{}}))

		require.NotPanics(t, func() { sm.QueueInv(inv, smPeer) })
	})

	t.Run("block inv after msgChan closed", func(t *testing.T) {
		msgChan, _, sm, smPeer := setupQueueInvTests()
		close(msgChan)

		inv := &wire.MsgInv{}
		require.NoError(t, inv.AddInvVect(&wire.InvVect{Type: wire.InvTypeBlock, Hash: chainhash.Hash{}}))

		require.NotPanics(t, func() { sm.QueueInv(inv, smPeer) })
	})

	t.Run("non-kafka path after msgChan closed", func(t *testing.T) {
		msgChan, _, sm, smPeer := setupQueueInvTests()
		sm.legacyKafkaInvCh = nil // exercise the else branch
		close(msgChan)

		inv := &wire.MsgInv{}
		require.NoError(t, inv.AddInvVect(&wire.InvVect{Type: wire.InvTypeTx, Hash: chainhash.Hash{}}))

		require.NotPanics(t, func() { sm.QueueInv(inv, smPeer) })
	})
}

type msgChans struct {
	memPoolChan    chan *wire.MsgMemPool
	txChan         chan *wire.MsgTx
	blockChan      chan *wire.MsgBlock
	invChan        chan *wire.MsgInv
	headersChan    chan *wire.MsgHeaders
	getDataChan    chan *wire.MsgGetData
	getBlocksChan  chan *wire.MsgGetBlocks
	getHeadersChan chan *wire.MsgGetHeaders
	rejectChan     chan *wire.MsgReject
}

func newMessageChans() *msgChans {
	var instance msgChans
	instance.memPoolChan = make(chan *wire.MsgMemPool)
	instance.txChan = make(chan *wire.MsgTx)
	instance.blockChan = make(chan *wire.MsgBlock)
	instance.invChan = make(chan *wire.MsgInv)
	instance.headersChan = make(chan *wire.MsgHeaders)
	instance.getDataChan = make(chan *wire.MsgGetData)
	instance.getBlocksChan = make(chan *wire.MsgGetBlocks)
	instance.getHeadersChan = make(chan *wire.MsgGetHeaders)
	instance.rejectChan = make(chan *wire.MsgReject)

	return &instance
}

func buildBlockInv(blocks ...*bsvutil.Block) *wire.MsgInv {
	msg := wire.NewMsgInv()

	for _, block := range blocks {
		invVect := wire.NewInvVect(wire.InvTypeBlock, block.Hash())
		_ = msg.AddInvVect(invVect)
	}

	return msg
}

// createSpendingTx constructs a transaction spending from the provided one
// which sends the entire value of one output to the given address.
func createSpendingTx(prevTx *bsvutil.Tx, index uint32, scriptSig []byte, address bsvutil.Address) (*bsvutil.Tx, error) {
	scriptPubKey, err := txscript.PayToAddrScript(address)
	if err != nil {
		return nil, err
	}

	prevTxMsg := prevTx.MsgTx()
	prevOut := prevTxMsg.TxOut[index]
	prevOutPoint := &wire.OutPoint{Hash: prevTxMsg.TxHash(), Index: index}

	spendTx := wire.NewMsgTx(1)
	spendTx.AddTxIn(wire.NewTxIn(prevOutPoint, scriptSig))
	spendTx.AddTxOut(wire.NewTxOut(prevOut.Value, scriptPubKey))

	return bsvutil.NewTx(spendTx), nil
}

func TestHandleCheckSyncPeer_HeadersFirstMode(t *testing.T) {
	t.Run("headers-first mode detects last block time violation", func(t *testing.T) {
		sp := &peer.Peer{} // zero-value peer is sufficient for this test
		sps := &syncPeerState{
			lastBlockTime: time.Now().Add(-10 * time.Minute), // way past maxLastBlockTime (3 min)
			ticks:         1,                                 // non-zero so validNetworkSpeed runs
		}

		sm := &SyncManager{
			logger:     ulogger.TestLogger{},
			peerStates: txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
		}
		sm.storeSyncPeer(sp, sps)
		sm.headersFirstMode.Store(true)
		sm.peerStates.Set(sp, &peerSyncState{})

		// Last-block-time violations are no longer skipped during headers-first mode.
		// The violation is detected and the peer rotation path is entered, which panics
		// here because the test uses a minimal SyncManager without full peer setup.
		assert.Panics(t, func() {
			sm.handleCheckSyncPeer()
		})
	})

	t.Run("headers-first mode skips network speed violation", func(t *testing.T) {
		sp := &peer.Peer{}
		sps := &syncPeerState{
			lastBlockTime: time.Now(), // recent — no time violation
			ticks:         1,
			violations:    maxNetworkViolations, // at violation threshold
		}

		sm := &SyncManager{
			logger:                  ulogger.TestLogger{},
			peerStates:              txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
			minSyncPeerNetworkSpeed: 1000, // high threshold to ensure violation
		}
		sm.storeSyncPeer(sp, sps)
		sm.headersFirstMode.Store(true)
		sm.peerStates.Set(sp, &peerSyncState{})

		sm.handleCheckSyncPeer()

		assert.Equal(t, sp, sm.loadSyncPeer())
	})

	t.Run("normal mode retains peer when no violations", func(t *testing.T) {
		sp := &peer.Peer{}
		sps := &syncPeerState{
			lastBlockTime: time.Now(), // recent — no violation
			ticks:         1,
		}

		sm := &SyncManager{
			logger:     ulogger.TestLogger{},
			peerStates: txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
		}
		sm.storeSyncPeer(sp, sps)
		sm.headersFirstMode.Store(false) // normal mode
		sm.peerStates.Set(sp, &peerSyncState{})

		sm.handleCheckSyncPeer()

		// No violations, sync peer should still be set
		assert.Equal(t, sp, sm.loadSyncPeer())
	})

	t.Run("headers-first mode keeps actively-downloading peer despite last-block-time", func(t *testing.T) {
		sp := &peer.Peer{}
		sps := &syncPeerState{
			lastBlockTime:          time.Now().Add(-10 * time.Minute), // past maxLastBlockTime
			ticks:                  1,
			assocReadBytes:         10 * 1024 * 1024, // 10 MB pulled in over the last tick
			assocReadBytesLastTick: 0,
		}

		sm := &SyncManager{
			logger:                  ulogger.TestLogger{},
			peerStates:              txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
			minSyncPeerNetworkSpeed: 51200,
		}
		sm.storeSyncPeer(sp, sps)
		sm.headersFirstMode.Store(true)
		sm.peerStates.Set(sp, &peerSyncState{})

		// A large block is still streaming in (healthy association throughput),
		// so the peer must NOT be rotated even though no block completed within
		// maxLastBlockTime. If it rotated, the minimal SyncManager would panic.
		require.NotPanics(t, func() { sm.handleCheckSyncPeer() })
		assert.Equal(t, sp, sm.loadSyncPeer())
	})

	t.Run("rotates a slow-drip peer once past the wall-clock cap", func(t *testing.T) {
		sp := &peer.Peer{}
		sps := &syncPeerState{
			// No completed block for longer than peer.MaxBlockDownloadTime.
			lastBlockTime:          time.Now().Add(-peer.MaxBlockDownloadTime - time.Minute),
			ticks:                  1,
			assocReadBytes:         10 * 1024 * 1024, // still "healthy" throughput
			assocReadBytesLastTick: 0,
		}

		sm := &SyncManager{
			logger:                  ulogger.TestLogger{},
			peerStates:              txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
			minSyncPeerNetworkSpeed: 51200,
		}
		sm.storeSyncPeer(sp, sps)
		sm.headersFirstMode.Store(true)
		sm.peerStates.Set(sp, &peerSyncState{})

		// Past the cap, throughput no longer protects the peer — it is rotated
		// (which panics in this minimal SyncManager).
		assert.Panics(t, func() { sm.handleCheckSyncPeer() })
	})
}

// TestProcessTXmetaBatchMessage_SkipsInBlockTx verifies the tx announce path
// drops txmeta entries flagged InBlock. The txmeta Kafka topic carries every
// validated transaction — including those that arrived as part of a block or
// announced subtree (block validation, subtree validation, legacy sync, which
// feed the subtree-validation cache) — and announcing those as fresh mempool
// txs floods peers with getdata for transactions that are long mined and
// often already pruned.
func TestProcessTXmetaBatchMessage_SkipsInBlockTx(t *testing.T) {
	inBlockHash := chainhash.Hash{0xAA}
	mempoolHash := chainhash.Hash{0xBB}

	inBlockBytes, err := (&meta.Data{Fee: 1, SizeInBytes: 100, InBlock: true}).MetaBytes()
	require.NoError(t, err)

	mempoolBytes, err := (&meta.Data{Fee: 2, SizeInBytes: 200}).MetaBytes()
	require.NoError(t, err)

	// Build a v1 wire message with both entries.
	buf := new(bytes.Buffer)
	require.NoError(t, binary.Write(buf, binary.LittleEndian, uint32(2)))

	for _, entry := range []struct {
		hash    chainhash.Hash
		content []byte
	}{
		{inBlockHash, inBlockBytes},
		{mempoolHash, mempoolBytes},
	} {
		buf.Write(entry.hash[:])
		buf.WriteByte(txmetacache.WireActionADD)
		require.NoError(t, binary.Write(buf, binary.LittleEndian, uint32(len(entry.content))))
		buf.Write(entry.content)
	}

	var (
		mu        sync.Mutex
		announced []chainhash.Hash
	)

	sm := &SyncManager{logger: ulogger.TestLogger{}}
	sm.txAnnounceBatcher = batcher.NewWithDeduplicationAndPool[TxHashAndFee](10, 10*time.Millisecond, func(batch []*TxHashAndFee) {
		mu.Lock()
		defer mu.Unlock()
		for _, item := range batch {
			announced = append(announced, item.TxHash)
		}
	}, true)

	require.NoError(t, sm.processTXmetaBatchMessage(buf.Bytes()))

	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(announced) > 0
	}, 2*time.Second, 10*time.Millisecond, "expected the mempool tx to be announced")

	// Give the batcher one more flush window so a wrongly-announced in-block
	// tx would have surfaced.
	time.Sleep(50 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, []chainhash.Hash{mempoolHash}, announced, "only the mempool tx must be announced")
}

func TestHasHealthyDownloadThroughput(t *testing.T) {
	const minSpeed = 51200 // 50 KiB/s, matches default minSyncPeerNetworkSpeed

	t.Run("no prior sample", func(t *testing.T) {
		sps := &syncPeerState{ticks: 0, assocReadBytes: 10 * 1024 * 1024}
		require.False(t, sps.hasHealthyDownloadThroughput(minSpeed))
	})

	t.Run("no bytes moved is never healthy, even with zero threshold", func(t *testing.T) {
		sps := &syncPeerState{ticks: 1, assocReadBytes: 100, assocReadBytesLastTick: 100}
		require.False(t, sps.hasHealthyDownloadThroughput(0))
	})

	t.Run("chatter below threshold", func(t *testing.T) {
		// ~33 B/s over a 30s tick — far below 50 KiB/s.
		sps := &syncPeerState{ticks: 1, assocReadBytes: 1000, assocReadBytesLastTick: 0}
		require.False(t, sps.hasHealthyDownloadThroughput(minSpeed))
	})

	t.Run("active download above threshold", func(t *testing.T) {
		// 10 MB over the tick — well above 50 KiB/s.
		sps := &syncPeerState{ticks: 1, assocReadBytes: 10 * 1024 * 1024, assocReadBytesLastTick: 0}
		require.True(t, sps.hasHealthyDownloadThroughput(minSpeed))
	})

	t.Run("counter decrease (stream removed) is not healthy", func(t *testing.T) {
		// A stream dropped between samples, so the association sum fell. The
		// unsigned subtraction must not wrap to a huge "healthy" value.
		sps := &syncPeerState{ticks: 2, assocReadBytes: 1000, assocReadBytesLastTick: 10 * 1024 * 1024}
		require.False(t, sps.hasHealthyDownloadThroughput(minSpeed))
	})
}

// TestSyncPeerStateFor verifies the last-block-time refresh matches not just the
// sync peer itself but any stream of its association — under BlockPriority the
// block is delivered on the DATA1 stream peer, not the GENERAL sync peer.
func TestSyncPeerStateFor(t *testing.T) {
	general := &peer.Peer{}
	sps := &syncPeerState{lastBlockTime: time.Now()}

	sm := &SyncManager{
		logger:     ulogger.TestLogger{},
		peerStates: txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
	}
	sm.storeSyncPeer(general, sps)

	assoc := peer.NewAssociation([]byte{0x01}, general)
	general.SetAssociation(assoc)

	// The DATA1 stream peer is a different Peer sharing the same association.
	data1 := &peer.Peer{}
	require.True(t, assoc.AddStream(wire.StreamTypeData1, data1))
	data1.SetAssociation(assoc)

	t.Run("sync peer itself matches", func(t *testing.T) {
		got, ok := sm.syncPeerStateFor(general)
		require.True(t, ok)
		require.Equal(t, sps, got)
	})

	t.Run("association sibling (DATA1) matches", func(t *testing.T) {
		got, ok := sm.syncPeerStateFor(data1)
		require.True(t, ok)
		require.Equal(t, sps, got)
	})

	t.Run("unrelated peer does not match", func(t *testing.T) {
		other := &peer.Peer{}
		_, ok := sm.syncPeerStateFor(other)
		require.False(t, ok)
	})
}

// TestHandleNewPeerMsg_NilFSMState exercises the path where the blockchain
// client returns (nil, err) from GetFSMCurrentState — common during transient
// gRPC failures or service restarts. The pre-fix code dereferenced the nil
// pointer and panicked. The fix must guard the dereference and still register
// the peer.
func TestHandleNewPeerMsg_NilFSMState(t *testing.T) {
	chainParams := &chaincfg.MainNetParams

	blockchainClient := &blockchain2.Mock{}
	blockchainClient.Mock.On("GetFSMCurrentState", mock.Anything).
		Return((*blockchain2.FSMStateType)(nil), errors.NewServiceError("transient gRPC error"))

	sm := &SyncManager{
		ctx:              context.Background(),
		settings:         test.CreateBaseTestSettings(t),
		logger:           ulogger.TestLogger{},
		chainParams:      chainParams,
		blockchainClient: blockchainClient,
		peerStates:       txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
	}

	// Use a real connected peer: handleNewPeerMsg now refuses to register peers
	// whose socket has been torn down by the time the newPeerMsg drains.
	peerCfg := peer.Config{
		Listeners:        peer.MessageListeners{},
		UserAgentName:    "btcdtest",
		UserAgentVersion: "1.0",
		ChainParams:      chainParams,
		Services:         0,
	}
	_, smPeer, err := MakeConnectedPeers(t, peerCfg, peerCfg, 99)
	require.NoError(t, err)

	defer func() {
		if r := recover(); r != nil {
			require.Failf(t, "handleNewPeerMsg panicked", "panic: %v", r)
		}
	}()

	sm.handleNewPeerMsg(smPeer)

	require.True(t, sm.peerStates.Exists(smPeer), "peer must be registered even when FSM state is unavailable")
	require.Equal(t, uint64(0), sm.currentFeeFilter.Load(), "fee filter must not be set when FSM state is unavailable")
}

// TestHandleNewPeerMsg_SetsFeeFilterWhenCatchingBlocks verifies that EVERY peer
// connecting while the node is catching up is asked (via a raised feefilter) to
// hold back transaction announcements, reducing load during sync. It asserts the
// observable behaviour — the feefilter message is actually delivered to each
// peer's remote end — not just the internal marker, and covers the second peer
// (regression guard: an earlier version only raised it for the first connector).
// The filter is restored to the policy default once the node reaches RUNNING
// (resetFeeFilterToDefault).
func TestHandleNewPeerMsg_SetsFeeFilterWhenCatchingBlocks(t *testing.T) {
	chainParams := &chaincfg.MainNetParams

	catchingBlocks := blockchain2.FSMStateCATCHINGBLOCKS
	blockchainClient := &blockchain2.Mock{}
	blockchainClient.Mock.On("GetFSMCurrentState", mock.Anything).
		Return(&catchingBlocks, nil)

	sm := &SyncManager{
		ctx:              context.Background(),
		settings:         test.CreateBaseTestSettings(t),
		logger:           ulogger.TestLogger{},
		chainParams:      chainParams,
		blockchainClient: blockchainClient,
		peerStates:       txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
	}

	// connectPeer returns a peer for handleNewPeerMsg to operate on; gotFee
	// records the MinFee of any feefilter its remote end receives.
	connectPeer := func(idx uint8, gotFee *atomic.Int64) *peer.Peer {
		remoteCfg := peer.Config{
			Listeners: peer.MessageListeners{
				OnFeeFilter: func(_ *peer.Peer, msg *wire.MsgFeeFilter) {
					gotFee.Store(msg.MinFee)
				},
			},
			UserAgentName:    "btcdtest",
			UserAgentVersion: "1.0",
			ChainParams:      chainParams,
		}
		localCfg := peer.Config{
			Listeners:        peer.MessageListeners{},
			UserAgentName:    "btcdtest",
			UserAgentVersion: "1.0",
			ChainParams:      chainParams,
		}
		remote, smPeer, err := MakeConnectedPeers(t, remoteCfg, localCfg, idx)
		require.NoError(t, err)
		require.True(t, remote.Connected())
		return smPeer
	}

	var fee1, fee2 atomic.Int64
	p1 := connectPeer(101, &fee1)
	p2 := connectPeer(102, &fee2)

	sm.handleNewPeerMsg(p1)
	sm.handleNewPeerMsg(p2)

	want := int64(bsvutil.SatoshiPerBitcoin)
	require.True(t, WaitUntil(func() bool { return fee1.Load() == want }, 2*time.Second),
		"first peer must receive the raised feefilter")
	require.True(t, WaitUntil(func() bool { return fee2.Load() == want }, 2*time.Second),
		"second peer must also receive the raised feefilter, not just the first")

	require.Equal(t, uint64(bsvutil.SatoshiPerBitcoin), sm.currentFeeFilter.Load(),
		"fee filter marker must be set while catching up")
	require.True(t, sm.peerStates.Exists(p1), "first peer must be registered")
	require.True(t, sm.peerStates.Exists(p2), "second peer must be registered")
}

// TestHandleNewPeerMsg_SkipsDisconnectedPeer verifies that a peer whose socket
// was torn down before the queued newPeerMsg drained is not inserted into
// peerStates. Pairs with the Connected() filter in startSync to prevent a dead
// pointer from being elected as the sync peer.
func TestHandleNewPeerMsg_SkipsDisconnectedPeer(t *testing.T) {
	chainParams := &chaincfg.MainNetParams

	blockchainClient := &blockchain2.Mock{}
	blockchainClient.Mock.On("GetFSMCurrentState", mock.Anything).
		Return((*blockchain2.FSMStateType)(nil), errors.NewServiceError("transient gRPC error")).Maybe()

	sm := &SyncManager{
		ctx:              context.Background(),
		settings:         test.CreateBaseTestSettings(t),
		logger:           ulogger.TestLogger{},
		chainParams:      chainParams,
		blockchainClient: blockchainClient,
		peerStates:       txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
	}

	// A zero-value Peer has connected=0, so Connected() returns false. This
	// mirrors the state of a peer whose underlying socket has already closed
	// by the time handleNewPeerMsg pulls its newPeerMsg off msgChan.
	disconnectedPeer := &peer.Peer{}

	sm.handleNewPeerMsg(disconnectedPeer)

	require.False(t, sm.peerStates.Exists(disconnectedPeer), "disconnected peer must not be registered in peerStates")
}

// TestResetFeeFilterToDefault_AdvertisesSatoshisPerKB verifies that the
// feefilter message sent to legacy peers carries the configured policy minimum
// converted to satoshis/kB. MinMiningTxFee is configured in BSV/kB; before the
// fix the raw float was truncated to int64, so every real configuration
// advertised a filter of 0 sat/kB and peers relayed all transactions regardless
// of this node's fee policy. The rate 0.00000003 is chosen deliberately: in
// IEEE-754 the product 0.00000003 * 1e8 is 2.9999999999999996, so truncation
// gives 2 and only math.Round gives 3. (An earlier revision used 0.00000250,
// whose product sits just above 250 and truncates correctly, so it could not
// tell the two apart; the review caught that by mutation.)
func TestResetFeeFilterToDefault_AdvertisesSatoshisPerKB(t *testing.T) {
	chainParams := &chaincfg.MainNetParams

	sm := &SyncManager{
		ctx:         context.Background(),
		settings:    test.CreateBaseTestSettings(t),
		logger:      ulogger.TestLogger{},
		chainParams: chainParams,
		peerStates:  txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
	}
	sm.settings.Policy.MinMiningTxFee = 0.00000003 // 3 sat/kB, and 2 if truncated

	var gotFee atomic.Int64
	gotFee.Store(-1)

	remoteCfg := peer.Config{
		Listeners: peer.MessageListeners{
			OnFeeFilter: func(_ *peer.Peer, msg *wire.MsgFeeFilter) {
				gotFee.Store(msg.MinFee)
			},
		},
		UserAgentName:    "btcdtest",
		UserAgentVersion: "1.0",
		ChainParams:      chainParams,
	}
	localCfg := peer.Config{
		Listeners:        peer.MessageListeners{},
		UserAgentName:    "btcdtest",
		UserAgentVersion: "1.0",
		ChainParams:      chainParams,
	}

	remote, smPeer, err := MakeConnectedPeers(t, remoteCfg, localCfg, 103)
	require.NoError(t, err)
	require.True(t, remote.Connected())

	sm.peerStates.Set(smPeer, &peerSyncState{})

	// Simulate the raised catch-up filter so the reset takes the send path.
	sm.currentFeeFilter.Store(uint64(bsvutil.SatoshiPerBitcoin))

	sm.resetFeeFilterToDefault()

	require.True(t, WaitUntil(func() bool { return gotFee.Load() == 3 }, 2*time.Second),
		"peer must receive the policy minimum in satoshis/kB, rounded, not the truncated BSV/kB float")
	require.Equal(t, uint64(3), sm.currentFeeFilter.Load(),
		"internal marker must record the same satoshis/kB value the peers were sent")
}

// TestResetFeeFilterToDefault_SendsOncePerChange verifies that a reset whose
// marker already holds the policy value sends nothing. resetFeeFilterToDefault
// is called repeatedly: from blockHandler on every message while the cached FSM
// state still reads CATCHINGBLOCKS and the node is current, and from startSync
// each time it elects a peer at our height. Without this guard every peer would
// be re-sent the same feefilter on each of those calls. A sentinel feefilter
// queued after the second reset proves no message was queued by it: the peer's
// send queue is FIFO, so anything the reset queued would arrive before the
// sentinel.
func TestResetFeeFilterToDefault_SendsOncePerChange(t *testing.T) {
	chainParams := &chaincfg.MainNetParams

	sm := &SyncManager{
		ctx:         context.Background(),
		settings:    test.CreateBaseTestSettings(t),
		logger:      ulogger.TestLogger{},
		chainParams: chainParams,
		peerStates:  txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
	}
	sm.settings.Policy.MinMiningTxFee = 0.000005 // 500 sat/kB

	var (
		received atomic.Int64
		lastFee  atomic.Int64
	)

	lastFee.Store(-1)

	remoteCfg := peer.Config{
		Listeners: peer.MessageListeners{
			OnFeeFilter: func(_ *peer.Peer, msg *wire.MsgFeeFilter) {
				received.Add(1)
				lastFee.Store(msg.MinFee)
			},
		},
		UserAgentName:    "btcdtest",
		UserAgentVersion: "1.0",
		ChainParams:      chainParams,
	}
	localCfg := peer.Config{
		Listeners:        peer.MessageListeners{},
		UserAgentName:    "btcdtest",
		UserAgentVersion: "1.0",
		ChainParams:      chainParams,
	}

	remote, smPeer, err := MakeConnectedPeers(t, remoteCfg, localCfg, 107)
	require.NoError(t, err)
	require.True(t, remote.Connected())

	sm.peerStates.Set(smPeer, &peerSyncState{})
	sm.currentFeeFilter.Store(uint64(bsvutil.SatoshiPerBitcoin))

	sm.resetFeeFilterToDefault()

	require.True(t, WaitUntil(func() bool { return lastFee.Load() == 500 }, 2*time.Second),
		"the first reset must lower the peer to the policy filter")

	// The marker now holds 500, so this reset must not queue anything.
	sm.resetFeeFilterToDefault()

	const sentinel = 7

	smPeer.QueueMessage(wire.NewMsgFeeFilter(sentinel), nil)

	require.True(t, WaitUntil(func() bool { return lastFee.Load() == sentinel }, 2*time.Second),
		"the sentinel feefilter must arrive")
	require.Equal(t, int64(2), received.Load(),
		"a reset with the marker already at the policy value must not re-send the feefilter")
	require.Equal(t, uint64(500), sm.currentFeeFilter.Load())
}

// TestPolicyFeeFilterSatoshisPerKB pins the conversion and its guards: rounding
// where truncation loses a satoshi, 0 for a negative or non-finite rate (a NaN
// or Inf in settings.conf parses without error, and casting it is
// platform-dependent), and MaxInt64 for a finite rate the message cannot hold.
func TestPolicyFeeFilterSatoshisPerKB(t *testing.T) {
	cases := []struct {
		name string
		rate float64
		want int64
	}{
		{"rounds up where truncation loses a satoshi", 0.00000003, 3},
		{"rounds a rate that truncation gets right", 0.00000250, 250},
		{"default policy", 0.000005, 500},
		{"zero", 0, 0},
		{"negative advertises 0", -1, 0},
		{"NaN advertises 0", math.NaN(), 0},
		{"+Inf advertises 0", math.Inf(1), 0},
		{"-Inf advertises 0", math.Inf(-1), 0},
		{"beyond int64 clamps to MaxInt64", 1e12, math.MaxInt64},
		{"MaxFloat64 clamps to MaxInt64", math.MaxFloat64, math.MaxInt64},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			sm := &SyncManager{
				settings: test.CreateBaseTestSettings(t),
				logger:   ulogger.TestLogger{},
			}
			sm.settings.Policy.MinMiningTxFee = c.rate

			require.Equal(t, c.want, sm.policyFeeFilterSatoshisPerKB())
		})
	}
}

// TestHandleCheckSyncPeer_SpeedArmRespectsAssociationThroughput covers the arm
// the healthy-throughput suppression used to miss.
//
// validNetworkSpeed reads BytesReceived, which is the sync peer object's own
// counter. Under the BlockPriority stream policy a large block arrives on DATA1,
// so that counter barely moves while the association is pulling at full rate,
// and the peer records a speed violation every tick. The suppression guarded
// only the last-block-time arm, so the speed arm rotated a peer that was
// downloading perfectly well. Observed on mainnet at 124 MB average blocks: the
// sync peer was demoted three times in seven minutes, mid-transfer, each
// demotion reopening its assignments and rewinding the cursor, so the work was
// done twice.
func TestHandleCheckSyncPeer_SpeedArmRespectsAssociationThroughput(t *testing.T) {
	// speedViolatingState has a clean last-block-time arm so only the speed arm
	// can fire, which is what isolates the arm under test. The general stream is
	// silent and the association is pulling hard: a large block on DATA1.
	speedViolatingState := func(assocBytes uint64) *syncPeerState {
		return &syncPeerState{
			lastBlockTime:          time.Now(),
			ticks:                  maxNetworkViolations + 1,
			violations:             maxNetworkViolations,
			recvBytes:              0,
			recvBytesLastTick:      0,
			assocReadBytes:         assocBytes,
			assocReadBytesLastTick: 0,
		}
	}

	t.Run("a peer downloading on DATA1 is not rotated for a quiet general stream", func(t *testing.T) {
		sm := newDemotionManager(t)
		sm.headersFirstMode.Store(false) // speed checks only run outside headers-first
		sm.minSyncPeerNetworkSpeed = 51200

		sp, _, _ := connectRacePeer(t, 90, 1000)
		state := registerRacePeer(sm, sp)
		sm.storeSyncPeer(sp, speedViolatingState(64<<20))

		sm.handleCheckSyncPeer()

		// The demotion cooldown is the observable, not the sync-peer pointer: a
		// demoted peer is re-elected immediately when it is the only candidate,
		// so the pointer looks unchanged either way.
		require.False(t, state.inDemotionCooldown(),
			"a peer whose association is downloading at a healthy rate must not be demoted for a quiet general stream")
	})

	t.Run("a genuinely silent peer is still rotated", func(t *testing.T) {
		sm := newDemotionManager(t)
		sm.headersFirstMode.Store(false)
		sm.minSyncPeerNetworkSpeed = 51200

		sp, _, _ := connectRacePeer(t, 91, 1000)
		state := registerRacePeer(sm, sp)
		sm.storeSyncPeer(sp, speedViolatingState(0)) // nothing anywhere on the association

		sm.handleCheckSyncPeer()

		require.True(t, state.inDemotionCooldown(),
			"a peer sending nothing on any stream is stalled and must still be demoted")
	})
}

// syncStateCases are the FSM states the issue 2003 gate is judged in. A cached
// IDLE accepts: it is what a healthy node at the tip reads while the blockchain
// service restarts.
var syncStateCases = []struct {
	state   blockchain2.FSMStateType
	refuses bool
}{
	{blockchain2.FSMStateCATCHINGBLOCKS, true},
	{blockchain2.FSMStateRUNNING, false},
	{blockchain2.FSMStateIDLE, false},
}

// gatedSyncManager returns a sync manager whose validator writes tx to a real
// UTXO store when called, with both issue 2003 gates reading state. The
// validator stores the extended tx it was given here, because the wire form
// legacy hands it carries no parent amounts to compute a fee from.
func gatedSyncManager(t *testing.T, name string, state blockchain2.FSMStateType, tx *bt.Tx) (*SyncManager, *peer.Peer, *sql.Store) {
	t.Helper()

	store := newUnlockFailureStore(t, name)
	sm, p := newUnlockSyncManager(t, &validator.MockValidator{
		ValidateFunc: func(ctx context.Context, _ *bt.Tx) (*meta.Data, error) {
			return store.Create(ctx, tx, 1)
		},
	})
	sm.utxoStore = store
	sm.peerNotifier = &recordingNotifier{MockPeerNotifier: &MockPeerNotifier{}}

	blockchainClient := &blockchain2.Mock{}
	blockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&state, nil)
	sm.blockchainClient = blockchainClient
	sm.txGate = blockchain2.NewUnminedTxGate(ulogger.TestLogger{}, blockchainClient, nil, blockchain2.UnminedTxRouteLegacyTx)
	sm.orphanGate = blockchain2.NewUnminedTxGate(ulogger.TestLogger{}, blockchainClient, nil, blockchain2.UnminedTxRouteLegacyOrphan)
	sm.orphanEvictionGate = blockchain2.NewUnminedTxGate(ulogger.TestLogger{}, blockchainClient, nil, blockchain2.UnminedTxRouteLegacyOrphanEviction)

	return sm, p, store
}

// TestHandleTxMsg_RefusedWhileSyncing pins issue 2003 on the legacy tx route.
// A peer may send tx without an inv, so the inv gate does not cover it. In
// CATCHINGBLOCKS the tx is dropped before the validator, so the UTXO store never
// sees it, and it is not recorded as rejected, so the peer can offer it again
// once the node is RUNNING.
func TestHandleTxMsg_RefusedWhileSyncing(t *testing.T) {
	initPrometheusMetrics()

	for _, tt := range syncStateCases {
		t.Run(tt.state.String(), func(t *testing.T) {
			btTx := transactions.CreateTestTransactionChainWithCount(t, 3)[1]
			sm, p, store := gatedSyncManager(t, "netsync_gate_tx_"+tt.state.String(), tt.state, btTx)

			msg := wire.NewMsgTx(1)
			require.NoError(t, msg.Deserialize(bytes.NewReader(btTx.Bytes())))

			refusedBefore := sm.txGate.RefusedTotal()

			sm.handleTxMsg(&txMsg{tx: bsvutil.NewTx(msg), peer: p})

			_, getErr := store.Get(t.Context(), btTx.TxIDChainHash())
			_, rejected := sm.rejectedTxns.Get(*btTx.TxIDChainHash())
			require.False(t, rejected, "a refused or accepted tx is not a rejected one")

			if tt.refuses {
				require.ErrorIs(t, getErr, errors.ErrTxNotFound, "a refused tx must not reach the UTXO store")
				require.InDelta(t, refusedBefore+1, sm.txGate.RefusedTotal(), 0)

				return
			}

			require.NoError(t, getErr, "an accepted tx is in the UTXO store")
			require.InDelta(t, refusedBefore, sm.txGate.RefusedTotal(), 0)
		})
	}
}

// newFeeFilterProbePeer returns a peer for handleNewPeerMsg to operate on whose
// remote end records the MinFee of every feefilter it receives in gotFee.
func newFeeFilterProbePeer(t *testing.T, chainParams *chaincfg.Params, idx uint8, gotFee *atomic.Int64) *peer.Peer {
	t.Helper()

	remoteCfg := peer.Config{
		Listeners: peer.MessageListeners{
			OnFeeFilter: func(_ *peer.Peer, msg *wire.MsgFeeFilter) {
				gotFee.Store(msg.MinFee)
			},
		},
		UserAgentName:    "btcdtest",
		UserAgentVersion: "1.0",
		ChainParams:      chainParams,
	}
	localCfg := peer.Config{
		Listeners:        peer.MessageListeners{},
		UserAgentName:    "btcdtest",
		UserAgentVersion: "1.0",
		ChainParams:      chainParams,
	}

	remote, smPeer, err := MakeConnectedPeers(t, remoteCfg, localCfg, idx)
	require.NoError(t, err)
	require.True(t, remote.Connected())

	return smPeer
}

// TestHandleNewPeerMsg_SendsPolicyFilterWhenRunning verifies that a peer which
// connects while the node is already RUNNING is told the policy fee filter.
// resetFeeFilterToDefault only runs on the transition to RUNNING, so before
// this only the peers present at that moment were ever told; on a node that
// had been up for a while, most peers held no filter and relayed everything
// (PR 1659 review). The marker is untouched, since it records what the reset
// path last broadcast.
func TestHandleNewPeerMsg_SendsPolicyFilterWhenRunning(t *testing.T) {
	chainParams := &chaincfg.MainNetParams

	running := blockchain2.FSMStateRUNNING
	blockchainClient := &blockchain2.Mock{}
	blockchainClient.Mock.On("GetFSMCurrentState", mock.Anything).Return(&running, nil)

	sm := &SyncManager{
		ctx:              context.Background(),
		settings:         test.CreateBaseTestSettings(t),
		logger:           ulogger.TestLogger{},
		chainParams:      chainParams,
		blockchainClient: blockchainClient,
		peerStates:       txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
	}
	sm.settings.Policy.MinMiningTxFee = 0.000005 // 500 sat/kB
	sm.currentFeeFilter.Store(500)               // the reset path already ran

	var gotFee atomic.Int64
	gotFee.Store(-1)

	p := newFeeFilterProbePeer(t, chainParams, 104, &gotFee)

	sm.handleNewPeerMsg(p)

	require.True(t, WaitUntil(func() bool { return gotFee.Load() == 500 }, 2*time.Second),
		"a peer connecting while RUNNING must be told the policy fee filter")
	require.Equal(t, uint64(500), sm.currentFeeFilter.Load(), "the marker must be left alone by a per-peer send")
	require.True(t, sm.peerStates.Exists(p), "peer must be registered")
}

// TestResetFeeFilterToDefault_LowersARaiseStoredAfterTheReset pins the
// compare-and-swap ordering. A peer that connects while the FSM still reads
// CATCHINGBLOCKS is given the raised filter and the marker is set to it, even
// if a reset has just run on another goroutine. Because the reset claims the
// marker before broadcasting, that raise is not buried under the policy value:
// the marker reads raised, and the next reset lowers the peer. With the old
// store-after-broadcast ordering the marker would read 500 and the peer would
// stay at 1 BSV/kB for good.
func TestResetFeeFilterToDefault_LowersARaiseStoredAfterTheReset(t *testing.T) {
	chainParams := &chaincfg.MainNetParams

	catchingBlocks := blockchain2.FSMStateCATCHINGBLOCKS
	blockchainClient := &blockchain2.Mock{}
	blockchainClient.Mock.On("GetFSMCurrentState", mock.Anything).Return(&catchingBlocks, nil)

	sm := &SyncManager{
		ctx:              context.Background(),
		settings:         test.CreateBaseTestSettings(t),
		logger:           ulogger.TestLogger{},
		chainParams:      chainParams,
		blockchainClient: blockchainClient,
		peerStates:       txmap.NewSyncedMap[*peer.Peer, *peerSyncState](),
	}
	sm.settings.Policy.MinMiningTxFee = 0.000005 // 500 sat/kB

	// The transition to RUNNING happened: the reset lowered everyone present.
	var feeA atomic.Int64
	feeA.Store(-1)
	pA := newFeeFilterProbePeer(t, chainParams, 105, &feeA)
	sm.peerStates.Set(pA, &peerSyncState{})
	sm.currentFeeFilter.Store(uint64(bsvutil.SatoshiPerBitcoin))

	sm.resetFeeFilterToDefault()

	require.True(t, WaitUntil(func() bool { return feeA.Load() == 500 }, 2*time.Second))
	require.Equal(t, uint64(500), sm.currentFeeFilter.Load())

	// A peer connects while the FSM still reads CATCHINGBLOCKS: it is raised,
	// and the marker records that a raise is outstanding.
	var feeB atomic.Int64
	feeB.Store(-1)
	pB := newFeeFilterProbePeer(t, chainParams, 106, &feeB)

	sm.handleNewPeerMsg(pB)

	require.True(t, WaitUntil(func() bool { return feeB.Load() == int64(bsvutil.SatoshiPerBitcoin) }, 2*time.Second))
	require.Equal(t, uint64(bsvutil.SatoshiPerBitcoin), sm.currentFeeFilter.Load(), "the raise must be visible to the next reset")

	// The next reset (the message handler calls it again while the FSM is not
	// RUNNING) lowers the late peer too.
	sm.resetFeeFilterToDefault()

	require.True(t, WaitUntil(func() bool { return feeB.Load() == 500 }, 2*time.Second),
		"a peer raised after the reset must be lowered by the next one")
	require.Equal(t, uint64(500), sm.currentFeeFilter.Load())
}

// TestEvictOrphan_RefusedWhileSyncing covers the other legacy write: an orphan
// parked while RUNNING gets one last validation when the pool evicts it, which
// can happen after the node has fallen back into a sync.
func TestEvictOrphan_RefusedWhileSyncing(t *testing.T) {
	initPrometheusMetrics()

	for _, tt := range syncStateCases {
		t.Run(tt.state.String(), func(t *testing.T) {
			orphan := transactions.CreateTestTransactionChainWithCount(t, 3)[1]
			sm, _, store := gatedSyncManager(t, "netsync_gate_orphan_"+tt.state.String(), tt.state, orphan)

			refusedBefore := sm.orphanEvictionGate.RefusedTotal()

			require.True(t, sm.evictOrphan(*orphan.TxIDChainHash(), &orphanTxAndParents{tx: orphan, addedAt: time.Now()}))

			_, getErr := store.Get(t.Context(), orphan.TxIDChainHash())

			if tt.refuses {
				require.ErrorIs(t, getErr, errors.ErrTxNotFound, "a refused orphan must not reach the UTXO store")
				require.InDelta(t, refusedBefore+1, sm.orphanEvictionGate.RefusedTotal(), 0)

				return
			}

			require.NoError(t, getErr, "an accepted orphan is in the UTXO store")
			require.InDelta(t, refusedBefore, sm.orphanEvictionGate.RefusedTotal(), 0)
		})
	}
}

// TestProcessOrphanTransactions_RefusedOnceTheNodeStartsSyncing pins the orphan
// walk's own gate (issue 2003). handleTxMsg reads the FSM once, before the
// parent's validation; the node can fall into a sync during that validation or
// the walk that follows. Here the first read says RUNNING and every later one
// CATCHINGBLOCKS: the parent is stored, and the child parked behind it must not
// be, nor announced, nor left in the pool. The RUNNING row is the control, where
// the same walk stores and announces the child.
func TestProcessOrphanTransactions_RefusedOnceTheNodeStartsSyncing(t *testing.T) {
	initPrometheusMetrics()

	for _, tt := range []struct {
		name        string
		laterState  blockchain2.FSMStateType
		childStored bool
	}{
		{"sync starts mid walk", blockchain2.FSMStateCATCHINGBLOCKS, false},
		{"stays running", blockchain2.FSMStateRUNNING, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			txs := transactions.CreateTestTransactionChainWithCount(t, 3)
			parent, child := txs[0], txs[1]

			// The validator stores the extended form of whichever tx it is given,
			// because the wire form handleTxMsg decodes carries no parent amounts.
			extended := map[chainhash.Hash]*bt.Tx{*parent.TxIDChainHash(): parent, *child.TxIDChainHash(): child}
			store := newUnlockFailureStore(t, "netsync_gate_orphan_walk_"+tt.laterState.String())
			sm, p := newUnlockSyncManager(t, &validator.MockValidator{
				ValidateFunc: func(ctx context.Context, tx *bt.Tx) (*meta.Data, error) {
					return store.Create(ctx, extended[*tx.TxIDChainHash()], 1)
				},
			})
			sm.utxoStore = store
			notifier := &recordingNotifier{MockPeerNotifier: &MockPeerNotifier{}}
			sm.peerNotifier = notifier

			running := blockchain2.FSMStateRUNNING
			later := tt.laterState
			blockchainClient := &blockchain2.Mock{}
			blockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&running, nil).Once()
			blockchainClient.On("GetFSMCurrentState", mock.Anything).Return(&later, nil)
			sm.blockchainClient = blockchainClient
			sm.txGate = blockchain2.NewUnminedTxGate(ulogger.TestLogger{}, blockchainClient, nil, blockchain2.UnminedTxRouteLegacyTx)
			sm.orphanGate = blockchain2.NewUnminedTxGate(ulogger.TestLogger{}, blockchainClient, nil, blockchain2.UnminedTxRouteLegacyOrphan)

			parents := txmap.NewSyncedMap[chainhash.Hash, struct{}]()
			parents.Set(*parent.TxIDChainHash(), struct{}{})
			sm.orphanTxs.Set(*child.TxIDChainHash(), &orphanTxAndParents{tx: child, parents: parents, addedAt: time.Now()})

			msg := wire.NewMsgTx(1)
			require.NoError(t, msg.Deserialize(bytes.NewReader(parent.Bytes())))

			refusedBefore := sm.orphanGate.RefusedTotal()

			sm.handleTxMsg(&txMsg{tx: bsvutil.NewTx(msg), peer: p})

			_, parentErr := store.Get(t.Context(), parent.TxIDChainHash())
			require.NoError(t, parentErr, "the parent was read as RUNNING and is stored")

			_, childErr := store.Get(t.Context(), child.TxIDChainHash())
			_, stillParked := sm.orphanTxs.Get(*child.TxIDChainHash())
			require.False(t, stillParked, "the child leaves the pool whether it is stored or refused")

			if !tt.childStored {
				require.ErrorIs(t, childErr, errors.ErrTxNotFound, "a child walked after the sync started must not reach the UTXO store")
				require.Equal(t, []chainhash.Hash{*parent.TxIDChainHash()}, notifier.announced(), "only the parent is announced")
				require.InDelta(t, refusedBefore+1, sm.orphanGate.RefusedTotal(), 0)

				return
			}

			require.NoError(t, childErr, "a child walked while RUNNING is stored")
			require.ElementsMatch(t, []chainhash.Hash{*parent.TxIDChainHash(), *child.TxIDChainHash()}, notifier.announced())
			require.InDelta(t, refusedBefore, sm.orphanGate.RefusedTotal(), 0)
		})
	}
}

// TestNew_WiresEveryDependency pins that New stores each Dependencies field in
// the matching SyncManager field. SubtreeStore and TempStore are both blob.Store,
// so swapping them compiles; the park would then write out-of-order blocks into
// the subtree store, and no other test notices because the park only checks that
// its store is non-nil. The unmined-tx gates and the header rules also take the
// blockchain client, and both fail open without one: a gate with no client
// refuses nothing and newHeaderRules returns no rules, so the test checks what
// they do, not just that New succeeded.
func TestNew_WiresEveryDependency(t *testing.T) {
	// New starts a goroutine that polls the blockchain client every second while
	// ctx is alive.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	bestHeader := &model.BlockHeader{HashPrevBlock: &chainhash.Hash{}, HashMerkleRoot: &chainhash.Hash{}}

	client := &blockchain2.Mock{}
	client.Mock.On("GetBestBlockHeader", mock.Anything).
		Return(bestHeader, &model.BlockHeaderMeta{Height: 800_000}, nil)
	client.Mock.On("IsFSMCurrentState", mock.Anything, mock.Anything).Return(false, nil)
	client.Mock.On("GetBlockHeaders", mock.Anything, mock.Anything, mock.Anything).Return([]*model.BlockHeader{}, []*model.BlockHeaderMeta{}, nil)

	syncing := blockchain2.FSMStateCATCHINGBLOCKS
	client.Mock.On("GetFSMCurrentState", mock.Anything).Return(&syncing, nil)

	tSettings := &settings.Settings{}

	deps := Dependencies{
		BlockchainClient:  client,
		ValidationClient:  &validator.MockValidator{},
		UtxoStore:         &utxo.MockUtxostore{},
		SubtreeStore:      blob_memory.New(),
		TempStore:         parkTempStore(t, tSettings),
		SubtreeValidation: &subtreevalidation.MockSubtreeValidation{},
		BlockValidation:   &blockvalidation.MockBlockValidation{},
		BlockAssembly:     blockassembly.NewMock(),
	}
	require.NotSame(t, deps.SubtreeStore, deps.TempStore, "the two blob stores must be distinct for the swap check to mean anything")

	sm, err := New(ctx, ulogger.TestLogger{}, tSettings, deps, &Config{
		ChainParams:        &chaincfg.MainNetParams,
		DisableCheckpoints: true,
	})
	require.NoError(t, err)

	require.Same(t, deps.BlockchainClient, sm.blockchainClient)
	require.Same(t, deps.ValidationClient, sm.validationClient)
	require.Same(t, deps.UtxoStore, sm.utxoStore)
	require.Same(t, deps.SubtreeStore, sm.subtreeStore)
	require.Same(t, deps.SubtreeValidation, sm.subtreeValidation)
	require.Same(t, deps.BlockValidation, sm.blockValidation)
	require.Same(t, deps.BlockAssembly, sm.blockAssembly)

	require.NotNil(t, sm.blockPark)
	require.Same(t, deps.TempStore, sm.blockPark.store, "the park must write to the temp store, not the subtree store")

	require.True(t, sm.txGate.Refuses(ctx, nil), "txGate must read the FSM state from the blockchain client")
	require.True(t, sm.orphanGate.Refuses(ctx, nil), "orphanGate must read the FSM state from the blockchain client")
	require.True(t, sm.orphanEvictionGate.Refuses(ctx, nil), "orphanEvictionGate must read the FSM state from the blockchain client")

	sm.headerCache.mu.Lock()
	rules := sm.headerCache.rules
	sm.headerCache.mu.Unlock()

	require.NotNil(t, rules, "New must build header rules from the blockchain client")
	require.Same(t, deps.BlockchainClient, rules.trunk)
}
