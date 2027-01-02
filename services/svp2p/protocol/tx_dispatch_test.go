package protocol

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/services/svp2p/transport"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/stretchr/testify/require"
)

// blockingTxIngestor is the tx-side counterpart to blockingIngestor: it lets
// a test hold Ingest open long enough to prove the peer loop stays
// responsive while validation is in flight (F5's "dispatch off the peer
// loop" requirement), without a real validator.
type blockingTxIngestor struct {
	mu       sync.Mutex
	calls    []*wire.MsgTx
	peerAddr string

	started chan struct{}
	release chan struct{}
	outcome TxIngestOutcome
}

func newBlockingTxIngestor(outcome TxIngestOutcome) *blockingTxIngestor {
	return &blockingTxIngestor{
		started: make(chan struct{}, 1),
		release: make(chan struct{}),
		outcome: outcome,
	}
}

func (b *blockingTxIngestor) Ingest(ctx context.Context, msg *wire.MsgTx, peerAddr string) TxIngestOutcome {
	b.mu.Lock()
	b.calls = append(b.calls, msg)
	b.peerAddr = peerAddr
	b.mu.Unlock()

	select {
	case b.started <- struct{}{}:
	default:
	}

	select {
	case <-b.release:
	case <-ctx.Done():
	}

	return b.outcome
}

func (b *blockingTxIngestor) Rejected(chainhash.Hash) bool { return false }

func (b *blockingTxIngestor) callCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()

	return len(b.calls)
}

// debugCaptureLogger records Warnf lines — the level queueTx logs a dropped
// tx at (review round 1, Important 3/Minor 5: matches this file's own
// convention of Warn for a drop, e.g. Peer.send). Named for its original
// level; kept rather than renamed to avoid a needless diff across every
// existing call site.
type debugCaptureLogger struct {
	ulogger.TestLogger

	mu   sync.Mutex
	logs []string
}

func (l *debugCaptureLogger) Warnf(format string, args ...interface{}) {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.logs = append(l.logs, fmt.Sprintf(format, args...))
}

func (l *debugCaptureLogger) contains(substr string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	for _, line := range l.logs {
		if strings.Contains(line, substr) {
			return true
		}
	}

	return false
}

func newTxIngestingTestPeer(t *testing.T, ingestor TxIngestor) (*Peer, *scriptedPeer) {
	t.Helper()

	return newTxIngestingTestPeerWith(t, ingestor, ulogger.TestLogger{}, nil)
}

// newTxIngestingTestPeerWith runs the peer over an Association with the
// production queue depth and write timeout, as the manager does.
func newTxIngestingTestPeerWith(t *testing.T, ingestor TxIngestor, logger ulogger.Logger, budget *transport.ReceiveBudget) (*Peer, *scriptedPeer) {
	t.Helper()

	a, b := net.Pipe()
	conn := transport.New(a, transport.Config{
		Net: wire.MainNet, ProtocolVersion: wire.ProtocolVersion,
		SendBudgetBytes: 1 << 20, RecvQueueLen: recvQueueLen, WriteTimeout: writeTimeout,
		MaxTxPayload: 100_000_000, Budget: budget,
	})

	cfg := PeerConfig{
		Handshake: HandshakeConfig{
			Inbound: false, Nonce: 7777, UserAgent: "/teranode-svp2p:0.1.0/",
			StartingHeight: 0, MaxRecvPayloadLength: wire.DefaultMaxRecvPayloadLength,
			AllowBlockPriority: true,
			LocalAddr:          wire.NewNetAddressIPPort(nil, 8333, 0),
			RemoteAddr:         wire.NewNetAddressIPPort(nil, 8333, 0),
		},
		Conn: transport.NewAssociation(conn, nil), Logger: logger,
		IdleTimeout: 5 * time.Second, PingInterval: 5 * time.Second, BanThreshold: 100,
		TxIngestor: ingestor,
	}

	return NewPeer(cfg), &scriptedPeer{nc: b}
}

// TestPeerDispatchesInboundTxOffTheLoop is F5's "must not stall the loop"
// requirement, proved rather than asserted: TxIngestor.Ingest is held open
// by blockingTxIngestor, and the peer is still required to answer a ping
// sent to it while that call is in flight. If dispatchSync called Ingest
// synchronously on the Run goroutine, this ping would never be answered
// because Run would be parked inside handleMessage.
func TestPeerDispatchesInboundTxOffTheLoop(t *testing.T) {
	ing := newBlockingTxIngestor(TxIngestOutcome{Accepted: true})
	peer, sp := newTxIngestingTestPeer(t, ing)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- peer.Run(ctx) }()

	completeHandshake(t, sp)

	tx := wire.NewMsgTx(1)
	sp.write(t, tx)

	select {
	case <-ing.started:
	case <-time.After(5 * time.Second):
		t.Fatal("tx ingestor was never called")
	}

	// The Run loop must still be alive and answering pings while Ingest is
	// blocked: this is the payoff of dispatching off the loop.
	sp.write(t, wire.NewMsgPing(4242))
	pong := sp.readUntil(t, wire.CmdPong)
	require.Equal(t, uint64(4242), pong.(*wire.MsgPong).Nonce)

	close(ing.release)

	require.Equal(t, 1, ing.callCount())

	peer.Disconnect("test done")

	select {
	case err := <-done:
		require.Error(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after disconnect")
	}
}

// TestPeerSendsTxRejectFromIngestor proves the other half of the seam: a
// rejected outcome's wire.MsgReject actually reaches the peer. bridge stays
// I/O-free (it only returns the message, per ingest_tx.go); this is where
// that returned message is actually sent.
func TestPeerSendsTxRejectFromIngestor(t *testing.T) {
	tx := wire.NewMsgTx(1)
	txHash := tx.TxHash()

	reject := wire.NewMsgReject(wire.CmdTx, wire.RejectInvalid, "rejected")
	reject.Hash = txHash

	ing := newBlockingTxIngestor(TxIngestOutcome{Reject: reject})
	// Release immediately: this test is about the message that comes back,
	// not about blocking behavior.
	close(ing.release)

	peer, sp := newTxIngestingTestPeer(t, ing)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go func() { _ = peer.Run(ctx) }()

	completeHandshake(t, sp)
	sp.write(t, tx)

	msg := sp.readUntil(t, wire.CmdReject)
	got, ok := msg.(*wire.MsgReject)
	require.True(t, ok)
	require.Equal(t, wire.CmdTx, got.Cmd)
	require.Equal(t, wire.RejectInvalid, got.Code)
	require.Equal(t, txHash, got.Hash)

	peer.Disconnect("test done")
}

// TestPeerDropsTxWhenIngestQueueFull is queueTx's own backpressure contract:
// with the single worker parked inside a blocked Ingest call, a peer that
// keeps sending txs past txIngestQueueDepth must have the excess dropped
// (logged at Warn, and counted in PeerSnapshot.TxDropped — review round 1,
// Important 3/Minor 5) rather than have dispatchSync (and so the whole Run
// loop) block waiting for room in txMsgCh.
func TestPeerDropsTxWhenIngestQueueFull(t *testing.T) {
	ing := newBlockingTxIngestor(TxIngestOutcome{})
	logger := &debugCaptureLogger{}
	peer, sp := newTxIngestingTestPeerWith(t, ing, logger, nil)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go func() { _ = peer.Run(ctx) }()

	completeHandshake(t, sp)

	// The first tx is taken by the single worker and held there by
	// blockingTxIngestor until release, which this test never signals: every
	// subsequent tx queues in txMsgCh (capacity txIngestQueueDepth) behind
	// it. Sending depth+1 more therefore guarantees exactly one drop,
	// without a race against how fast the worker drains — it can't drain at
	// all until release.
	sp.write(t, wire.NewMsgTx(1))

	select {
	case <-ing.started:
	case <-time.After(5 * time.Second):
		t.Fatal("tx ingestor was never called for the first tx")
	}

	for i := 0; i < txIngestQueueDepth+1; i++ {
		tx := wire.NewMsgTx(1)
		tx.LockTime = uint32(i) //nolint:gosec // test data, distinguishes each tx's hash
		sp.write(t, tx)
	}

	require.Eventually(t, func() bool {
		return logger.contains("tx ingest queue full")
	}, 5*time.Second, 10*time.Millisecond, "queueTx must drop and log once the queue is full")

	require.Equal(t, uint64(1), peer.Info().TxDropped, "exactly one of the depth+1 sends must have been dropped and counted")

	peer.Disconnect("test done")
}

// TestPeerRefusesTxPastByteBudget pins the node-wide byte bound on queued txs:
// a tx that would pass the budget is dropped, its dedup entries are cleared so
// it is asked for again, and the bytes come back once the held tx finishes.
func TestPeerRefusesTxPastByteBudget(t *testing.T) {
	ing := newBlockingTxIngestor(TxIngestOutcome{})
	logger := &debugCaptureLogger{}

	first := wire.NewMsgTx(1)
	limit := int64(first.SerializeSize()) + 5
	budget := transport.NewReceiveBudget(limit, limit)
	peer, sp := newTxIngestingTestPeerWith(t, ing, logger, budget)

	var (
		forgetMu sync.Mutex
		forgot   []chainhash.Hash
	)

	peer.cfg.ForgetRequestedTx = func(_ *SyncPeer, h chainhash.Hash) {
		forgetMu.Lock()
		forgot = append(forgot, h)
		forgetMu.Unlock()
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	go func() { _ = peer.Run(ctx) }()

	completeHandshake(t, sp)

	sp.write(t, first)

	select {
	case <-ing.started:
	case <-time.After(5 * time.Second):
		t.Fatal("tx ingestor was never called for the first tx")
	}

	second := wire.NewMsgTx(1)
	second.LockTime = 7
	sp.write(t, second)

	require.Eventually(t, func() bool {
		return logger.contains("tx ingest byte budget exhausted")
	}, 5*time.Second, 10*time.Millisecond, "a tx past the byte budget must be dropped and logged")

	require.Equal(t, uint64(1), peer.Info().TxDropped)
	require.Equal(t, int64(first.SerializeSize()), budget.Outstanding(), "only the held tx may stay charged")

	forgetMu.Lock()
	require.Equal(t, []chainhash.Hash{second.TxHash()}, forgot, "the refused tx must be forgotten so a later inv requests it again")
	forgetMu.Unlock()

	close(ing.release)

	require.Eventually(t, func() bool { return budget.Outstanding() == 0 }, 5*time.Second, 10*time.Millisecond,
		"the bytes must return to the budget once the tx is judged")

	peer.Disconnect("test done")
}

// TestPeerReleasesQueuedTxBytesOnExit pins that a peer leaving with txs still
// queued gives their bytes back to the node-wide budget.
func TestPeerReleasesQueuedTxBytesOnExit(t *testing.T) {
	ing := newBlockingTxIngestor(TxIngestOutcome{})
	budget := transport.NewReceiveBudget(1<<20, 1<<20)
	peer, sp := newTxIngestingTestPeerWith(t, ing, ulogger.TestLogger{}, budget)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	done := make(chan struct{})

	go func() {
		_ = peer.Run(ctx)

		close(done)
	}()

	completeHandshake(t, sp)

	sp.write(t, wire.NewMsgTx(1))

	select {
	case <-ing.started:
	case <-time.After(5 * time.Second):
		t.Fatal("tx ingestor was never called for the first tx")
	}

	for i := 1; i <= 3; i++ {
		tx := wire.NewMsgTx(1)
		tx.LockTime = uint32(i) //nolint:gosec // test data, distinguishes each tx's hash
		sp.write(t, tx)
	}

	require.Eventually(t, func() bool { return budget.Outstanding() > int64(wire.NewMsgTx(1).SerializeSize()) },
		5*time.Second, 10*time.Millisecond, "the queued txs must be charged")

	peer.Disconnect("test done")

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("peer never stopped")
	}

	require.Eventually(t, func() bool { return budget.Outstanding() == 0 }, 5*time.Second, 10*time.Millisecond,
		"a departed peer must leave no bytes charged")
}

// TestPeerBoundsTxBytesWhileTheLoopIsStalled pins the receive budget against a
// peer that stops reading, blocks the loop behind unanswered pongs and sends
// large txs: they must be refused before they pile up in the inbound channels.
func TestPeerBoundsTxBytesWhileTheLoopIsStalled(t *testing.T) {
	const (
		limit  = 32 << 20
		txSize = 5 << 20
		sent   = 40
	)

	ing := newBlockingTxIngestor(TxIngestOutcome{})
	budget := transport.NewReceiveBudget(2*limit, limit)
	peer, sp := newTxIngestingTestPeerWith(t, ing, ulogger.TestLogger{}, budget)

	var forgotten atomic.Int64

	peer.cfg.ForgetRequestedTx = func(*SyncPeer, chainhash.Hash) { forgotten.Add(1) }

	done := make(chan struct{})

	go func() {
		_ = peer.Run(t.Context())

		close(done)
	}()

	completeHandshake(t, sp)

	before := liveHeap()

	// One pong blocks in the writer, 16 fill the priority lane, and the next
	// blocks the loop.
	for i := range 20 {
		sp.write(t, wire.NewMsgPing(uint64(i)))
	}

	for i := range sent {
		tx := wire.NewMsgTx(1)
		tx.LockTime = uint32(i) //nolint:gosec // test data, distinguishes each tx's hash
		tx.AddTxOut(wire.NewTxOut(0, make([]byte, txSize)))
		sp.write(t, tx)
	}

	require.Zero(t, ing.callCount(), "the loop must be stalled for this test to mean anything")
	require.LessOrEqual(t, budget.Outstanding(), int64(limit))
	require.Greater(t, budget.Outstanding(), int64(limit-2*txSize), "the txs in the channels must be charged")
	require.Less(t, liveHeap()-before, int64(2*limit))

	// The peer reads again, the loop runs on, and every refused tx is forgotten
	// so that the next inv asks for it again.
	go func() { _, _ = io.Copy(io.Discard, sp.nc) }()

	require.Eventually(t, func() bool { return forgotten.Load() == sent-limit/(txSize+1000) },
		10*time.Second, 10*time.Millisecond)
	require.Equal(t, uint64(forgotten.Load()), peer.Info().TxDropped) //nolint:gosec // a count is never negative

	peer.Disconnect("test done")
	<-done

	require.Eventually(t, func() bool { return budget.Outstanding() == 0 }, 5*time.Second, 10*time.Millisecond,
		"a departed peer must leave no bytes charged")
}

// TestPeerReleasesUnreadTxBytesOnExit is the disconnect of a peer whose loop
// never reached the txs: they are still in the two inbound channels.
func TestPeerReleasesUnreadTxBytesOnExit(t *testing.T) {
	budget := transport.NewReceiveBudget(1<<20, 1<<20)
	peer, sp := newTxIngestingTestPeerWith(t, newBlockingTxIngestor(TxIngestOutcome{}), ulogger.TestLogger{}, budget)

	done := make(chan struct{})

	go func() {
		_ = peer.Run(t.Context())

		close(done)
	}()

	completeHandshake(t, sp)

	for i := range 20 {
		sp.write(t, wire.NewMsgPing(uint64(i)))
	}

	// More than one channel holds, so both the stream's and the association's
	// have entries left.
	const sent = recvQueueLen + 50

	for i := range sent {
		tx := wire.NewMsgTx(1)
		tx.LockTime = uint32(i) //nolint:gosec // test data, distinguishes each tx's hash
		sp.write(t, tx)
	}

	require.Eventually(t, func() bool { return budget.Outstanding() == int64(sent*wire.NewMsgTx(1).SerializeSize()) },
		5*time.Second, time.Millisecond)

	peer.Disconnect("test done")
	<-done

	require.Eventually(t, func() bool { return budget.Outstanding() == 0 }, 5*time.Second, 10*time.Millisecond,
		"a departed peer must leave no bytes charged")
}

// Peers that declare large transactions and never finish them must not stop the
// node from taking an honest peer's transactions.
func TestManagerTakesTxsWhileOtherPeersHoldUnfinishedOnes(t *testing.T) {
	for _, tc := range []struct {
		name string
		body int
	}{
		{name: "headers only", body: 0},
		{name: "most of the body", body: 90_000_000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ing := newBlockingTxIngestor(TxIngestOutcome{})
			close(ing.release)

			m := startedManagerWith(t, func(s *settings.Settings) {
				s.Policy = &settings.PolicySettings{MaxTxSizePolicy: 100_000_000}
			}, func(m *PeerManager) { m.txIngestor = ing })

			// Together the two lengths are exactly the budget.
			for i, declared := range []uint32{100_000_000, receiveBudgetBytes - 100_000_000} {
				far := establishAssociation(t, m, testAssociationID(byte(i+1))) //nolint:gosec // a small index

				frame := make([]byte, wire.MessageHeaderSize+min(tc.body, int(declared)-1))
				binary.LittleEndian.PutUint32(frame[0:4], uint32(wire.MainNet))
				copy(frame[4:4+wire.CommandSize], wire.CmdTx)
				binary.LittleEndian.PutUint32(frame[16:20], declared)

				require.NoError(t, far.nc.SetWriteDeadline(time.Now().Add(time.Minute)))

				_, err := far.nc.Write(frame)
				require.NoError(t, err)
			}

			honest := establishAssociation(t, m, testAssociationID(3))

			tx := wire.NewMsgTx(1)
			tx.AddTxOut(wire.NewTxOut(0, make([]byte, 200)))
			honest.write(t, tx)

			require.Eventually(t, func() bool { return ing.callCount() == 1 }, 10*time.Second, 10*time.Millisecond)

			if tc.body == 0 {
				require.Eventually(t, func() bool { return m.recvBudget.Outstanding() == 0 }, 5*time.Second, 10*time.Millisecond,
					"a header alone must reserve nothing")
			}
		})
	}
}

// liveHeap is the heap still reachable after a collection, in bytes.
func liveHeap() int64 {
	runtime.GC()
	runtime.GC()

	var stats runtime.MemStats

	runtime.ReadMemStats(&stats)

	return int64(stats.HeapAlloc) //nolint:gosec // a heap size fits an int64
}
