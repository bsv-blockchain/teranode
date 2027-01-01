package transport

import (
	"bytes"
	"context"
	"net"
	"runtime"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-wire"
	"github.com/stretchr/testify/require"
)

func testConfig() Config {
	return Config{
		Net:             wire.MainNet,
		ProtocolVersion: wire.ProtocolVersion,
		SendBudgetBytes: 1 << 20,
		RecvQueueLen:    32,
		WriteTimeout:    5 * time.Second,
	}
}

func TestConnRoundTrip(t *testing.T) {
	a, b := net.Pipe()
	ca := New(a, testConfig())
	cb := New(b, testConfig())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ca.Start(ctx)
	cb.Start(ctx)

	require.NoError(t, ca.Send(wire.NewMsgPing(42)))

	select {
	case msg := <-cb.Inbound():
		ping, ok := msg.Message.(*wire.MsgPing)
		require.True(t, ok)
		require.Equal(t, uint64(42), ping.Nonce)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for ping")
	}
}

func TestConnCloseUnblocksInbound(t *testing.T) {
	a, b := net.Pipe()
	ca := New(a, testConfig())
	cb := New(b, testConfig())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ca.Start(ctx)
	cb.Start(ctx)

	require.NoError(t, ca.Close())

	select {
	case _, open := <-cb.Inbound():
		require.False(t, open)
	case <-time.After(5 * time.Second):
		t.Fatal("inbound channel did not close")
	}
	<-cb.Done()
	require.Error(t, cb.Err())
}

func TestConnSendQueueFull(t *testing.T) {
	a, _ := net.Pipe() // no reader on the far side: writer will block
	ca := New(a, Config{
		Net: wire.MainNet, ProtocolVersion: wire.ProtocolVersion,
		SendBudgetBytes: 64, RecvQueueLen: 1, WriteTimeout: 100 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ca.Start(ctx)

	var sawFull bool

	for i := 0; i < 100; i++ {
		if err := ca.Send(wire.NewMsgPing(uint64(i))); err != nil {
			require.ErrorIs(t, err, ErrSendQueueFull)

			sawFull = true

			break
		}
	}

	require.True(t, sawFull, "send queue never reported full")
}

// TestConnSendRefusesAFullChannelWithoutBlocking: small messages can fill every
// channel entry while staying far below the byte budget. A Send that waited for
// the writer would park its caller for as long as the peer stops reading, so it
// must refuse instead, and give back the byte charge it took.
func TestConnSendRefusesAFullChannelWithoutBlocking(t *testing.T) {
	a, _ := net.Pipe() // no reader on the far side: the writer blocks
	ca := New(a, Config{
		Net: wire.MainNet, ProtocolVersion: wire.ProtocolVersion,
		SendBudgetBytes: 10 << 20, RecvQueueLen: 1, WriteTimeout: time.Minute,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ca.Start(ctx)

	result := make(chan error, 1)

	go func() {
		for i := 0; i < 3*sendQueueDepth; i++ {
			if err := ca.Send(wire.NewMsgPing(uint64(i))); err != nil {
				result <- err

				return
			}
		}

		result <- nil
	}()

	select {
	case err := <-result:
		require.ErrorIs(t, err, ErrSendQueueFull)
	case <-time.After(5 * time.Second):
		t.Fatal("Send blocked on a full channel instead of refusing")
	}

	before := ca.pending.Load()
	require.Error(t, ca.Send(wire.NewMsgPing(7)))
	require.Equal(t, before, ca.pending.Load(), "a refused Send must undo its byte charge")
}

// A peer may declare any payload length in a 24 byte header. The per-command
// limit must refuse it before a byte of payload is read or allocated.
func TestReadLoopRefusesAnOversizedBufferedHeader(t *testing.T) {
	cases := []struct {
		name    string
		command string
		length  uint32
	}{
		{name: "an inv above the advertised receive limit", command: wire.CmdInv, length: wire.DefaultMaxRecvPayloadLength + 1},
		{name: "an unknown command above the advertised receive limit", command: "bogus", length: wire.DefaultMaxRecvPayloadLength + 1},
		{name: "a protoconf above the legacy limit", command: wire.CmdProtoconf, length: 1<<20 + 1},
		{name: "a tx above the consensus transaction size", command: wire.CmdTx, length: 1_000_000_001},
		{name: "an unsupported exttx above the advertised receive limit", command: wire.CmdExtendedTx, length: 1_000_000_000},
		{name: "a tx above the configured message limit", command: wire.CmdTx, length: 3 << 20},
		{name: "a getblocktxn above its share of the block limit", command: wire.CmdGetBlockTxn, length: 1<<20/215*6 + wire.MessageHeaderSize + 1},
		{name: "a cmpctblock above the block limit", command: wire.CmdCmpctBlock, length: 1<<20 + 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, b := net.Pipe()
			defer a.Close()

			cfg := testConfig()
			cfg.MaxBlockPayload = 1 << 20

			c := New(b, cfg)
			c.Start(context.Background())

			go func() { _, _ = a.Write(frameHeader(wire.MainNet, tc.command, tc.length, [4]byte{})) }()

			select {
			case <-c.Done():
			case <-time.After(5 * time.Second):
				t.Fatal("the connection did not fail on the header alone")
			}

			require.ErrorContains(t, c.Err(), "exceeds")
			require.Equal(t, uint64(wire.MessageHeaderSize), c.BytesReceived())
		})
	}
}

// A header that declares a large payload inside its limit must not make the
// node allocate that payload before the bytes arrive.
func TestReadLoopDoesNotAllocateADeclaredPayload(t *testing.T) {
	cases := []struct {
		name    string
		command string
	}{
		{name: "tx", command: wire.CmdTx},
		{name: "cmpctblock", command: wire.CmdCmpctBlock},
	}

	const declared = 512 << 20

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, b := net.Pipe()
			defer a.Close()

			cfg := testConfig()
			cfg.MaxBlockPayload = 1 << 30
			cfg.MaxTxPayload = MaxTxPayloadConsensus
			cfg.AcceptCompactBlocks = true

			c := New(b, cfg)
			c.share.established.Store(true)
			c.Start(context.Background())

			defer c.Close()

			var before, after runtime.MemStats

			runtime.ReadMemStats(&before)

			_, err := a.Write(frameHeader(wire.MainNet, tc.command, declared, [4]byte{}))
			require.NoError(t, err)

			_, err = a.Write(make([]byte, 1024))
			require.NoError(t, err)

			runtime.ReadMemStats(&after)

			require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(16<<20))
		})
	}
}

// A transaction above the advertised receive limit takes the bounded read, and
// one above the connection's transaction limit is skipped. Both must leave the
// connection byte aligned and count every byte.
func TestReadLoopReadsOrSkipsALargeTx(t *testing.T) {
	bigTx := wire.NewMsgTx(1)
	bigTx.AddTxOut(wire.NewTxOut(0, make([]byte, 3<<20)))

	var payload bytes.Buffer

	require.NoError(t, bigTx.BsvEncode(&payload, wire.ProtocolVersion, wire.BaseEncoding))

	cases := []struct {
		name          string
		maxTxPayload  uint64
		wantDelivered bool
	}{
		{name: "inside the transaction limit it is delivered", maxTxPayload: 4 << 20, wantDelivered: true},
		{name: "above the transaction limit it is skipped", maxTxPayload: 2<<20 + 1, wantDelivered: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, b := net.Pipe()
			defer a.Close()

			cfg := testConfig()
			cfg.MaxTxPayload = tc.maxTxPayload

			c := New(b, cfg)
			c.share.established.Store(true)
			c.Start(context.Background())

			defer c.Close()

			go func() {
				writeRawFrame(t, a, wire.MainNet, wire.CmdTx, payload.Bytes())

				_, _ = wire.WriteMessageN(a, wire.NewMsgPing(7), wire.ProtocolVersion, wire.MainNet)
			}()

			if tc.wantDelivered {
				select {
				case msg := <-c.Inbound():
					got, ok := msg.Message.(*wire.MsgTx)
					require.True(t, ok)
					require.Equal(t, bigTx.TxHash(), got.TxHash())
				case <-time.After(10 * time.Second):
					t.Fatal("timed out waiting for the tx")
				}
			}

			recvPing(t, c, 7)

			require.Equal(t, uint64(2*wire.MessageHeaderSize+payload.Len()+8), c.BytesReceived())
		})
	}
}

// A large payload with a wrong checksum is still refused: the bounded read
// replays the bytes through go-wire's own verification.
func TestReadLoopChecksumsALargeTx(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()

	cfg := testConfig()
	cfg.MaxTxPayload = 4 << 20

	c := New(b, cfg)
	c.share.established.Store(true)
	c.Start(context.Background())

	payload := make([]byte, 3<<20)

	go func() {
		_, _ = a.Write(frameHeader(wire.MainNet, wire.CmdTx, uint32(len(payload)), [4]byte{1, 2, 3, 4}))
		_, _ = a.Write(payload)
	}()

	select {
	case <-c.Done():
	case <-time.After(10 * time.Second):
		t.Fatal("the connection did not fail on a bad checksum")
	}

	require.ErrorContains(t, c.Err(), "checksum")
}

// liveHeap is the heap still reachable after a collection, in bytes.
func liveHeap() int64 {
	runtime.GC()
	runtime.GC()

	var stats runtime.MemStats

	runtime.ReadMemStats(&stats)

	return int64(stats.HeapAlloc) //nolint:gosec // a heap size fits an int64
}

// A peer may declare a body close to the block limit for a command this node
// ignores. The bytes must go from the socket to nowhere, not into a buffer.
func TestReadLoopDoesNotHoldAnIgnoredBody(t *testing.T) {
	cases := []struct {
		name     string
		command  string
		declared uint32
		compact  bool
	}{
		{name: "cmpctblock with compact blocks off", command: wire.CmdCmpctBlock, declared: 4_000_000_000},
		{name: "cmpctblock above an idle budget", command: wire.CmdCmpctBlock, declared: 4_000_000_000, compact: true},
		{name: "getblocktxn", command: wire.CmdGetBlockTxn, declared: 119_000_000},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a, b := net.Pipe()
			defer a.Close()

			cfg := testConfig()
			cfg.MaxBlockPayload = 4 << 30
			cfg.AcceptCompactBlocks = tc.compact
			cfg.Budget = NewReceiveBudget(128<<20, 128<<20)

			c := New(b, cfg)
			c.share.established.Store(true)
			c.Start(context.Background())

			defer c.Close()

			before := liveHeap()

			_, err := a.Write(frameHeader(wire.MainNet, tc.command, tc.declared, [4]byte{}))
			require.NoError(t, err)

			chunk := make([]byte, 1<<20)

			for range 100 {
				_, err = a.Write(chunk)
				require.NoError(t, err)
			}

			require.Less(t, liveHeap()-before, int64(16<<20))
			require.Zero(t, cfg.Budget.Outstanding())
			require.NoError(t, c.Err())
		})
	}
}

// No handler reads an exttx, so a small one must not be decoded and queued
// outside the byte budget.
func TestReadLoopDoesNotDeliverAnExtendedTx(t *testing.T) {
	c, a := budgetConn(t, NewReceiveBudget(128<<20, 16<<20), time.Minute)

	body := make([]byte, 200_000)

	_, err := a.Write(frameHeader(wire.MainNet, wire.CmdExtendedTx, uint32(len(body)), [4]byte{}))
	require.NoError(t, err)

	_, err = a.Write(body)
	require.NoError(t, err)

	_, err = wire.WriteMessageN(a, wire.NewMsgVerAck(), wire.ProtocolVersion, wire.MainNet)
	require.NoError(t, err)

	require.IsType(t, &wire.MsgVerAck{}, (<-c.Inbound()).Message)
	require.NoError(t, c.Err())
}

// budgetConn starts a Conn that shares budget and returns the peer's end.
func budgetConn(t *testing.T, budget *ReceiveBudget, bodyTimeout time.Duration) (*Conn, net.Conn) {
	t.Helper()

	a, b := net.Pipe()

	cfg := testConfig()
	cfg.MaxBlockPayload = 4 << 30
	cfg.MaxTxPayload = MaxTxPayloadConsensus
	cfg.AcceptCompactBlocks = true
	cfg.Budget = budget
	cfg.ChargedBodyTimeout = bodyTimeout

	c := New(b, cfg)
	c.share.established.Store(true)
	c.Start(context.Background())

	t.Cleanup(func() {
		_ = c.Close()
		_ = a.Close()
	})

	return c, a
}

// A peer that has not finished the version handshake gets no share of the budget:
// its bodies are read and dropped. A verack with no version before it is not one.
func TestReadLoopDropsChargedBodiesBeforeTheHandshake(t *testing.T) {
	a, b := net.Pipe()

	cfg := testConfig()
	cfg.Budget = NewReceiveBudget(1<<30, 1<<30)

	c := New(b, cfg)
	c.Start(context.Background())

	t.Cleanup(func() {
		_ = c.Close()
		_ = a.Close()
	})

	send := func(msg wire.Message) {
		_, err := wire.WriteMessageN(a, msg, wire.ProtocolVersion, wire.MainNet)
		require.NoError(t, err)
	}

	addr := wire.NewNetAddressIPPort(nil, 8333, 0)
	tx := wire.NewMsgTx(1)

	for _, msg := range []wire.Message{wire.NewMsgVerAck(), wire.NewMsgVersion(addr, addr, 1, 0)} {
		send(tx)
		send(msg)
		require.IsType(t, msg, (<-c.Inbound()).Message, "the tx before it must be dropped")
		require.Zero(t, cfg.Budget.Outstanding())
	}

	send(wire.NewMsgVerAck())
	require.IsType(t, &wire.MsgVerAck{}, (<-c.Inbound()).Message)

	send(tx)

	in := <-c.Inbound()
	require.IsType(t, tx, in.Message)
	require.Equal(t, int64(tx.SerializeSize()), cfg.Budget.Outstanding())
}

// A body the budget refuses is read off the socket without a buffer and the
// connection stays aligned. A tx and a cmpctblock are reported, so that the node
// can ask for the transaction or the block again.
func TestReadLoopDropsABodyTheBudgetRefuses(t *testing.T) {
	tx := wire.NewMsgTx(1)
	tx.AddTxOut(wire.NewTxOut(0, make([]byte, 3<<20)))

	var txPayload bytes.Buffer

	require.NoError(t, tx.BsvEncode(&txPayload, wire.ProtocolVersion, wire.BaseEncoding))

	header := wire.BlockHeader{Version: 4, Nonce: 77, Timestamp: time.Unix(1_700_000_000, 0)}

	compact := func(size int) []byte {
		var payload bytes.Buffer

		require.NoError(t, header.Serialize(&payload))

		return append(payload.Bytes(), make([]byte, size)...)
	}

	cases := []struct {
		name    string
		command string
		payload []byte
	}{
		{name: "tx", command: wire.CmdTx, payload: txPayload.Bytes()},
		{name: "cmpctblock", command: wire.CmdCmpctBlock, payload: compact(3 << 20)},
		{name: "cmpctblock above a peer share", command: wire.CmdCmpctBlock, payload: compact(100 << 20)},
		{name: "a large inv", command: wire.CmdInv, payload: make([]byte, 1<<20)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const free = 100_000

			budget := NewReceiveBudget(1<<19+free, 4<<20)

			held := (&peerShare{budget: budget}).newCharge(1<<19, false)
			require.True(t, held.grow(1<<19))

			defer held.Release()

			c, a := budgetConn(t, budget, time.Minute)

			before := liveHeap()

			writeRawFrame(t, a, wire.MainNet, tc.command, tc.payload)

			switch tc.command {
			case wire.CmdTx:
				in := <-c.Inbound()
				require.Nil(t, in.Message)
				require.NotNil(t, in.RefusedTx)
				require.Equal(t, tx.TxHash(), *in.RefusedTx)
			case wire.CmdCmpctBlock:
				in := <-c.Inbound()
				require.Nil(t, in.Message)
				require.NotNil(t, in.RefusedBlock)
				require.Equal(t, header.BlockHash(), in.RefusedBlock.BlockHash())
			}

			require.Less(t, liveHeap()-before, int64(8<<20))
			require.Equal(t, int64(1<<19), budget.Outstanding())

			go func() { _, _ = wire.WriteMessageN(a, wire.NewMsgPing(7), wire.ProtocolVersion, wire.MainNet) }()

			recvPing(t, c, 7)
			require.Equal(t, uint64(2*wire.MessageHeaderSize+len(tc.payload)+8), c.BytesReceived())
		})
	}
}

// The charge grows with the bytes that arrive, not with the declared length, and
// comes back on every way the read can end without a consumer.
func TestReadLoopReleasesTheChargeOfAFailedBody(t *testing.T) {
	const declared = 3 << 20

	cases := []struct {
		name    string
		timeout time.Duration
		end     func(t *testing.T, c *Conn, a net.Conn)
		wantErr string
	}{
		{name: "the peer trickles past the body timeout", timeout: 300 * time.Millisecond, wantErr: "not delivered within", end: func(t *testing.T, c *Conn, a net.Conn) {
			for c.Err() == nil {
				_, _ = a.Write([]byte{0})

				time.Sleep(20 * time.Millisecond)
			}
		}},
		{name: "the peer disconnects", timeout: time.Minute, wantErr: "EOF", end: func(t *testing.T, _ *Conn, a net.Conn) {
			require.NoError(t, a.Close())
		}},
		{name: "the node closes", timeout: time.Minute, wantErr: "closed locally", end: func(t *testing.T, c *Conn, _ net.Conn) {
			require.NoError(t, c.Close())
		}},
		{name: "the body does not decode", timeout: time.Minute, wantErr: "checksum", end: func(t *testing.T, _ *Conn, a net.Conn) {
			_, err := a.Write(make([]byte, declared-1))
			require.NoError(t, err)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			budget := NewReceiveBudget(1<<30, 1<<30)
			c, a := budgetConn(t, budget, tc.timeout)

			_, err := a.Write(frameHeader(wire.MainNet, wire.CmdTx, declared, [4]byte{1, 2, 3, 4}))
			require.NoError(t, err)
			require.Zero(t, budget.Outstanding())

			_, err = a.Write([]byte{0})
			require.NoError(t, err)
			require.Eventually(t, func() bool { return budget.Outstanding() == 1 }, 5*time.Second, time.Millisecond)

			tc.end(t, c, a)

			select {
			case <-c.Done():
			case <-time.After(10 * time.Second):
				t.Fatal("the connection did not end")
			}

			require.ErrorContains(t, c.Err(), tc.wantErr)
			require.Zero(t, budget.Outstanding())
		})
	}
}

// A transaction larger than the whole budget is taken through the oversize slot,
// and the body timeout must not outlive the body it was set for.
func TestReadLoopAdmitsAnOversizedTx(t *testing.T) {
	budget := NewReceiveBudget(1000, 500)
	c, a := budgetConn(t, budget, 500*time.Millisecond)

	tx := wire.NewMsgTx(1)
	tx.AddTxOut(wire.NewTxOut(0, make([]byte, 3<<20)))

	_, err := wire.WriteMessageN(a, tx, wire.ProtocolVersion, wire.MainNet)
	require.NoError(t, err)

	in := <-c.Inbound()
	require.NotNil(t, in.Message)
	require.Equal(t, int64(tx.SerializeSize()), budget.Outstanding())

	in.Charge.Release()
	require.Zero(t, budget.Outstanding())

	time.Sleep(700 * time.Millisecond)

	go func() { _, _ = wire.WriteMessageN(a, wire.NewMsgPing(7), wire.ProtocolVersion, wire.MainNet) }()

	recvPing(t, c, 7)
}
