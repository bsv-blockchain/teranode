// Package transport is the net.cpp port: it owns sockets, framing, and
// per-connection flow control. It knows nothing about protocol decisions.
package transport

import (
	"bytes"
	"context"
	"crypto/sha256"
	"hash"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/ulogger"
)

// ErrSendQueueFull carries its own code because the teranode errors package
// matches errors.Is by code, and callers distinguish this condition.
var ErrSendQueueFull = errors.New(errors.ERR_THRESHOLD_EXCEEDED, "svp2p: send queue full")

// ErrConnClosed is what Err reports when the connection was shut down locally
// rather than by a fault. A close that follows a real failure keeps the
// failure: quitOnce records the first cause only.
var ErrConnClosed = errors.New(errors.ERR_ERROR, "svp2p: connection closed locally")

type Config struct {
	Net             wire.BitcoinNet
	ProtocolVersion uint32
	SendBudgetBytes int
	RecvQueueLen    int
	WriteTimeout    time.Duration

	// MaxBlockPayload bounds an inbound block payload, basic or extended. Zero
	// defers to wire.MaxBlockPayload() (the process-wide -excessiveblocksize).
	// protocol.cpp GetMaxPayloadLength: the extended header only lifts the
	// basic header's uint32 ceiling — it does not exempt the payload from the
	// node's excessive block size limit, so this bounds an extended frame the
	// same as it bounds a basic one.
	MaxBlockPayload uint64

	// MaxTxPayload is the largest transaction the connection delivers. A
	// larger one, up to SVNode's consensus transaction size, is read off the
	// socket and dropped. Zero defers to the advertised receive limit.
	MaxTxPayload uint64

	// AcceptCompactBlocks delivers inbound cmpctblock messages. Without it the
	// node ignores them, so each one is read off the socket and dropped.
	AcceptCompactBlocks bool

	// Budget is the node-wide receive budget, shared by every connection. Nil
	// means no bound, which only a test that builds a Conn directly wants.
	Budget *ReceiveBudget

	// ChargedBodyTimeout is how long a peer may take to deliver a body that is
	// charged to Budget. A slower peer is disconnected, so it cannot hold the
	// bytes for as long as it likes. Zero means no limit.
	ChargedBodyTimeout time.Duration

	// Logger receives the transport's own debug lines. It is optional: nil
	// turns that logging off, which is what a test building a Conn directly
	// wants.
	Logger ulogger.Logger

	// StreamType is the association stream this connection carries. Zero means
	// GENERAL: association.cpp:43 gives the first socket of an association the
	// GENERAL type, and every other type is opened later.
	StreamType wire.StreamType

	// Prefix is bytes already taken off the socket that the read loop must
	// still see. The inbound classifier reads the first message off the raw
	// socket to decide whether the connection is a peer or a new stream
	// (net_processing.cpp:4708-4715), so a connection that turns out to be a
	// peer hands those bytes back here rather than losing them.
	Prefix []byte
}

// prefixConn replays bytes the caller already consumed before delegating to
// the real socket. Only the read loop reads, so the cursor needs no lock.
type prefixConn struct {
	net.Conn

	prefix []byte
}

func (p *prefixConn) Read(b []byte) (int, error) {
	if len(p.prefix) > 0 {
		n := copy(b, p.prefix)
		p.prefix = p.prefix[n:]

		// A slice of length zero still pins the whole backing array, and the
		// prefix is a full first message. Drop the reference once it is spent.
		if len(p.prefix) == 0 {
			p.prefix = nil
		}

		return n, nil
	}

	return p.Conn.Read(b)
}

// StreamType reports which association stream this connection carries. An
// unset Config.StreamType reads as GENERAL (association.cpp:43).
func (c *Conn) StreamType() wire.StreamType {
	if c.cfg.StreamType == wire.StreamTypeUnknown {
		return wire.StreamTypeGeneral
	}

	return c.cfg.StreamType
}

// debugf writes one line when the caller supplied a logger, and nothing when
// it did not.
func (c *Conn) debugf(format string, args ...interface{}) {
	if c.cfg.Logger == nil {
		return
	}

	c.cfg.Logger.Debugf(format, args...)
}

// MaxBlockPayload returns the configured block payload ceiling, or the
// process-wide default when the connection did not set one.
func (c *Conn) MaxBlockPayload() uint64 {
	if c.cfg.MaxBlockPayload != 0 {
		return c.cfg.MaxBlockPayload
	}

	return wire.MaxBlockPayload()
}

// queuedMsg is one entry on a send lane. Exactly one of msg and block is set:
// msg takes go-wire's framing path, block takes the streamed path (see
// SendBlock). Both share one lane so that a getdata answered with a mix of tx
// and block messages reaches the socket in request order — two lanes would
// leave the order to the writer's select.
type queuedMsg struct {
	msg   wire.Message
	size  int
	block *blockSend
}

// Conn wraps one net.Conn with a reader goroutine and a writer goroutine.
// Receive flow control: the reader blocks when inbound is full (the
// net.cpp fPauseRecv contract expressed as a bounded channel).
// Send flow control: Send is the droppable lane bounded by a byte budget
// (net.cpp nSendSize vs GetSendBufferSize); SendPriority is the reserved
// lane for mandatory protocol replies (pong, verack); SendBlock is the
// streamed lane, which is bounded by the socket itself rather than by the
// byte budget (see SendBlock).
type Conn struct {
	nc            net.Conn
	cfg           Config
	share         *peerShare
	pver          atomic.Uint32
	inbound       chan InboundMessage
	inboundBlocks chan *BlockStream
	inboundTxns   chan *TxnStream
	sendCh        chan queuedMsg
	priCh         chan queuedMsg
	pending       atomic.Int64
	sent          atomic.Uint64
	received      atomic.Uint64
	quit          chan struct{}
	done          chan struct{}
	sockClosed    chan struct{}
	errMu         sync.Mutex
	err           error
	quitOnce      sync.Once
	closeOnce     sync.Once
	startOnce     sync.Once
}

func New(nc net.Conn, cfg Config) *Conn {
	if len(cfg.Prefix) > 0 {
		nc = &prefixConn{Conn: nc, prefix: cfg.Prefix}
	}

	c := &Conn{
		nc:      nc,
		cfg:     cfg,
		share:   &peerShare{budget: cfg.Budget},
		inbound: make(chan InboundMessage, cfg.RecvQueueLen),
		// Unbuffered: the read loop hands the socket to one consumer at a
		// time and waits for it. See InboundBlocks.
		inboundBlocks: make(chan *BlockStream),
		inboundTxns:   make(chan *TxnStream),
		sendCh:        make(chan queuedMsg, sendQueueDepth),
		priCh:         make(chan queuedMsg, 16),
		quit:          make(chan struct{}),
		done:          make(chan struct{}),
		sockClosed:    make(chan struct{}),
	}
	c.pver.Store(cfg.ProtocolVersion)

	return c
}

// Start launches the reader and the writer. startOnce is the single owner of
// done: whichever of Start and closeNC claims it takes responsibility for
// closing done, so a connection that is closed before it ever ran still
// reports Done, and one that is started reports Done only once both loops have
// left. An Association needs the first case, because it closes a stream it
// refuses to attach and that stream was never started.
func (c *Conn) Start(ctx context.Context) {
	started := false

	c.startOnce.Do(func() { started = true })

	if !started {
		return
	}

	var wg sync.WaitGroup

	wg.Add(2)

	go func() { defer wg.Done(); c.readLoop() }()
	go func() { defer wg.Done(); c.writeLoop() }()

	go func() {
		wg.Wait()
		close(c.done)
	}()

	go func() {
		select {
		case <-ctx.Done():
			c.fail(ctx.Err())
		case <-c.quit:
		}
	}()
}

func (c *Conn) readLoop() {
	defer close(c.inbound)
	defer close(c.inboundBlocks)
	defer close(c.inboundTxns)

	versionRead := false

	for {
		n, hdr, err := readWireHeader(c.nc)

		c.received.Add(uint64(n)) //nolint:gosec // byte count is never negative

		if err != nil {
			c.fail(err)
			return
		}

		if hdr.extended {
			// version.h:51 EXTENDED_PAYLOAD_VERSION: only a 70016 peer may frame this.
			if c.pver.Load() < ExtendedPayloadVersion {
				c.fail(ErrExtendedVersion)
				return
			}

			// A DEVIATION, not a port: protocol.cpp:262-266 keys the extended
			// header on the COMMAND alone and would read such a frame whatever
			// it carries. protocol.cpp:220-237 only WRITES one for a payload
			// above uint32 max, and any such payload already exceeds our
			// advertised maxRecvPayloadLength (net_processing.cpp:3306). Only
			// the two streamed commands can grow that far, so no honest peer
			// sends anything else this way and refusing is the safer half of
			// the difference.
			if !isStreamedCommand(hdr.command) {
				c.fail(ErrExtendedNonBlock)
				return
			}

			c.debugf("[svp2p] extended %s frame from %s: %d bytes", hdr.command, c.RemoteAddr(), hdr.length)
		}

		// Detect a streamed command before any payload byte is materialized,
		// and hand the socket to the consumer as a stream, whether the header
		// is basic or extended: hdr.command already carries the real command
		// either way.
		switch hdr.command {
		case wire.CmdBlock:
			if err := c.readBlock(hdr); err != nil {
				c.fail(err)
				return
			}

			continue

		case wire.CmdBlockTxn:
			if err := c.readTxns(hdr); err != nil {
				c.fail(err)
				return
			}

			continue
		}

		in, err := c.readBuffered(hdr)
		if err != nil {
			c.fail(err)
			return
		}

		if in.Message == nil && in.RefusedTx == nil && in.RefusedBlock == nil {
			continue
		}

		// Tracked here and not by the consumer, which runs behind this loop: a tx
		// right after the verack must not be judged by a handshake still queued.
		switch in.Message.(type) {
		case *wire.MsgVersion:
			versionRead = true
		case *wire.MsgVerAck:
			if versionRead {
				c.share.established.Store(true)
			}
		}

		select {
		case c.inbound <- in: // blocks when full: receive backpressure
		case <-c.quit:
			in.Charge.Release()

			return
		}
	}
}

// SVNode's per-command payload limits (protocol.cpp:63-99 GetMaxMessageLength).
const (
	// protocol.h:40 LEGACY_MAX_PROTOCOL_PAYLOAD_LENGTH, the protoconf limit.
	legacyMaxPayload = uint64(1 << 20)

	// MaxTxPayloadConsensus is consensus.h:28 MAX_TX_SIZE_CONSENSUS_AFTER_GENESIS.
	MaxTxPayloadConsensus = uint64(1_000_000_000)

	// protocol.cpp:78-80 MIN_TX_SIZE and SHORT_TXID_SIZE, which size a
	// getblocktxn from the block limit.
	minRealisticTxBytes = 215
	shortTxIDBytes      = 6
)

// maxBufferedPayload is the largest payload a peer may declare for a buffered
// command, checked before go-wire sees the header. go-wire's own maxima follow
// the block limit for every command, so they do not bound a small message.
func (c *Conn) maxBufferedPayload(cmd string) uint64 {
	// Match go-wire's process-wide message ceiling derived from the excessive
	// block size before copying any payload off the socket.
	maxPayload := c.MaxBlockPayload() / 1_000_000 * (1 << 20) * 2
	var commandMax uint64

	switch cmd {
	case wire.CmdProtoconf:
		commandMax = legacyMaxPayload
	case wire.CmdTx:
		commandMax = MaxTxPayloadConsensus
	case wire.CmdExtendedTx:
		// The protocol does not handle exttx. Keep its unsupported body small.
		commandMax = uint64(wire.DefaultMaxRecvPayloadLength)
	case wire.CmdGetBlockTxn:
		commandMax = c.MaxBlockPayload()/minRealisticTxBytes*shortTxIDBytes + wire.MessageHeaderSize
	case wire.CmdCmpctBlock:
		commandMax = c.MaxBlockPayload()
	default:
		commandMax = uint64(wire.DefaultMaxRecvPayloadLength)
	}

	if commandMax < maxPayload {
		return commandMax
	}

	return maxPayload
}

// MaxTxPayload is the largest transaction this connection delivers, or the
// advertised receive limit when the connection did not set one.
func (c *Conn) MaxTxPayload() uint64 {
	if c.cfg.MaxTxPayload != 0 {
		return c.cfg.MaxTxPayload
	}

	return uint64(wire.DefaultMaxRecvPayloadLength)
}

// readBuffered reads one non-streamed message through go-wire's framing path,
// checksum verification included, by replaying the header bytes already taken.
// It is reached only by basic frames, because an extended non-block header is
// refused earlier, so the 24 byte header accounting stays correct.
//
// go-wire allocates the whole declared payload before it reads a byte. A charged
// body is therefore read here first, in chunks that are charged to the receive
// budget as their bytes arrive. One the budget refuses is read off the socket
// and dropped. The read loop never waits for the budget. An empty result with a
// nil error means the payload was skipped.
func (c *Conn) readBuffered(hdr wireHeader) (InboundMessage, error) {
	if hdr.magic != c.cfg.Net {
		return InboundMessage{}, errors.New(errors.ERR_NETWORK_INVALID_RESPONSE,
			"svp2p: %s message from other network [%v]", hdr.command, hdr.magic)
	}

	if maxPayload := c.maxBufferedPayload(hdr.command); hdr.length > maxPayload {
		return InboundMessage{}, errors.New(errors.ERR_NETWORK_INVALID_RESPONSE,
			"svp2p: %s payload of %d bytes exceeds the %d byte maximum", hdr.command, hdr.length, maxPayload)
	}

	// SVNode cannot refuse a transaction on a policy size without banning an
	// honest peer (protocol.cpp:72-73), and neither can this node: a
	// transaction it would never ingest is read off the socket and dropped.
	// An exttx payload also carries its parent outputs, so its length does not
	// measure the transaction. Unsupported large exttx frames were rejected above.
	if hdr.command == wire.CmdTx && hdr.length > c.MaxTxPayload() {
		c.debugf("[svp2p] skipping a %d byte %s from %s: above the %d byte transaction limit", hdr.length, hdr.command, c.RemoteAddr(), c.MaxTxPayload())

		return InboundMessage{}, c.copyPayload(io.Discard, hdr.length)
	}

	if c.ignoresBody(hdr.command) {
		c.debugf("[svp2p] skipping a %d byte %s from %s: this node ignores it", hdr.length, hdr.command, c.RemoteAddr())

		return InboundMessage{}, c.copyPayload(io.Discard, hdr.length)
	}

	if !isCharged(hdr) {
		total, msg, err := c.decodeBody(hdr, c.nc)

		if total > wire.MessageHeaderSize {
			c.received.Add(uint64(total - wire.MessageHeaderSize)) //nolint:gosec // header bytes are already counted
		}

		return InboundMessage{Message: msg}, err
	}

	if !c.share.established.Load() {
		c.debugf("[svp2p] skipping a %d byte %s from %s: the handshake is not complete", hdr.length, hdr.command, c.RemoteAddr())

		return InboundMessage{}, c.copyPayload(io.Discard, hdr.length)
	}

	return c.readCharged(hdr)
}

// isCharged reports whether a buffered message counts against the receive
// budget. Small messages of the other commands do not: refusing one could cost
// the node its handshake or its header sync.
func isCharged(hdr wireHeader) bool {
	return hdr.command == wire.CmdTx || hdr.command == wire.CmdCmpctBlock || hdr.length > unchargedPayloadBytes
}

// bodyChunkBytes is the most a charged body allocates ahead of the bytes that
// arrive.
const bodyChunkBytes = 64 << 10

// readCharged reads one body under the receive budget. Only a transaction may
// use the oversize slot: a block whose cmpctblock is refused arrives by getdata,
// and a cmpctblock can be as large as the block limit.
func (c *Conn) readCharged(hdr wireHeader) (InboundMessage, error) {
	if hdr.command == wire.CmdCmpctBlock && !c.share.fits(hdr.length) {
		return c.refuseBody(hdr, nil)
	}

	charge := c.share.newCharge(hdr.length, hdr.command == wire.CmdTx)

	chunks, granted, err := c.receiveBody(hdr, charge)
	if err != nil {
		charge.Release()

		return InboundMessage{}, err
	}

	if !granted {
		charge.Release()

		return c.refuseBody(hdr, chunks)
	}

	_, msg, err := c.decodeBody(hdr, chunkReader(chunks))
	if err != nil {
		charge.Release()

		return InboundMessage{}, err
	}

	return InboundMessage{Message: msg, Charge: charge}, nil
}

// receiveBody reads a body into chunks and grows charge by what arrives. It
// stops, with granted false, at the first bytes the budget refuses; chunks then
// holds everything read so far.
//
// ChargedBodyTimeout covers the whole body, because a limit per read lets a peer
// trickle one byte at a time.
func (c *Conn) receiveBody(hdr wireHeader, charge *Charge) (chunks [][]byte, granted bool, err error) {
	if c.cfg.ChargedBodyTimeout > 0 {
		if err = c.nc.SetReadDeadline(time.Now().Add(c.cfg.ChargedBodyTimeout)); err != nil {
			return nil, false, err
		}
	}

	granted = true

	for remaining := hdr.length; remaining > 0 && granted; {
		last := len(chunks) - 1

		if last < 0 || len(chunks[last]) == cap(chunks[last]) {
			chunks = append(chunks, make([]byte, 0, min(remaining, bodyChunkBytes)))
			last++
		}

		chunk := chunks[last]

		n, readErr := c.nc.Read(chunk[len(chunk):cap(chunk)])

		c.received.Add(uint64(n)) //nolint:gosec // byte count is never negative

		chunks[last] = chunk[:len(chunk)+n]
		remaining -= uint64(n) //nolint:gosec // byte count is never negative

		if readErr != nil && remaining > 0 {
			return nil, false, c.bodyReadError(hdr, readErr)
		}

		granted = charge.grow(int64(n))
	}

	if c.cfg.ChargedBodyTimeout > 0 {
		err = c.nc.SetReadDeadline(time.Time{})
	}

	return chunks, granted, err
}

func (c *Conn) bodyReadError(hdr wireHeader, err error) error {
	if err == io.EOF { //nolint:errorlint // a socket read never wraps io.EOF
		return io.ErrUnexpectedEOF
	}

	var timeout net.Error

	if errors.As(err, &timeout) && timeout.Timeout() {
		return errors.New(errors.ERR_NETWORK_TIMEOUT,
			"svp2p: %d byte %s body not delivered within %s", hdr.length, hdr.command, c.cfg.ChargedBodyTimeout, err)
	}

	return err
}

func chunkReader(chunks [][]byte) io.Reader {
	readers := make([]io.Reader, len(chunks))
	for i, chunk := range chunks {
		readers[i] = bytes.NewReader(chunk)
	}

	return io.MultiReader(readers...)
}

// refusedBody hashes a body that is not kept, and keeps its first bytes, which
// in a cmpctblock are the block header.
type refusedBody struct {
	digest hash.Hash
	prefix []byte
}

func (r *refusedBody) Write(p []byte) (int, error) {
	if missing := wire.MaxBlockHeaderPayload - len(r.prefix); missing > 0 {
		r.prefix = append(r.prefix, p[:min(missing, len(p))]...)
	}

	return r.digest.Write(p)
}

// refuseBody drops a body the budget refused: the chunks already read, then the
// rest off the socket without a buffer. It reports what the receiver needs to
// ask again: the id of a transaction, which is also its message checksum, or the
// header of a cmpctblock.
func (c *Conn) refuseBody(hdr wireHeader, chunks [][]byte) (InboundMessage, error) {
	c.debugf("[svp2p] dropping a %d byte %s from %s: over the receive budget", hdr.length, hdr.command, c.RemoteAddr())

	body := &refusedBody{digest: sha256.New()}
	rest := hdr.length

	for i, chunk := range chunks {
		_, _ = body.Write(chunk)
		rest -= uint64(len(chunk))
		chunks[i] = nil
	}

	if err := c.copyPayload(body, rest); err != nil {
		return InboundMessage{}, err
	}

	id := chainhash.Hash(sha256.Sum256(body.digest.Sum(nil)))

	if !bytes.Equal(id[:4], hdr.raw[wire.MessageHeaderSize-4:]) {
		return InboundMessage{}, errors.New(errors.ERR_NETWORK_INVALID_RESPONSE, "svp2p: %s payload checksum failed", hdr.command)
	}

	switch hdr.command {
	case wire.CmdTx:
		return InboundMessage{RefusedTx: &id}, nil

	case wire.CmdCmpctBlock:
		header := &wire.BlockHeader{}

		if err := header.Deserialize(bytes.NewReader(body.prefix)); err != nil {
			return InboundMessage{}, errors.New(errors.ERR_NETWORK_INVALID_RESPONSE, "svp2p: %s without a block header", hdr.command, err)
		}

		return InboundMessage{RefusedBlock: header}, nil
	}

	return InboundMessage{}, nil
}

// decodeBody decodes one message from its header and body, and reports the
// bytes go-wire consumed, the header included.
func (c *Conn) decodeBody(hdr wireHeader, body io.Reader) (int, wire.Message, error) {
	total, msg, _, err := wire.ReadMessageWithEncodingN(io.MultiReader(bytes.NewReader(hdr.raw[:]), body), c.pver.Load(), c.cfg.Net, wire.BaseEncoding)

	return total, msg, err
}

// ignoresBody reports whether the node has no use for a command whose body may
// be large: getblocktxn always, because compact blocks are receive-only, exttx
// always, because no handler reads it, and cmpctblock while compact blocks are
// off.
func (c *Conn) ignoresBody(cmd string) bool {
	return cmd == wire.CmdGetBlockTxn || cmd == wire.CmdExtendedTx || (cmd == wire.CmdCmpctBlock && !c.cfg.AcceptCompactBlocks)
}

// copyPayload moves length payload bytes off the socket into dst and counts
// them.
func (c *Conn) copyPayload(dst io.Writer, length uint64) error {
	n, err := io.CopyN(dst, c.nc, int64(length)) //nolint:gosec // bounded by maxBufferedPayload

	c.received.Add(uint64(n)) //nolint:gosec // byte count is never negative

	if err == io.EOF { //nolint:errorlint // io.CopyN never wraps io.EOF
		return io.ErrUnexpectedEOF
	}

	return err
}

// isStreamedCommand reports whether a command takes the streaming path instead
// of go-wire's buffered framing. Both entries can exceed uint32 bytes, so both
// are also the only commands an extended header may legitimately carry
// (protocol.cpp:220-263).
func isStreamedCommand(cmd string) bool {
	return cmd == wire.CmdBlock || cmd == wire.CmdBlockTxn
}

// checkStreamHeader repeats the two checks wire.ReadMessageWithEncodingN makes
// on the buffered path that matter for a streamed payload. readWireHeader
// bypasses them, and both commands answer to the same block payload ceiling:
// a blocktxn carries whole transactions of one block, so it can approach the
// block's own size and nothing smaller would bound it honestly.
func (c *Conn) checkStreamHeader(hdr wireHeader) error {
	if hdr.magic != c.cfg.Net {
		return errors.New(errors.ERR_NETWORK_INVALID_RESPONSE,
			"svp2p: %s message from other network [%v]", hdr.command, hdr.magic)
	}

	if maxPayload := c.MaxBlockPayload(); hdr.length > maxPayload {
		return errors.New(errors.ERR_NETWORK_INVALID_RESPONSE,
			"svp2p: %s payload of %d bytes exceeds the %d byte maximum", hdr.command, hdr.length, maxPayload)
	}

	return nil
}

// readBlock owns the socket for the whole declared block payload. It delivers
// the stream, then blocks until the consumer closes it. An error returned here
// means the connection is no longer byte aligned, or the peer framing is
// broken, so the caller fails the connection.
func (c *Conn) readBlock(hdr wireHeader) error {
	if err := c.checkStreamHeader(hdr); err != nil {
		return err
	}

	bs, err := newBlockStream(c.nc, hdr.length, c.pver.Load())
	bs.extended = hdr.extended

	return serveStream(c, c.inboundBlocks, bs, wire.CmdBlock, err)
}

// readTxns owns the socket for the whole declared blocktxn payload, exactly as
// readBlock does for a block.
func (c *Conn) readTxns(hdr wireHeader) error {
	if err := c.checkStreamHeader(hdr); err != nil {
		return err
	}

	ts, err := newTxnStream(c.nc, hdr.length, c.pver.Load())
	ts.extended = hdr.extended

	return serveStream(c, c.inboundTxns, ts, wire.CmdBlockTxn, err)
}

// serveStream is the half readBlock and readTxns share: charge the bytes the
// read loop already took off the socket, deliver the stream, and park until
// the consumer closes it.
//
// Payload bytes are charged as they leave the socket, in two steps: the part
// the read loop decoded itself, then whatever the consumer read plus whatever
// the drain discarded. A stream the consumer closes is always drained to the
// boundary, so a completed payload charges the full declared length, as the
// buffered path does. The paths that charge less are the ones that fail the
// connection.
//
// decodeErr is the error from decoding the fixed prefix. It is taken as an
// argument rather than checked by the caller so that the bytes the failed
// decode consumed are charged first — a caller that returned early would
// under-count them.
func serveStream[T streamedPayload](c *Conn, ch chan<- T, s T, kind string, decodeErr error) error {
	ps := s.core()

	counted := ps.consumed()
	c.received.Add(counted)

	if decodeErr != nil {
		return decodeErr
	}

	defer func() { c.received.Add(ps.consumed() - counted) }()

	select {
	case ch <- s:
	case <-c.quit:
		return errors.New(errors.ERR_ERROR, "svp2p: connection closed before the %s stream was delivered", kind)
	case <-c.sockClosed:
		return errors.New(errors.ERR_ERROR, "svp2p: socket closed before the %s stream was delivered", kind)
	}

	select {
	case <-ps.done:
	case <-c.quit:
		return errors.New(errors.ERR_ERROR, "svp2p: connection closed with a %s stream still open", kind)
	case <-c.sockClosed:
		return errors.New(errors.ERR_ERROR, "svp2p: socket closed with a %s stream still open", kind)
	}

	// Close is idempotent; this call reports whether the drain reached the
	// payload boundary. A short stream leaves the socket misaligned.
	return ps.Close()
}

func (c *Conn) writeLoop() {
	for {
		var q queuedMsg

		select {
		case q = <-c.priCh:
		default:
			select {
			case q = <-c.priCh:
			case q = <-c.sendCh:
				c.pending.Add(int64(-q.size))
			case <-c.quit:
				return
			}
		}

		// A streamed block is written HERE, on the single writer, for the
		// whole header and body. See SendBlock.
		if q.block != nil {
			// Deliberately vague about WHICH fault, because writeBlock has
			// three falsy returns and they do not share a symptom: a partial
			// header write, a body that ends early — both of which misalign
			// the socket — and a payload that changed between the two passes,
			// where the socket is perfectly aligned and only the checksum is
			// wrong. All three are unrecoverable and all three end the
			// connection; the precise cause already reached the caller through
			// bs.done, so naming any one of them here would mislead an
			// operator reading the log.
			if !c.writeBlock(q.block) {
				c.fail(errors.New(errors.ERR_ERROR, "svp2p: block send failed mid-frame, the connection cannot be reused"))
				return
			}

			continue
		}

		n, err := wire.WriteMessageWithEncodingN(c.nc, q.msg, c.pver.Load(), c.cfg.Net, wire.BaseEncoding)

		c.sent.Add(uint64(n)) //nolint:gosec // byte count is never negative

		if err != nil {
			c.fail(err)
			return
		}
	}
}

// invVectPayloadBytes is one serialized inventory vector: a uint32 type plus a
// 32 byte hash. It mirrors maxInvVectPayload (go-wire invvect.go:20, v1.2.10),
// which is
// not exported.
const invVectPayloadBytes = 4 + chainhash.HashSize

// sendCost is what one queued message is charged against SendBudgetBytes.
//
// go-wire's MaxPayloadLength is a WORST CASE, and for the variable-length
// messages it is a CONSTANT that ignores the receiver entirely: MsgInv,
// MsgNotFound and MsgGetData all report
// MaxVarIntPayload + MaxInvPerMsg*maxInvVectPayload = 1,800,009 bytes
// (go-wire MaxPayloadLength, msg_inv.go:116-119, v1.2.10), and MsgHeaders reports
// MaxVarIntPayload + 81*MaxBlockHeadersPerMsg = 162,009, no matter what any of
// them hold. A one-entry notfound of about
// 40 bytes was therefore charged 1.8 MB, five of them filled the whole 10 MB
// budget, and the sixth was refused — and a dropped notfound leaves a peer
// waiting out its own request timeout for something we already knew we did not
// have. Those messages are exactly what the serving path emits per getdata
// pass (protocol/getdata.go servePass), which is what made the defect reachable
// and is why it was fixed here.
//
// This IS the replacement Send's own comment used to promise for "Phase 2"; the
// promise is discharged and that wording is gone, so nobody should go looking
// for it as outstanding work. What remains outstanding is smaller: a message
// type not listed below whose MaxPayloadLength is a loose bound is still
// overcharged, harmlessly so far because nothing queues those in volume.
//
// Deliberately NOT claiming that covers everything this service sends, because
// it does not: wire.MsgGetHeaders is constructed on the sync path
// (protocol/headersync.go, protocol/blockdownload.go) and goes out on this same
// budgeted lane, and its bound is 16,045 bytes against a real encoded size near
// 69 for a one-locator request (4 + varint(1) + 32 + 32). Nothing is broken by
// that — 653 of them fit the budget and the sync path sends one at a time — so
// it is left alone rather
// than fixed speculatively. What IS listed is every type the SERVING path
// queues per pass, which is where the volume is.
//
// Every other type keeps the bound, which for the fixed-size messages IS the
// encoded size. The clamp applies to both paths, so a message larger than the
// whole budget is still admitted alone rather than refused for ever.
func sendCost(msg wire.Message, pver uint32, budget int) int {
	size, ok := exactPayloadSize(msg)
	if !ok {
		size = int(msg.MaxPayloadLength(pver)) //nolint:gosec // clamped below
	}

	if size > budget || size < 0 {
		size = budget
	}

	return size
}

// headerEntryPayloadBytes is one entry of a headers message: the 80 byte block
// header plus the transaction-count varint that always follows it, always zero
// and so always one byte. It is go-wire's own `MaxBlockHeaderPayload + 1`
// (go-wire MsgHeaders.MaxPayloadLength, msg_headers.go:131-136, v1.2.10), and
// BsvEncode writes exactly that —
// writeBlockHeader then WriteVarInt(0) per header.
const headerEntryPayloadBytes = wire.MaxBlockHeaderPayload + 1

// exactPayloadSize is the encoded payload size of the message types whose
// MaxPayloadLength is a worst case far above their real size. It is O(1) from a
// slice length — never a trial encode.
func exactPayloadSize(msg wire.Message) (int, bool) {
	switch m := msg.(type) {
	// The three inventory-carrying messages: count varint plus one 36 byte
	// vector per entry. All three share the same 1,800,009 byte bound.
	case *wire.MsgInv:
		return invListSize(len(m.InvList)), true
	case *wire.MsgNotFound:
		return invListSize(len(m.InvList)), true
	case *wire.MsgGetData:
		return invListSize(len(m.InvList)), true

	// headers is bounded at MaxVarIntPayload + 81*MaxBlockHeadersPerMsg =
	// 162,009 bytes whatever it holds, so an EMPTY headers reply was charged
	// 162 KB. That is 64 of them against the 10 MB budget rather than the one
	// the inventory types allowed, so it never starved a connection the way
	// they did — but it is the same defect in the same function, and a
	// getheaders reply is common enough during serving that the collateral
	// refusal would have been silent.
	case *wire.MsgHeaders:
		return wire.VarIntSerializeSize(uint64(len(m.Headers))) + len(m.Headers)*headerEntryPayloadBytes, true //nolint:gosec // a slice length is never negative
	}

	return 0, false
}

// invListSize is the encoded size of an inventory list: the count varint plus
// one vector per entry.
func invListSize(n int) int {
	return wire.VarIntSerializeSize(uint64(n)) + n*invVectPayloadBytes //nolint:gosec // a list length is never negative
}

// sendQueueDepth is how many droppable messages may wait for the writer. Send
// refuses past it instead of blocking, so it has to hold the largest burst an
// honest peer provokes: one inv of unknown hashes is answered with a getheaders
// each, and the parity suite drives 500 of them. The byte budget still bounds
// memory; this bounds only the entry count.
const sendQueueDepth = 1024

// Send enqueues on the droppable lane, charged against the byte budget by
// sendCost. Two bounds apply and both refuse the same way: an exhausted byte
// budget, or a full channel, returns ErrSendQueueFull with the charge undone.
// Send never waits for the writer. A peer that stops reading must not be able to
// park the caller, which for the shared send passes is every other peer's work.
func (c *Conn) Send(msg wire.Message) error {
	size := sendCost(msg, c.pver.Load(), c.cfg.SendBudgetBytes)

	if c.pending.Add(int64(size)) > int64(c.cfg.SendBudgetBytes) {
		c.pending.Add(int64(-size))
		return ErrSendQueueFull
	}

	select {
	case c.sendCh <- queuedMsg{msg: msg, size: size}:
		return nil
	case <-c.quit:
		c.pending.Add(int64(-size))
		return c.Err()
	default:
		c.pending.Add(int64(-size))
		return ErrSendQueueFull
	}
}

func (c *Conn) SendPriority(msg wire.Message) error {
	t := time.NewTimer(c.cfg.WriteTimeout)
	defer t.Stop()

	select {
	case c.priCh <- queuedMsg{msg: msg}:
		return nil
	case <-c.quit:
		return c.Err()
	case <-t.C:
		return errors.New(errors.ERR_ERROR, "svp2p: priority send timed out")
	}
}

func (c *Conn) SetProtocolVersion(v uint32) { c.pver.Store(v) }

func (c *Conn) Inbound() <-chan InboundMessage { return c.inbound }

// InboundBlocks carries inbound "block" messages as streams: the payload stays
// on the socket instead of arriving as a decoded wire.MsgBlock on Inbound.
//
// The read loop BLOCKS on the connection until the consumer calls Close on the
// stream. Nothing else — no ping, no inv — is read from that peer meanwhile.
// This is the synchronous backpressure baseline; a prefetch budget is the only
// thing that relaxes it. A consumer that abandons a stream stalls the peer
// until the connection closes.
//
// Because a consumer may hold a stream for minutes while it ingests a fat
// block, the transport sets no socket read deadline. The liveness check is the
// idle timer in services/svp2p/protocol, which the caller must hold off while
// a stream is open.
func (c *Conn) InboundBlocks() <-chan *BlockStream { return c.inboundBlocks }

// InboundTxns carries inbound "blocktxn" replies as streams, on the same terms
// as InboundBlocks: the payload stays on the socket, the read loop blocks on
// this connection until the consumer calls Close on the stream, and nothing
// else is read from that peer meanwhile.
func (c *Conn) InboundTxns() <-chan *TxnStream { return c.inboundTxns }

func (c *Conn) Done() <-chan struct{} { return c.done }

func (c *Conn) Err() error {
	c.errMu.Lock()
	defer c.errMu.Unlock()

	return c.err
}

func (c *Conn) RemoteAddr() net.Addr { return c.nc.RemoteAddr() }

func (c *Conn) BytesSent() uint64 { return c.sent.Load() }

func (c *Conn) BytesReceived() uint64 { return c.received.Load() }

func (c *Conn) fail(err error) {
	c.markFailed(err)

	_ = c.closeNC()
}

// markFailed records the FIRST cause and releases everything parked on quit.
// Later calls keep the first cause, so a local close after a fault does not
// overwrite the fault.
func (c *Conn) markFailed(err error) {
	c.quitOnce.Do(func() {
		c.errMu.Lock()
		c.err = err
		c.errMu.Unlock()

		close(c.quit)
	})
}

// Close shuts the connection down locally. It trips quit as well as the
// socket, because closing the socket alone does NOT release a read loop parked
// on a full inbound channel: that select waits on quit, not on the socket, so
// a consumer that has stopped draining would leave the reader parked for ever
// and Done would never close. Err reports ErrConnClosed unless a fault was
// recorded first.
func (c *Conn) Close() error {
	c.markFailed(ErrConnClosed)

	return c.closeNC()
}

func (c *Conn) closeNC() error {
	var err error

	c.closeOnce.Do(func() {
		err = c.nc.Close()

		// A read loop parked on an open block stream is not waiting on the
		// socket, so it needs the close signalled explicitly.
		close(c.sockClosed)
	})

	c.startOnce.Do(func() { close(c.done) })

	return err
}
