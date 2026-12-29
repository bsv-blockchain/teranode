// Copyright (c) 2013-2018 The btcsuite developers
// Copyright (c) 2016-2018 The Decred developers
// Use of this source code is governed by an ISC
// license that can be found in the LICENSE file.

package peer

import (
	"bytes"
	"container/list"
	"crypto/rand"
	"encoding/binary"
	stderrors "errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/go-chaincfg"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	"github.com/bsv-blockchain/go-wire"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/services/legacy/blockchain"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/btcsuite/go-socks/socks"
	"github.com/davecgh/go-spew/spew"
)

const (
	// MaxProtocolVersion is the max protocol version the peer supports.
	MaxProtocolVersion = wire.ProtocolVersion

	// DefaultTrickleInterval is the min time between attempts to send an
	// inv message to a peer.
	DefaultTrickleInterval = 50 * time.Millisecond

	// MinAcceptableProtocolVersion is the lowest protocol version that a
	// connected peer may support.
	MinAcceptableProtocolVersion = wire.MultipleAddressVersion

	// outputBufferSize is the number of elements the output channels use.
	outputBufferSize = 5000

	// invTrickleSize is the maximum amount of inventory to send in a single
	// message when trickling inventory to remote peers.
	maxInvTrickleSize = wire.MaxInvPerMsg

	// maxKnownInventory is the maximum number of items to keep in the known
	// inventory cache.
	maxKnownInventory = wire.MaxInvPerMsg

	// pingInterval is the interval of time to wait in between sending ping
	// messages.
	pingInterval = 2 * time.Minute

	// NegotiateTimeout is how long a peer waits for the version handshake
	// before hanging up.
	NegotiateTimeout = 30 * time.Second

	// stallTickInterval is the interval of time between each check for
	// stalled peers.
	stallTickInterval = 15 * time.Second

	// stallResponseTimeout is the base maximum amount of time messages that
	// expect a response will wait before disconnecting the peer for
	// stalling.  The deadlines are adjusted for callback running times and
	// only checked on each stall tick interval.
	stallResponseTimeout = 30 * time.Second

	// stallResponseTimeoutBlocks is the maximum amount of time a peer will
	// wait for a block message to be received after sending a getdata
	// message.
	//
	// Do not shorten this on the belief that a peer silent this long is broken.
	// An SV Node peer can send nothing for many minutes while it serves blocks
	// queued ahead of ours, or reads a multi-GB block from disk to compute its
	// checksum before the first byte, holding the one thread that serves all its
	// peers. On mainnet on 2026-09-25 a peer sent nothing for about 22 minutes and
	// then delivered a 4 GB block at 38 MB/s. The full account, with SV Node
	// source references, is on blockRequestRetryInterval in
	// services/legacy/netsync/block_download_tracker.go.
	//
	// A getdata is not held to this: it arms blockDownloadBudget, SV Node's own
	// limit for a block in flight, with this as the floor (maybeAddDeadline).
	// This is still the deadline for the inv answering a getblocks.
	stallResponseTimeoutBlocks = 5 * time.Minute

	// minBlockDownloadBytesPerSec is the association-wide read throughput, in
	// bytes/sec, above which a pending block response is considered to be
	// actively downloading rather than stalled. A multi-GB block can take
	// longer than stallResponseTimeoutBlocks to arrive; while bytes keep
	// flowing this fast its deadline is extended instead of disconnecting a
	// peer that is making real progress. Mirrors the netsync default
	// minSyncPeerNetworkSpeed (50 KiB/s) — comfortably above ping/inv chatter,
	// far below real block-transfer rates.
	//
	// Half of svnode's equivalent floor, -blockstallingmindownloadspeed, which
	// defaults to 100 KB/s. So a peer this node still counts as making progress
	// is one svnode would already have judged stalled. Deliberately not changed
	// here: raising it disconnects peers that today survive, which is a decision
	// to take with numbers from a real sync rather than for symmetry.
	minBlockDownloadBytesPerSec = 51200

	// MaxBlockDownloadTime is the wall-clock floor AND fallback for how long a
	// single block fetch may be kept alive by throughput-based deadline
	// extension. Without such a cap a malicious peer could dribble bytes at just
	// above minBlockDownloadBytesPerSec indefinitely — never completing a valid
	// block — and hold the single sync-peer slot, stalling IBD. Generous for
	// honest fat blocks: a 4 GB block need only average ~2.3 MB/s to finish
	// inside the window, and that example still describes the shortest window
	// any fetch gets, because blockDownloadBudget floors on this value.
	//
	// blockDownloadBudget scales the ceiling with the chain's block interval,
	// whether we are catching up, and how many peers we are downloading from,
	// and then takes the larger of that and this constant. The floor exists
	// because the scaling is only ever meant to WIDEN the deadline for
	// multi-peer IBD: at the tip the scaled value is 100% of a ten-minute block
	// interval, which would have narrowed the shipped ceiling threefold and left
	// the 4 GB example above describing a value nothing used. The cost of the
	// floor is that legacy_blockDownloadTimeoutBasePercent can no longer narrow
	// the tip ceiling below thirty minutes; it can still widen it.
	//
	// It is also the flat cap on netsync's sync-peer rotation, which is NOT
	// scaled (SyncManager.CheckSyncPeer). With the floor in place the two layers
	// can only disagree one way round: the peer layer is at least as patient as
	// netsync everywhere, so netsync rotates a stalled sync peer before the peer
	// layer would disconnect it, during catch-up and at the tip alike.
	//
	// This floor is not the recovery path for a peer that accepted a getdata
	// and sends nothing. netsync re-asks such a block of another peer after
	// blockRequestRetryInterval in both sync modes (assignWantedBlocks,
	// services/legacy/netsync/wanted_range_assign.go: from the header cache
	// below the last checkpoint, from the download ledger above it), so the
	// floor bounds only how long the quiet peer stays connected. SV Node's
	// equivalent is in two parts: a parallel fetch of a stalling peer's first
	// in-flight block after 30 s (net_processing.cpp:462-507), and a disconnect
	// timeout of nPowTargetSpacing * (base + perPeer * others) with no floor,
	// ten minutes at the tip (DetectStalling, net_processing.cpp:5483-5496).
	// The thirty-minute floor is the deliberate difference, dated 2026-08-25
	// (67e459c20): it exists so the percentage settings cannot narrow the
	// shipped ceiling threefold, and lifting it would cut a healthy multi-GB
	// tip transfer under about 7 MB/s at ten minutes.
	MaxBlockDownloadTime = 30 * time.Minute
)

var (
	// nodeCount is the total number of peer connections made since startup
	// and is used to assign an id to a peer.
	nodeCount int32

	// zeroHash is the zero value hash (all zeros).  It is defined as a
	// convenience.
	zeroHash chainhash.Hash

	// sentNonces houses the unique nonces that are generated when pushing
	// version messages that are used to detect self connections.
	sentNonces = newMruNonceMap(50)
)

// MessageListeners defines callback function pointers to invoke with message
// listeners for a peer. Any listener which is not set to a concrete callback
// during peer initialization is ignored. Execution of multiple message
// listeners occurs serially, so one callback blocks the execution of the next.
//
// NOTE: Unless otherwise documented, these listeners must NOT directly call any
// blocking calls (such as WaitForShutdown) on the peer instance since the input
// handler goroutine blocks until the callback has completed.  Doing so will
// result in a deadlock.
type MessageListeners struct {
	// OnGetAddr is invoked when a peer receives a getaddr bitcoin message.
	OnGetAddr func(p *Peer, msg *wire.MsgGetAddr)

	// OnAddr is invoked when a peer receives an addr bitcoin message.
	OnAddr func(p *Peer, msg *wire.MsgAddr)

	// OnPing is invoked when a peer receives a ping bitcoin message.
	OnPing func(p *Peer, msg *wire.MsgPing)

	// OnPong is invoked when a peer receives a pong bitcoin message.
	OnPong func(p *Peer, msg *wire.MsgPong)

	// OnMemPool is invoked when a peer receives a mempool bitcoin message.
	OnMemPool func(p *Peer, msg *wire.MsgMemPool)

	// OnTx is invoked when a peer receives a tx bitcoin message.
	OnTx func(p *Peer, msg *wire.MsgTx)

	// OnBlock is invoked when a peer receives a block bitcoin message. buf is
	// the raw serialized payload on the buffered read path and nil on the
	// streaming path (the only live caller). payloadSize is the block's
	// serialized size measured off the wire (message bytes minus the wire
	// header), 0 when the size was not measured; it lets the handler weight the
	// block without an O(all-tx) SerializeSize() walk on the read-loop.
	OnBlock func(p *Peer, msg *wire.MsgBlock, buf []byte, payloadSize int64)

	// OnBlockOnDisk is invoked for a block whose body was streamed to the park
	// rather than decoded. Its transactions are not in memory; the listener
	// reads them back from the park if it needs them.
	OnBlockOnDisk func(p *Peer, msg *MsgBlockOnDisk)

	// OnBlockBodyRejected is invoked, on the peer's read loop, when the body
	// this peer streamed for a block was refused by the installed sink as the
	// peer's fault (see BlockBodyRejectedError). By the time it is called the
	// peer package has decided the connection's fate: once the listener
	// returns a reject naming the block is sent and the whole association is
	// disconnected through its primary. What the listener owns is the ban, and
	// only on rejected.ProvenBad(); it must not disconnect anything itself.
	OnBlockBodyRejected func(p *Peer, rejected *BlockBodyRejectedError)

	// OnCFilter is invoked when a peer receives a cfilter bitcoin message.
	OnCFilter func(p *Peer, msg *wire.MsgCFilter)

	// OnCFHeaders is invoked when a peer receives a cfheaders bitcoin
	// message.
	OnCFHeaders func(p *Peer, msg *wire.MsgCFHeaders)

	// OnCFCheckpt is invoked when a peer receives a cfcheckpt bitcoin
	// message.
	OnCFCheckpt func(p *Peer, msg *wire.MsgCFCheckpt)

	// OnInv is invoked when a peer receives an inv bitcoin message.
	OnInv func(p *Peer, msg *wire.MsgInv)

	// OnHeaders is invoked when a peer receives a headers bitcoin message.
	OnHeaders func(p *Peer, msg *wire.MsgHeaders)

	// OnNotFound is invoked when a peer receives a notfound bitcoin
	// message.
	OnNotFound func(p *Peer, msg *wire.MsgNotFound)

	// OnGetData is invoked when a peer receives a getdata bitcoin message.
	OnGetData func(p *Peer, msg *wire.MsgGetData)

	// OnGetBlocks is invoked when a peer receives a getblocks bitcoin
	// message.
	OnGetBlocks func(p *Peer, msg *wire.MsgGetBlocks)

	// OnGetHeaders is invoked when a peer receives a getheaders bitcoin
	// message.
	OnGetHeaders func(p *Peer, msg *wire.MsgGetHeaders)

	// OnGetCFilters is invoked when a peer receives a getcfilters bitcoin
	// message.
	OnGetCFilters func(p *Peer, msg *wire.MsgGetCFilters)

	// OnGetCFHeaders is invoked when a peer receives a getcfheaders
	// bitcoin message.
	OnGetCFHeaders func(p *Peer, msg *wire.MsgGetCFHeaders)

	// OnGetCFCheckpt is invoked when a peer receives a getcfcheckpt
	// bitcoin message.
	OnGetCFCheckpt func(p *Peer, msg *wire.MsgGetCFCheckpt)

	// OnFeeFilter is invoked when a peer receives a feefilter bitcoin message.
	OnFeeFilter func(p *Peer, msg *wire.MsgFeeFilter)

	// OnFilterAdd is invoked when a peer receives a filteradd bitcoin message.
	OnFilterAdd func(p *Peer, msg *wire.MsgFilterAdd)

	// OnFilterClear is invoked when a peer receives a filterclear bitcoin
	// message.
	OnFilterClear func(p *Peer, msg *wire.MsgFilterClear)

	// OnFilterLoad is invoked when a peer receives a filterload bitcoin
	// message.
	OnFilterLoad func(p *Peer, msg *wire.MsgFilterLoad)

	// OnMerkleBlock  is invoked when a peer receives a merkleblock bitcoin
	// message.
	OnMerkleBlock func(p *Peer, msg *wire.MsgMerkleBlock)

	// OnVersion is invoked when a peer receives a version bitcoin message.
	// The caller may return a reject message in which case the message will
	// be sent to the peer and the peer will be disconnected.
	OnVersion func(p *Peer, msg *wire.MsgVersion) *wire.MsgReject

	// OnVerAck is invoked when a peer receives a verack bitcoin message.
	OnVerAck func(p *Peer, msg *wire.MsgVerAck)

	// OnProtoconf is invoked when a peer receives a protoconf bitcoin message.
	OnProtoconf func(p *Peer, msg *wire.MsgProtoconf)

	// OnReject is invoked when a peer receives a reject bitcoin message.
	OnReject func(p *Peer, msg *wire.MsgReject)

	// OnSendHeaders is invoked when a peer receives a sendheaders bitcoin
	// message.
	OnSendHeaders func(p *Peer, msg *wire.MsgSendHeaders)

	// OnCreateStream is invoked when a peer receives a createstream message
	// as the first message on a new inbound connection.
	OnCreateStream func(p *Peer, msg *wire.MsgCreateStream)

	// OnStreamAck is invoked when a peer receives a streamack message
	// confirming a stream was accepted.
	OnStreamAck func(p *Peer, msg *wire.MsgStreamAck)

	// OnRead is invoked when a peer receives a bitcoin message.  It
	// consists of the number of bytes read, the message, and whether or not
	// an error in the read occurred.  Typically, callers will opt to use
	// the callbacks for the specific message types, however this can be
	// useful for circumstances such as keeping track of server-wide byte
	// counts or working with custom message types for which the peer does
	// not directly provide a callback.
	OnRead func(p *Peer, bytesRead int, msg wire.Message, err error)

	// OnWrite is invoked when we write a bitcoin message to a peer.  It
	// consists of the number of bytes written, the message, and whether or
	// not an error in the write occurred.  This can be useful for
	// circumstances such as keeping track of server-wide byte counts.
	OnWrite func(p *Peer, bytesWritten int, msg wire.Message, err error)
}

// Config is the struct to hold configuration options useful to Peer.
type Config struct {
	// AddrMe specifies the server address to send peers. This is only
	// set when an external IP is used.
	AddrMe *wire.NetAddress

	// NewestBlock specifies a callback which provides the newest block
	// details to the peer as needed.  This can be nil in which case the
	// peer will report a block height of 0, however it is good practice for
	// peers to specify this so their currently best known is accurately
	// reported.
	NewestBlock HashFunc

	// HostToNetAddress returns the netaddress for the given host. This can be
	// nil in  which case the host will be parsed as an IP address.
	HostToNetAddress HostToNetAddrFunc

	// Proxy indicates a proxy is being used for connections.  The only
	// effect this has is to prevent leaking the tor proxy address, so it
	// only needs to specified if using a tor proxy.
	Proxy string

	// UserAgentName specifies the user agent name to advertise.  It is
	// highly recommended to specify this value.
	UserAgentName string

	// UserAgentVersion specifies the user agent version to advertise.  It
	// is highly recommended to specify this value and that it follows the
	// form "major.minor.revision" e.g. "2.6.41".
	UserAgentVersion string

	// UserAgentComments specify the user agent comments to advertise.  These
	// values must not contain the illegal characters specified in BIP 14:
	// '/', ':', '(', ')'.
	UserAgentComments []string

	// CatchingUp reports whether the node is still catching up with the chain.
	// A block download is given a far longer ceiling while this is true, because
	// historical blocks are large and our own validation backpressure delays the
	// read loop. Nil means "assume we are at the tip", which is the conservative
	// choice: the shorter ceiling.
	CatchingUp func() bool

	// PeersWithBlockDownloads reports how many peers currently have a block
	// request outstanding, this one included. Downloading from several peers at
	// once makes each transfer legitimately slower because our own downstream
	// link is shared, so the ceiling widens with the count. Nil means "just this
	// peer", which adds no compensation.
	PeersWithBlockDownloads func() int

	// ChainParams identifies which chain parameters the peer is associated
	// with.  It is highly recommended to specify this field, however it can
	// be omitted in which case the test network will be used.
	ChainParams *chaincfg.Params

	// Services specifies which services to advertise as supported by the
	// local peer.  This field can be omitted in which case it will be 0
	// and therefore advertise no supported services.
	Services wire.ServiceFlag

	// ProtocolVersion specifies the maximum protocol version to use and
	// advertise.  This field can be omitted in which case
	// peer.MaxProtocolVersion will be used.
	ProtocolVersion uint32

	// DisableRelayTx specifies if the remote peer should be informed to
	// not send inv messages for transactions.
	DisableRelayTx bool

	// Listeners houses callback functions to be invoked on receiving peer
	// messages.
	Listeners MessageListeners

	// BlockRejectReason maps the error a refused block body was refused with to
	// the reason of the reject the peer is sent. It must return a fixed string,
	// never text taken from the error. When nil, the reason is "block body
	// rejected". The legacy service sets it to netsync.BlockRejectReason.
	BlockRejectReason func(error) string

	// TrickleInterval is the duration of the ticker which trickles down the
	// inventory to a peer.
	TrickleInterval time.Duration

	// TstAllowSelfConnection is only used to allow the tests to bypass the self
	// connection detecting and disconnect logic since they intentionally
	// do so for testing purposes.
	TstAllowSelfConnection bool

	// AllowBlockPriority is used to signal that the peer has the ability to
	// receive block priority messages via connection streaming.
	AllowBlockPriority bool

	// Whitelisted records that the peer's address is in the operator's
	// whitelist (the whitelist setting). The peer server reads it from the
	// connection's remote address before it builds the peer.
	Whitelisted bool
}

// minUint32 is a helper function to return the minimum of two uint32s.
// This avoids a math import and the need to cast to floats.
func minUint32(a, b uint32) uint32 {
	if a < b {
		return a
	}

	return b
}

// newNetAddress attempts to extract the IP address and port from the passed
// net.Addr interface and create a bitcoin NetAddress structure using that
// information.
func newNetAddress(addr net.Addr, services wire.ServiceFlag) (*wire.NetAddress, error) {
	// addr will be a net.TCPAddr when not using a proxy.
	if tcpAddr, ok := addr.(*net.TCPAddr); ok {
		ip := tcpAddr.IP
		port := uint16(tcpAddr.Port)
		na := wire.NewNetAddressIPPort(ip, port, services)

		return na, nil
	}

	// addr will be a socks.ProxiedAddr when using a proxy.
	if proxiedAddr, ok := addr.(*socks.ProxiedAddr); ok {
		ip := net.ParseIP(proxiedAddr.Host)
		if ip == nil {
			ip = net.ParseIP("0.0.0.0")
		}

		port, err := safeconversion.IntToUint16(proxiedAddr.Port)
		if err != nil {
			return nil, err
		}

		na := wire.NewNetAddressIPPort(ip, port, services)

		return na, nil
	}

	// For the most part, addr should be one of the two above cases, but
	// to be safe, fall back to trying to parse the information from the
	// address string as a last resort.
	host, portStr, err := net.SplitHostPort(addr.String())
	if err != nil {
		return nil, err
	}

	ip := net.ParseIP(host)

	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		return nil, err
	}

	portUint16, err := safeconversion.Uint64ToUint16(port)
	if err != nil {
		return nil, err
	}

	na := wire.NewNetAddressIPPort(ip, portUint16, services)

	return na, nil
}

// outMsg is used to house a message to be sent along with a channel to signal
// when the message has been sent (or won't be sent due to things such as
// shutdown)
type outMsg struct {
	msg      wire.Message
	doneChan chan<- struct{}
	encoding wire.MessageEncoding
}

// stallControlCmd represents the command of a stall control message.
type stallControlCmd uint8

// Constants for the command of a stall control message.
const (
	// sccSendMessage indicates a message is being sent to the remote peer.
	sccSendMessage stallControlCmd = iota

	// sccReceiveMessage indicates a message has been received from the
	// remote peer.
	sccReceiveMessage

	// sccHandlerStart indicates a callback handler is about to be invoked.
	sccHandlerStart

	// sccHandlerStart indicates a callback handler has completed.
	sccHandlerDone
)

// stallControlMsg is used to signal the stall handler about specific events
// so it can properly detect and handle stalled remote peers.
type stallControlMsg struct {
	command stallControlCmd
	message wire.Message
}

// StatsSnap is a snapshot of peer stats at a point in time.
type StatsSnap struct {
	ID             int32
	Addr           string
	Services       wire.ServiceFlag
	LastSend       time.Time
	LastRecv       time.Time
	BytesSent      uint64
	BytesRecv      uint64
	ConnTime       time.Time
	TimeOffset     int64
	Version        uint32
	UserAgent      string
	Inbound        bool
	StartingHeight int32
	LastBlock      int32
	LastPingNonce  uint64
	LastPingTime   time.Time
	LastPingMicros int64
	SyncPeer       bool
}

// HashFunc is a function which returns a block hash, height and error
// It is used as a callback to get newest block details.
type HashFunc func() (hash *chainhash.Hash, height int32, err error)

// AddrFunc is a func which takes an address and returns a related address.
type AddrFunc func(remoteAddr *wire.NetAddress) *wire.NetAddress

// HostToNetAddrFunc is a func which takes a host, port, services and returns
// the netaddress.
type HostToNetAddrFunc func(host string, port uint16,
	services wire.ServiceFlag) (*wire.NetAddress, error)

// NOTE: The overall data flow of a peer is split into 3 goroutines.  Inbound
// messages are read via the inHandler goroutine and generally dispatched to
// their own handler.  For inbound data-related messages such as blocks,
// transactions, and inventory, the data is handled by the corresponding
// message handlers.  The data flow for outbound messages is split into 2
// goroutines, queueHandler and outHandler.  The first, queueHandler, is used
// as a way for external entities to queue messages, by way of the QueueMessage
// function, quickly regardless of whether the peer is currently sending or not.
// It acts as the traffic cop between the external world and the actual
// goroutine which writes to the network socket.

// Peer provides a basic concurrent safe bitcoin peer for handling bitcoin
// communications via the peer-to-peer protocol.  It provides full duplex
// reading and writing, automatic handling of the initial handshake process,
// querying of usage statistics and other information about the remote peer such
// as its address, user agent, and protocol version, output message queuing,
// inventory trickling, and the ability to dynamically register and unregister
// callbacks for handling bitcoin protocol messages.
//
// Outbound messages are typically queued via QueueMessage or QueueInventory.
// QueueMessage is intended for all messages, including responses to data such
// as blocks and transactions.  QueueInventory, on the other hand, is only
// intended for relaying inventory as it employs a trickling mechanism to batch
// the inventory together.  However, some helper functions for pushing messages
// of specific types that typically require common special handling are
// provided as a convenience.
type Peer struct {
	// The following variables must only be used atomically.
	bytesReceived uint64
	// readBytes counts bytes read off the wire at byte granularity (updated per
	// underlying conn Read, not only on whole-message completion). It is the
	// progress signal used to detect an actively-streaming large block; see
	// activityConn.
	readBytes  uint64
	bytesSent  uint64
	lastRecv   int64
	lastSend   int64
	connected  int32
	disconnect int32

	conn net.Conn

	// These fields are set at creation time and never modified, so they are
	// safe to read from concurrently without a mutex.
	addr    string
	cfg     Config
	inbound bool

	flagsMtx             sync.Mutex // protects the peer flags below
	na                   *wire.NetAddress
	id                   int32
	userAgent            string
	services             wire.ServiceFlag
	versionKnown         bool
	advertisedProtoVer   uint32 // protocol version advertised by remote
	protocolVersion      uint32 // negotiated protocol version
	sendHeadersPreferred bool   // peer sent a sendheaders message
	verAckReceived       bool
	verAckMtx            sync.Mutex // protects verAckSent
	verAckSent           bool
	syncPeer             bool

	processingCmdMtx        sync.Mutex // protects currentProcessingMsgCmd
	currentProcessingMsgCmd string     // Command of the message currently being processed

	wireEncoding wire.MessageEncoding

	knownInventory     *mruInventoryMap
	prevGetBlocksMtx   sync.Mutex
	prevGetBlocksBegin *chainhash.Hash
	prevGetBlocksStop  *chainhash.Hash
	prevGetHdrsMtx     sync.Mutex
	prevGetHdrsBegin   *chainhash.Hash
	prevGetHdrsStop    *chainhash.Hash

	// These fields keep track of statistics for the peer and are protected
	// by the statsMtx mutex.
	statsMtx           sync.RWMutex
	timeOffset         int64
	timeConnected      time.Time
	startingHeight     int32
	lastBlock          int32
	lastAnnouncedBlock *chainhash.Hash
	lastPingNonce      uint64    // Set to nonce if we have a pending ping.
	lastPingTime       time.Time // Time we sent last ping.
	lastPingMicros     int64     // Time for last ping to return.

	stallControl  chan stallControlMsg
	outputQueue   chan outMsg
	sendQueue     chan outMsg
	sendDoneQueue chan struct{}
	outputInvChan chan *wire.InvVect
	inQuit        chan struct{}
	queueQuit     chan struct{}
	outQuit       chan struct{}
	quit          chan struct{}

	// teranode specific fields
	logger   ulogger.Logger
	settings *peerSettings

	// multistream fields (protected by flagsMtx)
	associationID []byte
	association   *Association
	streamType    wire.StreamType
}

// peerSettings is the part of settings.Settings a Peer reads. A Peer is passed
// to log calls, so it holds only the legacy section, never the full settings
// with their credentials such as grpc_admin_api_key.
type peerSettings struct {
	Legacy *settings.LegacySettings
}

func newPeerSettings(s *settings.Settings) *peerSettings {
	if s == nil {
		return nil
	}

	return &peerSettings{Legacy: &s.Legacy}
}

// String returns the peer's address and directionality as a human-readable
// string.
//
// This function is safe for concurrent access.
func (p *Peer) String() string {
	return fmt.Sprintf("%s (%s, syncPeer: %v, id: %d)", p.addr, directionString(p.inbound), p.SyncPeer(), p.ID())
}

// UpdateLastBlockHeight updates the last known block for the peer.
//
// This function is safe for concurrent access.
func (p *Peer) UpdateLastBlockHeight(newHeight int32) {
	p.statsMtx.Lock()
	defer p.statsMtx.Unlock()

	p.logger.Debugf("Updating last block height of peer %v from %v to %v", p.addr, p.lastBlock, newHeight)

	if newHeight > p.lastBlock {
		p.lastBlock = newHeight
		p.logger.Infof("Updated last block height of peer %v from %v to %v", p.addr, p.lastBlock, newHeight)
	}
}

// UpdateLastAnnouncedBlock updates meta-data about the last block hash this
// peer is known to have announced.
//
// This function is safe for concurrent access.
func (p *Peer) UpdateLastAnnouncedBlock(blkHash *chainhash.Hash) {
	p.logger.Debugf("Updating last blk for peer %v, %v", p.addr, blkHash)

	p.statsMtx.Lock()
	p.lastAnnouncedBlock = blkHash
	p.statsMtx.Unlock()
}

// AddKnownInventory adds the passed inventory to the cache of known inventory
// for the peer.
//
// This function is safe for concurrent access.
func (p *Peer) AddKnownInventory(invVect *wire.InvVect) {
	p.knownInventory.Add(invVect)
}

// StatsSnapshot returns a snapshot of the current peer flags and statistics.
//
// This function is safe for concurrent access.
func (p *Peer) StatsSnapshot() *StatsSnap {
	p.statsMtx.RLock()

	p.flagsMtx.Lock()
	id := p.id
	addr := p.addr
	userAgent := p.userAgent
	services := p.services
	protocolVersion := p.advertisedProtoVer
	p.flagsMtx.Unlock()

	// Get a copy of all relevant flags and stats.
	statsSnap := &StatsSnap{
		ID:             id,
		Addr:           addr,
		UserAgent:      userAgent,
		Services:       services,
		LastSend:       p.LastSend(),
		LastRecv:       p.LastRecv(),
		BytesSent:      p.BytesSent(),
		BytesRecv:      p.BytesReceived(),
		ConnTime:       p.timeConnected,
		TimeOffset:     p.timeOffset,
		Version:        protocolVersion,
		Inbound:        p.inbound,
		StartingHeight: p.startingHeight,
		LastBlock:      p.lastBlock,
		LastPingNonce:  p.lastPingNonce,
		LastPingMicros: p.lastPingMicros,
		LastPingTime:   p.lastPingTime,
		SyncPeer:       p.SyncPeer(),
	}

	p.statsMtx.RUnlock()

	return statsSnap
}

// ID returns the peer id.
//
// This function is safe for concurrent access.
func (p *Peer) ID() int32 {
	p.flagsMtx.Lock()
	id := p.id
	p.flagsMtx.Unlock()

	return id
}

// SyncPeer returns if this is the sync peer.
//
// This function is safe for concurrent access.
func (p *Peer) SyncPeer() bool {
	p.flagsMtx.Lock()
	sp := p.syncPeer
	p.flagsMtx.Unlock()

	return sp
}

// SetSyncPeer sets the syncPeer flag.
//
// This function is safe for concurrent access.
func (p *Peer) SetSyncPeer(val bool) {
	p.flagsMtx.Lock()
	defer p.flagsMtx.Unlock()

	p.syncPeer = val
}

// NA returns the peer network address.
//
// This function is safe for concurrent access.
func (p *Peer) NA() *wire.NetAddress {
	p.flagsMtx.Lock()
	na := p.na
	p.flagsMtx.Unlock()

	return na
}

// Addr returns the peer address.
//
// This function is safe for concurrent access.
func (p *Peer) Addr() string {
	// The address doesn't change after initialization, therefore it is not
	// protected by a mutex.
	return p.addr
}

// Inbound returns whether the peer is inbound.
//
// This function is safe for concurrent access.
func (p *Peer) Inbound() bool {
	return p.inbound
}

// Whitelisted returns whether the peer's address is in the operator's
// whitelist, as set in its Config when it was built.
//
// This function is safe for concurrent access.
func (p *Peer) Whitelisted() bool {
	return p.cfg.Whitelisted
}

// Services returns the services flag of the remote peer.
//
// This function is safe for concurrent access.
func (p *Peer) Services() wire.ServiceFlag {
	p.flagsMtx.Lock()
	services := p.services
	p.flagsMtx.Unlock()

	return services
}

// UserAgent returns the user agent of the remote peer.
//
// This function is safe for concurrent access.
func (p *Peer) UserAgent() string {
	p.flagsMtx.Lock()
	userAgent := p.userAgent
	p.flagsMtx.Unlock()

	return userAgent
}

// AssociationID returns the multistream association ID for this peer.
func (p *Peer) AssociationID() []byte {
	p.flagsMtx.Lock()
	id := p.associationID
	p.flagsMtx.Unlock()
	return id
}

// SetAssociationID sets the multistream association ID for this peer.
func (p *Peer) SetAssociationID(id []byte) {
	p.flagsMtx.Lock()
	p.associationID = id
	p.flagsMtx.Unlock()
}

// AssociationRef returns the Association this peer belongs to, or nil.
func (p *Peer) AssociationRef() *Association {
	p.flagsMtx.Lock()
	a := p.association
	p.flagsMtx.Unlock()
	return a
}

// SetAssociation sets the Association this peer belongs to.
func (p *Peer) SetAssociation(a *Association) {
	p.flagsMtx.Lock()
	p.association = a
	p.flagsMtx.Unlock()
}

// StreamType returns the stream type for this peer within its association.
func (p *Peer) StreamType() wire.StreamType {
	p.flagsMtx.Lock()
	st := p.streamType
	p.flagsMtx.Unlock()
	return st
}

// SetStreamType sets the stream type for this peer within its association.
func (p *Peer) SetStreamType(st wire.StreamType) {
	p.flagsMtx.Lock()
	p.streamType = st
	p.flagsMtx.Unlock()
}

// IsStreamPeer returns true if this peer is a secondary stream peer
// (not the primary GENERAL stream).
func (p *Peer) IsStreamPeer() bool {
	st := p.StreamType()
	return st != wire.StreamTypeUnknown && st != wire.StreamTypeGeneral
}

// LastAnnouncedBlock returns the last announced block of the remote peer.
//
// This function is safe for concurrent access.
func (p *Peer) LastAnnouncedBlock() *chainhash.Hash {
	p.statsMtx.RLock()
	lastAnnouncedBlock := p.lastAnnouncedBlock
	p.statsMtx.RUnlock()

	return lastAnnouncedBlock
}

// LastPingNonce returns the last ping nonce of the remote peer.
//
// This function is safe for concurrent access.
func (p *Peer) LastPingNonce() uint64 {
	p.statsMtx.RLock()
	lastPingNonce := p.lastPingNonce
	p.statsMtx.RUnlock()

	return lastPingNonce
}

// LastPingTime returns the last ping time of the remote peer.
//
// This function is safe for concurrent access.
func (p *Peer) LastPingTime() time.Time {
	p.statsMtx.RLock()
	lastPingTime := p.lastPingTime
	p.statsMtx.RUnlock()

	return lastPingTime
}

// LastPingMicros returns the last ping micros of the remote peer.
//
// This function is safe for concurrent access.
func (p *Peer) LastPingMicros() int64 {
	p.statsMtx.RLock()
	lastPingMicros := p.lastPingMicros
	p.statsMtx.RUnlock()

	return lastPingMicros
}

// VersionKnown returns the whether or not the version of a peer is known
// locally.
//
// This function is safe for concurrent access.
func (p *Peer) VersionKnown() bool {
	p.flagsMtx.Lock()
	versionKnown := p.versionKnown
	p.flagsMtx.Unlock()

	return versionKnown
}

// VerAckReceived returns whether or not a verack message was received by the
// peer.
//
// This function is safe for concurrent access.
func (p *Peer) VerAckReceived() bool {
	p.flagsMtx.Lock()
	verAckReceived := p.verAckReceived
	p.flagsMtx.Unlock()

	return verAckReceived
}

// ProtocolVersion returns the negotiated peer protocol version.
//
// This function is safe for concurrent access.
func (p *Peer) ProtocolVersion() uint32 {
	p.flagsMtx.Lock()
	protocolVersion := p.protocolVersion
	p.flagsMtx.Unlock()

	return protocolVersion
}

// LastBlock returns the last block of the peer.
//
// This function is safe for concurrent access.
func (p *Peer) LastBlock() int32 {
	p.statsMtx.RLock()
	lastBlock := p.lastBlock
	p.statsMtx.RUnlock()

	return lastBlock
}

// LastSend returns the last send time of the peer.
//
// This function is safe for concurrent access.
func (p *Peer) LastSend() time.Time {
	return time.Unix(atomic.LoadInt64(&p.lastSend), 0)
}

// LastRecv returns the last recv time of the peer.
//
// This function is safe for concurrent access.
func (p *Peer) LastRecv() time.Time {
	return time.Unix(atomic.LoadInt64(&p.lastRecv), 0)
}

// LocalAddr returns the local address of the connection.
//
// This function is safe fo concurrent access.
func (p *Peer) LocalAddr() net.Addr {
	var localAddr net.Addr
	if atomic.LoadInt32(&p.connected) != 0 {
		localAddr = p.conn.LocalAddr()
	}

	return localAddr
}

// BytesSent returns the total number of bytes sent by the peer.
//
// This function is safe for concurrent access.
func (p *Peer) BytesSent() uint64 {
	return atomic.LoadUint64(&p.bytesSent)
}

// BytesReceived returns the total number of bytes received by the peer.
//
// This function is safe for concurrent access.
func (p *Peer) BytesReceived() uint64 {
	return atomic.LoadUint64(&p.bytesReceived)
}

// ReadBytes returns the number of bytes read off the wire at byte granularity.
// Unlike BytesReceived (updated per completed message) this advances while a
// large message is still streaming in, so it can distinguish an actively
// downloading peer from a stalled one.
//
// This function is safe for concurrent access.
func (p *Peer) ReadBytes() uint64 {
	return atomic.LoadUint64(&p.readBytes)
}

// AssociationReadBytes returns the byte-granular read total across all streams
// of the peer's association, or just this peer's own count when it is not part
// of a multistream association.
func (p *Peer) AssociationReadBytes() uint64 {
	if assoc := p.AssociationRef(); assoc != nil {
		return assoc.ReadBytes()
	}

	return p.ReadBytes()
}

// TimeConnected returns the time at which the peer connected.
//
// This function is safe for concurrent access.
func (p *Peer) TimeConnected() time.Time {
	p.statsMtx.RLock()
	timeConnected := p.timeConnected
	p.statsMtx.RUnlock()

	return timeConnected
}

// TimeOffset returns the number of seconds the local time was offset from the
// time the peer reported during the initial negotiation phase.  Negative values
// indicate the remote peer's time is before the local time.
//
// This function is safe for concurrent access.
func (p *Peer) TimeOffset() int64 {
	p.statsMtx.RLock()
	timeOffset := p.timeOffset
	p.statsMtx.RUnlock()

	return timeOffset
}

// StartingHeight returns the last known height the peer reported during the
// initial negotiation phase.
//
// This function is safe for concurrent access.
func (p *Peer) StartingHeight() int32 {
	p.statsMtx.RLock()
	startingHeight := p.startingHeight
	p.statsMtx.RUnlock()

	return startingHeight
}

// WantsHeaders returns if the peer wants header messages instead of
// inventory vectors for blocks.
//
// This function is safe for concurrent access.
func (p *Peer) WantsHeaders() bool {
	p.flagsMtx.Lock()
	sendHeadersPreferred := p.sendHeadersPreferred
	p.flagsMtx.Unlock()

	return sendHeadersPreferred
}

// PushAddrMsg sends an addr message to the connected peer using the provided
// addresses.  This function is useful over manually sending the message via
// QueueMessage since it automatically limits the addresses to the maximum
// number allowed by the message and randomizes the chosen addresses when there
// are too many.  It returns the addresses that were actually sent and no
// message will be sent if there are no entries in the provided addresses slice.
//
// This function is safe for concurrent access.
func (p *Peer) PushAddrMsg(addresses []*wire.NetAddress) ([]*wire.NetAddress, error) {
	addressCount := len(addresses)

	// Nothing to send.
	if addressCount == 0 {
		return nil, nil
	}

	msg := wire.NewMsgAddr()
	msg.AddrList = make([]*wire.NetAddress, addressCount)
	copy(msg.AddrList, addresses)

	// Randomize the addresses sent if there are more than the maximum allowed.
	if addressCount > wire.MaxAddrPerMsg {
		// Shuffle the address list using crypto/rand.
		for i := 0; i < wire.MaxAddrPerMsg; i++ {
			// Generate a secure random integer in the range [0, addressCount-i)
			nBig, err := rand.Int(rand.Reader, big.NewInt(int64(addressCount-i)))
			if err != nil {
				return nil, err
			}

			j := i + int(nBig.Int64())
			msg.AddrList[i], msg.AddrList[j] = msg.AddrList[j], msg.AddrList[i]
		}

		// Truncate the list to the maximum size.
		msg.AddrList = msg.AddrList[:wire.MaxAddrPerMsg]
	}

	p.QueueMessage(msg, nil)

	return msg.AddrList, nil
}

// PushGetBlocksMsg sends a getblocks message for the provided block locator
// and stop hash.  It will ignore back-to-back duplicate requests.
//
// This function is safe for concurrent access.
func (p *Peer) PushGetBlocksMsg(locator blockchain.BlockLocator, stopHash *chainhash.Hash) error {
	// Extract the begin hash from the block locator, if one was specified,
	// to use for filtering duplicate getblocks requests.
	var beginHash *chainhash.Hash
	if len(locator) > 0 {
		beginHash = locator[0]
	}

	p.logger.Debugf("PushGetBlocksMsg: locator=%v, stopHash=%v, peer=%s", locator, stopHash, p)

	// Filter duplicate getblocks requests.
	p.prevGetBlocksMtx.Lock()
	isDuplicate := p.prevGetBlocksStop != nil && p.prevGetBlocksBegin != nil &&
		beginHash != nil && stopHash.IsEqual(p.prevGetBlocksStop) &&
		beginHash.IsEqual(p.prevGetBlocksBegin)
	p.prevGetBlocksMtx.Unlock()

	if isDuplicate {
		p.logger.Debugf("Filtering duplicate [getblocks] with begin "+
			"hash %v, stop hash %v", beginHash, stopHash)
		return nil
	}

	// Construct the getblocks request and queue it to be sent.
	msg := wire.NewMsgGetBlocks(stopHash)
	for _, hash := range locator {
		err := msg.AddBlockLocatorHash(hash)
		if err != nil {
			return err
		}
	}

	p.QueueMessage(msg, nil)

	// Update the previous getblocks request information for filtering
	// duplicates.
	p.prevGetBlocksMtx.Lock()
	p.prevGetBlocksBegin = beginHash
	p.prevGetBlocksStop = stopHash
	p.prevGetBlocksMtx.Unlock()

	return nil
}

// PushGetHeadersMsg sends a getblocks message for the provided block locator
// and stop hash.  It will ignore back-to-back duplicate requests.
//
// This function is safe for concurrent access.
func (p *Peer) PushGetHeadersMsg(locator blockchain.BlockLocator, stopHash *chainhash.Hash) error {
	// Extract the begin hash from the block locator, if one was specified,
	// to use for filtering duplicate getheaders requests.
	var beginHash *chainhash.Hash
	if len(locator) > 0 {
		beginHash = locator[0]
	}

	p.logger.Debugf("PushGetHeadersMsg: locator=%v, stopHash=%v, peer=%s", locator, stopHash, p)

	// Filter duplicate getheaders requests.
	p.prevGetHdrsMtx.Lock()
	isDuplicate := p.prevGetHdrsStop != nil && p.prevGetHdrsBegin != nil &&
		beginHash != nil && stopHash.IsEqual(p.prevGetHdrsStop) &&
		beginHash.IsEqual(p.prevGetHdrsBegin)
	p.prevGetHdrsMtx.Unlock()

	if isDuplicate {
		p.logger.Debugf("Filtering duplicate [getheaders] with begin hash %v", beginHash)
		return nil
	}

	// Construct the getheaders request and queue it to be sent.
	msg := wire.NewMsgGetHeaders()
	msg.HashStop = *stopHash

	for _, hash := range locator {
		err := msg.AddBlockLocatorHash(hash)
		if err != nil {
			return err
		}
	}

	p.QueueMessage(msg, nil)

	// Update the previous getheaders request information for filtering
	// duplicates.
	p.prevGetHdrsMtx.Lock()
	p.prevGetHdrsBegin = beginHash
	p.prevGetHdrsStop = stopHash
	p.prevGetHdrsMtx.Unlock()

	return nil
}

// ForgetLastHeadersRequest clears the remembered (begin hash, stop hash) pair
// that PushGetHeadersMsg uses to filter a repeat request, so the next call is
// never mistaken for an accidental duplicate.
//
// The filter exists to stop us spamming a peer with the same getheaders by
// accident; it has no way to tell that apart from a deliberate retry, where
// the caller already knows the last request was unusable or never answered
// and is asking again on purpose. This gives such a caller a way to say so.
// A caller that wants the filter's protection, because it is not making that
// judgement, simply never calls this.
//
// This function is safe for concurrent access.
func (p *Peer) ForgetLastHeadersRequest() {
	p.prevGetHdrsMtx.Lock()
	p.prevGetHdrsBegin = nil
	p.prevGetHdrsStop = nil
	p.prevGetHdrsMtx.Unlock()
}

// PushRejectMsg sends a reject message for the provided command, reject code,
// reject reason, and hash.  The hash will only be used when the command is a tx
// or block and should be nil in other cases.  The wait parameter will cause the
// function to block until the reject message has actually been sent.
//
// The wait has no bound: it returns when the write to the connection returns,
// and the connection has no write deadline, so a remote that has stopped
// reading holds the caller until the socket is closed. Call it with wait only
// from a goroutine that belongs to this peer, such as its own read loop, or
// use QueueRejectMsg and bound the wait yourself.
//
// This function is safe for concurrent access.
func (p *Peer) PushRejectMsg(command string, code wire.RejectCode, reason string, hash *chainhash.Hash, wait bool) {
	// Send the message without waiting if the caller has not requested it.
	if !wait {
		p.QueueRejectMsg(command, code, reason, hash, nil)
		return
	}

	// Send the message and block until it has been sent before returning.
	doneChan := make(chan struct{}, 1)
	p.QueueRejectMsg(command, code, reason, hash, doneChan)
	<-doneChan
}

// rejectWriteBound is how long a reject is waited for before the peer is dropped without it, as
// netsync's parkRejectWriteBound bounds the park's reject.
const rejectWriteBound = 2 * time.Second

// malformedRejectReason is the reason of the reject sent for a message that
// cannot be read: bitcoin-sv's text for the same case, fixed so that no error
// text reaches the peer.
const malformedRejectReason = "error parsing message"

// pushRejectWithin queues a reject and waits at most bound for it to be written. It reports
// whether the write finished, or will never happen, within the bound. The connection has no
// write deadline, so a remote that has stopped reading holds an unbounded wait until the socket
// closes; the caller disconnects next, which ends the hung write either way.
func (p *Peer) pushRejectWithin(command string, code wire.RejectCode, reason string, hash *chainhash.Hash, bound time.Duration) bool {
	done := make(chan struct{}, 1)
	p.QueueRejectMsg(command, code, reason, hash, done)

	timer := time.NewTimer(bound)
	defer timer.Stop()

	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// QueueRejectMsg queues the reject message PushRejectMsg sends and returns at
// once. doneChan, when not nil, receives one value when the message has been
// written, or when it will never be: the peer disconnected first, the write
// failed, or the remote's protocol version predates reject messages. It should
// be buffered so a late signal does not block the output handler.
//
// This function is safe for concurrent access.
func (p *Peer) QueueRejectMsg(command string, code wire.RejectCode, reason string, hash *chainhash.Hash, doneChan chan<- struct{}) {
	// Don't bother sending the reject message if the protocol version
	// is too low.
	if p.VersionKnown() && p.ProtocolVersion() < wire.RejectVersion {
		if doneChan != nil {
			go func() {
				doneChan <- struct{}{}
			}()
		}

		return
	}

	msg := wire.NewMsgReject(command, code, reason)

	if command == wire.CmdTx || command == wire.CmdBlock {
		if hash == nil {
			p.logger.Warnf("Sending a reject message for command "+
				"type %v which should have specified a hash "+
				"but does not", command)

			hash = &zeroHash
		}

		msg.Hash = *hash
	}

	p.QueueMessage(msg, doneChan)
}

// handlePingMsg is invoked when a peer receives a ping bitcoin message.  For
// recent clients (protocol version > BIP0031Version), it replies with a pong
// message.  For older clients, it does nothing and anything other than failure
// is considered a successful ping.
func (p *Peer) handlePingMsg(msg *wire.MsgPing) {
	p.logger.Debugf("Received ping message (nonce %d) from %s", msg.Nonce, p)

	// Only reply with pong if the message is from a new enough client.
	if p.ProtocolVersion() > wire.BIP0031Version {
		// Include nonce from ping so pong can be identified.
		p.QueueMessage(wire.NewMsgPong(msg.Nonce), nil)
	}
}

// handlePongMsg is invoked when a peer receives a pong bitcoin message.  It
// updates the ping statistics as required for recent clients (protocol
// version > BIP0031Version).  There is no effect for older clients or when a
// ping was not previously sent.
func (p *Peer) handlePongMsg(msg *wire.MsgPong) {
	p.logger.Debugf("Received pong message in response to nonce %d from %s", msg.Nonce, p)

	// Arguably we could use a buffered channel here sending data
	// in a fifo manner whenever we send a ping, or a list keeping track of
	// the times of each ping. For now we just make a best effort and
	// only record stats if it was for the last ping sent. Any preceding
	// and overlapping pings will be ignored. It is unlikely to occur
	// without large usage of the ping rpc call since we ping infrequently
	// enough that if they overlap we would have timed out the peer.
	if p.ProtocolVersion() > wire.BIP0031Version {
		p.statsMtx.Lock()
		if p.lastPingNonce != 0 && msg.Nonce == p.lastPingNonce {
			p.lastPingMicros = time.Since(p.lastPingTime).Nanoseconds()
			p.lastPingMicros /= 1000 // convert to usec.
			p.lastPingNonce = 0
		}
		p.statsMtx.Unlock()
	}
}

// handleAuthChMsg is invoked when a peer receives an authch bitcoin message.
// This implements the authenticated connections handshake as a seed node would,
// responding to the handshake but indicating no minerID support is available.
// The authch message starts the authentication handshake as defined in BSV v1.0.13.
//
// NOTE: Legacy nodes are handling messages without Miner ID as the base assumption.
// This implementation assumes no MinerID is available and provides graceful fallback.
func (p *Peer) handleAuthChMsg(msg *wire.MsgAuthch) {
	p.logger.Debugf("Received authch message from %v - version: %d, length: %d, challenge length: %d",
		p, msg.Version, msg.Length, len(msg.Challenge))

	// Validate the message format - following C++ pattern of sending REJECT
	if msg.Version != 1 {
		reason := fmt.Sprintf("Unsupported authch message version %d", msg.Version)
		p.logger.Warnf("Failed to process authch from %v: %s", p, reason)
		p.PushRejectMsg("authch", wire.RejectInvalid, reason, nil, false)
		return
	}

	// Validate challenge is not empty (should contain actual challenge data)
	if len(msg.Challenge) == 0 {
		reason := "Invalid authch message: empty challenge"
		p.logger.Warnf("Failed to process authch from %v: %s", p, reason)
		p.PushRejectMsg("authch", wire.RejectInvalid, reason, nil, false)
		return
	}

	// All validations passed - graceful fallback for nodes without MinerID (like seed nodes)
	// Connection continues unauthenticated
	// Auth connection is not established, all other Bitcoin operations work normally
	p.logger.Debugf("Ignoring authch message from %v - this node does not have MinerID configured", p)
}

// maxHandshakePayload is the largest payload any message read before the read
// loop starts may have: the version or createstream a connection opens with,
// and the streamack answering a createstream. Each is a few hundred bytes.
func maxHandshakePayload(pver uint32) uint64 {
	return max((&wire.MsgVersion{}).MaxPayloadLength(pver),
		(&wire.MsgCreateStream{}).MaxPayloadLength(pver),
		(&wire.MsgStreamAck{}).MaxPayloadLength(pver))
}

// ReadHandshakeMessage reads one message through go-wire's buffered
// ReadMessageWithEncodingN, which MsgVersion needs (its Bsvdecode requires a
// *bytes.Buffer), after refusing a declared payload larger than any handshake
// message can have. ReadMessageWithEncodingN allocates the whole declared
// payload before reading a byte of it, bounded only by the type's own
// MaxPayloadLength, which is the 4 GB excessive block size for tx and block, so
// without this bound a 24-byte header from anyone who can open a connection
// made this node allocate gigabytes. from is the peer the bytes come from, or
// nil when there is none yet (DeliveredBy).
func ReadHandshakeMessage(r io.Reader, from *Peer, pver uint32, bsvnet wire.BitcoinNet, enc wire.MessageEncoding) (int, wire.Message, []byte, error) {
	var hdr [wire.MessageHeaderSize]byte

	n, err := io.ReadFull(r, hdr[:])
	if err != nil {
		return n, nil, nil, err
	}

	// The length field sits after the 4-byte magic and the 12-byte command.
	if length, limit := uint64(binary.LittleEndian.Uint32(hdr[16:20])), maxHandshakePayload(pver); length > limit {
		return n, nil, nil, errors.NewNetworkInvalidResponseError("handshake message %q declares a %d-byte payload, above the %d bytes any handshake message can have",
			bytes.TrimRight(hdr[4:16], "\x00"), length, limit)
	}

	return wire.ReadMessageWithEncodingN(&deliveryReader{r: io.MultiReader(bytes.NewReader(hdr[:]), r), from: from}, pver, bsvnet, enc)
}

// readMessage reads the next bitcoin message from the peer with logging.
// It buffers the full payload before decoding and returns the raw payload
// bytes. It serves only the handshake, so the message is bounded by
// ReadHandshakeMessage.
func (p *Peer) readMessage(encoding wire.MessageEncoding) (wire.Message, []byte, error) {
	// reader records what the connection itself returns, the header read included, so
	// classifyReadError can tell a decode that ran off a complete payload from a hang-up.
	reader := &deliveryReader{r: p.conn, from: p}
	n, msg, buf, err := ReadHandshakeMessage(reader, p, p.ProtocolVersion(), p.cfg.ChainParams.Net, encoding)
	err = reader.classifyReadError(err)
	atomic.AddUint64(&p.bytesReceived, uint64(n))

	if p.cfg.Listeners.OnRead != nil {
		p.cfg.Listeners.OnRead(p, n, msg, err)
	}

	if err != nil {
		return nil, nil, err
	}

	p.logReadMessage(msg, buf)
	return msg, buf, nil
}

// readMessageStreaming reads the next bitcoin message from the peer using the
// streaming entry point added in go-wire v1.2.5. The payload is consumed
// directly off the wire — no full-payload allocation — and the DoubleHash
// checksum is verified incrementally. The raw payload bytes are NOT returned
// (the payload is never buffered).
//
// It returns the total number of bytes read for the message (the 24-byte wire
// header plus the payload); the read-loop uses this to weight a block against
// the prefetch budget without walking its tx set. The count is reported even on
// error, mirroring ReadMessageStreamingN, so bytesReceived stays accurate.
//
// This is the right entry point for the main post-handshake message loop,
// where fat blocks would otherwise force a multi-GB payload buffer. It is
// NOT safe to use for handshake messages: MsgVersion.Bsvdecode type-asserts
// its reader to *bytes.Buffer; go-wire rejects CmdVersion explicitly with a
// *wire.MessageError.
func (p *Peer) readMessageStreaming(encoding wire.MessageEncoding) (int, wire.Message, error) {
	n, msg, err := p.readWireMessageStreaming(encoding)
	atomic.AddUint64(&p.bytesReceived, uint64(n))

	if p.cfg.Listeners.OnRead != nil {
		p.cfg.Listeners.OnRead(p, n, msg, err)
	}

	if err != nil {
		return n, nil, err
	}

	p.logReadMessage(msg, nil)
	return n, msg, nil
}

// readWireMessageStreaming is the go-wire streaming read with any panic under it
// turned into an error. The bytes being decoded are the remote peer's choice, so
// a panic here costs that peer its connection (the read loop answers the error
// with a reject and a disconnect) rather than taking the process down.
//
// The streaming block handler runs the block sink on this goroutine. The sync
// manager's sink turns a panic under its conversion into a local fault itself
// (netsync pipelineBlockSink), so it never reaches here; one that does is from
// code outside that boundary, and whatever that code held is not released. An
// out-of-memory failure is fatal in Go and is not caught; go-wire bounding its
// allocations by the bytes actually read is what prevents that.
func (p *Peer) readWireMessageStreaming(encoding wire.MessageEncoding) (n int, msg wire.Message, err error) {
	defer func() {
		if r := recover(); r != nil {
			p.logger.Errorf("[readMessageStreaming][%s] recovered panic reading a message: %q stack=%q", p, fmt.Sprint(r), debug.Stack())

			// Answered as the peer's: under this read the sync manager's sink handles
			// its own panics, so what is left is go-wire decoding the bytes the peer
			// sent, or a wrapper of ours around them. The panic value stays in the log
			// above, out of the error, whose text the read loop sends back in its reject.
			msg = nil
			err = errors.NewNetworkInvalidResponseError("[readMessageStreaming][%s] could not decode a message", p)
		}
	}()

	reader := &deliveryReader{r: p.conn, from: p}
	n, msg, err = wire.ReadMessageStreamingN(reader,
		p.ProtocolVersion(), p.cfg.ChainParams.Net, encoding)

	return n, msg, reader.classifyReadError(err)
}

// logReadMessage emits the debug logging that readMessage / readMessageStreaming
// share. buf may be nil for the streaming path.
func (p *Peer) logReadMessage(msg wire.Message, buf []byte) {
	// Use closures to log expensive operations so they are only run when
	// the logging level requires it.
	p.logger.Debugf("%v", newLogClosure(func() string {
		summary := messageSummary(msg)
		if len(summary) > 0 {
			summary = " (" + summary + ")"
		}

		return fmt.Sprintf("Received %v%s from %s",
			msg.Command(), summary, p)
	}))

	if p.settings.Legacy.PrintInvMessages {
		p.logger.Debugf("[readMessage][%s] %v", p, newLogClosure(func() string {
			return spew.Sdump(msg)
		}))
		p.logger.Debugf("[readMessage][%s] %v", p, newLogClosure(func() string {
			return spew.Sdump(buf)
		}))
	}
}

// writeMessage sends a bitcoin message to the peer with logging.
func (p *Peer) writeMessage(msg wire.Message, enc wire.MessageEncoding) error {
	// Don't do anything if we're disconnecting.
	if atomic.LoadInt32(&p.disconnect) != 0 {
		return nil
	}

	// Use closures to log expensive operations so they are only run when
	// the logging level requires it.
	p.logger.Debugf("%v", newLogClosure(func() string {
		// Debug summary of message.
		summary := messageSummary(msg)
		if len(summary) > 0 {
			summary = " (" + summary + ")"
		}

		return fmt.Sprintf("Sending %v%s to %s", msg.Command(),
			summary, p)
	}))

	if p.settings.Legacy.PrintInvMessages {
		p.logger.Debugf("[writeMessage][%s] %v", p, newLogClosure(func() string {
			return spew.Sdump(msg)
		}))

		p.logger.Debugf("[writeMessage][%s] %v", p, newLogClosure(func() string {
			var buf bytes.Buffer

			_, err := wire.WriteMessageWithEncodingN(&buf, msg, p.ProtocolVersion(), p.cfg.ChainParams.Net, enc)
			if err != nil {
				return err.Error()
			}

			return spew.Sdump(buf.Bytes())
		}))
	}

	// Write the message to the peer. The progress writer fails the write when
	// the socket accepts nothing for a whole send-timeout window, so a peer that stopped
	// reading is disconnected by outHandler instead of parking it forever.
	w := &sendProgressWriter{conn: p.conn, timeout: p.sendTimeout()}
	n, err := wire.WriteMessageWithEncodingN(w, msg, p.ProtocolVersion(), p.cfg.ChainParams.Net, enc)
	atomic.AddUint64(&p.bytesSent, uint64(n))

	if p.cfg.Listeners.OnWrite != nil {
		p.cfg.Listeners.OnWrite(p, n, msg, err)
	}

	return err
}

// sendTimeout is the window a socket write gets to have any bytes accepted
// before the peer is disconnected. It follows SV Node's "socket sending
// timeout" (-p2ptimeout, default 20 minutes); sendProgressWriter says where
// the bound differs.
func (p *Peer) sendTimeout() time.Duration {
	if p.settings == nil || p.settings.Legacy.PeerSendTimeout <= 0 {
		return DefaultPeerSendTimeout
	}

	return p.settings.Legacy.PeerSendTimeout
}

// DefaultPeerSendTimeout is the send timeout used when legacy_peerSendTimeout
// is not positive. It matches SV Node's DEFAULT_P2P_TIMEOUT_INTERVAL.
const DefaultPeerSendTimeout = 20 * time.Minute

// sendProgressWriter arms a write deadline before each socket write and
// re-arms it whenever the write timed out after the socket had accepted some
// bytes. A write therefore fails only when a whole timeout window passes with
// no bytes accepted, so a slow peer that keeps reading is never cut off,
// however large the message. The check runs once per window, so a peer that
// stalls partway through a window is dropped after between one and two times
// the timeout with no bytes accepted. SV Node compares the clock with its last
// send and drops it after one.
type sendProgressWriter struct {
	conn    net.Conn
	timeout time.Duration
}

// Write implements io.Writer.
func (w *sendProgressWriter) Write(b []byte) (int, error) {
	written := 0

	for {
		if err := w.conn.SetWriteDeadline(time.Now().Add(w.timeout)); err != nil {
			// A connection that cannot take a deadline is written as it was
			// before the send timeout existed. A closed socket also lands
			// here, and its write below fails at once.
			n, writeErr := w.conn.Write(b[written:])

			return written + n, writeErr
		}

		n, err := w.conn.Write(b[written:])
		written += n

		if err == nil {
			return written, nil
		}

		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() {
			return written, err
		}

		if n == 0 {
			return written, errors.NewNetworkTimeoutError("socket sending timeout: no bytes accepted for %s", w.timeout, err)
		}
		// The socket took some bytes before the deadline: the peer is still
		// reading, so re-arm the deadline and send the rest.
	}
}

// isAllowedReadError returns whether or not the passed error is allowed without
// disconnecting the peer.  In particular, regression tests need to be allowed
// to send malformed messages without the peer being disconnected.
func (p *Peer) isAllowedReadError(err error) bool {
	// Only allow read errors in regression test mode.
	if p.cfg.ChainParams.Net != wire.RegTestNet {
		return false
	}

	// Don't allow the error if it's not specifically a malformed message error.
	if _, ok := err.(*wire.MessageError); !ok {
		return false
	}

	// Don't allow the error if it's not coming from localhost or the
	// hostname can't be determined for some reason.
	host, _, err := net.SplitHostPort(p.addr)
	if err != nil {
		return false
	}

	if host != "127.0.0.1" && host != "localhost" {
		return false
	}

	// Allowed if all checks passed.
	return true
}

// shouldHandleReadError returns whether or not the passed error, which is
// expected to have come from reading from the remote peer in the inHandler,
// should be logged and responded to with a reject message.
func (p *Peer) shouldHandleReadError(err error) bool {
	// No logging or reject message when the peer is being forcibly
	// disconnected.
	if atomic.LoadInt32(&p.disconnect) != 0 {
		return false
	}

	// No logging or reject message when the remote peer has been
	// disconnected.
	if err == io.EOF {
		p.logger.Debugf("Remote peer has disconnected (EOF): %s", p)
		return false
	}

	if err == io.ErrUnexpectedEOF {
		p.logger.Debugf("Remote peer has disconnected (Unexpected EOF): %s", p)
		return false
	}

	if opErr, ok := err.(*net.OpError); ok && !opErr.Temporary() {
		p.logger.Debugf("Remote peer network error (non-temporary): %s - %v", p, opErr)
		return false
	}

	return true
}

// maybeAddDeadline potentially adds a deadline for the appropriate expected
// response for the passed wire protocol command to the pending responses map.
func (p *Peer) maybeAddDeadline(pendingResponses map[string]time.Time, msgCmd string) {
	// Setup a deadline for each message being sent that expects a response.
	//
	// NOTE: Pings are intentionally ignored here since they are typically
	// sent asynchronously and as a result of a long backlock of messages,
	// such as is typical in the case of initial block download, the
	// response won't be received in time.
	deadline := time.Now().Add(stallResponseTimeout)
	blockDeadline := time.Now().Add(stallResponseTimeoutBlocks)

	switch msgCmd {
	case wire.CmdVersion:
		// Expects a verack message.
		pendingResponses[wire.CmdVerAck] = deadline

	case wire.CmdMemPool:
		// Expects an inv message.
		pendingResponses[wire.CmdInv] = deadline

	case wire.CmdGetBlocks:
		// Expects an inv message.
		// with a special block deadline for the stall handler
		pendingResponses[wire.CmdInv] = blockDeadline

	case wire.CmdGetData:
		// Expects a block, merkleblock, tx, or notfound message.
		//
		// The peer gets SV Node's whole block download budget to answer, never less than
		// stallResponseTimeoutBlocks: base plus per-peer percent of the block interval, 95
		// minutes while catching up with eight peers (src/net/net_processing.cpp:5474-5500 in
		// SV Node). It used to get five minutes, and an SV Node peer can send nothing for far
		// longer while it serves blocks queued ahead of ours or reads a multi-GB block from
		// disk before its first byte; see stallResponseTimeoutBlocks.
		getDataDeadline := time.Now().Add(max(stallResponseTimeoutBlocks, p.blockDownloadBudget()))
		pendingResponses[wire.CmdBlock] = getDataDeadline
		pendingResponses[wire.CmdMerkleBlock] = getDataDeadline
		pendingResponses[wire.CmdTx] = getDataDeadline
		pendingResponses[wire.CmdNotFound] = getDataDeadline

	case wire.CmdGetHeaders:
		// Expects a headers message.  Use a longer deadline since it
		// can take a while for the remote peer to load all of the
		// headers.
		deadline = time.Now().Add(stallResponseTimeout * 3)
		pendingResponses[wire.CmdHeaders] = deadline
	}
}

// signalReceived notifies stall handlers that a response message arrived so the
// matching pending-response deadline can be cleared.
//
// Under a multistream association (e.g. BlockPriority) a request and its
// response travel on different streams: teranode sends getheaders/getdata on
// the GENERAL stream — which arms the response deadline on the GENERAL stream's
// peer — while the svnode delivers the headers/block reply on DATA1, a separate
// Peer with its own stall handler. Clearing only the receiving peer's deadline
// leaves the GENERAL peer's deadline armed forever, so it eventually
// false-disconnects with a spurious "<cmd> timeout" (observed live: a 90s
// "headers timeout" while a fat block was legitimately downloading on DATA1).
// Fan the clear signal out to every stream peer in the association so the
// deadline clears regardless of which stream delivered the response. Peers that
// are not part of an association notify only themselves, preserving the
// original single-stream behaviour. Each send is guarded by the target peer's
// quit channel so a stream that is tearing down cannot block the reader.
//
// Note: the (buffered-1) sends lightly couple the receiving stream's inHandler
// to each sibling stall handler's scheduling. There is no deadlock risk — stall
// handlers never send back on these channels — at most a brief wait for a
// sibling handler to drain one message.
func (p *Peer) signalReceived(rmsg wire.Message) {
	msg := stallControlMsg{sccReceiveMessage, rmsg}

	notify := func(sp *Peer) {
		select {
		case sp.stallControl <- msg:
		case <-sp.quit:
		}
	}

	// Always notify self first, even if this peer is mid-teardown and no longer
	// present in the association's stream set (RemoveStream); its own deadlines
	// must still clear.
	notify(p)

	assoc := p.AssociationRef()
	if assoc == nil {
		return
	}

	// Fan out to the sibling streams so a response delivered on one stream
	// clears the deadline armed on another.
	for _, sp := range assoc.StreamPeers() {
		if sp == nil || sp == p {
			continue
		}

		notify(sp)
	}
}

// isBlockResponseCommand reports whether cmd is one of the responses expected
// after a getdata for a block. These can take minutes to arrive for multi-GB
// blocks.
func isBlockResponseCommand(cmd string) bool {
	switch cmd {
	case wire.CmdBlock, wire.CmdMerkleBlock, wire.CmdTx, wire.CmdNotFound:
		return true
	default:
		return false
	}
}

// blockResponsePending reports whether a block-family response is currently
// awaited.
func blockResponsePending(pending map[string]time.Time) bool {
	for cmd := range pending {
		if isBlockResponseCommand(cmd) {
			return true
		}
	}

	return false
}

// blockDownloadBudget is the wall-clock ceiling on a single block transfer.
//
// It is a percentage of the chain's target block interval rather than a fixed
// duration, so one setting is correct on any chain, and it widens on two counts:
// while we are catching up (historical blocks are large and our own validation
// backpressure delays the read loop), and once per other peer we are downloading
// from (our downstream link is shared between them, so each transfer is honestly
// slower). This mirrors svnode, which computes
//
//	nPowTargetSpacing * (timeoutBase + timeoutPerPeer * nOtherPeers) / 100
//
// with base 100%/600% for tip/catch-up and 50% per other peer.
//
// Only peers with a genuine outstanding request are counted, so a peer cannot
// inflate our patience by advertising blocks it does not have.
//
// The result is floored at MaxBlockDownloadTime, so this calculation can only
// widen the deadline, never narrow it. See that constant for why.
//
// It is also capped at MaxBlockDownloadBudget, the largest value these same
// settings can produce. svnode keeps one clock: the figure that bounds a
// download is the figure the timeout fires on, because its BlockDownloadTracker
// has no expiry of its own at all. This node holds a second record of who owes
// what, and that record's ceiling is derived from MaxBlockDownloadBudget too, so
// capping here is what stops the two clocks disagreeing when the number of peers
// downloading exceeds what the node's own download window and per-peer depth
// imply. At shipped settings the cap never binds: it is 375 minutes against a
// realistic catch-up budget of 95.
func (p *Peer) blockDownloadBudget() time.Duration {
	if p.cfg.ChainParams == nil || p.settings == nil {
		return MaxBlockDownloadTime
	}

	interval := p.cfg.ChainParams.TargetTimePerBlock
	if interval <= 0 {
		return MaxBlockDownloadTime
	}

	base := p.settings.Legacy.BlockDownloadTimeoutBasePercent
	if p.cfg.CatchingUp != nil && p.cfg.CatchingUp() {
		base = p.settings.Legacy.BlockDownloadTimeoutBaseIBDPercent
	}

	// Count only OTHER peers: this peer's own download is what the ceiling is
	// being computed for, and svnode excludes it for the same reason.
	others := 0
	if p.cfg.PeersWithBlockDownloads != nil {
		if n := p.cfg.PeersWithBlockDownloads() - 1; n > 0 {
			others = n
		}
	}

	budget := scaledBlockDownloadBudget(interval, base, p.settings.Legacy.BlockDownloadTimeoutPerPeerPercent, int64(others))

	return min(budget, maxBlockDownloadBudget(p.settings.Legacy, interval))
}

// maxPeersWithBlockDownloads is the number of peers the node's own configuration
// lets hold a block download at once, and so the bound on the "other peers
// downloading" term of the budget.
//
// The scheduler will not place a block once the ledger holds
// legacy_blockDownloadWindow of them, and each peer carries at most
// legacy_maxBlocksInTransitPerPeer, so the window divided by that depth is how
// many peers it takes to fill the window. At shipped settings that is
// 1024/16 = 64.
//
// It is NOT a bound on the live count. fetchHeaderBlocks fans out to every
// eligible peer (block_scheduler.go), so with more than 64 eligible peers, more
// than 64 can each hold a block. That is why blockDownloadBudget caps itself at
// MaxBlockDownloadBudget: a runtime peer count above this figure narrows the
// budget rather than escaping the ledger's ownership ceiling, which is derived
// from the same figure (TestBlockDownloadBudgetNeverExceedsItsDerivedMaximum).
// It is a configuration figure, not a runtime measurement, so both clocks get
// the same answer at any moment.
func maxPeersWithBlockDownloads(l *settings.LegacySettings) int {
	if l == nil {
		return 1
	}

	window := max(1, l.BlockDownloadWindow)

	perPeer := max(1, l.MaxBlocksInTransitPerPeer)

	// Written as a division and a remainder rather than (window+perPeer-1)/perPeer,
	// which overflows on a window set near MaxInt.
	peers := window / perPeer
	if window%perPeer != 0 {
		peers++
	}

	return max(1, peers)
}

// MaxBlockDownloadBudget is the largest wall-clock ceiling blockDownloadBudget
// can return for these settings on a chain with this target block interval.
//
// The download ledger in netsync uses it to size how long a peer stays on the
// hook for a block it was asked for. That has to be at least this, or a transfer
// the peer layer legitimately keeps alive outlives the record saying we asked
// for it, and the finished block arrives looking unrequested: the peer loses its
// whole association and the completed download is thrown away.
//
// Maximising over both bases and over the peer bound rather than reading the
// live state keeps it a pure function of settings, so both callers get the same
// answer at any moment. A negative per-peer percentage is read as zero here,
// because with one the budget shrinks as peers are added and the maximum is the
// no-other-peers case.
//
// Both terms are held to what the arithmetic can carry. The formula falls back
// to MaxBlockDownloadTime when a percentage would overflow the interval
// multiply, and a maximum that took that fallback would be SHORTER than the live
// budget of a configuration that does not overflow, which would turn the cap in
// blockDownloadBudget into a narrowing. Clamping instead returns the largest
// ceiling the arithmetic can express, which no live budget can exceed.
func MaxBlockDownloadBudget(s *settings.Settings, interval time.Duration) time.Duration {
	if s == nil {
		return maxBlockDownloadBudget(nil, interval)
	}

	return maxBlockDownloadBudget(&s.Legacy, interval)
}

func maxBlockDownloadBudget(l *settings.LegacySettings, interval time.Duration) time.Duration {
	if l == nil || interval <= 0 {
		return MaxBlockDownloadTime
	}

	// The largest percentage total this interval can carry, from the same bound
	// scaledBlockDownloadBudget applies to the product.
	maxTotal := int64(math.MaxInt64) / int64(interval)

	base := min(maxTotal, max(l.BlockDownloadTimeoutBasePercent, l.BlockDownloadTimeoutBaseIBDPercent))
	perPeer := max(int64(0), l.BlockDownloadTimeoutPerPeerPercent)
	others := int64(maxPeersWithBlockDownloads(l) - 1)

	if perPeer > 0 {
		if room := (maxTotal - base) / perPeer; others > room {
			others = room
		}
	}

	return scaledBlockDownloadBudget(interval, base, perPeer, others)
}

// scaledBlockDownloadBudget is svnode's
//
//	nPowTargetSpacing * (timeoutBase + timeoutPerPeer * nOtherPeers) / 100
//
// with this node's floor and misconfiguration fallbacks applied. It is shared by
// the live budget and by the maximum the ledger derives its ceiling from, so
// there is one formula rather than two that can be edited apart.
func scaledBlockDownloadBudget(interval time.Duration, base, perPeer, others int64) time.Duration {
	if interval <= 0 {
		return MaxBlockDownloadTime
	}

	// Bound this multiply rather than inspecting its result, for the reason the
	// interval multiply below is bounded: an overflowed product is as likely to
	// look small and plausible as to look wrong. The headroom is measured against
	// a base of zero when the base is negative, so the guard itself cannot
	// overflow on a misconfigured base; a negative base only makes the sum
	// smaller, which the total check below already handles.
	if perPeer > 0 && others > (math.MaxInt64-max(int64(0), base))/perPeer {
		return MaxBlockDownloadTime
	}

	total := base + perPeer*others
	if total <= 0 {
		// A misconfiguration must never produce a zero ceiling, which would
		// disconnect every peer immediately. Fall back to the old constant.
		return MaxBlockDownloadTime
	}

	// Bound the multiply rather than inspecting its result. An overflowing
	// product wraps to a small POSITIVE duration as readily as to a negative
	// one — 30744574% of a ten-minute interval wraps to 3.26 seconds — and a
	// three-second ceiling disconnects every peer just as surely as a zero
	// would, while sailing straight past any check on the sign. Both operands
	// are positive here, so this division is the exact largest total that
	// cannot overflow.
	if total > math.MaxInt64/int64(interval) {
		return MaxBlockDownloadTime
	}

	// The product cannot overflow now, but a chain whose interval is shorter
	// than the percentage divisor can still floor to zero.
	budget := time.Duration(total) * interval / 100
	if budget <= 0 {
		return MaxBlockDownloadTime
	}

	// Widen only. At the tip the scaled value is base (100%) of the block
	// interval with no other peers to add, which on every chain here is ten
	// minutes: a third of the ceiling this code replaced. Nothing in the
	// multi-peer work wanted the tip narrowed, so the shipped value is kept as
	// the floor and the scaling does its widening above it. During catch-up the
	// floor never binds: 600% of ten minutes is an hour.
	return max(budget, MaxBlockDownloadTime)
}

// shouldExtendBlockDeadline reports whether an expired block-response deadline
// should be extended (because the block is still actively arriving) rather than
// treated as a stall. Extension is allowed only while throughput is healthy AND
// the fetch has been in flight for less than budget — the wall-clock ceiling
// that stops a peer dribbling bytes forever from holding the sync slot
// indefinitely, supplied by blockDownloadBudget. blockFetchStart is the zero
// value when no block fetch is in flight.
func shouldExtendBlockDeadline(command string, healthyDownload bool, blockFetchStart, now time.Time, budget time.Duration) bool {
	if !isBlockResponseCommand(command) || !healthyDownload {
		return false
	}

	if blockFetchStart.IsZero() {
		return false
	}

	return now.Sub(blockFetchStart) < budget
}

// responseStallBudget returns the deadline allowance a pending response of the
// given command is granted, mirroring maybeAddDeadline. It is used to restore a
// response's full budget when deadlines are refreshed after a block fetch
// completes, so e.g. a queued headers reply keeps its 90s allowance rather than
// being cut to the 30s base. CmdInv maps to the longer block budget since the
// only inv worth refreshing here follows a getblocks; that is conservative
// (never shorter) for the rare mempool-inv case.
func responseStallBudget(cmd string) time.Duration {
	switch cmd {
	case wire.CmdHeaders:
		// Headers can take a while for the remote peer to load.
		return stallResponseTimeout * 3
	case wire.CmdBlock, wire.CmdMerkleBlock, wire.CmdTx, wire.CmdNotFound, wire.CmdInv:
		return stallResponseTimeoutBlocks
	default:
		return stallResponseTimeout
	}
}

// expiredStallResponse returns the pending-response command whose deadline has
// passed and that should cause the peer to be disconnected for stalling, or
// ("", false) if no disconnect is warranted.
//
// While a block-family response is still pending, deadlines for non-block
// responses (e.g. headers, inv) are NOT treated as stalls. A multi-GB block can
// take minutes to download and, under the BlockPriority stream policy, blocks
// and headers share the DATA1 stream — a follow-on getheaders reply is
// head-of-line blocked behind the in-flight block, so its shorter (90s)
// deadline would otherwise fire mid-download and disconnect a perfectly healthy
// sync peer. Liveness during a block fetch is gated instead by the block's own
// (much longer) deadline.
// shouldDeferQueuedResponse reports whether an expired non-block reply is queued behind blocks
// rather than stalled. A getdata can ask for several blocks, and the first to arrive clears the
// whole block-reply group, so the other deadlines count down again while the peer sends the rest.
// A connection still receiving at a healthy rate is delivering; its reply is behind those bytes.
//
// The rate is the whole association's, so transaction relay alone can keep it healthy with no
// block in flight, and a reply the peer never sends would be deferred for good. deferredFor is
// how long this reply has already been deferred, and past maxDeferral it is judged a stall: a
// reply queued behind blocks waits at most for those blocks, whose download is bounded by the
// same budget (blockDownloadBudget).
func shouldDeferQueuedResponse(command string, healthyDownload bool, deferredFor, maxDeferral time.Duration) bool {
	return healthyDownload && !isBlockResponseCommand(command) && deferredFor < maxDeferral
}

// stallTickVerdict is what one stall tick decided about the peer's pending responses.
type stallTickVerdict int

const (
	// stallTickNone: no pending response is past its deadline.
	stallTickNone stallTickVerdict = iota
	// stallTickExtendBlock: a block is still arriving at a healthy rate within its wall-clock
	// cap, and the block-response group's deadlines were extended.
	stallTickExtendBlock
	// stallTickDefer: a non-block reply is late while bytes still arrive at a healthy rate, so it
	// is queued behind blocks; its deadline was pushed out, within its deferral bound.
	stallTickDefer
	// stallTickDisconnect: the peer is stalled.
	stallTickDisconnect
)

// judgeStallTick is the decision of one stallHandler tick, on the handler's own state: the
// pending response deadlines and, for each non-block reply deferred as queued behind blocks, when
// it was first deferred. It updates both maps as the tick does and returns the late command and
// the verdict. A reply's first deferral is stamped once and never moved, so its deferral is
// bounded by budget however many ticks defer it; stallHandler clears the stamp when the reply
// arrives. budgetFor is asked for the block download budget only when a response is late, and
// the budget it gave is returned for the log.
func judgeStallTick(pending, deferredSince map[string]time.Time, now time.Time, offset time.Duration, healthyDownload bool, blockFetchStart time.Time, budgetFor func() time.Duration) (string, stallTickVerdict, time.Duration) {
	command, stalled := expiredStallResponse(pending, now, offset)
	if !stalled {
		return "", stallTickNone, 0
	}

	budget := budgetFor()

	if shouldExtendBlockDeadline(command, healthyDownload, blockFetchStart, now, budget) {
		// The block is still actively arriving at a healthy rate and within the wall-clock
		// cap; extend the whole block-response group (armed together) rather than disconnect a
		// peer making real progress on a large (multi-GB) block.
		refreshed := now.Add(stallResponseTimeoutBlocks)
		for cmd := range pending {
			if isBlockResponseCommand(cmd) {
				pending[cmd] = refreshed
			}
		}

		return command, stallTickExtendBlock, budget
	}

	if since, deferred := deferredSince[command]; shouldDeferQueuedResponse(command, healthyDownload, deferredDuration(since, deferred, now), budget) {
		// Bytes are still arriving at a healthy rate, so the reply is queued behind blocks the
		// peer is sending, not stalled.
		if !deferred {
			deferredSince[command] = now
		}

		pending[command] = now.Add(stallResponseTimeout)

		return command, stallTickDefer, budget
	}

	return command, stallTickDisconnect, budget
}

// deferredDuration is how long a reply first deferred at since has been deferred by now, or zero
// when it has not been deferred.
func deferredDuration(since time.Time, deferred bool, now time.Time) time.Duration {
	if !deferred {
		return 0
	}

	return now.Sub(since)
}

func expiredStallResponse(pending map[string]time.Time, now time.Time, offset time.Duration) (string, bool) {
	blockPending := blockResponsePending(pending)

	for command, deadline := range pending {
		if now.Before(deadline.Add(offset)) {
			continue
		}

		// Suppress non-block stalls while a block is legitimately in flight.
		if blockPending && !isBlockResponseCommand(command) {
			continue
		}

		return command, true
	}

	return "", false
}

// clearBlockResponseGroup removes the getdata response group (block,
// merkleblock, tx, notfound) from pending and reports whether any of them was
// actually awaited. When one was — i.e. a block fetch genuinely completed — the
// remaining deadlines are refreshed (extend-only) to their full per-command
// budget so a response that was head-of-line blocked behind the block on a
// shared stream is not judged stalled the instant the block stops suppressing
// it (see expiredStallResponse).
//
// The refresh is gated on a block having actually been pending: an unsolicited
// relayed tx (a CmdTx that was not a response to our getdata) clears the group
// as before but must NOT refresh other deadlines, otherwise ambient tx traffic
// would perpetually defer a genuinely stalled getheaders.
func clearBlockResponseGroup(pending map[string]time.Time, now time.Time) bool {
	blockWasPending := false

	for _, cmd := range []string{wire.CmdBlock, wire.CmdMerkleBlock, wire.CmdTx, wire.CmdNotFound} {
		if _, ok := pending[cmd]; ok {
			blockWasPending = true
		}

		delete(pending, cmd)
	}

	if !blockWasPending {
		return false
	}

	for cmd, deadline := range pending {
		if refreshed := now.Add(responseStallBudget(cmd)); refreshed.After(deadline) {
			pending[cmd] = refreshed
		}
	}

	return true
}

// stallHandler handles stall detection for the peer.  This entails keeping
// track of expected responses and assigning them deadlines while accounting for
// the time spent in callbacks.  It must be run as a goroutine.
func (p *Peer) stallHandler() {
	// These variables are used to adjust the deadline times forward by the
	// time it takes callbacks to execute.  This is done because new
	// messages aren't read until the previous one is finished processing
	// (which includes callbacks), so the deadline for receiving a response
	// for a given message must account for the processing time as well.
	var handlerActive bool

	var handlersStartTime time.Time

	var deadlineOffset time.Duration

	// pendingResponses tracks the expected response deadline times.
	pendingResponses := make(map[string]time.Time)

	// deferredSince is when each pending non-block reply was first deferred as queued behind
	// blocks (shouldDeferQueuedResponse), so the deferral is bounded. Cleared when the reply
	// arrives.
	deferredSince := make(map[string]time.Time)

	// stallTicker is used to periodically check pending responses that have
	// exceeded the expected deadline and disconnect the peer due to
	// stalling.
	stallTicker := time.NewTicker(stallTickInterval)
	defer stallTicker.Stop()

	// ioStopped is used to detect when both the input and output handler
	// goroutines are done.
	var ioStopped bool

	// lastAssocReadBytes samples association-wide read progress between ticks so
	// an actively-downloading block can be told apart from a stalled peer.
	lastAssocReadBytes := p.AssociationReadBytes()

	// blockFetchStart records when the current block fetch first went in flight.
	// It bounds how long throughput-based extension can keep a block alive (see
	// blockDownloadBudget); zero when no block fetch is outstanding.
	var blockFetchStart time.Time
out:
	for {
		select {
		case msg := <-p.stallControl:
			switch msg.command {
			case sccSendMessage:
				// Add a deadline for the expected response
				// message if needed.
				p.maybeAddDeadline(pendingResponses, msg.message.Command())

				// Start the block-fetch wall-clock window when a block first
				// goes in flight, so throughput-based extension is bounded.
				if blockFetchStart.IsZero() && blockResponsePending(pendingResponses) {
					blockFetchStart = time.Now()
				}

			case sccReceiveMessage:
				// Remove received messages from the expected
				// response map.  Since certain commands expect
				// one of a group of responses, remove
				// everything in the expected group accordingly.
				switch msgCmd := msg.message.Command(); msgCmd {
				case wire.CmdBlock:
					fallthrough
				case wire.CmdMerkleBlock:
					fallthrough
				case wire.CmdTx:
					fallthrough
				case wire.CmdNotFound:
					// If a block fetch actually completed, close its wall-clock
					// window so the next fetch starts a fresh one.
					if clearBlockResponseGroup(pendingResponses, time.Now()) {
						blockFetchStart = time.Time{}
					}
				default:
					delete(pendingResponses, msgCmd)
					delete(deferredSince, msgCmd)
				}

			case sccHandlerStart:
				// Warn on unbalanced callback signalling.
				if handlerActive {
					p.logger.Warnf("Received handler start " +
						"control command while a " +
						"handler is already active")
					continue
				}

				handlerActive = true
				handlersStartTime = time.Now()

			case sccHandlerDone:
				// Warn on unbalanced callback signalling.
				if !handlerActive {
					p.logger.Warnf("Received handler done " +
						"control command when a " +
						"handler is not already active")
					continue
				}

				// Extend active deadlines by the time it took
				// to execute the callback.
				duration := time.Since(handlersStartTime)
				deadlineOffset += duration
				handlerActive = false

			default:
				p.logger.Warnf("Unsupported message command %v",
					msg.command)
			}

		case <-stallTicker.C:
			// Calculate the offset to apply to the deadline based
			// on how long the handlers have taken to execute since
			// the last tick.
			now := time.Now()
			offset := deadlineOffset
			if handlerActive {
				offset += now.Sub(handlersStartTime)
			}

			// Sample association-wide read throughput since the last tick. A
			// multi-GB block streams in on the DATA1 stream, so the GENERAL
			// peer (which armed the block deadline) sees no whole-message
			// receipt — but readBytes advances byte-by-byte across the
			// association, revealing an active download.
			curAssocReadBytes := p.AssociationReadBytes()

			// AssociationReadBytes sums over the streams present at sample time;
			// if a stream was removed between ticks the sum drops. Guard the
			// unsigned subtraction so a decrease reads as zero progress (not a
			// wrapped-around "healthy" value) — a dying stream must not extend a
			// block deadline.
			var recvDelta uint64
			if curAssocReadBytes >= lastAssocReadBytes {
				recvDelta = curAssocReadBytes - lastAssocReadBytes
			}

			lastAssocReadBytes = curAssocReadBytes
			healthyDownload := recvDelta/uint64(stallTickInterval.Seconds()) >= minBlockDownloadBytesPerSec

			// Disconnect the peer if a pending response has not arrived by
			// its adjusted deadline. While a block fetch is in flight,
			// non-block deadlines are suppressed (see expiredStallResponse).
			switch command, verdict, budget := judgeStallTick(pendingResponses, deferredSince, now, offset, healthyDownload, blockFetchStart, p.blockDownloadBudget); verdict {
			case stallTickExtendBlock:
				p.logger.Debugf("Extending block deadline for %s: downloading at %d B/s (%.0fs into fetch, cap %s)",
					p, recvDelta/uint64(stallTickInterval.Seconds()), now.Sub(blockFetchStart).Seconds(), budget)
			case stallTickDefer:
				p.logger.Debugf("Deferring %s deadline for %s: still receiving at %d B/s", command, p, recvDelta/uint64(stallTickInterval.Seconds()))
			case stallTickDisconnect:
				reason := fmt.Sprintf("Peer appears to be stalled or misbehaving, %s timeout", command)
				p.DisconnectWithInfo(reason)
			case stallTickNone:
			}

			// Reset the deadline offset for the next tick.
			deadlineOffset = 0

		case <-p.inQuit:
			// The stall handler can exit once both the input and
			// output handler goroutines are done.
			if ioStopped {
				break out
			}
			ioStopped = true

		case <-p.outQuit:
			// The stall handler can exit once both the input and
			// output handler goroutines are done.
			if ioStopped {
				break out
			}
			ioStopped = true
		}
	}

	// Drain any wait channels before going away so there is nothing left
	// waiting on this goroutine.
cleanup:
	for {
		select {
		case <-p.stallControl:
		default:
			break cleanup
		}
	}
	p.logger.Debugf("Peer stall handler done for %s", p)
}

// UseBlockPrefetchIngestion reports whether bounded async block prefetch
// ingestion is active for the given network: off regression net. regtest
// always takes the synchronous submit-then-query path the block-acceptance
// tooling depends on, so it is excluded regardless. This is the single source
// of truth for the prefetch-mode predicate, read only by shouldArmProcessingTimer
// below.
func UseBlockPrefetchIngestion(net wire.BitcoinNet) bool {
	return net != wire.RegTestNet
}

// shouldArmProcessingTimer reports whether the per-message processing watchdog
// should run for this command. With block prefetch ingestion active, the
// pipeline sink legitimately blocks in AcquireBlockPrefetch under admission
// backpressure for longer than PeerProcessingTimeout; block-stall detection is
// owned by the netsync stall detector, the idle timer, and the block-download
// budget, so the watchdog is not armed for block messages in that mode. It
// still arms for all other commands, and for every command (including blocks)
// on regtest, which keeps the watchdog for blocks.
func shouldArmProcessingTimer(cmd string, net wire.BitcoinNet) bool {
	return !UseBlockPrefetchIngestion(net) || cmd != wire.CmdBlock
}

// inHandler handles all incoming messages for the peer.  It must be run as a goroutine.
func (p *Peer) inHandler() {
	// The timer is stopped when a new message is received and reset after it is processed.
	//
	// An SV Node peer answers pings on the same single thread that serves every
	// peer's getdata, and that thread can be held for minutes while it reads a
	// multi-GB block from disk before sending it. A peer that goes quiet here is
	// often busy, not gone; see blockRequestRetryInterval in
	// services/legacy/netsync/block_download_tracker.go before shortening
	// legacy_peerIdleTimeout.
	var idleTimer *time.Timer
	idleTimer = time.AfterFunc(p.settings.Legacy.PeerIdleTimeout, func() {
		// For multistream associations, check if any other stream has
		// recent activity. With BlockPriority, SV routes pings to DATA1,
		// so the GENERAL stream may be idle even when the association is
		// alive.
		if assoc := p.AssociationRef(); assoc != nil {
			if assoc.HasRecentActivity(p.settings.Legacy.PeerIdleTimeout) {
				idleTimer.Reset(p.settings.Legacy.PeerIdleTimeout)
				return
			}
		}
		reason := fmt.Sprintf("No answer from peer for %s", p.settings.Legacy.PeerIdleTimeout)
		p.DisconnectWithInfo(reason)
	})

	processingTimer := time.AfterFunc(p.settings.Legacy.PeerProcessingTimeout, func() {
		p.processingCmdMtx.Lock()
		cmd := p.currentProcessingMsgCmd
		p.processingCmdMtx.Unlock()

		if cmd == "" {
			cmd = "[unknown]" // Default if no specific command was being processed
		}

		reason := fmt.Sprintf("Timeout processing message '%s' from peer, waited %s", cmd, p.settings.Legacy.PeerProcessingTimeout)
		p.DisconnectWithInfo(reason)
	})

out:
	for atomic.LoadInt32(&p.disconnect) == 0 {
		// we aren't processing anything so lets not start the processing timer yet
		if !processingTimer.Stop() {
			select {
			case <-processingTimer.C:
			default:
			}
		}

		p.processingCmdMtx.Lock()
		p.currentProcessingMsgCmd = ""
		p.processingCmdMtx.Unlock()

		// Read a message and stop the idle timer as soon as the read
		// is done.  The timer is reset below for the next iteration if
		// needed.
		//
		// The streaming path is used post-handshake to avoid buffering the
		// full payload of large messages (notably fat blocks). MsgVersion is
		// rejected by the streaming path, but a version message here would
		// already be a protocol error (duplicate version), so the rejection
		// surfaces as a peer-disconnect rather than a silent failure.
		n, rmsg, err := p.readMessageStreaming(p.wireEncoding)
		idleTimer.Stop()

		if err != nil {
			// In order to allow regression tests with malformed messages, don't
			// disconnect the peer when we're in regression test mode and the
			// error is one of the allowed errors.
			if p.isAllowedReadError(err) {
				p.logger.Errorf("Allowed test error from %s: %v", p, err)
				idleTimer.Reset(p.settings.Legacy.PeerIdleTimeout)
				continue
			}

			// Only log the error and send reject message if the
			// local peer is not forcibly disconnecting and the
			// remote peer has not disconnected.
			if p.shouldHandleReadError(err) {
				// A body the sink refused as the peer's fault, read to the end
				// or not. This is a judgement on a named block, not a message
				// that would not parse, so the peer is told which block and
				// why, and the whole association goes, not only the stream the
				// body came in on: under BlockPriority that stream is a DATA1
				// sub-peer, and dropping it alone leaves the primary as sync
				// peer with every block it owed still owed (netsync only
				// releases a primary). Checked by type before the "malformed"
				// path so that path is unchanged for every other error.
				// stderrors.As, not errors.As: teranode's As stops at the first
				// *Error it finds inside and never tries the outer type.
				var rejected *BlockBodyRejectedError
				if stderrors.As(err, &rejected) {
					p.logger.Warnf("[%s] rejected the body of block %s (truncated=%t): %v", p, rejected.Hash, rejected.Truncated, rejected.Err)

					if p.cfg.Listeners.OnBlockBodyRejected != nil {
						p.cfg.Listeners.OnBlockBodyRejected(p, rejected)
					}

					// Bounded: the connection has no write deadline, so a remote that has
					// stopped reading our socket held this wait, and with it the disconnect,
					// for as long as it kept the socket open.
					reason := "block body rejected"
					if p.cfg.BlockRejectReason != nil {
						reason = p.cfg.BlockRejectReason(rejected.Err)
					}
					if !p.pushRejectWithin(wire.CmdBlock, wire.RejectInvalid, reason, &rejected.Hash, rejectWriteBound) {
						p.logger.Warnf("[%s] the reject for block %s was not written within %s; dropping the association without it", p, rejected.Hash, rejectWriteBound)
					}

					p.DisconnectAssociation("block body rejected")

					break out
				}

				errMsg := fmt.Sprintf("Can't read message from %s: %v", p, err)
				if err != io.ErrUnexpectedEOF {
					p.logger.Errorf("%s", errMsg)
				}

				// Push a reject message for the malformed message and disconnect
				// from the peer immediately to prevent sync issues.
				//
				// Ideally this would include the command in the header if
				// at least that much of the message was valid, but that is not
				// currently exposed by wire, so just used malformed for the
				// command.
				//
				// The reason is the fixed text bitcoin-sv sends for a message it
				// cannot parse (net_processing.cpp, REJECT_MALFORMED). errMsg names
				// this node and carries the whole error chain, so it is logged and
				// never sent.
				p.PushRejectMsg("malformed", wire.RejectMalformed, malformedRejectReason, nil, true)

				p.DisconnectWithWarning("malformed message")
			} else {
				// We're not handling the error with a reject message, but we still need to disconnect
				// the peer when network errors occur
				if err == io.EOF || err == io.ErrUnexpectedEOF {
					reason := fmt.Sprintf("Peer disconnected due to: %v", err)
					p.DisconnectWithWarning(reason)
				} else if opErr, ok := err.(*net.OpError); ok && !opErr.Temporary() {
					reason := fmt.Sprintf("Peer disconnected due to network error: %v", opErr)
					p.DisconnectWithWarning(reason)
				}
			}
			break out
		}

		p.processingCmdMtx.Lock()
		p.currentProcessingMsgCmd = rmsg.Command()
		p.processingCmdMtx.Unlock()

		// With block prefetch enabled, the pipeline sink legitimately parks in
		// AcquireBlockPrefetch under admission backpressure for longer than
		// PeerProcessingTimeout; block-stall detection is then owned by the
		// netsync stall detector, the idle timer, and the block-download budget, so
		// the per-message watchdog must not fire for block messages in that mode.
		if shouldArmProcessingTimer(rmsg.Command(), p.cfg.ChainParams.Net) {
			processingTimer.Reset(p.settings.Legacy.PeerProcessingTimeout)
		}

		atomic.StoreInt64(&p.lastRecv, time.Now().Unix())
		p.signalReceived(rmsg)

		// Handle each supported message type.
		p.stallControl <- stallControlMsg{sccHandlerStart, rmsg}

		p.logger.Debugf("Processing %v from peer ID %v", rmsg.Command(), p.ID())

		switch msg := rmsg.(type) {
		case *wire.MsgVersion:
			// Limit to one version message per peer.
			p.PushRejectMsg(msg.Command(), wire.RejectDuplicate, "duplicate version message", nil, true)
			break out

		case *wire.MsgVerAck:
			// No read lock is necessary because verAckReceived is not written
			// to in any other goroutine.
			if p.verAckReceived {
				p.logger.Infof("Already received 'verack' from peer %v -- disconnecting", p)
				break out
			}
			p.flagsMtx.Lock()
			p.verAckReceived = true
			p.flagsMtx.Unlock()

			if p.cfg.Listeners.OnVerAck != nil {
				p.cfg.Listeners.OnVerAck(p, msg)
			}

		case *wire.MsgProtoconf:
			if p.cfg.Listeners.OnProtoconf != nil {
				p.cfg.Listeners.OnProtoconf(p, msg)
			}

		case *wire.MsgGetAddr:
			if p.cfg.Listeners.OnGetAddr != nil {
				p.cfg.Listeners.OnGetAddr(p, msg)
			}

		case *wire.MsgAddr:
			if p.cfg.Listeners.OnAddr != nil {
				p.cfg.Listeners.OnAddr(p, msg)
			}

		case *wire.MsgPing:
			p.handlePingMsg(msg)
			if p.cfg.Listeners.OnPing != nil {
				p.cfg.Listeners.OnPing(p, msg)
			}

		case *wire.MsgPong:
			p.handlePongMsg(msg)
			if p.cfg.Listeners.OnPong != nil {
				p.cfg.Listeners.OnPong(p, msg)
			}

		case *wire.MsgMemPool:
			if p.cfg.Listeners.OnMemPool != nil {
				p.cfg.Listeners.OnMemPool(p, msg)
			}

		case *wire.MsgTx:
			if p.cfg.Listeners.OnTx != nil {
				p.cfg.Listeners.OnTx(p, msg)
			}

		case *wire.MsgBlock:
			if p.cfg.Listeners.OnBlock != nil {
				// The streaming path does not buffer the raw payload bytes (buf
				// is nil; bsvutil.Block.Bytes() lazy-serializes from msg on
				// demand). Pass the serialized block size measured off the wire
				// instead: n counts the whole message (24-byte header +
				// payload), so n-MessageHeaderSize is the serialized block
				// payload. This lets OnBlock weight the block against the
				// prefetch budget without the O(all-tx) SerializeSize() walk on
				// the read-loop — the largest blocks are exactly where that walk
				// hurt the download/processing overlap this feature exists for.
				p.cfg.Listeners.OnBlock(p, msg, nil, int64(n-wire.MessageHeaderSize))
			}

		case *MsgBlockOnDisk:
			if p.cfg.Listeners.OnBlockOnDisk != nil {
				p.cfg.Listeners.OnBlockOnDisk(p, msg)
			}

		case *MsgBlockDiscarded:
			// A block this node did not ask for, or one its own block policy
			// declines on size. SV Node neither disconnects nor scores a peer
			// for an unrequested block: it is usually a block announced and
			// pushed before our getdata, or a second copy after we stopped
			// wanting it. A policy decline is this node's configuration, not
			// the peer's conduct. The body has already been drained, so the
			// connection carries on either way.
			p.logger.Debugf("[%s] discarded block %s, %d bytes: %s", p, msg.Hash, msg.Size, msg.Reason)

		case *wire.MsgInv:
			if p.cfg.Listeners.OnInv != nil {
				p.cfg.Listeners.OnInv(p, msg)
			}

		case *wire.MsgHeaders:
			if p.cfg.Listeners.OnHeaders != nil {
				p.cfg.Listeners.OnHeaders(p, msg)
			}

		case *wire.MsgNotFound:
			if p.cfg.Listeners.OnNotFound != nil {
				p.cfg.Listeners.OnNotFound(p, msg)
			}

		case *wire.MsgGetData:
			if p.cfg.Listeners.OnGetData != nil {
				p.cfg.Listeners.OnGetData(p, msg)
			}

		case *wire.MsgGetBlocks:
			if p.cfg.Listeners.OnGetBlocks != nil {
				p.cfg.Listeners.OnGetBlocks(p, msg)
			}

		case *wire.MsgGetHeaders:
			if p.cfg.Listeners.OnGetHeaders != nil {
				p.cfg.Listeners.OnGetHeaders(p, msg)
			}

		case *wire.MsgFeeFilter:
			if p.cfg.Listeners.OnFeeFilter != nil {
				p.cfg.Listeners.OnFeeFilter(p, msg)
			}

		case *wire.MsgMerkleBlock:
			if p.cfg.Listeners.OnMerkleBlock != nil {
				p.cfg.Listeners.OnMerkleBlock(p, msg)
			}

		case *wire.MsgReject:
			if p.cfg.Listeners.OnReject != nil {
				p.cfg.Listeners.OnReject(p, msg)
			}

		case *wire.MsgSendHeaders:
			p.flagsMtx.Lock()
			p.sendHeadersPreferred = true
			p.flagsMtx.Unlock()

			if p.cfg.Listeners.OnSendHeaders != nil {
				p.cfg.Listeners.OnSendHeaders(p, msg)
			}

		case *wire.MsgAuthch:
			p.handleAuthChMsg(msg)

		case *wire.MsgCreateStream:
			if p.cfg.Listeners.OnCreateStream != nil {
				p.cfg.Listeners.OnCreateStream(p, msg)
			}

		case *wire.MsgStreamAck:
			if p.cfg.Listeners.OnStreamAck != nil {
				p.cfg.Listeners.OnStreamAck(p, msg)
			}

		default:
			p.logger.Debugf("Received unhandled message of type %v from %v", rmsg.Command(), p)
		}
		p.stallControl <- stallControlMsg{sccHandlerDone, rmsg}

		p.logger.Debugf("Processing %v from peer ID %v DONE", rmsg.Command(), p.ID())

		// A message was received so reset the idle timer.
		idleTimer.Reset(p.settings.Legacy.PeerIdleTimeout)
	}

	// Ensure the idle timer is stopped to avoid leaking the resource.
	idleTimer.Stop()

	// Ensure connection is closed.
	p.DisconnectWithInfo("Peer appears to be stalled or misbehaving, inHandler break out")

	close(p.inQuit)
	p.logger.Debugf("Peer input handler done for %s", p)
}

// queueHandler handles the queuing of outgoing data for the peer. This runs as
// a muxer for various sources of input so we can ensure that server and peer
// handlers will not block on us sending a message.  That data is then passed on
// to outHandler to be actually written.
func (p *Peer) queueHandler() {
	pendingMsgs := list.New()
	invSendQueue := list.New()
	useTrickleQueue := p.cfg.TrickleInterval > 0

	var trickleTicker *time.Ticker

	// If the trickle interval is 0 we create an unstarted Ticker. This allows
	// selecting on it without it ever firing. If the trickle interval is
	// greater than 0 the ticker and trickle queue are used normally.
	if useTrickleQueue {
		trickleTicker = time.NewTicker(p.cfg.TrickleInterval)
		defer trickleTicker.Stop()
	} else {
		trickleTicker = &time.Ticker{C: make(chan time.Time)}
	}

	// We keep the waiting flag so that we know if we have a message queued
	// to the outHandler or not.  We could use the presence of a head of
	// the list for this but then we have rather racy concerns about whether
	// it has gotten it at cleanup time - and thus who sends on the
	// message's done channel.  To avoid such confusion we keep a different
	// flag and pendingMsgs only contains messages that we have not yet
	// passed to outHandler.
	waiting := false

	// To avoid duplication below.
	queuePacket := func(msg outMsg, list *list.List, waiting bool) bool {
		if !waiting {
			p.sendQueue <- msg
		} else {
			list.PushBack(msg)
		}
		// we are always waiting now.
		return true
	}
out:
	for {
		select {
		case msg := <-p.outputQueue:
			waiting = queuePacket(msg, pendingMsgs, waiting)

		// This channel is notified when a message has been sent across
		// the network socket.
		case <-p.sendDoneQueue:
			// No longer waiting if there are no more messages
			// in the pending messages queue.
			next := pendingMsgs.Front()
			if next == nil {
				waiting = false
				continue
			}

			// Notify the outHandler about the next item to
			// asynchronously send.
			val := pendingMsgs.Remove(next)
			p.sendQueue <- val.(outMsg)

		case iv := <-p.outputInvChan:
			// No handshake?  They'll find out soon enough.
			if !p.VersionKnown() {
				continue
			}

			// If this is a new block, then we'll blast it
			// out immediately, skipping the inv trickle
			// queue.
			if iv.Type == wire.InvTypeBlock {
				invMsg := wire.NewMsgInvSizeHint(1)
				_ = invMsg.AddInvVect(iv)
				waiting = queuePacket(outMsg{msg: invMsg},
					pendingMsgs, waiting)
				continue
			}

			// If it's a new tx and the trickle queue is enabled then enqueue the inv.
			if useTrickleQueue {
				invSendQueue.PushBack(iv)
				continue
			}

			// Otherwise send it immediately
			if p.knownInventory.Exists(iv) {
				continue
			}

			invMsg := wire.NewMsgInvSizeHint(1)
			_ = invMsg.AddInvVect(iv)
			waiting = queuePacket(outMsg{msg: invMsg}, pendingMsgs, waiting)

		case <-trickleTicker.C:
			// Don't send anything if we're disconnecting or there
			// is no queued inventory.
			// version is known if send queue has any entries.
			if atomic.LoadInt32(&p.disconnect) != 0 ||
				invSendQueue.Len() == 0 {
				continue
			}

			// Create and send as many inv messages as needed to
			// drain the inventory send queue.
			invMsg := wire.NewMsgInvSizeHint(uint(invSendQueue.Len()))
			for e := invSendQueue.Front(); e != nil; e = invSendQueue.Front() {
				iv := invSendQueue.Remove(e).(*wire.InvVect)

				// Don't send inventory that became known after
				// the initial check.
				if p.knownInventory.Exists(iv) {
					continue
				}

				_ = invMsg.AddInvVect(iv)
				if len(invMsg.InvList) >= maxInvTrickleSize {
					waiting = queuePacket(
						outMsg{msg: invMsg},
						pendingMsgs, waiting)
					invMsg = wire.NewMsgInvSizeHint(uint(invSendQueue.Len()))
				}

				// Add the inventory that is being relayed to
				// the known inventory for the peer.
				p.AddKnownInventory(iv)
			}
			if len(invMsg.InvList) > 0 {
				waiting = queuePacket(outMsg{msg: invMsg},
					pendingMsgs, waiting)
			}

		case <-p.quit:
			break out
		}
	}

	// Drain any wait channels before we go away so we don't leave something
	// waiting for us.
	for e := pendingMsgs.Front(); e != nil; e = pendingMsgs.Front() {
		val := pendingMsgs.Remove(e)

		msg := val.(outMsg)

		if msg.doneChan != nil {
			msg.doneChan <- struct{}{}
		}
	}
cleanup:
	for {
		select {
		case msg := <-p.outputQueue:
			if msg.doneChan != nil {
				msg.doneChan <- struct{}{}
			}
		case <-p.outputInvChan:
			// Just drain channel
		// sendDoneQueue is buffered so doesn't need draining.
		default:
			break cleanup
		}
	}
	close(p.queueQuit)
	p.logger.Debugf("Peer queue handler done for %s", p)
}

// shouldLogWriteError returns whether or not the passed error, which is
// expected to have come from writing to the remote peer in the outHandler,
// should be logged.
func (p *Peer) shouldLogWriteError(err error) bool {
	// No logging when the peer is being forcibly disconnected.
	if atomic.LoadInt32(&p.disconnect) != 0 {
		return false
	}

	// No logging when the remote peer has been disconnected.
	if err == io.EOF || err == io.ErrUnexpectedEOF {
		return false
	}

	if opErr, ok := err.(*net.OpError); ok && !opErr.Temporary() {
		return false
	}

	return true
}

// outHandler handles all outgoing messages for the peer.  It must be run as a
// goroutine.  It uses a buffered channel to serialize output messages while
// allowing the sender to continue running asynchronously.
func (p *Peer) outHandler() {
out:
	for {
		select {
		case msg := <-p.sendQueue:
			switch m := msg.msg.(type) {
			case *wire.MsgPing:
				// Only expects a pong message in later protocol
				// versions.  Also set up statistics.
				if p.ProtocolVersion() > wire.BIP0031Version {
					p.statsMtx.Lock()
					p.lastPingNonce = m.Nonce
					p.lastPingTime = time.Now()
					p.statsMtx.Unlock()
				}
			}

			p.stallControl <- stallControlMsg{sccSendMessage, msg.msg}

			err := p.writeMessage(msg.msg, msg.encoding)
			if err != nil {
				// Evaluate shouldLogWriteError before disconnecting: it reads
				// p.disconnect, which the disconnect below sets. An ordinary
				// remote close (broken pipe, connection reset, EOF) is not
				// worth an extra warning about the underlying error, but the
				// disconnect event itself is always logged at Info so a peer
				// whose socket died silently still shows up at the default
				// log level.
				if p.shouldLogWriteError(err) {
					p.logger.Warnf("Peer %s write error: %v", p, err)
				}

				// Disconnect before anything else, as upstream btcd does, so a
				// caller that queued a message and stopped receiving on its
				// done channel cannot wedge this handler before the peer is
				// torn down.
				p.DisconnectWithLogFunc(fmt.Sprintf("write error: %v", err), p.logger.Infof)

				if msg.doneChan != nil {
					msg.doneChan <- struct{}{}
				}

				continue
			}

			// At this point, the message was successfully sent, so
			// update the last send time, signal the sender of the
			// message that it has been sent (if requested), and
			// signal the send queue to the deliver the next queued
			// message.
			atomic.StoreInt64(&p.lastSend, time.Now().Unix())
			if msg.doneChan != nil {
				msg.doneChan <- struct{}{}
			}
			p.sendDoneQueue <- struct{}{}

		case <-p.quit:
			break out
		}
	}

	<-p.queueQuit

	// Drain any wait channels before we go away so we don't leave something
	// waiting for us. We have waited on queueQuit and thus we can be sure
	// that we will not miss anything sent on sendQueue.
cleanup:
	for {
		select {
		case msg := <-p.sendQueue:
			if msg.doneChan != nil {
				msg.doneChan <- struct{}{}
			}
			// no need to send on sendDoneQueue since queueHandler
			// has been waited on and already exited.
		default:
			break cleanup
		}
	}
	close(p.outQuit)
	p.logger.Debugf("Peer output handler done for %s", p)
}

// pingHandler periodically pings the peer.  It must be run as a goroutine.
func (p *Peer) pingHandler() {
	pingTicker := time.NewTicker(pingInterval)
	defer pingTicker.Stop()

out:
	for {
		select {
		case <-pingTicker.C:
			nonce, err := wire.RandomUint64()
			if err != nil {
				p.logger.Errorf("Not sending ping to %s: %v", p, err)
				continue
			}
			msg := wire.NewMsgPing(nonce)

			// With multistream associations, the stream policy determines
			// which stream carries pings. If the policy routes pings to a
			// different stream (e.g. DATA1 for BlockPriority) and that
			// stream is active, skip sending here - that stream's own
			// pingHandler will handle it. If the target stream is down,
			// fall through so this stream sends pings as a fallback.
			if assoc := p.AssociationRef(); assoc != nil && assoc.Policy() != "" {
				policy := PolicyForName(assoc.Policy())
				targetType := policy.StreamForMessage(msg)
				if targetType != p.StreamType() {
					stream := assoc.Stream(targetType)
					if stream != nil && stream.Peer != nil {
						continue
					}
				}
			}

			p.QueueMessage(msg, nil)

		case <-p.quit:
			break out
		}
	}
}

// QueueMessage adds the passed bitcoin message to the peer send queue.
//
// This function is safe for concurrent access.
func (p *Peer) QueueMessage(msg wire.Message, doneChan chan<- struct{}) {
	p.QueueMessageWithEncoding(msg, doneChan, wire.BaseEncoding)
}

// QueueMessageWithEncoding adds the passed bitcoin message to the peer send
// queue. This function is identical to QueueMessage, however it allows the
// caller to specify the wire encoding type that should be used when
// encoding/decoding blocks and transactions.
//
// This function is safe for concurrent access.
func (p *Peer) QueueMessageWithEncoding(msg wire.Message, doneChan chan<- struct{},
	encoding wire.MessageEncoding) {
	p.logger.Debugf("Queueing %v message for %s", msg.Command(), p)

	// Avoid risk of deadlock if goroutine already exited.  The goroutine
	// we will be sending to hangs around until it knows for a fact that
	// it is marked as disconnected and *then* it drains the channels.
	if !p.Connected() {
		if doneChan != nil {
			go func() {
				doneChan <- struct{}{}
			}()
		}

		return
	}
	p.outputQueue <- outMsg{msg: msg, encoding: encoding, doneChan: doneChan}
}

// QueueInventory adds the passed inventory to the inventory send queue which
// might not be sent right away, rather it is trickled to the peer in batches.
// Inventory that the peer is already known to have is ignored.
//
// This function is safe for concurrent access.
func (p *Peer) QueueInventory(invVect *wire.InvVect) {
	// Don't add the inventory to the send queue if the peer is already
	// known to have it.
	if p.knownInventory.Exists(invVect) {
		return
	}

	p.logger.Debugf("Queueing %v inventory for %s", invVect, p)

	// Avoid risk of deadlock if goroutine already exited.  The goroutine
	// we will be sending to hangs around until it knows for a fact that
	// it is marked as disconnected and *then* it drains the channels.
	if !p.Connected() {
		return
	}

	p.outputInvChan <- invVect
}

// RequeueInventory is QueueInventory for an inv that must be re-announced
// even though the peer is already known to have it, such as a tx rebroadcast
// after the peer rejected or dropped it. It forgets the inv from the peer's
// known inventory first, so neither QueueInventory nor the trickle drain
// filters it out.
//
// Delete and QueueInventory are not atomic. If the peer announces or sends
// the same tx in between, it is marked known again and this requeue is a
// no-op. That is correct, since the peer has the tx, so no locking is needed.
//
// This function is safe for concurrent access.
func (p *Peer) RequeueInventory(invVect *wire.InvVect) {
	p.knownInventory.Delete(invVect)
	p.QueueInventory(invVect)
}

// Connected returns whether or not the peer is currently connected.
//
// This function is safe for concurrent access.
func (p *Peer) Connected() bool {
	return atomic.LoadInt32(&p.connected) != 0 &&
		atomic.LoadInt32(&p.disconnect) == 0
}

// Disconnect disconnects the peer by closing the connection.  Calling this
// function when the peer is already disconnected or in the process of
// disconnecting will have no effect.
func (p *Peer) DisconnectWithInfo(reason string) {
	p.DisconnectWithLogFunc(reason, p.logger.Infof)
}

func (p *Peer) DisconnectWithWarning(reason string) {
	p.DisconnectWithLogFunc(reason, p.logger.Warnf)
}

// DisconnectAssociation disconnects this peer and, when it is a stream sub-peer
// of a multistream association, the association's primary as well, at warning
// level with reason.
//
// It is the one way to drop a peer for misbehaviour. Under BlockPriority a
// block body arrives on a DATA1 sub-peer, and a sub-peer is not what the sync
// manager knows: it is never in netsync's peerStates and never owns a block in
// the download ledger, both of which are kept under the primary. Disconnecting
// only the sub-peer therefore left the primary as sync peer with every block it
// owed still owed, and nothing re-opens a lost DATA1 (openRequiredStreams runs
// once, from OnProtoconf). Disconnecting the primary is what drives the peer
// server's association teardown and netsync's handleDonePeerMsg, which
// releases the ledger and rotates the sync peer.
//
// The primary goes first so its done message is what the peer server acts on;
// this peer's own disconnect then finds the association already being torn
// down. DisconnectWithLogFunc is idempotent, so the overlap with the server's
// tearDownAssociationStreams costs a debug line. A peer with no association,
// or that is itself the primary, is simply disconnected.
func (p *Peer) DisconnectAssociation(reason string) {
	if assoc := p.AssociationRef(); assoc != nil {
		if primary := assoc.PrimaryPeer(); primary != nil && primary != p {
			primary.DisconnectWithWarning(reason + " (received on its stream " + strconv.Itoa(int(p.StreamType())) + ")")
		}
	}

	p.DisconnectWithWarning(reason)
}

func (p *Peer) DisconnectWithLogFunc(reason string, logFunc func(format string, args ...interface{})) {
	// // Get stack trace
	// buf := make([]byte, 4096)
	// n := runtime.Stack(buf, false)
	// stackTrace := string(buf[:n])
	// p.logger.Debugf("Disconnecting (%s) reason: %s\nStack trace:\n%s", p, reason, stackTrace)
	// Only the call that actually disconnects the peer runs the teardown and logs
	// at the caller's requested level. Later calls - one per message still queued
	// on a dead connection, for example - lost the race, but their reason (e.g. a
	// ban or protocol-violation reason) is still worth keeping, so log it at
	// Debug rather than dropping it silently.
	//
	// A peer is commonly torn down from two directions at once - something decides
	// to drop it, and its own read loop then hits the closed socket - and logging
	// both reports one disconnect twice. That matters beyond tidiness: this line is
	// the anchor the disconnect-rate measurements count, so a double entry inflates
	// the very number those measurements exist to drive down.
	//
	// It also means a deliberate quiet teardown stays quiet. A feeler probe hangs
	// up on purpose and logs at debug; without this guard its peer's read loop
	// would still log the same disconnect at warn, and a probe working exactly as
	// intended would look like a lost peer.
	if atomic.AddInt32(&p.disconnect, 1) != 1 {
		p.logger.Debugf("Disconnecting (%s) reason: %s (already disconnecting)", p, reason)
		return
	}

	logFunc("Disconnecting (%s) reason: %s", p, reason)

	if atomic.LoadInt32(&p.connected) != 0 {
		p.conn.Close()
	}

	close(p.quit)
}

// readRemoteVersionMsg waits for the next message to arrive from the remote
// peer.  If the next message is not a version message or the version is not
// acceptable then return an error.
func (p *Peer) readRemoteVersionMsg() error {
	// Read their version message.
	remoteMsg, _, err := p.readMessage(wire.LatestEncoding)
	if err != nil {
		return err
	}

	// Notify and disconnect clients if the first message is not a version
	// message.
	msg, ok := remoteMsg.(*wire.MsgVersion)
	if !ok {
		reason := "a version message must precede all others"
		rejectMsg := wire.NewMsgReject(remoteMsg.Command(), wire.RejectMalformed,
			reason)
		_ = p.writeMessage(rejectMsg, wire.LatestEncoding)

		return errors.NewProcessingError(reason)
	}

	return p.handleVersionMsg(msg)
}

// localVersionMsg creates a version message that can be used to send to the
// remote peer.
func (p *Peer) localVersionMsg() (*wire.MsgVersion, error) {
	var blockNum int32

	if p.cfg.NewestBlock != nil {
		var err error

		_, blockNum, err = p.cfg.NewestBlock()
		if err != nil {
			return nil, err
		}
	}

	theirNA := p.na

	// If we are behind a proxy and the connection comes from the proxy then
	// we return an unroutable address as their address. This is to prevent
	// leaking the tor proxy address.
	if p.cfg.Proxy != "" {
		proxyaddress, _, err := net.SplitHostPort(p.cfg.Proxy)
		// invalid proxy means poorly configured, be on the safe side.
		if err != nil || p.na.IP.String() == proxyaddress {
			theirNA = wire.NewNetAddressIPPort(net.IP([]byte{0, 0, 0, 0}), 0,
				theirNA.Services)
		}
	}

	// Generate a unique nonce for this peer so self connections can be
	// detected.  This is accomplished by adding it to a size-limited map of
	// recently seen nonces.

	var nonce uint64
	{
		var b [8]byte
		if _, err := rand.Read(b[:]); err != nil {
			return nil, err
		}

		nonce = binary.LittleEndian.Uint64(b[:])
	}

	sentNonces.Add(nonce)

	// Create a wire.NetAddress to use as "addrme" in the
	// version message.
	//
	// If AddrMe was included in the peerConfig then use that as
	// it has already been setup with the configured External IP.
	//
	// Otherwise just set it up with the supported services.
	var ourNA *wire.NetAddress

	if p.cfg.AddrMe != nil {
		ourNA = p.cfg.AddrMe
	} else {
		ourNA = &wire.NetAddress{
			Services:  p.cfg.Services,
			Timestamp: time.Now(),
		}
	}

	// Version message.
	msg := wire.NewMsgVersion(ourNA, theirNA, nonce, blockNum)
	_ = msg.AddUserAgent(p.cfg.UserAgentName, p.cfg.UserAgentVersion,
		p.cfg.UserAgentComments...)

	// Advertise local services.
	msg.Services = p.cfg.Services

	protocolVersionInt32, err := safeconversion.Uint32ToInt32(p.cfg.ProtocolVersion)
	if err != nil {
		return nil, err
	}

	// Advertise our max supported protocol version.
	msg.ProtocolVersion = protocolVersionInt32

	// Advertise if inv messages for transactions are desired.
	msg.DisableRelayTx = p.cfg.DisableRelayTx

	// Include AssociationID when multistreams is enabled.
	if p.cfg.AllowBlockPriority {
		assocID := p.AssociationID()
		if len(assocID) > 0 {
			msg.AssociationID = assocID
		}
	}

	return msg, nil
}

// writeLocalVersionMsg writes our version message to the remote peer.
func (p *Peer) writeLocalVersionMsg() error {
	localVerMsg, err := p.localVersionMsg()
	if err != nil {
		return err
	}

	return p.writeMessage(localVerMsg, wire.LatestEncoding)
}

// negotiateInboundProtocol waits to receive a version message from the peer
// then sends our version message. If the first message is a CREATESTREAM
// instead of VERSION, this is a new stream connection joining an existing
// association - the callback is invoked and protocol negotiation is skipped.
func (p *Peer) negotiateInboundProtocol() error {
	// Read the first message - could be VERSION or CREATESTREAM.
	remoteMsg, _, err := p.readMessage(wire.LatestEncoding)
	if err != nil {
		return err
	}

	switch msg := remoteMsg.(type) {
	case *wire.MsgCreateStream:
		// This is a stream connection. Invoke the callback and skip
		// version negotiation entirely.
		if p.cfg.Listeners.OnCreateStream != nil {
			p.cfg.Listeners.OnCreateStream(p, msg)
		}
		return nil

	case *wire.MsgVersion:
		// Normal version handshake - process the version message inline
		// (same logic as readRemoteVersionMsg but we already have the message).
		if err := p.handleVersionMsg(msg); err != nil {
			return err
		}
		return p.writeLocalVersionMsg()

	default:
		reason := "a version message must precede all others"
		rejectMsg := wire.NewMsgReject(remoteMsg.Command(), wire.RejectMalformed, reason)
		_ = p.writeMessage(rejectMsg, wire.LatestEncoding)
		return errors.NewProcessingError(reason)
	}
}

// handleVersionMsg processes a received version message. This is extracted from
// readRemoteVersionMsg so it can be used by negotiateInboundProtocol when we
// already have the message read.
func (p *Peer) handleVersionMsg(msg *wire.MsgVersion) error {
	// Detect self connections.
	if !p.cfg.TstAllowSelfConnection && sentNonces.Exists(msg.Nonce) {
		return errors.NewProcessingError("disconnecting peer connected to self")
	}

	// Negotiate the protocol version and set the services.
	p.flagsMtx.Lock()
	p.advertisedProtoVer = uint32(msg.ProtocolVersion)
	p.protocolVersion = minUint32(p.protocolVersion, p.advertisedProtoVer)
	p.versionKnown = true
	p.services = msg.Services
	p.flagsMtx.Unlock()
	p.logger.Debugf("Negotiated protocol version %d for peer %s",
		p.protocolVersion, p)

	// Update stats.
	p.statsMtx.Lock()
	p.lastBlock = msg.LastBlock
	p.startingHeight = msg.LastBlock
	p.timeOffset = msg.Timestamp.Unix() - time.Now().Unix()
	p.statsMtx.Unlock()

	// Set peer ID, user agent, and association ID.
	p.flagsMtx.Lock()
	p.id = atomic.AddInt32(&nodeCount, 1)
	p.userAgent = msg.UserAgent
	if len(msg.AssociationID) > 0 {
		p.associationID = msg.AssociationID
	}
	p.flagsMtx.Unlock()

	// Invoke the callback if specified.
	if p.cfg.Listeners.OnVersion != nil {
		rejectMsg := p.cfg.Listeners.OnVersion(p, msg)
		if rejectMsg != nil {
			_ = p.writeMessage(rejectMsg, wire.LatestEncoding)
			return errors.NewProcessingError(rejectMsg.Reason)
		}
	}

	// Check minimum protocol version.
	if uint32(msg.ProtocolVersion) < MinAcceptableProtocolVersion {
		reason := fmt.Sprintf("protocol version must be %d or greater",
			MinAcceptableProtocolVersion)
		rejectMsg := wire.NewMsgReject(msg.Command(), wire.RejectObsolete, reason)
		_ = p.writeMessage(rejectMsg, wire.LatestEncoding)
		return errors.NewProcessingError(reason)
	}

	return nil
}

// negotiateOutboundProtocol performs the outbound side of the Bitcoin version
// handshake: send VERSION, wait for the remote VERSION, then send VERACK.
//
// The order matters. Per the Bitcoin wire protocol, VERACK is a reply to a
// received VERSION. Sending VERACK before the remote VERSION arrives is a
// protocol violation that standard BSV nodes (and bitcoind) reject by closing
// the connection, which surfaces as a "broken pipe" write error on our side.
func (p *Peer) negotiateOutboundProtocol() error {
	if err := p.writeLocalVersionMsg(); err != nil {
		return err
	}

	if err := p.readRemoteVersionMsg(); err != nil {
		return err
	}

	return p.sendVerack()
}

// start begins processing input and output messages.
func (p *Peer) start() error {
	p.logger.Debugf("Starting peer %s", p)

	// Stream peers have already completed their protocol exchange
	// (CREATESTREAM/STREAMACK) before AssociateConnection was called,
	// so skip version negotiation and go straight to message handling.
	if p.IsStreamPeer() {
		p.flagsMtx.Lock()
		p.versionKnown = true
		p.flagsMtx.Unlock()

		go p.stallHandler()
		go p.inHandler()
		go p.queueHandler()
		go p.outHandler()
		go p.pingHandler()
		return nil
	}

	negotiateErr := make(chan error, 1)

	go func() {
		if p.inbound {
			negotiateErr <- p.negotiateInboundProtocol()
		} else {
			negotiateErr <- p.negotiateOutboundProtocol()
		}
	}()

	// Negotiate the protocol within the specified NegotiateTimeout.
	select {
	case err := <-negotiateErr:
		if err != nil {
			reason := fmt.Sprintf("Unable to negotiate protocol: %v", err)
			p.DisconnectWithWarning(reason)

			return err
		}
	case <-time.After(NegotiateTimeout):
		reason := "protocol negotiation timeout"
		p.DisconnectWithWarning(reason)

		return errors.NewProcessingError(reason)
	}

	// If the peer became a stream peer during negotiation (inbound
	// CREATESTREAM), skip VERACK/PROTOCONF and go straight to message
	// handling - stream peers don't do a version handshake.
	if p.IsStreamPeer() {
		p.flagsMtx.Lock()
		p.versionKnown = true
		p.flagsMtx.Unlock()

		go p.stallHandler()
		go p.inHandler()
		go p.queueHandler()
		go p.outHandler()
		go p.pingHandler()
		return nil
	}

	p.logger.Debugf("Connected to %s", p.Addr())

	// The protocol has been negotiated successfully so start processing input
	// and output messages.
	go p.stallHandler()
	go p.inHandler()
	go p.queueHandler()
	go p.outHandler()
	go p.pingHandler()

	if err := p.sendVerack(); err != nil {
		return err
	}

	go func() {
		time.Sleep(10 * time.Millisecond)
		p.QueueMessage(wire.NewMsgProtoconf(0, p.cfg.AllowBlockPriority), nil)
	}()

	return nil
}

func (p *Peer) sendVerack() error {
	p.verAckMtx.Lock()
	defer p.verAckMtx.Unlock()

	if !p.verAckSent {
		verackMsg := wire.NewMsgVerAck()
		if err := p.writeMessage(verackMsg, wire.BaseEncoding); err != nil {
			return errors.NewProcessingError("failed to send verack message", err)
		}

		p.verAckSent = true
	}

	return nil
}

// activityConn wraps a net.Conn to record byte-level read progress. Each
// successful Read advances the peer's byte-granular readBytes counter and
// refreshes lastRecv, so progress/liveness checks reflect a large message
// (e.g. a multi-GB block) that is actively streaming in but has not yet
// completed — not just whole-message receipts. Only Read is overridden; all
// other net.Conn methods delegate to the embedded conn.
type activityConn struct {
	net.Conn
	peer *Peer
}

func (c *activityConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if n > 0 {
		atomic.AddUint64(&c.peer.readBytes, uint64(n))
		atomic.StoreInt64(&c.peer.lastRecv, time.Now().Unix())
	}

	return n, err
}

// AssociateConnection associates the given conn to the peer.   Calling this
// function when the peer is already connected will have no effect.
func (p *Peer) AssociateConnection(conn net.Conn) {
	// Already connected?
	if !atomic.CompareAndSwapInt32(&p.connected, 0, 1) {
		return
	}

	// Wrap the connection so reads advance the byte-granular progress counters
	// even while a single large message (a fat block) is still streaming in.
	p.conn = &activityConn{Conn: conn, peer: p}
	p.timeConnected = time.Now()

	if p.inbound {
		p.addr = p.conn.RemoteAddr().String()

		// Set up a NetAddress for the peer to be used with AddrManager.  We
		// only do this inbound because outbound set this up at connection time
		// and no point recomputing.
		na, err := newNetAddress(p.conn.RemoteAddr(), p.services)
		if err != nil {
			reason := fmt.Sprintf("Cannot create remote net address: %v", err)
			p.DisconnectWithWarning(reason)

			return
		}

		p.na = na
	}

	go func() {
		if err := p.start(); err != nil {
			reason := fmt.Sprintf("Cannot start peer: %v", err)
			p.DisconnectWithWarning(reason)
		}
	}()
}

// WaitForDisconnect waits until the peer has completely disconnected and all
// resources are cleaned up.  This will happen if either the local or remote
// side has been disconnected or the peer is forcibly disconnected via
// Disconnect.
func (p *Peer) WaitForDisconnect() {
	<-p.quit
}

// newPeerBase returns a new base bitcoin peer based on the inbound flag.  This
// is used by the NewInboundPeer and NewOutboundPeer functions to perform base
// setup needed by both types of peers.
func newPeerBase(logger ulogger.Logger, tSettings *settings.Settings, origCfg *Config, inbound bool) *Peer {
	// Default to the max supported protocol version if not specified by the
	// caller.
	cfg := *origCfg // Copy to avoid mutating caller.
	if cfg.ProtocolVersion == 0 {
		cfg.ProtocolVersion = MaxProtocolVersion
	}

	// Set the chain parameters to testnet if the caller did not specify any.
	if cfg.ChainParams == nil {
		cfg.ChainParams = &chaincfg.TestNetParams
	}

	// Set the trickle interval if a non-positive value is specified.
	if cfg.TrickleInterval <= 0 {
		cfg.TrickleInterval = DefaultTrickleInterval
	}

	cfg.AllowBlockPriority = tSettings.Legacy.AllowBlockPriority

	p := Peer{
		inbound:         inbound,
		wireEncoding:    wire.BaseEncoding,
		knownInventory:  newMruInventoryMap(maxKnownInventory),
		stallControl:    make(chan stallControlMsg, 1), // nonblocking sync
		outputQueue:     make(chan outMsg, outputBufferSize),
		sendQueue:       make(chan outMsg, 1),   // nonblocking sync
		sendDoneQueue:   make(chan struct{}, 1), // nonblocking sync
		outputInvChan:   make(chan *wire.InvVect, outputBufferSize),
		inQuit:          make(chan struct{}),
		queueQuit:       make(chan struct{}),
		outQuit:         make(chan struct{}),
		quit:            make(chan struct{}),
		cfg:             cfg, // Copy so caller can't mutate.
		services:        cfg.Services,
		protocolVersion: cfg.ProtocolVersion,
		syncPeer:        false,
		logger:          logger,
		settings:        newPeerSettings(tSettings),
	}

	return &p
}

// NewInboundPeer returns a new inbound bitcoin peer. Use Start to begin
// processing incoming and outgoing messages.
func NewInboundPeer(logger ulogger.Logger, tSettings *settings.Settings, cfg *Config) *Peer {
	return newPeerBase(logger, tSettings, cfg, true)
}

// NewOutboundPeer returns a new outbound bitcoin peer.
func NewOutboundPeer(logger ulogger.Logger, tSettings *settings.Settings, cfg *Config, addr string) (*Peer, error) {
	p := newPeerBase(logger, tSettings, cfg, false)
	p.addr = addr

	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}

	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil {
		return nil, err
	}

	portUint16, err := safeconversion.Uint64ToUint16(port)
	if err != nil {
		return nil, err
	}

	if cfg.HostToNetAddress != nil {
		na, err := cfg.HostToNetAddress(host, portUint16, 0)
		if err != nil {
			return nil, err
		}

		p.na = na
	} else {
		p.na = wire.NewNetAddressIPPort(net.ParseIP(host), portUint16, 0)
	}

	// Generate association ID for outbound peers when multistreams is enabled.
	if cfg.AllowBlockPriority {
		assocID, err := GenerateAssociationID()
		if err != nil {
			return nil, fmt.Errorf("failed to generate association ID: %w", err)
		}
		p.associationID = assocID
	}

	return p, nil
}
