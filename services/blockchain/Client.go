// Package blockchain provides Bitcoin blockchain management functionality for Teranode.
//
// The service handles block validation, storage, retrieval, and state management
// with FSM coordination. It operates as both gRPC server and client for
// distributed blockchain operations across Teranode instances.
package blockchain

import (
	"context"
	"io"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/storetypes"
	"github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// clientSubscriber represents a subscriber to blockchain notifications.
type clientSubscriber struct {
	source string                            // Source identifier of the subscriber
	ch     chan *blockchain_api.Notification // Channel for receiving notifications
	id     string                            // Unique identifier for the subscriber
}

// Client represents a blockchain service client.
//
// Client provides a gRPC-based interface for communicating with the blockchain service,
// enabling remote operations and managing connection lifecycle with subscription support.
type Client struct {
	client                blockchain_api.BlockchainAPIClient // gRPC client for blockchain service
	logger                ulogger.Logger                     // Logger instance
	settings              *settings.Settings                 // Configuration settings
	running               *atomic.Bool                       // Flag indicating if client is running
	conn                  *grpc.ClientConn                   // gRPC connection
	fmsState              atomic.Pointer[FSMStateType]       // Current FSM state
	subscribers           []clientSubscriber                 // List of subscribers
	subscribersMu         sync.Mutex                         // Mutex for subscribers list
	lastBlockNotification *blockchain_api.Notification       // Last block notification received
	lastHeartbeat         atomic.Int64                       // Unix nano timestamp of last heartbeat
	subscriptionReady     chan struct{}                      // Closed when first subscription + FSM state fetch completes
	subscriptionReadyOnce sync.Once                          // Ensures subscriptionReady is closed exactly once
	subscriptionCancel    context.CancelFunc                 // Cancels the subscription context; driven by Close()
	connCloseOnce         sync.Once                          // Ensures conn is closed exactly once (sync Close + ctx goroutine)
	connCloseErr          error                              // Result of the single conn.Close()
}

// BestBlockHeader represents the best block header in the blockchain.
type BestBlockHeader struct {
	Header *model.BlockHeader // Block header
	Height uint32             // Block height
}

// Notification is an alias for blockchain_api.Notification
type Notification = blockchain_api.Notification

// NotificationMetadata is an alias for blockchain_api.NotificationMetadata
type NotificationMetadata = blockchain_api.NotificationMetadata

// FSMStateType is an alias for blockchain_api.FSMStateType
type FSMStateType = blockchain_api.FSMStateType

// FSMEventType is an alias for blockchain_api.FSMEventType
type FSMEventType = blockchain_api.FSMEventType

// notificationSendTimeout bounds how long a fan-out goroutine will wait for
// a subscriber's channel to accept a block notification. See the two
// SafeSend call sites in this file for the rationale.
const notificationSendTimeout = 30 * time.Second

const (
	FSMStateIDLE           = blockchain_api.FSMStateType_IDLE
	FSMStateRUNNING        = blockchain_api.FSMStateType_RUNNING
	FSMStateCATCHINGBLOCKS = blockchain_api.FSMStateType_CATCHINGBLOCKS

	FSMEventIDLE          = blockchain_api.FSMEventType_STOP
	FSMEventRUN           = blockchain_api.FSMEventType_RUN
	FSMEventCATCHUPBLOCKS = blockchain_api.FSMEventType_CATCHUPBLOCKS
)

// NewClient creates a new blockchain client with default address settings.
func NewClient(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, source string) (ClientI, error) {
	logger = logger.New("blkcC")

	blockchainGrpcAddress := tSettings.BlockChain.GRPCAddress
	if blockchainGrpcAddress == "" {
		return nil, errors.NewConfigurationError("no blockchain_grpcAddress setting found")
	}

	return NewClientWithAddress(ctx, logger, tSettings, blockchainGrpcAddress, source)
}

// NewClientWithAddress creates a new blockchain client with a specified address.
func NewClientWithAddress(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, address string, source string) (ClientI, error) {
	initPrometheusMetrics()
	var err error

	var baConn *grpc.ClientConn

	var baClient blockchain_api.BlockchainAPIClient

	// retry a few times to connect to the blockchain service
	maxRetries := tSettings.BlockChain.MaxRetries
	retrySleep := tSettings.BlockChain.RetrySleep

	retries := 0

	for {
		baConn, err = util.GetGRPCClient(ctx, address, &util.ConnectionOptions{
			MaxRetries:   tSettings.GRPCMaxRetries,
			RetryBackoff: tSettings.GRPCRetryBackoff,
			CallerName:   "blockchain",
			APIKey:       tSettings.GRPCAdminAPIKey,
		}, tSettings)
		if err != nil {
			return nil, errors.NewServiceError("failed to init blockchain service connection for '%s'", source, err)
		}

		baClient = blockchain_api.NewBlockchainAPIClient(baConn)

		_, err = baClient.HealthGRPC(ctx, &emptypb.Empty{})
		if err != nil {
			// Close this iteration's conn before it is overwritten on the next
			// loop or before returning, so failed health checks don't leak conns.
			_ = baConn.Close()

			if retries < maxRetries {
				retries++
				backoff := time.Duration(retries*retrySleep) * time.Millisecond
				logger.Debugf("[Blockchain] failed to connect to blockchain service for '%s', retrying %d in %s: %v", source, retries, backoff, err)

				// A caller with a deadline gets its answer by that deadline, whatever the backoff.
				select {
				case <-ctx.Done():
					return nil, errors.NewServiceError("[Blockchain] gave up connecting to blockchain service for '%s' after %d attempts", source, retries, errors.Join(err, ctx.Err()))
				case <-time.After(backoff):
				}

				continue
			}

			logger.Errorf("[Blockchain] failed to connect to blockchain service for '%s', retried %d times: %v", source, maxRetries, err)

			return nil, err
		}

		break
	}

	// HealthGRPC is public, so it cannot tell a wrong key from a right one.
	if err = checkAdminAPIKeyAccepted(ctx, baClient); err != nil {
		_ = baConn.Close()

		return nil, errors.NewConfigurationError("blockchain service at '%s' rejected grpc_admin_api_key for '%s'", address, source, err)
	}

	running := atomic.Bool{}
	running.Store(true)

	// subscriptionCtx is the lifecycle context for all the long-running
	// subscription goroutines. It is cancelled either when the caller's ctx is
	// cancelled or by Close(), so a synchronous Close() makes shutdown terminal
	// for the subscription loops (they stop retrying against a closed conn) and
	// lets the ctx-done goroutine close the notification channel.
	subscriptionCtx, subscriptionCancel := context.WithCancel(ctx)

	c := &Client{
		client:             blockchain_api.NewBlockchainAPIClient(baConn),
		logger:             logger,
		settings:           tSettings,
		running:            &running,
		conn:               baConn,
		subscribers:        make([]clientSubscriber, 0),
		subscriptionReady:  make(chan struct{}),
		subscriptionCancel: subscriptionCancel,
	}

	// start a subscription to the blockchain service
	subscriptionCh, err := c.SubscribeToServer(subscriptionCtx, source)
	if err != nil {
		// The client owns baConn; close it so a subscribe failure doesn't leak
		// it. Funnel through closeConn (not baConn.Close) because SubscribeToServer
		// has already started the ctx-cancel goroutine that also closes the conn.
		subscriptionCancel()
		_ = c.closeConn()

		return nil, err
	}

	// start a go routine to listen for notifications
	go func() {
		for {
			select {
			case <-subscriptionCtx.Done():
				return
			case notification, ok := <-subscriptionCh:
				if !ok {
					// Channel closed, exit the listener
					return
				}
				if notification == nil {
					continue
				}

				// c.logger.Debugf("[Blockchain] Received notification for %s: %s", source, notification.Stringify())

				switch notification.Type {
				case model.NotificationType_PING:
					// Heartbeat already updated in SubscribeToServer before sending to channel
					c.logger.Debugf("[Blockchain] Received heartbeat for %s", source)
				case model.NotificationType_FSMState:
					c.logger.Debugf("[Blockchain] Received FSM state notification for %s: %s", source, notification.GetMetadata().String())
					// update the local FSM state variable
					metadata := notification.Metadata.Metadata
					newState := FSMStateType(blockchain_api.FSMStateType_value[metadata["destination"]])
					c.fmsState.Store(&newState)
					c.logger.Debugf("[Blockchain] Updated FSM state in c.fsmState: %s ", c.fmsState.Load())
				default:
					// send the notification to all subscribers
					c.subscribersMu.Lock()
					// Store the last block notification for new subscribers
					if notification.Type == model.NotificationType_Block {
						c.lastBlockNotification = notification
					}

					for _, s := range c.subscribers {
						go func(ch chan *blockchain_api.Notification, notification *blockchain_api.Notification, subscriberSource string) {
							// Bounded timeout so a slow / unresponsive subscriber
							// cannot park this fan-out goroutine indefinitely.
							// Each notification spawns one goroutine per subscriber;
							// without a timeout, a subscriber whose channel never
							// drains accumulates one parked goroutine per
							// notification for the lifetime of the process.
							// 30s is long relative to block cadence (~10 min) but
							// short relative to "forever" — slow subscribers lose
							// the notification, which is preferable to a leak.
							//
							// SafeSend returns false on timeout. We surface that
							// at Warn so a wedged subscriber is visible in logs
							// during diagnosis without flooding the log on every
							// notification (notifications are infrequent).
							if !util.SafeSend(ch, notification, notificationSendTimeout) {
								c.logger.Warnf("[Blockchain] dropping notification for subscriber %s: channel full for %s", subscriberSource, notificationSendTimeout)
							}
						}(s.ch, notification, s.source)
					}
					c.subscribersMu.Unlock()
				}
			}
		}
	}()

	return c, nil
}

// closeConn closes the owned gRPC connection exactly once, regardless of how
// many times it is called and from which path (synchronous Close or the
// SubscribeToServer ctx-cancel goroutine). It returns the single close result.
func (c *Client) closeConn() error {
	c.connCloseOnce.Do(func() {
		if c.conn != nil {
			c.connCloseErr = c.conn.Close()
		}
	})

	return c.connCloseErr
}

// Close synchronously and terminally shuts down the client. It marks the client
// stopped and cancels the subscription context so SubscribeToServer's retry
// loops exit (instead of retrying against a closed connection) and the ctx-done
// goroutine closes the notification channel, then releases the gRPC connection.
// Idempotent: running/cancel are safe to repeat and the conn is closed exactly
// once via closeConn (which the ctx-done goroutine may also reach).
func (c *Client) Close() error {
	if c.running != nil {
		c.running.Store(false)
	}

	if c.subscriptionCancel != nil {
		c.subscriptionCancel()
	}

	return c.closeConn()
}

// Health checks the health status of the blockchain client.
func (c *Client) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	if checkLiveness {
		// Add liveness checks here. Don't include dependency checks.
		// If the service is stuck return http.StatusServiceUnavailable
		// to indicate a restart is needed
		return http.StatusOK, "OK", nil
	}

	// Check subscription readiness — prevents serving stale state before
	// the first subscription + FSM state fetch completes.
	if c.subscriptionReady != nil {
		select {
		case <-c.subscriptionReady:
			// ready
		default:
			return http.StatusServiceUnavailable, "subscription not yet established", nil
		}
	}

	resp, err := c.client.HealthGRPC(ctx, &emptypb.Empty{})
	if err != nil {
		return http.StatusFailedDependency, err.Error(), errors.UnwrapGRPC(err)
	}
	if !resp.GetOk() {
		return http.StatusFailedDependency, resp.GetDetails(), nil
	}

	if err = checkAdminAPIKeyAccepted(ctx, c.client); err != nil {
		return http.StatusFailedDependency, "blockchain rejected grpc_admin_api_key", err
	}

	return http.StatusOK, resp.GetDetails(), nil
}

// checkAdminAPIKeyAccepted makes one cheap protected call and fails only on
// Unauthenticated, so an uninitialised FSM or an older server without the
// auth interceptor is not treated as a key mismatch.
func checkAdminAPIKeyAccepted(ctx context.Context, client blockchain_api.BlockchainAPIClient) error {
	if _, err := client.GetFSMCurrentState(ctx, &emptypb.Empty{}); status.Code(err) == codes.Unauthenticated {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// AddBlock sends a request to add a new block to the blockchain.
func (c *Client) AddBlock(ctx context.Context, block *model.Block, peerID string, opts ...options.StoreBlockOption) error {
	storeBlockOptions := options.ProcessStoreBlockOptions(opts...)

	external := peerID != ""
	req := &blockchain_api.AddBlockRequest{
		Header:            block.Header.Bytes(),
		CoinbaseTx:        block.CoinbaseTx.Bytes(),
		SubtreeHashes:     make([][]byte, 0, len(block.Subtrees)),
		TransactionCount:  block.TransactionCount,
		SizeInBytes:       block.SizeInBytes,
		External:          external,
		PeerId:            peerID,
		OptionMinedSet:    storeBlockOptions.MinedSet,
		OptionSubtreesSet: storeBlockOptions.SubtreesSet,
		OptionInvalid:     storeBlockOptions.Invalid,
		OptionID:          storeBlockOptions.ID,
		CoinbaseBump:      block.CoinbaseBUMP,
	}

	for _, subtreeHash := range block.Subtrees {
		req.SubtreeHashes = append(req.SubtreeHashes, subtreeHash[:])
	}

	if _, err := c.client.AddBlock(ctx, req); err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// GetBlock retrieves a block by its hash.
func (c *Client) GetBlock(ctx context.Context, blockHash *chainhash.Hash) (*model.Block, error) {
	resp, err := c.client.GetBlock(ctx, &blockchain_api.GetBlockRequest{
		Hash: blockHash[:],
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	header, err := model.NewBlockHeaderFromBytes(resp.Header)
	if err != nil {
		return nil, errors.NewProcessingError("[Blockchain:GetBlock][%s] error parsing block header from bytes", blockHash.String(), err)
	}

	var coinbaseTx *bt.Tx

	if len(resp.CoinbaseTx) > 0 {
		coinbaseTx, err = bt.NewTxFromBytes(resp.CoinbaseTx)
		if err != nil {
			return nil, errors.NewProcessingError("[Blockchain:GetBlock][%s] error parsing coinbase tx from bytes", blockHash.String(), err)
		}
	} else {
		c.logger.Warnf("[Blockchain:GetBlock][%s] coinbase tx is empty for block", blockHash.String())
	}

	subtreeHashes := make([]*chainhash.Hash, 0, len(resp.SubtreeHashes))

	for _, subtreeHash := range resp.SubtreeHashes {
		hash, err := chainhash.NewHash(subtreeHash)
		if err != nil {
			return nil, errors.NewProcessingError("[Blockchain:GetBlock][%s] error parsing subtree hash from bytes", blockHash.String(), err)
		}

		subtreeHashes = append(subtreeHashes, hash)
	}

	block, err := model.NewBlock(header, coinbaseTx, subtreeHashes, resp.TransactionCount, resp.SizeInBytes, resp.Height, resp.Id)
	if err != nil {
		return nil, err
	}

	block.CoinbaseBUMP = resp.CoinbaseBump

	return block, nil
}

// GetBlocks retrieves multiple blocks starting from a specific hash.
func (c *Client) GetBlocks(ctx context.Context, blockHash *chainhash.Hash, numberOfBlocks uint32) ([]*model.Block, error) {
	resp, err := c.client.GetBlocks(ctx, &blockchain_api.GetBlocksRequest{
		Hash:  blockHash[:],
		Count: numberOfBlocks,
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	blocks := make([]*model.Block, 0, len(resp.Blocks))

	for _, blockBytes := range resp.Blocks {
		block, err := model.NewBlockFromBytes(blockBytes)
		if err != nil {
			return nil, err
		}

		blocks = append(blocks, block)
	}

	return blocks, nil
}

// GetBlockByHeight retrieves a block at a specific height.
func (c *Client) GetBlockByHeight(ctx context.Context, height uint32) (*model.Block, error) {
	resp, err := c.client.GetBlockByHeight(ctx, &blockchain_api.GetBlockByHeightRequest{
		Height: height,
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return c.blockFromResponse(resp)
}

// GetBlockByID retrieves a block by its ID.
func (c *Client) GetBlockByID(ctx context.Context, id uint64) (*model.Block, error) {
	resp, err := c.client.GetBlockByID(ctx, &blockchain_api.GetBlockByIDRequest{
		Id: id,
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return c.blockFromResponse(resp)
}

// GetNextBlockID retrieves the next available block ID.
func (c *Client) GetNextBlockID(ctx context.Context) (uint64, error) {
	resp, err := c.client.GetNextBlockID(ctx, &emptypb.Empty{})
	if err != nil {
		return 0, errors.UnwrapGRPC(err)
	}

	return resp.NextBlockId, nil
}

// AssignBlockID returns a stable block ID for the given block hash (idempotent per hash).
func (c *Client) AssignBlockID(ctx context.Context, blockHash *chainhash.Hash) (uint64, error) {
	resp, err := c.client.AssignBlockID(ctx, &blockchain_api.AssignBlockIDRequest{BlockHash: blockHash[:]})
	if err != nil {
		return 0, errors.UnwrapGRPC(err)
	}
	return resp.BlockId, nil
}

// laneRefusedReleaseTimeout bounds the release of a lease OpenLaneLease refused, as the allocator
// bounds the release of a grant it refused.
const laneRefusedReleaseTimeout = 5 * time.Second

// OpenLaneLease asks the blockchain service for a lease on a free lane, with its first grant. It
// sends this process's blockchain_laneLeaseStopAfter and checks it against the close time the
// service sends back (checkLaneLeaseTimings). A lease it refuses is released, with nothing taken
// and no handover, on a context of its own bounded by laneRefusedReleaseTimeout, so a caller that
// gave up meanwhile does not cancel it. The release is best effort: if it fails, the lane stays held
// until the service closes the lease as lapsed.
func (c *Client) OpenLaneLease(ctx context.Context, holder string) (lane.LeaseID, lane.Grant, error) {
	stop := c.settings.BlockChain.LaneLeaseStopAfter

	resp, err := c.client.OpenLaneLease(ctx, &blockchain_api.OpenLaneLeaseRequest{Holder: holder, StopAfterNanos: int64(stop)})
	if err != nil {
		return lane.LeaseID{}, lane.Grant{}, errors.UnwrapGRPC(err)
	}

	id, l, err := leaseFromRequest(resp.GetLeaseId(), resp.GetLane())
	if err != nil {
		return lane.LeaseID{}, lane.Grant{}, errors.NewServiceError("blockchain service returned a bad lane lease", err)
	}

	initPrometheusMetrics()

	if err = checkLaneLeaseTimings(c.logger, c.settings.UtxoStore.LaneMigration, "holder", holder, stop, time.Duration(resp.GetCloseAfterNanos())); err != nil {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), laneRefusedReleaseTimeout)
		_, releaseErr := c.ReleaseLaneLease(releaseCtx, lane.Release{Lease: id, Lane: l})
		cancel()

		if releaseErr != nil {
			c.logger.Warnf("[lane] could not release the lease on lane %d that %s refused: %v", l, holder, releaseErr)
		}

		return lane.LeaseID{}, lane.Grant{}, err
	}

	return id, lane.Grant{Lane: l, First: resp.GetFirst(), Last: resp.GetLast()}, nil
}

// RenewLaneLease renews a lane lease and, if asked, takes the next grant.
func (c *Client) RenewLaneLease(ctx context.Context, r lane.Renewal) (lane.RenewResult, error) {
	resp, err := c.client.RenewLaneLease(ctx, &blockchain_api.RenewLaneLeaseRequest{
		LeaseId:     r.Lease[:],
		Lane:        uint32(r.Lane),
		Rate:        r.Rate,
		WantGrant:   r.WantGrant,
		CurrentLast: r.CurrentLast,
	})
	if err != nil {
		return lane.RenewResult{}, errors.UnwrapGRPC(err)
	}

	return lane.RenewResult{
		Closed:  resp.GetClosed(),
		Granted: resp.GetGranted(),
		Grant:   lane.Grant{Lane: r.Lane, First: resp.GetFirst(), Last: resp.GetLast()},
	}, nil
}

// ReleaseLaneLease closes a lane lease cleanly.
func (c *Client) ReleaseLaneLease(ctx context.Context, r lane.Release) (bool, error) {
	resp, err := c.client.ReleaseLaneLease(ctx, &blockchain_api.ReleaseLaneLeaseRequest{
		LeaseId:   r.Lease[:],
		Lane:      uint32(r.Lane),
		LastTaken: r.LastTaken,
		Handover:  r.Handover,
	})
	if err != nil {
		return false, errors.UnwrapGRPC(err)
	}

	return resp.GetAlreadyClosed(), nil
}

// LaneMapRows returns one block's lane map rows. It reads them as parts on a stream, so a block's
// rows can pass the message size limit. The connection's retry interceptor covers only one-message
// calls, so the stream gets the same retries through util.RetryTransient, and each attempt starts
// the rows afresh. From a blockchain service that has no such stream yet (an older release) it
// reads them in one message, as before.
func (c *Client) LaneMapRows(ctx context.Context, blockID uint32) ([]lane.MapRow, error) {
	var protoRows []*blockchain_api.LaneMapRow

	err := util.RetryTransient(ctx, c.settings.GRPCMaxRetries, c.settings.GRPCRetryBackoff, "blockchain", func(ctx context.Context) error {
		var attemptErr error

		protoRows, attemptErr = c.laneMapRowsInParts(ctx, blockID)

		return attemptErr
	})

	if status.Code(err) == codes.Unimplemented {
		resp, unaryErr := c.client.GetLaneMapRows(ctx, &blockchain_api.GetLaneMapRowsRequest{BlockId: blockID})
		if unaryErr != nil {
			return nil, errors.UnwrapGRPC(unaryErr)
		}

		protoRows, err = resp.GetRows(), nil
	}

	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return laneMapRowsFromProto(protoRows)
}

// laneMapRowsInParts reads one block's lane map rows from a GetLaneMapRowsInParts stream. Its
// error is the stream's, as gRPC returned it.
func (c *Client) laneMapRowsInParts(ctx context.Context, blockID uint32) ([]*blockchain_api.LaneMapRow, error) {
	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := c.client.GetLaneMapRowsInParts(streamCtx, &blockchain_api.GetLaneMapRowsRequest{BlockId: blockID})
	if err != nil {
		return nil, err
	}

	var rows []*blockchain_api.LaneMapRow

	for {
		part, recvErr := stream.Recv()
		if errors.Is(recvErr, io.EOF) {
			return rows, nil
		}

		if recvErr != nil {
			return nil, recvErr
		}

		rows = append(rows, part.GetRows()...)
	}
}

// InsertLaneMapRows stores the lane map rows of a block already stored. Rows that fit in one part
// (laneMapRowsPartBytes) go in one message, as before. Larger rows go as parts on one stream, which
// the service inserts in one transaction once every part has arrived; the stream is retried through
// util.RetryTransient, as the connection retries a one-message call. An older blockchain service,
// which has no such stream, gets them in one message, as before, which it takes up to the message
// size limit.
func (c *Client) InsertLaneMapRows(ctx context.Context, blockHash *chainhash.Hash, rows []lane.MapRow) error {
	protoRows := laneMapRowsToProto(rows)

	parts := splitLaneMapRows(protoRows, laneMapRowsPartBytes)
	if len(parts) > 1 {
		err := util.RetryTransient(ctx, c.settings.GRPCMaxRetries, c.settings.GRPCRetryBackoff, "blockchain", func(ctx context.Context) error {
			return c.insertLaneMapRowsInParts(ctx, blockHash, len(protoRows), parts)
		})
		if err == nil {
			return nil
		}

		if status.Code(err) != codes.Unimplemented {
			return errors.UnwrapGRPC(err)
		}
	}

	if _, err := c.client.InsertLaneMapRows(ctx, &blockchain_api.InsertLaneMapRowsRequest{BlockHash: blockHash[:], Rows: protoRows}); err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// insertLaneMapRowsInParts sends a block's rows, rowCount of them, as parts on one
// InsertLaneMapRowsInParts stream and ends it after the last. A return before the last part is sent
// cancels the stream, so the service sees it break and inserts nothing. An error after the stream is
// ended leaves it unknown whether the rows went in; the insert is insert-only, so the caller's retry
// settles it. Its error is the stream's, as gRPC returned it.
func (c *Client) insertLaneMapRowsInParts(ctx context.Context, blockHash *chainhash.Hash, rowCount int, parts [][]*blockchain_api.LaneMapRow) error {
	if rowCount > math.MaxUint32 {
		return errors.NewProcessingError("block %s has %d lane map rows, more than a stream can count", blockHash.String(), rowCount)
	}

	streamCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	stream, err := c.client.InsertLaneMapRowsInParts(streamCtx)
	if err != nil {
		return err
	}

	for _, part := range parts {
		err = stream.Send(&blockchain_api.InsertLaneMapRowsPart{BlockHash: blockHash[:], RowCount: uint32(rowCount), Rows: part}) //nolint:gosec // checked above
		if errors.Is(err, io.EOF) {
			// The service ended the stream; its answer says why.
			_, err = stream.CloseAndRecv()

			return err
		}

		if err != nil {
			return err
		}
	}

	_, err = stream.CloseAndRecv()

	return err
}

// LaneConversionFinished reports whether the newest recorded historical lane conversion segment is
// complete, false when none is recorded.
func (c *Client) LaneConversionFinished(ctx context.Context) (bool, error) {
	resp, err := c.client.GetLaneConversionFinished(ctx, &emptypb.Empty{})
	// An older blockchain service lacks the method. A gRPC server that has no blockchain service at
	// all (a wrong blockchain_grpcAddress) answers "unknown service", which is an error, not an answer.
	if st := status.Convert(err); st.Code() == codes.Unimplemented && !strings.HasPrefix(st.Message(), "unknown service ") {
		return false, &LaneConversionUnsupportedError{err: errors.UnwrapGRPC(err)}
	}

	if err != nil {
		return false, errors.UnwrapGRPC(err)
	}

	return resp.GetFinished(), nil
}

// RecordFreshLaneConversion records the historical lane conversion complete for a node starting from
// nothing (Interface.RecordFreshLaneConversion). A service too old to have the call fails with
// LaneConversionUnsupportedError.
func (c *Client) RecordFreshLaneConversion(ctx context.Context) error {
	_, err := c.client.RecordFreshLaneConversion(ctx, &emptypb.Empty{})
	if st := status.Convert(err); st.Code() == codes.Unimplemented && !strings.HasPrefix(st.Message(), "unknown service ") {
		return &LaneConversionUnsupportedError{err: errors.UnwrapGRPC(err)}
	}

	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// LaneCap returns where block assembly's restart window starts for a reload against target with the
// cap at height (lane.Cap). A service too old to date the cap returns no cap time, which is an error.
func (c *Client) LaneCap(ctx context.Context, target *chainhash.Hash, height uint32) (*lane.Cap, error) {
	req := &blockchain_api.GetLaneCapGrantsRequest{Height: height}
	if target != nil {
		req.Target = target.CloneBytes()
	}

	resp, err := c.client.GetLaneCapGrants(ctx, req)
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	if resp.GetCapTimeNanos() == 0 {
		return nil, errors.NewProcessingError("the blockchain service returned no lane cap time: it runs a build older than the cap by time")
	}

	if resp.GetScanHeight() > height {
		return nil, errors.NewProcessingError("the blockchain service returned scan height %d above the cap height %d", resp.GetScanHeight(), height)
	}

	out := &lane.Cap{Height: height, Time: time.Unix(0, resp.GetCapTimeNanos()), ScanHeight: resp.GetScanHeight()}

	for _, l := range resp.GetUnknownLanes() {
		if l > lane.MaxLane {
			return nil, errors.NewProcessingError("unknown lane %d is out of range", l)
		}

		out.Unknown = append(out.Unknown, uint8(l))
	}

	grants := make([]lane.CapGrant, 0, len(resp.GetGrants()))

	for _, g := range resp.GetGrants() {
		if g.GetLane() > lane.MaxLane || g.GetFirst() == 0 || g.GetFirst() > lane.MaxPosition {
			return nil, errors.NewProcessingError("lane cap grant lane %d first %d is out of range", g.GetLane(), g.GetFirst())
		}

		grants = append(grants, lane.CapGrant{
			Lane:     uint8(g.GetLane()),
			First:    g.GetFirst(),
			Height:   g.GetHeight(),
			HandedAt: time.Unix(0, g.GetHandedAtNanos()),
		})
	}

	out.Grants = grants

	return out, nil
}

// blockFromResponse converts a gRPC GetBlockResponse into a model.Block.
// This helper method deserializes the various components of a block response
// from the blockchain service and reconstructs them into the internal Block model.
//
// The method performs the following conversions:
// - Deserializes the block header from bytes to BlockHeader
// - Deserializes the coinbase transaction from bytes to Transaction
// - Converts subtree hashes from byte arrays to Hash objects
// - Reconstructs the complete Block with all components and metadata
//
// This conversion is essential for maintaining type safety and providing
// a consistent internal representation of blocks regardless of the transport
// mechanism (gRPC, direct calls, etc.).
//
// Parameters:
//   - resp: The gRPC response containing serialized block data
//
// Returns:
//   - *model.Block: The reconstructed block with all components
//   - error: Any error encountered during deserialization or reconstruction
func (c *Client) blockFromResponse(resp *blockchain_api.GetBlockResponse) (*model.Block, error) {
	header, err := model.NewBlockHeaderFromBytes(resp.Header)
	if err != nil {
		return nil, err
	}

	coinbaseTx, err := bt.NewTxFromBytes(resp.CoinbaseTx)
	if err != nil {
		return nil, err
	}

	subtreeHashes := make([]*chainhash.Hash, 0, len(resp.SubtreeHashes))

	for _, subtreeHash := range resp.SubtreeHashes {
		hash, err := chainhash.NewHash(subtreeHash)
		if err != nil {
			return nil, err
		}

		subtreeHashes = append(subtreeHashes, hash)
	}

	block, err := model.NewBlock(header, coinbaseTx, subtreeHashes, resp.TransactionCount, resp.SizeInBytes, resp.Height, resp.Id)
	if err != nil {
		return nil, err
	}

	block.CoinbaseBUMP = resp.CoinbaseBump

	return block, nil
}

// GetBlockStats retrieves statistical information about the blockchain.
func (c *Client) GetBlockStats(ctx context.Context) (*model.BlockStats, error) {
	resp, err := c.client.GetBlockStats(ctx, &emptypb.Empty{})

	unwrappedErr := errors.UnwrapGRPC(err)
	if unwrappedErr == nil {
		return resp, nil
	}

	return resp, unwrappedErr
}

// GetBlockGraphData retrieves data points for blockchain visualization.
func (c *Client) GetBlockGraphData(ctx context.Context, periodMillis uint64) (*model.BlockDataPoints, error) {
	resp, err := c.client.GetBlockGraphData(ctx, &blockchain_api.GetBlockGraphDataRequest{
		PeriodMillis: periodMillis,
	})

	unwrappedErr := errors.UnwrapGRPC(err)
	if unwrappedErr == nil {
		return resp, nil
	}

	return resp, unwrappedErr
}

// GetLastNBlocks retrieves the most recent N blocks from the blockchain.
func (c *Client) GetLastNBlocks(ctx context.Context, n int64, includeOrphans bool, fromHeight uint32) ([]*model.BlockInfo, error) {
	resp, err := c.client.GetLastNBlocks(ctx, &blockchain_api.GetLastNBlocksRequest{
		NumberOfBlocks: n,
		IncludeOrphans: includeOrphans,
		FromHeight:     fromHeight,
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return resp.Blocks, nil
}

// GetLastNInvalidBlocks retrieves the most recent N invalid blocks from the blockchain.
// This method provides access to blocks that have been rejected or invalidated during
// the validation process, which is essential for debugging, monitoring, and network
// analysis purposes.
//
// Invalid blocks are those that failed validation checks such as:
// - Proof of work validation failures
// - Block structure or format errors
// - Transaction validation failures within the block
// - Consensus rule violations
// - Timestamp or difficulty target issues
// - Merkle root mismatches or other cryptographic failures
//
// The returned blocks are ordered by their processing time, with the most recently
// invalidated blocks appearing first in the list. This information is valuable for:
// - Network monitoring and attack detection
// - Debugging blockchain synchronization issues
// - Analyzing network health and block rejection patterns
// - Forensic analysis of potential malicious activity
// - Performance analysis of validation processes
//
// The method communicates with the blockchain service via gRPC to retrieve
// invalid block information from the underlying blockchain store.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - n: Maximum number of invalid blocks to retrieve (must be positive)
//
// Returns:
//   - []*model.BlockInfo: Slice of invalid block information, ordered by recency
//   - error: Any error encountered during the retrieval process
func (c *Client) GetLastNInvalidBlocks(ctx context.Context, n int64) ([]*model.BlockInfo, error) {
	resp, err := c.client.GetLastNInvalidBlocks(ctx, &blockchain_api.GetLastNInvalidBlocksRequest{
		N: n,
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return resp.Blocks, nil
}

// GetSuitableBlock finds a suitable block for mining purposes.
func (c *Client) GetSuitableBlock(ctx context.Context, blockHash *chainhash.Hash) (*model.SuitableBlock, error) {
	resp, err := c.client.GetSuitableBlock(ctx, &blockchain_api.GetSuitableBlockRequest{
		Hash: blockHash[:],
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return resp.Block, nil
}

// GetHashOfAncestorBlock retrieves the hash of an ancestor block at a specific depth.
func (c *Client) GetHashOfAncestorBlock(ctx context.Context, blockHash *chainhash.Hash, depth int) (*chainhash.Hash, error) {
	depthUint32, err := safeconversion.IntToUint32(depth)
	if err != nil {
		return nil, err
	}

	resp, err := c.client.GetHashOfAncestorBlock(ctx, &blockchain_api.GetHashOfAncestorBlockRequest{
		Hash:  blockHash[:],
		Depth: depthUint32,
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	hash, err := chainhash.NewHash(resp.Hash)
	if err != nil {
		return nil, err
	}

	return hash, nil
}

// GetNextWorkRequired calculates the required proof of work for the next block.
func (c *Client) GetNextWorkRequired(ctx context.Context, previousBlockHash *chainhash.Hash, currentBlockTime int64) (*model.NBit, error) {
	if currentBlockTime == 0 {
		return nil, errors.NewProcessingError("currentBlockTime cannot be zero")
	}

	resp, err := c.client.GetNextWorkRequired(ctx, &blockchain_api.GetNextWorkRequiredRequest{
		PreviousBlockHash: previousBlockHash[:],
		CurrentBlockTime:  currentBlockTime,
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	bits, err := model.NewNBitFromSlice(resp.Bits)

	return bits, err
}

// GetBlockExists checks if a block with the given hash exists in the blockchain.
func (c *Client) GetBlockExists(ctx context.Context, blockHash *chainhash.Hash) (bool, error) {
	resp, err := c.client.GetBlockExists(ctx, &blockchain_api.GetBlockRequest{
		Hash: blockHash[:],
	})
	if err != nil {
		return false, errors.UnwrapGRPC(err)
	}

	return resp.Exists, nil
}

// GetBestBlockHeader retrieves the header of the current best block.
func (c *Client) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	resp, err := c.client.GetBestBlockHeader(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, nil, errors.UnwrapGRPC(err)
	}

	header, err := model.NewBlockHeaderFromBytes(resp.BlockHeader)
	if err != nil {
		return nil, nil, err
	}

	meta := &model.BlockHeaderMeta{
		Height:         resp.Height,
		TxCount:        resp.TxCount,
		SizeInBytes:    resp.SizeInBytes,
		Miner:          resp.Miner,
		BlockTime:      resp.BlockTime,
		Timestamp:      resp.Timestamp,
		ChainWork:      resp.ChainWork,
		MedianTimePast: resp.MedianTimePast,
	}

	return header, meta, nil
}

// GetBestBlockHeaderUncached retrieves the best block header past the store's response cache,
// with the block id on the meta. See the interface for why it exists beside GetBestBlockHeader.
func (c *Client) GetBestBlockHeaderUncached(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	resp, err := c.client.GetBestBlockHeaderUncached(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, nil, errors.UnwrapGRPC(err)
	}

	header, err := model.NewBlockHeaderFromBytes(resp.BlockHeader)
	if err != nil {
		return nil, nil, err
	}

	meta := &model.BlockHeaderMeta{
		ID:             resp.Id,
		Height:         resp.Height,
		TxCount:        resp.TxCount,
		SizeInBytes:    resp.SizeInBytes,
		Miner:          resp.Miner,
		PeerID:         resp.PeerId,
		BlockTime:      resp.BlockTime,
		Timestamp:      resp.Timestamp,
		ChainWork:      resp.ChainWork,
		MinedSet:       resp.MinedSet,
		SubtreesSet:    resp.SubtreesSet,
		Invalid:        resp.Invalid,
		MedianTimePast: resp.MedianTimePast,
	}

	return header, meta, nil
}

// CheckBlockIsInCurrentChain checks if ANY of the given blockIDs is in the current chain.
// It will return true if at least of the blockIDs is in the current chain.
// It will return false if none of the blockIDs is in the current chain.
func (c *Client) CheckBlockIsInCurrentChain(ctx context.Context, blockIDs []uint32) (bool, error) {
	resp, err := c.client.CheckBlockIsInCurrentChain(ctx, &blockchain_api.CheckBlockIsCurrentChainRequest{
		BlockIDs: blockIDs,
	})
	if err != nil {
		return false, errors.UnwrapGRPC(err)
	}

	return resp.GetIsPartOfCurrentChain(), nil
}

// CheckBlockIsAncestorOfBlock checks if any of the given block IDs are ancestors of the block with the given hash.
// This is used for double-spend detection on fork blocks where we need to check against
// the fork's ancestor chain rather than the main chain.
func (c *Client) CheckBlockIsAncestorOfBlock(ctx context.Context, blockIDs []uint32, blockHash *chainhash.Hash) (bool, error) {
	if len(blockIDs) == 0 {
		return false, nil
	}

	resp, err := c.client.CheckBlockIsAncestorOfBlock(ctx, &blockchain_api.CheckBlockIsAncestorOfBlockRequest{
		BlockIDs:  blockIDs,
		BlockHash: blockHash[:],
	})
	if err != nil {
		return false, errors.UnwrapGRPC(err)
	}

	return resp.GetIsAncestor(), nil
}

// GetChainTips retrieves information about all known tips in the block tree.
func (c *Client) GetChainTips(ctx context.Context) ([]*model.ChainTip, error) {
	c.logger.Debugf("[Blockchain Client] Getting chain tips")

	resp, err := c.client.GetChainTips(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	chainTips := make([]*model.ChainTip, 0, len(resp.Tips))

	for _, tip := range resp.Tips {
		chainTip := &model.ChainTip{
			Height:    tip.Height,
			Hash:      tip.Hash,
			Branchlen: tip.Branchlen,
			Status:    tip.Status,
		}
		chainTips = append(chainTips, chainTip)
	}

	return chainTips, nil
}

// GetBlockHeader retrieves the header of a specific block.
func (c *Client) GetBlockHeader(ctx context.Context, blockHash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	resp, err := c.client.GetBlockHeader(ctx, &blockchain_api.GetBlockHeaderRequest{
		BlockHash: blockHash[:],
	})
	if err != nil {
		return nil, nil, errors.UnwrapGRPC(err)
	}

	header, err := model.NewBlockHeaderFromBytes(resp.BlockHeader)
	if err != nil {
		return nil, nil, err
	}

	meta := &model.BlockHeaderMeta{
		ID:             resp.Id,
		Height:         resp.Height,
		TxCount:        resp.TxCount,
		SizeInBytes:    resp.SizeInBytes,
		Miner:          resp.Miner,
		PeerID:         resp.PeerId,
		BlockTime:      resp.BlockTime,
		Timestamp:      resp.Timestamp,
		ChainWork:      resp.ChainWork,
		MinedSet:       resp.MinedSet,
		SubtreesSet:    resp.SubtreesSet,
		Invalid:        resp.Invalid,
		MedianTimePast: resp.MedianTimePast,

		MinedSetGeneration: resp.MinedSetGeneration,
	}

	if resp.ProcessedAt != nil {
		t := resp.ProcessedAt.AsTime()
		meta.ProcessedAt = &t
	}

	return header, meta, nil
}

// GetBlockHeaders retrieves multiple block headers starting from a specific hash.
func (c *Client) GetBlockHeaders(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	resp, err := c.client.GetBlockHeaders(ctx, &blockchain_api.GetBlockHeadersRequest{
		StartHash:       blockHash.CloneBytes(),
		NumberOfHeaders: numberOfHeaders,
	})
	if err != nil {
		return nil, nil, errors.UnwrapGRPC(err)
	}

	return c.returnBlockHeaders(resp)
}

// GetBlockHeadersByParentLinks retrieves headers by walking parent links back from a hash. See
// the interface for why it exists beside GetBlockHeaders.
func (c *Client) GetBlockHeadersByParentLinks(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	resp, err := c.client.GetBlockHeadersByParentLinks(ctx, &blockchain_api.GetBlockHeadersRequest{
		StartHash:       blockHash.CloneBytes(),
		NumberOfHeaders: numberOfHeaders,
	})
	if err != nil {
		return nil, nil, errors.UnwrapGRPC(err)
	}

	return c.returnBlockHeaders(resp)
}

// GetBlockHeadersToCommonAncestor retrieves block headers from a target hash back to a common ancestor.
// This method implements the Bitcoin protocol's block locator algorithm to find the common
// ancestor between the local chain and a remote peer's chain, then returns the headers
// from the target hash back to that common point.
//
// The method uses a block locator array (similar to Bitcoin's getblocks message) to
// efficiently find the common ancestor without requiring the transmission of the entire
// chain. The locator contains hashes at exponentially increasing intervals, allowing
// for efficient binary-search-like discovery of the fork point.
//
// This functionality is essential for:
// - Blockchain synchronization between peers
// - Identifying chain reorganizations and forks
// - Efficient header-first synchronization protocols
// - P2P network block discovery and validation
//
// The method communicates with the blockchain service via gRPC to perform the
// ancestor search and header retrieval from the underlying blockchain store.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - hashTarget: The target block hash to start searching backwards from
//   - blockLocatorHashes: Array of block hashes used to locate the common ancestor
//   - maxHeaders: Maximum number of headers to return (prevents excessive responses)
//
// Returns:
//   - []*model.BlockHeader: Array of block headers from target back to common ancestor
//   - []*model.BlockHeaderMeta: Corresponding metadata for each header
//   - error: Any error encountered during the ancestor search or header retrieval
func (c *Client) GetBlockHeadersToCommonAncestor(ctx context.Context, hashTarget *chainhash.Hash, blockLocatorHashes []*chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	locatorBytes := make([][]byte, 0, len(blockLocatorHashes))
	for _, hash := range blockLocatorHashes {
		locatorBytes = append(locatorBytes, hash.CloneBytes())
	}

	resp, err := c.client.GetBlockHeadersToCommonAncestor(ctx, &blockchain_api.GetBlockHeadersToCommonAncestorRequest{
		TargetHash:         hashTarget.CloneBytes(),
		BlockLocatorHashes: locatorBytes,
		MaxHeaders:         maxHeaders,
	})
	if err != nil {
		return nil, nil, errors.UnwrapGRPC(err)
	}

	return c.returnBlockHeaders(resp)
}

// GetBlockHeadersFromCommonAncestor retrieves block headers from a common ancestor to a target hash.
// This method is used to retrieve block headers starting from a common ancestor
// up to a specified target block hash. It is particularly useful for synchronizing
// block headers between nodes in a peer-to-peer network, allowing them to
// efficiently catch up with the latest blocks without needing to download the entire chain.
//
// The method uses a block locator array to find the common ancestor and then
// retrieves the headers from that point up to the target hash. The block locator
// is a list of block hashes that represent the path from the common ancestor to the target,
// allowing the method to efficiently traverse the chain and return the relevant headers.
//
// This functionality is essential for:
// - Efficiently synchronizing block headers between nodes
// - Implementing header-first synchronization protocols
// - Identifying chain reorganizations and forks
// - Supporting P2P network block discovery and validation
//
// The method communicates with the blockchain service via gRPC to perform the
// ancestor search and header retrieval from the underlying blockchain store.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - hashTarget: The target block hash to retrieve headers up to
//   - blockLocatorHashes: Array of block hashes used to locate the common ancestor
//   - maxHeaders: Maximum number of headers to return (prevents excessive responses)
//
// Returns:
//   - []*model.BlockHeader: Array of block headers from common ancestor to target
//   - []*model.BlockHeaderMeta: Corresponding metadata for each header
//   - error: Any error encountered during the ancestor search or header retrieval
func (c *Client) GetBlockHeadersFromCommonAncestor(ctx context.Context, hashTarget *chainhash.Hash, blockLocatorHashes []chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	locatorBytes := make([][]byte, 0, len(blockLocatorHashes))
	for _, hash := range blockLocatorHashes {
		locatorBytes = append(locatorBytes, hash.CloneBytes())
	}

	resp, err := c.client.GetBlockHeadersFromCommonAncestor(ctx, &blockchain_api.GetBlockHeadersFromCommonAncestorRequest{
		TargetHash:         hashTarget.CloneBytes(),
		BlockLocatorHashes: locatorBytes,
		MaxHeaders:         maxHeaders,
	})
	if err != nil {
		return nil, nil, errors.UnwrapGRPC(err)
	}

	return c.returnBlockHeaders(resp)
}

// returnBlockHeaders is a helper function to process block header responses.
// This method converts a gRPC GetBlockHeadersResponse into slices of BlockHeader
// and BlockHeaderMeta objects, handling the deserialization of both the headers
// and their associated metadata.
//
// The method performs the following operations:
// - Deserializes each block header from bytes to BlockHeader objects
// - Deserializes each metadata entry from bytes to BlockHeaderMeta objects
// - Maintains the order and correspondence between headers and metadata
// - Handles any deserialization errors gracefully
//
// This helper function is used by multiple client methods that retrieve block
// headers (GetBlockHeaders, GetBlockHeadersToCommonAncestor, etc.) to provide
// consistent response processing and error handling.
//
// Parameters:
//   - resp: The gRPC response containing serialized block headers and metadata
//
// Returns:
//   - []*model.BlockHeader: Array of deserialized block headers
//   - []*model.BlockHeaderMeta: Array of corresponding metadata objects
//   - error: Any error encountered during deserialization
func (c *Client) returnBlockHeaders(resp *blockchain_api.GetBlockHeadersResponse) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	headers := make([]*model.BlockHeader, 0, len(resp.BlockHeaders))

	for _, headerBytes := range resp.BlockHeaders {
		header, err := model.NewBlockHeaderFromBytes(headerBytes)
		if err != nil {
			return nil, nil, err
		}

		headers = append(headers, header)
	}

	metas := make([]*model.BlockHeaderMeta, 0, len(resp.Metas))

	for _, metaBytes := range resp.Metas {
		header, err := model.NewBlockHeaderMetaFromBytes(metaBytes)
		if err != nil {
			return nil, nil, err
		}

		metas = append(metas, header)
	}

	return headers, metas, nil
}

// GetBlockHeadersFromHeight retrieves block headers starting from a specific height.
func (c *Client) GetBlockHeadersFromHeight(ctx context.Context, height, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	resp, err := c.client.GetBlockHeadersFromHeight(ctx, &blockchain_api.GetBlockHeadersFromHeightRequest{
		StartHeight: height,
		Limit:       limit,
	})
	if err != nil {
		return nil, nil, errors.UnwrapGRPC(err)
	}

	headers := make([]*model.BlockHeader, 0, len(resp.BlockHeaders))

	for _, headerBytes := range resp.BlockHeaders {
		header, err := model.NewBlockHeaderFromBytes(headerBytes)
		if err != nil {
			return nil, nil, err
		}

		headers = append(headers, header)
	}

	metas := make([]*model.BlockHeaderMeta, 0, len(resp.Metas))

	for _, metaBytes := range resp.Metas {
		meta, err := model.NewBlockHeaderMetaFromBytes(metaBytes)
		if err != nil {
			return nil, nil, err
		}

		metas = append(metas, meta)
	}

	return headers, metas, nil
}

// BlocksBetterThan returns the valid blocks that sort better than after in the best-tip order, worst first.
func (c *Client) BlocksBetterThan(ctx context.Context, after model.BestTipKey, from *model.BestTipKey, minHeight, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, bool, error) {
	req := &blockchain_api.BlocksBetterThanRequest{
		After:     after.Bytes(),
		MinHeight: minHeight,
		Limit:     limit,
	}

	if from != nil {
		req.From = from.Bytes()
	}

	resp, err := c.client.BlocksBetterThan(ctx, req)
	if err != nil {
		return nil, nil, false, errors.UnwrapGRPC(err)
	}

	if len(resp.Metas) != len(resp.BlockHeaders) {
		return nil, nil, false, errors.NewProcessingError("[BlocksBetterThan] response lengths differ: %d headers, %d metas", len(resp.BlockHeaders), len(resp.Metas))
	}

	headers := make([]*model.BlockHeader, 0, len(resp.BlockHeaders))

	for _, headerBytes := range resp.BlockHeaders {
		header, err := model.NewBlockHeaderFromBytes(headerBytes)
		if err != nil {
			return nil, nil, false, err
		}

		headers = append(headers, header)
	}

	metas := make([]*model.BlockHeaderMeta, 0, len(resp.Metas))

	for _, metaBytes := range resp.Metas {
		meta, err := model.NewBlockHeaderMetaFromBytes(metaBytes)
		if err != nil {
			return nil, nil, false, err
		}

		metas = append(metas, meta)
	}

	// A server that predates the more field leaves it false, so a full page counts as more.
	return headers, metas, resp.More || uint64(len(headers)) >= uint64(limit), nil
}

// ClearBestTipLowWater deletes the best tip's low-water mark if it still holds expected.
func (c *Client) ClearBestTipLowWater(ctx context.Context, expected []byte) error {
	if _, err := c.client.ClearBestTipLowWater(ctx, &blockchain_api.ClearBestTipLowWaterRequest{Expected: expected}); err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// GetBlockHeadersByHeight retrieves block headers between two specified heights.
func (c *Client) GetBlockHeadersByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	resp, err := c.client.GetBlockHeadersByHeight(ctx, &blockchain_api.GetBlockHeadersByHeightRequest{
		StartHeight: startHeight,
		EndHeight:   endHeight,
	})
	if err != nil {
		return nil, nil, errors.UnwrapGRPC(err)
	}

	headers := make([]*model.BlockHeader, 0, len(resp.BlockHeaders))

	for _, headerBytes := range resp.BlockHeaders {
		header, err := model.NewBlockHeaderFromBytes(headerBytes)
		if err != nil {
			return nil, nil, err
		}

		headers = append(headers, header)
	}

	metas := make([]*model.BlockHeaderMeta, 0, len(resp.Metas))

	for _, metaBytes := range resp.Metas {
		meta, err := model.NewBlockHeaderMetaFromBytes(metaBytes)
		if err != nil {
			return nil, nil, err
		}

		metas = append(metas, meta)
	}

	return headers, metas, nil
}

// GetBlocksByHeight retrieves full blocks between two specified heights.
// This method fetches complete blocks within a height range in a single efficient operation,
// which is particularly useful for operations like subtree searching where full block data
// including subtree hashes is needed for multiple consecutive blocks.
//
// The method communicates with the blockchain service via gRPC to retrieve the blocks
// from the underlying blockchain store, then deserializes each block into the internal
// model representation with all components (headers, subtrees, transaction metadata).
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - startHeight: Starting height for block retrieval (inclusive)
//   - endHeight: Ending height for block retrieval (inclusive)
//
// Returns:
//   - []*model.Block: Array of complete blocks in ascending height order
//   - error: Any error encountered during retrieval or deserialization
func (c *Client) GetBlocksByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.Block, error) {
	resp, err := c.client.GetBlocksByHeight(ctx, &blockchain_api.GetBlocksByHeightRequest{
		StartHeight: startHeight,
		EndHeight:   endHeight,
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	blocks := make([]*model.Block, 0, len(resp.Blocks))

	for _, blockBytes := range resp.Blocks {
		block, err := model.NewBlockFromBytes(blockBytes)
		if err != nil {
			return nil, err
		}

		blocks = append(blocks, block)
	}

	return blocks, nil
}

func (c *Client) FindBlocksContainingSubtree(ctx context.Context, subtreeHash *chainhash.Hash, maxBlocks uint32) ([]*model.Block, error) {
	resp, err := c.client.FindBlocksContainingSubtree(ctx, &blockchain_api.FindBlocksContainingSubtreeRequest{
		SubtreeHash: subtreeHash.CloneBytes(),
		MaxBlocks:   maxBlocks,
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	blocks := make([]*model.Block, 0, len(resp.Blocks))

	for _, blockBytes := range resp.Blocks {
		block, err := model.NewBlockFromBytes(blockBytes)
		if err != nil {
			return nil, err
		}

		blocks = append(blocks, block)
	}

	return blocks, nil
}

// InvalidateBlock marks a block as invalid in the blockchain.
func (c *Client) InvalidateBlock(ctx context.Context, blockHash *chainhash.Hash) ([]chainhash.Hash, error) {
	resp, err := c.client.InvalidateBlock(ctx, &blockchain_api.InvalidateBlockRequest{
		BlockHash: blockHash.CloneBytes(),
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	if resp == nil {
		return nil, errors.NewProcessingError("invalidate block did not return a valid response")
	}

	invalidatedHashes := make([]chainhash.Hash, 0, len(resp.InvalidatedBlocks))
	for _, hashBytes := range resp.InvalidatedBlocks {
		hash, err := chainhash.NewHash(hashBytes)
		if err != nil {
			return nil, err
		}

		invalidatedHashes = append(invalidatedHashes, *hash)
	}

	return invalidatedHashes, nil
}

// RevalidateBlock restores a previously invalidated block.
func (c *Client) RevalidateBlock(ctx context.Context, blockHash *chainhash.Hash) error {
	_, err := c.client.RevalidateBlock(ctx, &blockchain_api.RevalidateBlockRequest{
		BlockHash: blockHash.CloneBytes(),
	})

	unwrappedErr := errors.UnwrapGRPC(err)
	if unwrappedErr == nil {
		return nil
	}

	return unwrappedErr
}

// GetBlockHeaderIDs retrieves block header IDs starting from a specific hash.
// This method fetches a sequence of block header identifiers (uint32 IDs) from
// the blockchain service, beginning with the block identified by the provided
// hash and continuing for the requested number of headers.
//
// Block header IDs are lightweight identifiers used internally by the blockchain
// store for efficient indexing and referencing. This method is particularly
// useful for:
// - Bulk operations that need to reference many blocks efficiently
// - Internal synchronization processes
// - Performance-optimized block processing pipelines
// - Reducing memory overhead when only block references are needed
//
// The returned IDs correspond to the internal database identifiers and can be
// used with other methods that accept block IDs for faster lookups compared
// to hash-based operations.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - blockHash: Hash of the starting block for ID retrieval
//   - numberOfHeaders: Number of consecutive block header IDs to retrieve
//
// Returns:
//   - []uint32: Array of block header IDs in sequential order
//   - error: Any error encountered during the ID retrieval operation
func (c *Client) GetBlockHeaderIDs(ctx context.Context, blockHash *chainhash.Hash, numberOfHeaders uint64) ([]uint32, error) {
	resp, err := c.client.GetBlockHeaderIDs(ctx, &blockchain_api.GetBlockHeadersRequest{
		StartHash:       blockHash.CloneBytes(),
		NumberOfHeaders: numberOfHeaders,
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return resp.Ids, nil
}

// SendNotification sends a notification through the blockchain service.
func (c *Client) SendNotification(ctx context.Context, notification *blockchain_api.Notification) error {
	_, err := c.client.SendNotification(ctx, notification)
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// Subscribe creates a new subscription to blockchain notifications.
// Returns a channel that will receive notifications until the context is cancelled.
func (c *Client) Subscribe(ctx context.Context, source string) (chan *blockchain_api.Notification, error) {
	// create a new buffered channel for the subscriber
	ch := make(chan *blockchain_api.Notification, 1_000)

	id := uuid.New().String()

	// add the subscriber to the list of subscribers
	c.subscribersMu.Lock()
	c.subscribers = append(c.subscribers, clientSubscriber{
		source: source,
		ch:     ch,
		id:     id,
	})

	// Send the last block notification to the new subscriber if available
	// This ensures new subscribers get the current state immediately
	if c.lastBlockNotification != nil {
		lastNotification := c.lastBlockNotification
		go func() {
			// Same bounded-timeout rationale as the fan-out send in
			// NewClientWithAddress's notification consumer goroutine: if the
			// new subscriber's channel is never drained, this goroutine
			// would otherwise park forever holding a reference to the
			// notification.
			//
			// Only log success when the send actually completed — on
			// timeout the notification was dropped, which is unexpected
			// for a brand-new subscriber (its channel should be empty).
			if util.SafeSend(ch, lastNotification, notificationSendTimeout) {
				c.logger.Debugf("[Blockchain] Sent initial block notification to new subscriber %s", source)
			} else {
				c.logger.Warnf("[Blockchain] dropping initial block notification for new subscriber %s: channel full for %s", source, notificationSendTimeout)
			}
		}()
	}
	c.subscribersMu.Unlock()

	// wait for the context to be done and then remove the subscriber and close the channel
	go func() {
		<-ctx.Done()
		c.logger.Infof("[Blockchain] context done, closing subscription: %s", source)

		c.subscribersMu.Lock()

		// remove from list of subscribers
		for i, s := range c.subscribers {
			if s.id == id {
				c.subscribers = append(c.subscribers[:i], c.subscribers[i+1:]...)

				break
			}
		}

		// TODO close the channel properly without a data race
		// close(ch)

		c.subscribersMu.Unlock()
	}()

	return ch, nil
}

// GetSubscribers returns the list of currently active subscriber source strings.
func (c *Client) GetSubscribers(ctx context.Context) ([]string, error) {
	resp, err := c.client.GetSubscribers(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}
	return resp.Sources, nil
}

// SubscribeToServer establishes a subscription to the blockchain server.
// This method creates a persistent connection to the blockchain service for receiving
// real-time notifications about blockchain events. It manages reconnection attempts
// and notification forwarding to provide reliable event streaming.
//
// The method establishes a gRPC streaming connection to receive notifications about:
// - New block additions to the blockchain
// - Block invalidations and reorganizations
// - FSM state transitions
// - Mining status updates
// - Other blockchain service events
//
// Key features of this subscription mechanism:
// - Automatic reconnection handling for network failures
// - Graceful shutdown when context is cancelled
// - Connection lifecycle management
// - Error handling and logging for debugging
//
// The returned channel will receive notifications until the context is cancelled
// or an unrecoverable error occurs. The method handles connection cleanup
// automatically when the subscription ends.
//
// This is typically used by services that need to react to blockchain events
// in real-time, such as mining coordinators, transaction processors, or
// monitoring systems.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - source: Identifier for the subscribing service (used for logging and tracking)
//
// Returns:
//   - chan *blockchain_api.Notification: Channel for receiving blockchain notifications
//   - error: Any error encountered during subscription establishment
func (c *Client) SubscribeToServer(ctx context.Context, source string) (chan *blockchain_api.Notification, error) {
	// Use a buffered channel to prevent blocking on sends
	ch := make(chan *blockchain_api.Notification, 100)

	// Heartbeat timeout: 3x the server's broadcast interval (allows 3 missed heartbeats)
	heartbeatTimeout := 3 * c.settings.BlockChain.HeartbeatInterval

	// Use sync.Once to ensure channel is closed exactly once
	var closeOnce sync.Once

	// Create a done channel to coordinate goroutine shutdown
	done := make(chan struct{})

	go func() {
		<-ctx.Done()
		c.logger.Infof("[Blockchain] server context done, closing subscription: %s", source)
		c.running.Store(false)

		err := c.closeConn()
		if err != nil {
			c.logger.Errorf("[Blockchain] failed to close connection %v", err)
		}

		// Wait for sender goroutine to exit before closing channel
		<-done

		// Close the channel when context is done
		closeOnce.Do(func() {
			close(ch)
		})
	}()

	go func() {
		defer func() {
			// Signal that sender goroutine is done
			close(done)
		}()

		// zombieTimeout is 2× the heartbeat interval. If no Recv returns within
		// this window the watchdog cancels the stream context, forcing Recv to
		// error and the reconnect path to fire. The watchdog ticks at a quarter
		// of the timeout so worst-case detection latency is ~1.25× zombieTimeout
		// (zombieTimeout + one tick at zombieTimeout/4).
		zombieTimeout := 2 * c.settings.BlockChain.HeartbeatInterval

		for c.running.Load() {
			c.logger.Infof("[Blockchain] Subscribing to blockchain service: %s", source)

			// Per-stream cancellable context. The zombie watchdog cancels it when
			// no Recv returns for zombieTimeout. Recv then returns context.Canceled
			// and the outer reconnect loop handles it.
			streamCtx, cancelStream := context.WithCancel(ctx)

			stream, err := c.client.Subscribe(streamCtx, &blockchain_api.SubscribeRequest{
				Source: source,
			})
			if err != nil {
				cancelStream()
				if !c.running.Load() {
					return
				}

				c.logger.Warnf("[Blockchain] failed to create subscription stream: %v", err)
				time.Sleep(1 * time.Second)
				continue
			}

			// Subscription established successfully - fetch current FSM state
			c.logger.Infof("[Blockchain] Subscription established, fetching current FSM state for %s", source)
			if c.fetchAndRestoreFSMState(ctx, source) {
				c.logger.Infof("[Blockchain] Initial FSM state restored for %s", source)
			} else {
				c.logger.Warnf("[Blockchain] Initial FSM state fetch failed for %s; continuing with subscription and fallback state", source)
			}

			// Signal readiness once the subscription is established and the initial FSM fetch attempt has completed.
			c.subscriptionReadyOnce.Do(func() {
				if c.subscriptionReady != nil {
					close(c.subscriptionReady)
				}
				c.logger.Infof("[Blockchain] Subscription ready for %s", source)
			})

			// Don't initialize heartbeat here - let it remain 0 until first PING is received.
			// This ensures staleness detection works correctly: if connection breaks before
			// first PING, lastHB will be 0 and we'll properly set FSM to IDLE.

			// lastRecvAt tracks when Recv last returned. Initialised to now so a
			// stream that never delivers anything is given the full zombieTimeout
			// grace period before the watchdog fires.
			var lastRecvAt atomic.Int64
			lastRecvAt.Store(time.Now().UnixNano())

			// Zombie watchdog: fires cancelStream if no Recv returns within
			// zombieTimeout. Exits when the stream context is done (normal error
			// path, normal shutdown, or the watchdog itself cancelling).
			watchdogDone := make(chan struct{})
			go func() {
				defer close(watchdogDone)
				ticker := time.NewTicker(zombieTimeout / 4)
				defer ticker.Stop()
				for {
					select {
					case <-streamCtx.Done():
						return
					case <-ticker.C:
						age := time.Since(time.Unix(0, lastRecvAt.Load()))
						if age > zombieTimeout {
							c.logger.Warnf("[Blockchain][SubscribeToServer] watchdog: no Recv for %s on source %s — forcing stream close", age, source)
							prometheusBlockchainWatchdogFires.WithLabelValues(source).Inc()
							cancelStream()
							return
						}
					}
				}
			}()

			// shutdown tears down the per-stream watchdog before returning.
			// Must be called on every exit from the inner recv loop.
			shutdown := func() {
				cancelStream()
				<-watchdogDone
			}

			reconnect := false
			for c.running.Load() {
				resp, err := stream.Recv()
				if err != nil {
					shutdown()
					if !c.running.Load() || ctx.Err() != nil {
						// Context cancelled or client stopped, exit gracefully
						return
					}

					// Check if heartbeat was stale when error occurred
					lastHB := c.lastHeartbeat.Load()
					if lastHB == 0 {
						// Never received a heartbeat - connection broke before first PING
						c.logger.Warnf("[Blockchain] No heartbeat received, setting FSM to IDLE: %s", source)
						idleState := FSMStateIDLE
						c.fmsState.Store(&idleState)
					} else {
						lastHeartbeatAge := time.Since(time.Unix(0, lastHB))
						if lastHeartbeatAge > heartbeatTimeout {
							c.logger.Warnf("[Blockchain] Heartbeat stale (%v), setting FSM to IDLE: %s", lastHeartbeatAge, source)
							idleState := FSMStateIDLE
							c.fmsState.Store(&idleState)
						}
					}

					if !strings.Contains(err.Error(), context.Canceled.Error()) {
						c.logger.Warnf("[Blockchain] failed to receive notification: %v", err)
					}

					c.logger.Infof("[Blockchain] retrying subscription in 1 second")
					time.Sleep(1 * time.Second)
					reconnect = true
					break
				}

				lastRecvAt.Store(time.Now().UnixNano())

				if resp.Type == model.NotificationType_PING {
					// Update heartbeat immediately on receipt to avoid staleness races.
					c.lastHeartbeat.Store(time.Now().UnixNano())

					notification := &blockchain_api.Notification{
						Type:     resp.Type,
						Hash:     nil,
						Base_URL: resp.Base_URL,
						Metadata: resp.Metadata,
					}

					// Use a timeout for sending to prevent blocking
					select {
					case ch <- notification:
						// Successfully sent
					case <-time.After(5 * time.Second):
						c.logger.Warnf("[Blockchain] timeout sending notification for %s, channel may be blocked", source)
					case <-ctx.Done():
						shutdown()
						return
					}

					continue
				}

				hash, err := chainhash.NewHash(resp.Hash)
				if err != nil {
					c.logger.Errorf("[Blockchain] failed to parse hash: %v", err)
					continue
				}

				notification := &blockchain_api.Notification{
					Type:     resp.Type,
					Hash:     hash[:],
					Base_URL: resp.Base_URL,
					Metadata: resp.Metadata,
				}

				// Use a timeout for sending to prevent blocking
				select {
				case ch <- notification:
					// Successfully sent
				case <-time.After(5 * time.Second):
					c.logger.Warnf("[Blockchain] timeout sending notification for %s, channel may be blocked", source)
				case <-ctx.Done():
					shutdown()
					return
				}
			}
			if !reconnect {
				// Inner loop exited because c.running became false. Tear down the
				// watchdog before the outer loop re-evaluates c.running.Load().
				shutdown()
			}
		}
	}()

	return ch, nil
}

// fetchAndRestoreFSMState queries the blockchain service for the current FSM state
// and updates the local cached state. This is called after successful reconnection
// to ensure the client has the correct FSM state. Returns true if the state was
// successfully fetched, false if it fell back to IDLE due to an error.
func (c *Client) fetchAndRestoreFSMState(ctx context.Context, source string) bool {
	stateCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	state, err := c.client.GetFSMCurrentState(stateCtx, &emptypb.Empty{})
	if err != nil {
		c.logger.Warnf("[Blockchain] Failed to fetch FSM state, setting to IDLE for safety: %v", err)
		idleState := FSMStateIDLE
		c.fmsState.Store(&idleState)
		return false
	}

	newState := state.State
	c.fmsState.Store(&newState)
	c.logger.Infof("[Blockchain] FSM state restored to %s for %s", newState.String(), source)
	return true
}

// GetState retrieves a value from the blockchain state storage by its key.
func (c *Client) GetState(ctx context.Context, key string) ([]byte, error) {
	resp, err := c.client.GetState(ctx, &blockchain_api.GetStateRequest{
		Key: key,
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return resp.Data, nil
}

// SetState stores a value in the blockchain state storage with the specified key.
func (c *Client) SetState(ctx context.Context, key string, data []byte) error {
	_, err := c.client.SetState(ctx, &blockchain_api.SetStateRequest{
		Key:  key,
		Data: data,
	})
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// GetBlockIsMined checks whether a specific block has been marked as mined.
// This method queries the blockchain service to determine if a block has been
// processed through the mining pipeline and marked as successfully mined.
//
// In the Teranode architecture, blocks go through several processing stages:
// 1. Initial validation and storage
// 2. Subtree processing and organization
// 3. Mining confirmation and marking
//
// This method specifically checks stage 3 - whether the block has been marked
// as mined, indicating that it has been fully processed and confirmed by the
// mining subsystem. This status is important for:
// - Block processing pipeline monitoring
// - Mining operation coordination
// - Ensuring blocks are ready for network propagation
// - Recovery operations and state consistency checks
// - Performance analysis and bottleneck identification
// - Ensuring all blocks complete the full processing workflow
//
// The method communicates with the blockchain service via gRPC to retrieve
// the mining status from the underlying blockchain store.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - blockHash: Hash of the block to check for mining status
//
// Returns:
//   - bool: True if the block has been marked as mined, false otherwise
//   - error: Any error encountered during the status check operation
func (c *Client) GetBlockIsMined(ctx context.Context, blockHash *chainhash.Hash) (bool, error) {
	resp, err := c.client.GetBlockIsMined(ctx, &blockchain_api.GetBlockIsMinedRequest{
		BlockHash: blockHash[:],
	})
	if err != nil {
		return false, errors.UnwrapGRPC(err)
	}

	return resp.IsMined, nil
}

// SetBlockMinedSet marks a block as mined in the blockchain.
// This method updates the blockchain store to indicate that a specific block
// has been successfully processed through the mining pipeline and is ready
// for network propagation and inclusion in the active blockchain.
//
// In the Teranode architecture, this method represents the final step in the
// block processing workflow:
// 1. Block validation and initial storage
// 2. Subtree processing and organization
// 3. Mining confirmation and validation
// 4. Marking as mined (this method)
//
// Setting the mined status is critical for:
// - Coordinating block propagation to network peers
// - Ensuring blocks are ready for inclusion in subsequent mining operations
// - Tracking mining pipeline completion for monitoring and metrics
// - Maintaining consistency between mining and blockchain services
//
// The method communicates with the blockchain service via gRPC to update
// the mining status in the underlying blockchain store.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - blockHash: Hash of the block to mark as mined
//   - minedSetGeneration: The block's mined_set generation when the caller's tagging run started
//
// Returns:
//   - error: errors.ErrStateError if the block's mined_set generation has moved, or any
//     other error encountered during the mining status update operation
func (c *Client) SetBlockMinedSet(ctx context.Context, blockHash *chainhash.Hash, minedSetGeneration uint64) error {
	_, err := c.client.SetBlockMinedSet(ctx, &blockchain_api.SetBlockMinedSetRequest{
		BlockHash:          blockHash[:],
		MinedSetGeneration: &minedSetGeneration,
	})
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

func (c *Client) ClearBlockMinedSet(ctx context.Context, blockHash *chainhash.Hash) error {
	_, err := c.client.ClearBlockMinedSet(ctx, &blockchain_api.ClearBlockMinedSetRequest{
		BlockHash: blockHash[:],
	})
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// GetBlocksMinedNotSet retrieves blocks that haven't been marked as mined.
// This method identifies and returns blocks that have been processed and stored
// but have not yet completed the mining pipeline and been marked as mined.
//
// In the Teranode architecture, blocks progress through multiple stages:
// 1. Initial validation and storage
// 2. Subtree processing and organization
// 3. Mining confirmation and marking
//
// This method returns blocks that are in stages 1 or 2 but not yet in stage 3,
// indicating that their mining processing is incomplete. This is essential for:
// - Monitoring block processing pipeline health and progress
// - Identifying blocks that need mining completion
// - Recovery operations after service restarts or failures
// - Performance analysis and bottleneck identification
// - Ensuring all blocks complete the full processing workflow
//
// The returned blocks are fully deserialized and can be used by mining services
// or other components to complete the processing pipeline. This method is
// particularly useful for operational monitoring and automated recovery systems.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//
// Returns:
//   - []*model.Block: Array of blocks that haven't been marked as mined
//   - error: Any error encountered during block retrieval or deserialization
func (c *Client) GetBlocksMinedNotSet(ctx context.Context) ([]*model.Block, error) {
	resp, err := c.client.GetBlocksMinedNotSet(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	blocks := make([]*model.Block, 0, len(resp.BlockBytes))

	for _, blockBytes := range resp.BlockBytes {
		block, err := model.NewBlockFromBytes(blockBytes)
		if err != nil {
			return nil, err
		}

		blocks = append(blocks, block)
	}

	return blocks, nil
}

// SetBlockSubtreesSet marks a block's subtrees as set in the blockchain.
func (c *Client) SetBlockSubtreesSet(ctx context.Context, blockHash *chainhash.Hash) error {
	_, err := c.client.SetBlockSubtreesSet(ctx, &blockchain_api.SetBlockSubtreesSetRequest{
		BlockHash: blockHash[:],
	})
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// GetBlocksSubtreesNotSet retrieves blocks whose subtrees haven't been set.
// This method identifies and returns blocks that have been processed and stored
// but whose corresponding subtree data has not yet been marked as complete in
// the blockchain store.
//
// In the Teranode architecture, blocks undergo multi-stage processing:
// 1. Initial block validation and storage
// 2. Subtree generation and processing
// 3. Subtree storage and organization
// 4. Marking subtrees as "set" to indicate completion
//
// This method returns blocks that are in stages 1-3 but not yet in stage 4,
// indicating that their subtree processing is incomplete. This is crucial for:
// - Monitoring subtree processing pipeline health and progress
// - Identifying blocks that need subtree completion
// - Recovery operations after service restarts or failures
// - Performance analysis of subtree processing bottlenecks
// - Ensuring all blocks complete the full subtree workflow
//
// The returned blocks are fully deserialized and can be used by subtree
// processing services or other components to complete the processing pipeline.
// This method is essential for maintaining data consistency and operational
// visibility in the Teranode system.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//
// Returns:
//   - []*model.Block: Array of blocks whose subtrees haven't been set
//   - error: Any error encountered during block retrieval or deserialization
func (c *Client) GetBlocksSubtreesNotSet(ctx context.Context) ([]*model.Block, error) {
	resp, err := c.client.GetBlocksSubtreesNotSet(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	blocks := make([]*model.Block, 0, len(resp.BlockBytes))

	for _, blockBytes := range resp.BlockBytes {
		block, err := model.NewBlockFromBytes(blockBytes)
		if err != nil {
			return nil, err
		}

		blocks = append(blocks, block)
	}

	return blocks, nil
}

// FSM related endpoints

// GetFSMCurrentState retrieves the current state of the finite state machine.
// This method provides access to the blockchain service's operational state,
// which is managed by a finite state machine (FSM) that coordinates the
// service's lifecycle and processing modes.
//
// The FSM manages critical blockchain service states such as:
// - IDLE: Service is idle and ready for operations
// - RUNNING: Service is actively processing blocks
// - SYNCING: Service is synchronizing with the network
// - STOPPING: Service is gracefully shutting down
// - ERROR: Service has encountered an error condition
//
// The current state information is essential for:
// - Coordinating operations between blockchain components
// - Monitoring service health and operational status
// - Implementing proper shutdown and startup sequences
// - Debugging service state transitions and issues
// - Ensuring proper service coordination in distributed systems
//
// The method first checks the locally cached state for performance, and if
// not available, queries the blockchain service directly via gRPC to retrieve
// the authoritative current state.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//
// Returns:
//   - *FSMStateType: Current state of the blockchain service FSM
//   - error: Any error encountered during state retrieval
func (c *Client) GetFSMCurrentState(ctx context.Context) (*FSMStateType, error) {
	currentState := c.fmsState.Load()
	if currentState != nil {
		return currentState, nil
	}

	state, err := c.client.GetFSMCurrentState(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return &state.State, nil
}

// FetchFSMCurrentState reads the FSM state from the Blockchain service and skips the
// cached state. The cache holds IDLE as a placeholder while the FSM subscription is
// broken or stale, so a reader that must tell a real IDLE from an unknown state uses this.
func (c *Client) FetchFSMCurrentState(ctx context.Context) (*FSMStateType, error) {
	state, err := c.client.GetFSMCurrentState(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return &state.State, nil
}

// IsFSMCurrentState checks if the current FSM state matches the provided state.
func (c *Client) IsFSMCurrentState(ctx context.Context, state FSMStateType) (bool, error) {
	currentState, err := c.GetFSMCurrentState(ctx)
	if err != nil {
		return false, err
	}

	return *currentState == state, nil
}

// WaitForFSMtoTransitionToGivenState waits for the FSM to reach a specific state by
// polling the current state until it matches the target or the context is cancelled.
func (c *Client) WaitForFSMtoTransitionToGivenState(ctx context.Context, targetState FSMStateType) error {
	ticker := time.NewTicker(1 * time.Second) // Re-check the state on each tick.
	defer ticker.Stop()

	for {
		currentState, err := c.GetFSMCurrentState(ctx)
		if err == nil && *currentState == targetState {
			return nil
		}

		if err != nil {
			// Keep polling through transient errors rather than aborting the wait. A
			// state read can fail during the pre-warm window (e.g. a gRPC blip before
			// the FSMState subscription has populated the cache), which on a fresh node
			// spans the whole initial block download. Callers treat a returned error as
			// "stay pessimistic" with no retry, so bailing on a one-off blip would
			// disable the optimization for the process lifetime. Only ctx cancellation
			// below ends the wait.
			c.logger.Debugf("[WaitForFSMtoTransitionToGivenState] state read failed, retrying: %v", err)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// WaitUntilFSMTransitionFromIdleState waits for the FSM to transition from the IDLE state.
// This method blocks until the blockchain service's finite state machine transitions
// away from the IDLE state to any other operational state, providing synchronization
// for coordinated service startup and operational workflows.
//
// The method is essential for:
//   - Coordinating service startup sequences where components must wait for the
//     blockchain service to become active before proceeding
//   - Implementing proper initialization order in distributed systems
//   - Ensuring dependent services don't start processing before blockchain is ready
//   - Synchronizing mining operations with blockchain service availability
//   - Managing graceful service recovery after maintenance or restarts
//
// The method continuously polls the FSM state until it detects a transition away
// from IDLE, then logs the successful transition and returns. This provides a
// reliable synchronization mechanism for service coordination.
//
// Common use cases include:
// - Mining services waiting for blockchain to be ready
// - Transaction processors waiting for blockchain availability
// - Monitoring systems coordinating with blockchain lifecycle
// - Integration tests requiring blockchain service readiness
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//
// Returns:
//   - error: Any error encountered during the wait operation or context cancellation
func (c *Client) WaitUntilFSMTransitionFromIdleState(ctx context.Context) error {
	c.logger.Infof("[Blockchain Client] Waiting for FSM to transition from IDLE state...")

	// Create a context with cancel function to stop the ticker when we're done
	waitCtx, cancelWait := context.WithCancel(ctx)
	defer cancelWait()

	// Start a ticker to log the waiting message every 10 seconds
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	// Use a goroutine to handle the periodic logging
	go func() {
		for {
			select {
			case <-ticker.C:
				c.logger.Infof("[Blockchain Client] Still waiting for FSM to transition from IDLE state...")
			case <-waitCtx.Done():
				return
			}
		}
	}()

	// Wait for the FSM to transition
	_, err := c.client.WaitUntilFSMTransitionFromIdleState(ctx, &emptypb.Empty{})

	// Cancel the ticker context to stop the logging
	cancelWait()

	if err != nil {
		if errors.IsContextError(err) {
			c.logger.Infof("[Blockchain Client] Shutting down during FSM wait")
			return err
		}
		c.logger.Errorf("[Blockchain Client] Failed to wait for FSM transition from IDLE state: %s", err)
		return err
	}

	// Log the new FSM state
	newState, stateErr := c.client.GetFSMCurrentState(ctx, &emptypb.Empty{})
	if stateErr != nil {
		c.logger.Errorf("[Blockchain Client] Failed to get new FSM state after transition: %s", stateErr)
	} else {
		c.logger.Infof("[Blockchain Client] FSM successfully transitioned from IDLE to %v", newState)
	}

	return nil
}

// IsFullyReady checks if the blockchain service is fully operational.
// This method verifies that the blockchain service is ready for normal operations,
// which includes both the FSM being in a non-IDLE state and the subscription
// infrastructure being fully initialized.
func (c *Client) IsFullyReady(ctx context.Context) (bool, error) {
	// Get the current FSM state using our existing method
	// This already considers subscription readiness on the server side
	currentState, err := c.GetFSMCurrentState(ctx)
	if err != nil {
		return false, err
	}

	// Service is ready if FSM is not in IDLE state
	// (The server-side GetFSMCurrentState already ensures subscription readiness)
	isReady := currentState != nil && *currentState != FSMStateIDLE

	c.logger.Debugf("[Blockchain Client] IsFullyReady check - State: %v, Ready: %v", currentState, isReady)
	return isReady, nil
}

// GetFSMCurrentStateForE2ETestMode retrieves the current FSM state for end-to-end testing.
func (c *Client) GetFSMCurrentStateForE2ETestMode() FSMStateType {
	ctx := context.Background()

	currentState, err := c.client.GetFSMCurrentState(ctx, &emptypb.Empty{})
	if err != nil {
		c.logger.Errorf("[Blockchain Client] Failed to get FSM current state: %v", err)
		return FSMStateIDLE
	}

	return currentState.State
}

// SendFSMEvent sends an event to the finite state machine.
func (c *Client) SendFSMEvent(ctx context.Context, event blockchain_api.FSMEventType) error {
	c.logger.Infof("[Blockchain Client] Sending FSM event: %v", event)

	if _, err := c.client.SendFSMEvent(ctx, &blockchain_api.SendFSMEventRequest{
		Event: event,
	}); err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// Run sends a run FSM event to the blockchain service.
func (c *Client) Run(ctx context.Context, source string) error {
	c.logger.Infof("[Blockchain Client] Sending Run event %s", source)

	_, err := c.client.Run(ctx, &emptypb.Empty{})
	if err != nil {
		// Keep transport status available to bounded catchup promotion retries.
		if code := status.Code(err); code == codes.Unavailable || code == codes.DeadlineExceeded {
			return err
		}
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// CatchUpBlocks requests automatic catchup from the blockchain authority.
// Operator IDLE is refused; explicit operator resume uses SendFSMEvent(CATCHUPBLOCKS).
// This method initiates a blockchain synchronization process by transitioning the
// blockchain service's finite state machine to the CATCHING_BLOCKS state, which
// triggers the service to synchronize with the network and catch up on any
// missing blocks.
//
// The method is essential for:
// - Recovering from network disconnections or service downtime
// - Ensuring the local blockchain is synchronized with the network
// - Handling blockchain reorganizations and chain updates
// - Maintaining consensus with the BSV Blockchain network
// - Coordinating synchronization across distributed Teranode components
//
// The server checks authoritative state and reconciles uncertain persistence
// before acknowledging an already-current target state.
//
// This operation is typically used during:
// - Service startup when the local chain may be behind
// - Recovery from network partitions or connectivity issues
// - Automated catch-up processes in distributed deployments
//
// The method communicates with the blockchain service via gRPC to send the
// FSM event that initiates the block catching process.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//
// Returns:
//   - error: Any error encountered during the FSM event transmission
func (c *Client) CatchUpBlocks(ctx context.Context) error {
	c.logger.Infof("[Blockchain Client] Sending Catchup Transactions event")

	_, err := c.client.CatchUpBlocks(ctx, &emptypb.Empty{})
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// ReportPeerFailure reports a peer download failure to the blockchain service.
func (c *Client) ReportPeerFailure(ctx context.Context, hash *chainhash.Hash, peerID string, failureType string, reason string) error {
	// A failure can be about a message whose hash did not parse. The peer is still
	// reported; the notification must carry a 32-byte hash, so send the zero hash.
	if hash == nil {
		hash = &chainhash.Hash{}
	}

	req := &blockchain_api.ReportPeerFailureRequest{
		Hash:        hash[:],
		PeerId:      peerID,
		FailureType: failureType,
		Reason:      reason,
	}

	_, err := c.client.ReportPeerFailure(ctx, req)
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// Idle transitions the blockchain service to the idle state via FSM event.
// This method sends an IDLE event to the blockchain service's finite state machine,
// causing it to transition to the IDLE state where it stops active processing
// and waits for further commands.
//
// The server checks authoritative state and reconciles uncertain persistence
// before acknowledging an already-current target state.
//
// The IDLE state is used for:
// - Graceful shutdown preparation
// - Pausing blockchain processing temporarily
// - Testing scenarios where controlled state transitions are needed
// - Maintenance operations that require the service to be quiescent
//
// This operation is part of the FSM control interface that allows external
// services to coordinate blockchain service state transitions for operational
// and testing purposes.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//
// Returns:
//   - error: Any error encountered during the FSM event transmission
func (c *Client) Idle(ctx context.Context) error {
	c.logger.Infof("[Blockchain Client] Sending IDLE event")

	_, err := c.client.Idle(ctx, &emptypb.Empty{})
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

//
// Legacy Endpoints
//

// GetBlockLocator returns a block locator for the given block header hash and height.
// This method generates a Bitcoin block locator, which is a compact representation
// of the blockchain structure used for efficient synchronization between nodes.
// The locator contains strategically selected block hashes that allow peers to
// quickly identify common ancestors and synchronization points.
//
// A block locator is constructed using an exponential backoff algorithm:
// - Recent blocks are included with high density (every block)
// - Older blocks are included with decreasing density (exponential spacing)
// - This creates an efficient logarithmic structure for chain comparison
//
// The block locator is essential for:
// - Efficient blockchain synchronization between network peers
// - Identifying common ancestors during chain reorganizations
// - Minimizing network traffic during sync operations
// - Supporting the Bitcoin protocol's getblocks and getheaders messages
// - Enabling fast chain comparison without transmitting full block data
//
// The method starts from the specified block header hash and height, then
// works backward through the blockchain to construct the locator array.
// The resulting locator can be used by other nodes to efficiently determine
// which blocks they need to synchronize.
//
// This implementation follows the standard Bitcoin protocol for block locators,
// ensuring compatibility with the broader BSV Blockchain network.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - blockHeaderHash: Hash of the block header to start the locator from
//   - blockHeaderHeight: Height of the starting block header
//
// Returns:
//   - []*chainhash.Hash: Array of block hashes forming the block locator
//   - error: Any error encountered during locator generation
func (c *Client) GetBlockLocator(ctx context.Context, blockHeaderHash *chainhash.Hash, blockHeaderHeight uint32) ([]*chainhash.Hash, error) {
	req := &blockchain_api.GetBlockLocatorRequest{
		Hash:   blockHeaderHash[:],
		Height: blockHeaderHeight,
	}

	resp, err := c.client.GetBlockLocator(ctx, req)
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	locator := make([]*chainhash.Hash, 0, len(resp.Locator))

	for _, hash := range resp.Locator {
		h, err := chainhash.NewHash(hash)
		if err != nil {
			return nil, err
		}

		locator = append(locator, h)
	}

	return locator, nil
}

// LocateBlockHeaders finds block headers using a locator.
// This method implements the Bitcoin protocol's getheaders functionality,
// using a block locator to efficiently find and return a sequence of block
// headers starting from a common ancestor. This is a fundamental operation
// for blockchain synchronization between network peers.
//
// The method works by:
// 1. Taking a block locator (array of strategically selected block hashes)
// 2. Finding the most recent common block hash in the locator
// 3. Returning subsequent block headers up to the specified limits
//
// The locator parameter should be generated using GetBlockLocator() and
// represents the requesting node's view of the blockchain. The method
// finds the latest block hash in the locator that exists in the local
// blockchain, then returns headers starting from the next block.
//
// This operation is essential for:
// - Blockchain synchronization between network peers
// - Implementing the Bitcoin protocol's getheaders message
// - Efficient chain comparison and synchronization
// - Supporting SPV (Simplified Payment Verification) clients
// - Enabling lightweight blockchain synchronization
//
// The method respects both the maxHashes limit and the hashStop parameter:
// - maxHashes limits the total number of headers returned
// - hashStop provides an optional stopping point for the header sequence
// - This prevents excessive network traffic and resource usage
//
// The returned headers are fully deserialized and ready for validation
// and processing by the requesting node.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - locator: Block locator array identifying the requesting node's chain state
//   - hashStop: Optional hash where header retrieval should stop (can be nil)
//   - maxHashes: Maximum number of block headers to return
//
// Returns:
//   - []*model.BlockHeader: Array of block headers starting from the common ancestor
//   - error: Any error encountered during header location and retrieval
func (c *Client) LocateBlockHeaders(ctx context.Context, locator []*chainhash.Hash, hashStop *chainhash.Hash, maxHashes uint32) ([]*model.BlockHeader, error) {
	locatorBytes := make([][]byte, 0, len(locator))
	for _, hash := range locator {
		locatorBytes = append(locatorBytes, hash.CloneBytes())
	}

	req := &blockchain_api.LocateBlockHeadersRequest{
		Locator:   locatorBytes,
		HashStop:  hashStop.CloneBytes(),
		MaxHashes: maxHashes,
	}

	resp, err := c.client.LocateBlockHeaders(ctx, req)
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	blockHeaders := make([]*model.BlockHeader, 0, len(resp.BlockHeaders))

	for _, blockHeaderBytes := range resp.BlockHeaders {
		blockHeader, err := model.NewBlockHeaderFromBytes(blockHeaderBytes)
		if err != nil {
			return nil, err
		}

		blockHeaders = append(blockHeaders, blockHeader)
	}

	return blockHeaders, nil
}

// GetBestHeightAndTime retrieves the current best block height and median time.
func (c *Client) GetBestHeightAndTime(ctx context.Context) (uint32, uint32, error) {
	resp, err := c.client.GetBestHeightAndTime(ctx, &emptypb.Empty{})
	if err != nil {
		return 0, 0, errors.UnwrapGRPC(err)
	}

	return resp.Height, resp.Time, nil
}

// log2FloorMasks defines the masks to use when quickly calculating
// floor(log2(x)) in a constant log2(32) = 5 steps, where x is a uint32, using
// shifts.  They are derived from (2^(2^x) - 1) * (2^(2^x)), for x in 4..0.
var log2FloorMasks = []uint32{0xffff0000, 0xff00, 0xf0, 0xc, 0x2}

// fastLog2Floor calculates and returns floor(log2(x)) in a constant 5 steps.
// This function provides an efficient bit manipulation algorithm to compute the
// floor of the base-2 logarithm of a 32-bit unsigned integer without using
// floating-point operations or expensive mathematical functions.
//
// The algorithm uses a series of bit masks defined in log2FloorMasks to perform
// a binary search-like operation that determines the position of the most
// significant bit in constant time. This is particularly useful for:
// - Block locator generation in blockchain synchronization
// - Efficient power-of-2 calculations
// - Performance-critical bit manipulation operations
// - Reducing memory overhead when only block references are needed
//
// The method works by testing increasingly smaller bit ranges using predefined
// masks, accumulating the position of the highest set bit. This approach
// provides O(1) time complexity regardless of the input value.
//
// Parameters:
//   - n: The 32-bit unsigned integer to compute the floor log2 for
//
// Returns:
//   - uint8: The floor of log2(n), or 0 if n is 0
func fastLog2Floor(n uint32) uint8 {
	rv := uint8(0)
	exponent := uint8(16)

	for i := 0; i < 5; i++ {
		if n&log2FloorMasks[i] != 0 {
			rv += exponent
			n >>= exponent
		}

		exponent >>= 1
	}

	return rv
}

// SetBlockProcessedAt sets or clears the processed_at timestamp for a block.
// This method manages the processing timestamp metadata for blocks in the blockchain,
// which is used to track when blocks have been fully processed by the system.
//
// The processed_at timestamp serves several important purposes:
// - Tracking block processing completion for monitoring and metrics
// - Identifying blocks that may need reprocessing after system restarts
// - Supporting recovery operations and state consistency checks
// - Enabling performance analysis of block processing pipelines
//
// The method supports two modes of operation:
// 1. Setting timestamp: Records the current time as the processing completion time
// 2. Clearing timestamp: Removes the timestamp to mark the block as unprocessed
//
// This functionality is particularly important in the Teranode architecture where
// blocks undergo multiple processing stages and the system needs to track which
// blocks have completed all processing steps.
//
// Parameters:
//   - ctx: Context for the operation with timeout and cancellation support
//   - blockHash: Hash of the block to update the processing timestamp for
//   - clear: Optional boolean parameter; if true, clears the timestamp instead of setting it
//
// Returns:
//   - error: Any error encountered during the timestamp update operation
func (c *Client) SetBlockProcessedAt(ctx context.Context, blockHash *chainhash.Hash, clear ...bool) error {
	c.logger.Debugf("[Blockchain Client] Setting block processed at timestamp for %s, clear=%v", blockHash, clear)

	req := &blockchain_api.SetBlockProcessedAtRequest{
		BlockHash: blockHash[:],
	}

	if len(clear) > 0 {
		req.Clear = clear[0]
	}

	_, err := c.client.SetBlockProcessedAt(ctx, req)
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// SetBlockPersistedAt updates the persisted_at timestamp for a block.
// This marks the block as having been persisted to blob storage.
func (c *Client) SetBlockPersistedAt(ctx context.Context, blockHash *chainhash.Hash) error {
	_, err := c.client.SetBlockPersistedAt(ctx, &blockchain_api.SetBlockPersistedAtRequest{
		BlockHash: blockHash.CloneBytes(),
	})

	return err
}

// GetBlocksNotPersisted retrieves blocks that haven't been persisted to blob storage yet.
func (c *Client) GetBlocksNotPersisted(ctx context.Context, limit int) ([]*model.Block, error) {
	resp, err := c.client.GetBlocksNotPersisted(ctx, &blockchain_api.GetBlocksNotPersistedRequest{
		Limit: int32(limit),
	})
	if err != nil {
		return nil, err
	}

	blocks := make([]*model.Block, len(resp.BlockBytes))

	for i, blockBytes := range resp.BlockBytes {
		block, err := model.NewBlockFromBytes(blockBytes)
		if err != nil {
			return nil, errors.NewProcessingError("failed to deserialize block", err)
		}
		blocks[i] = block
	}

	return blocks, nil
}

// ScheduleBlobDeletion schedules a blob for deletion at a specific block height.
func (c *Client) ScheduleBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType storetypes.BlobStoreType, deleteAtHeight uint32) (int64, bool, error) {
	return c.scheduleBlobDeletion(ctx, blobKey, fileType, storeType, deleteAtHeight, false)
}

// ScheduleBlobDeletionKeepingLater schedules a blob's deletion at deleteAtHeight, or keeps an
// existing one that is due later, in one store statement. A blockchain service that predates it
// replaces the height, as ScheduleBlobDeletion does.
func (c *Client) ScheduleBlobDeletionKeepingLater(ctx context.Context, blobKey []byte, fileType string, storeType storetypes.BlobStoreType, deleteAtHeight uint32) (int64, bool, error) {
	return c.scheduleBlobDeletion(ctx, blobKey, fileType, storeType, deleteAtHeight, true)
}

func (c *Client) scheduleBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType storetypes.BlobStoreType, deleteAtHeight uint32, keepLater bool) (int64, bool, error) {
	resp, err := c.client.ScheduleBlobDeletion(ctx, &blockchain_api.ScheduleBlobDeletionRequest{
		BlobKey:        blobKey,
		FileType:       fileType,
		StoreType:      int32(storeType),
		DeleteAtHeight: deleteAtHeight,
		KeepLater:      keepLater,
	})
	if err != nil {
		return 0, false, errors.UnwrapGRPC(err)
	}

	return resp.DeletionId, resp.Scheduled, nil
}

// CancelBlobDeletion cancels a previously scheduled blob deletion.
func (c *Client) CancelBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType storetypes.BlobStoreType) (bool, error) {
	resp, err := c.client.CancelBlobDeletion(ctx, &blockchain_api.CancelBlobDeletionRequest{
		BlobKey:   blobKey,
		FileType:  fileType,
		StoreType: int32(storeType),
	})
	if err != nil {
		return false, errors.UnwrapGRPC(err)
	}

	return resp.Cancelled, nil
}

// ExtendBlobDeletion moves a blob's scheduled deletion later. It never schedules one.
func (c *Client) ExtendBlobDeletion(ctx context.Context, blobKey []byte, fileType string, storeType storetypes.BlobStoreType, deleteAtHeight uint32) (bool, error) {
	resp, err := c.client.ExtendBlobDeletion(ctx, &blockchain_api.ExtendBlobDeletionRequest{
		BlobKey:        blobKey,
		FileType:       fileType,
		StoreType:      int32(storeType),
		DeleteAtHeight: deleteAtHeight,
	})
	if err != nil {
		return false, errors.UnwrapGRPC(err)
	}

	return resp.Extended, nil
}

// ListScheduledDeletions lists scheduled blob deletions with optional filtering.
func (c *Client) ListScheduledDeletions(ctx context.Context, minHeight, maxHeight uint32, storeType storetypes.BlobStoreType, filterByStore bool, limit, offset int) ([]*blockchain_api.ScheduledDeletion, int, error) {
	resp, err := c.client.ListScheduledDeletions(ctx, &blockchain_api.ListScheduledDeletionsRequest{
		MinHeight:     minHeight,
		MaxHeight:     maxHeight,
		StoreType:     int32(storeType),
		FilterByStore: filterByStore,
		Limit:         int32(limit),
		Offset:        int32(offset),
	})
	if err != nil {
		return nil, 0, errors.UnwrapGRPC(err)
	}

	return resp.Deletions, int(resp.TotalCount), nil
}

// GetPendingBlobDeletions retrieves blob deletions ready for processing at a specific height.
func (c *Client) GetPendingBlobDeletions(ctx context.Context, height uint32, limit int) ([]*blockchain_api.ScheduledDeletion, error) {
	resp, err := c.client.GetPendingBlobDeletions(ctx, &blockchain_api.GetPendingBlobDeletionsRequest{
		Height: height,
		Limit:  int32(limit),
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return resp.Deletions, nil
}

// RemoveBlobDeletion removes a blob deletion from the schedule.
func (c *Client) RemoveBlobDeletion(ctx context.Context, deletionID int64) error {
	_, err := c.client.RemoveBlobDeletion(ctx, &blockchain_api.RemoveBlobDeletionRequest{
		DeletionId: deletionID,
	})
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// IncrementBlobDeletionRetry increments the retry counter for a failed blob deletion.
func (c *Client) IncrementBlobDeletionRetry(ctx context.Context, deletionID int64, maxRetries int) (bool, int, error) {
	resp, err := c.client.IncrementBlobDeletionRetry(ctx, &blockchain_api.IncrementBlobDeletionRetryRequest{
		DeletionId: deletionID,
		MaxRetries: int32(maxRetries),
	})
	if err != nil {
		return false, 0, errors.UnwrapGRPC(err)
	}

	return resp.ShouldRemove, int(resp.NewRetryCount), nil
}

// CompleteBlobDeletions completes multiple blob deletions in a single batch call.
func (c *Client) CompleteBlobDeletions(ctx context.Context, completedIDs []int64, failedIDs []int64, maxRetries int) (int, int, error) {
	resp, err := c.client.CompleteBlobDeletions(ctx, &blockchain_api.CompleteBlobDeletionsRequest{
		CompletedIds: completedIDs,
		FailedIds:    failedIDs,
		MaxRetries:   int32(maxRetries),
	})
	if err != nil {
		return 0, 0, errors.UnwrapGRPC(err)
	}

	return int(resp.RemovedCount), int(resp.RetryIncrementedCount), nil
}

// AcquireBlobDeletionBatch acquires a batch of deletions with locking.
func (c *Client) AcquireBlobDeletionBatch(ctx context.Context, height uint32, limit int, lockTimeoutSeconds int, excludeStoreTypes []storetypes.BlobStoreType) (string, []*blockchain_api.ScheduledDeletion, error) {
	var excluded []int32
	if len(excludeStoreTypes) > 0 {
		excluded = make([]int32, len(excludeStoreTypes))
		for i, storeType := range excludeStoreTypes {
			excluded[i] = int32(storeType)
		}
	}

	resp, err := c.client.AcquireBlobDeletionBatch(ctx, &blockchain_api.AcquireBlobDeletionBatchRequest{
		Height:             height,
		Limit:              int32(limit),
		LockTimeoutSeconds: int32(lockTimeoutSeconds),
		ExcludeStoreTypes:  excluded,
	})
	if err != nil {
		return "", nil, errors.UnwrapGRPC(err)
	}

	return resp.BatchToken, resp.Deletions, nil
}

// CompleteBlobDeletionBatch completes a previously acquired batch.
func (c *Client) CompleteBlobDeletionBatch(ctx context.Context, batchToken string, completedIDs []int64, failedIDs []int64, maxRetries int) error {
	_, err := c.client.CompleteBlobDeletionBatch(ctx, &blockchain_api.CompleteBlobDeletionBatchRequest{
		BatchToken:   batchToken,
		CompletedIds: completedIDs,
		FailedIds:    failedIDs,
		MaxRetries:   int32(maxRetries),
	})
	if err != nil {
		return errors.UnwrapGRPC(err)
	}

	return nil
}

// GetMedianTimePastForHeights returns the MTP for one or more block heights.
func (c *Client) GetMedianTimePastForHeights(ctx context.Context, heights []uint32) ([]uint32, error) {
	resp, err := c.client.GetMedianTimePastByHeights(ctx, &blockchain_api.GetMedianTimePastByHeightsRequest{
		Heights: heights,
	})
	if err != nil {
		return nil, errors.UnwrapGRPC(err)
	}

	return resp.MedianTimePast, nil
}

// GetMedianTimePastRange returns the MTP values for all blocks in [fromHeight, toHeight].
// Returns a dense slice where result[i] = MTP for height (fromHeight + i).
// Internally builds a full heights array to reuse the existing GetMedianTimePastByHeights RPC,
// with up to four concurrent requests.
//
// The request is chunked client-side into batches of at most
// maxMedianTimePastHeightsPerRequest: GetMedianTimePastByHeights rejects any
// single request above that count (an unauthenticated-RPC DoS bound), but a
// first-party caller can legitimately need MTP for the entire chain in one
// logical call - most notably the validator's MTP pre-load, which asks for
// [0, blockHeight] on its first invocation after startup. Chunking here keeps
// the server-side cap meaningful without breaking that caller.
func (c *Client) GetMedianTimePastRange(ctx context.Context, fromHeight, toHeight uint32) ([]uint32, error) {
	if toHeight < fromHeight {
		return []uint32{}, nil
	}

	count := uint64(toHeight) - uint64(fromHeight) + 1
	result := make([]uint32, count)
	chunkSize := uint64(maxMedianTimePastHeightsPerRequest(c.settings))
	group, fetchCtx := errgroup.WithContext(ctx)
	// Keep startup latency bounded without issuing a whole-chain burst of RPCs.
	group.SetLimit(4)
	for offset := uint64(0); offset < count; offset += chunkSize {
		if fetchCtx.Err() != nil {
			break
		}
		end := offset + chunkSize
		if end > count {
			end = count
		}
		start := uint32(uint64(fromHeight) + offset)
		output := result[offset:end]
		group.Go(func() error { return c.fetchMedianTimePastChunk(fetchCtx, start, output) })
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// A smaller server cap must degrade to extra requests instead of stopping
// validation. Retry only range-size rejections, down to a single height.
func (c *Client) fetchMedianTimePastChunk(ctx context.Context, start uint32, output []uint32) error {
	heights := make([]uint32, len(output))
	for i := range heights {
		heights[i] = start + uint32(i)
	}
	resp, err := c.client.GetMedianTimePastByHeights(ctx, &blockchain_api.GetMedianTimePastByHeightsRequest{Heights: heights})
	if err != nil {
		if status.Code(err) == codes.InvalidArgument && len(output) > 1 {
			half := len(output) / 2
			if err := c.fetchMedianTimePastChunk(ctx, start, output[:half]); err != nil {
				return err
			}
			return c.fetchMedianTimePastChunk(ctx, start+uint32(half), output[half:])
		}
		return errors.UnwrapGRPC(err)
	}
	if resp == nil || len(resp.MedianTimePast) != len(output) {
		return errors.NewProcessingError("GetMedianTimePastByHeights returned an unexpected number of values")
	}
	copy(output, resp.MedianTimePast)
	return nil
}

// maxMedianTimePastHeightsPerRequest returns the per-request chunk size used
// by GetMedianTimePastRange, mirroring the server-side
// BlockChain.MaxMedianTimePastHeights bound. If settings differ across processes,
// fetchMedianTimePastChunk retries with smaller batches. Falls back to the default
// when settings is nil or unset.
func maxMedianTimePastHeightsPerRequest(tSettings *settings.Settings) uint32 {
	const defaultMaxMedianTimePastHeights = 10000

	if tSettings == nil || tSettings.BlockChain.MaxMedianTimePastHeights <= 0 {
		return defaultMaxMedianTimePastHeights
	}

	configured := uint64(tSettings.BlockChain.MaxMedianTimePastHeights)
	if configured > uint64(^uint32(0)) {
		return ^uint32(0)
	}
	return uint32(configured) //nolint:gosec // bounded above before conversion
}

// NewLaneClient returns the blockchain client a lane allocator takes its lease through. The
// allocator owns it and closes it after it releases its lease.
//
// It is built on a context that ctx's cancel does not reach. A client closes its connection when
// its context ends, and a process cancels its context before it closes its clients, so on ctx the
// release at shutdown would go out over a closed connection and the lease would lapse instead.
// Close still ends the client's subscription, so nothing outlives the allocator.
//
// Only the client's lifetime is detached. Its startup calls (the health check and the API key
// check) still end when ctx does, so a blockchain service that accepts the connection and never
// answers holds up a process that is shutting down only for NewClient's retry backoff, which
// does not watch ctx: about 6 s with the default blockchain_maxRetries and blockchain_retrySleep.
func NewLaneClient(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings) (ClientI, error) {
	life, cancel := context.WithCancel(context.WithoutCancel(ctx))
	stop := context.AfterFunc(ctx, cancel)

	client, err := NewClient(life, logger, tSettings, "lane")

	if !stop() {
		// ctx ended while the client was starting, so the process is shutting down.
		cancel()

		if err == nil {
			_ = client.(*Client).Close()
			err = errors.NewContextCanceledError("lane client start cut short by shutdown", ctx.Err())
		}

		return nil, err
	}

	if err != nil {
		cancel()
		return nil, err
	}

	return client, nil
}
