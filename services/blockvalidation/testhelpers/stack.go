package testhelpers

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockchain/blockchain_api"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	blobmemory "github.com/bsv-blockchain/teranode/stores/blob/memory"
	blockchainstore "github.com/bsv-blockchain/teranode/stores/blockchain"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	utxosql "github.com/bsv-blockchain/teranode/stores/utxo/sql"
	"github.com/bsv-blockchain/teranode/ulogger"
	inmemorykafka "github.com/bsv-blockchain/teranode/util/kafka/in_memory_kafka"
	"github.com/bsv-blockchain/teranode/util/test"
	"github.com/bsv-blockchain/teranode/util/test/fault"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Stack is the real dependency stack a Block Validation test runs against: a sqlitememory
// blockchain store under a LocalClient, a sqlitememory UTXO store, in-memory blob stores and,
// optionally, an in-memory Kafka invalid-blocks topic. Nothing is mocked. With WithFaults every
// store and the client are wrapped in fault decorators sharing one plan.
//
// The fields are the dependencies to hand to NewBlockValidation (or to a test's own harness).
// When faults are enabled they are the decorated values; the Inner* fields hold the real ones,
// for setup and assertions that must not be faulted or logged. With faults, InnerBlockchain and
// Blockchain are separate LocalClients, each with its own subscribers: a block added through
// one notifies only the subscribers of that one. Without faults they are the same client.
type Stack struct {
	Ctx      context.Context
	Logger   ulogger.Logger
	Settings *settings.Settings

	// Plan is the fault plan shared by every decorator, or nil without WithFaults.
	Plan *fault.Plan

	Blockchain      blockchain.ClientI
	BlockchainStore blockchainstore.Store
	UTXOStore       utxo.Store
	SubtreeStore    blob.Store
	TxStore         blob.Store
	BlockStore      blob.Store

	InnerBlockchain      blockchain.ClientI
	InnerBlockchainStore blockchainstore.Store
	InnerUTXOStore       utxo.Store
	InnerSubtreeStore    blob.Store
	InnerTxStore         blob.Store
	InnerBlockStore      blob.Store

	// InvalidBlocks captures the invalid-blocks topic, or is nil without WithInvalidBlocksTopic.
	InvalidBlocks *KafkaCapture

	// FSM is the blockchain service that owns the FSM, or nil without WithFSM.
	FSM *blockchain.Blockchain
}

type stackConfig struct {
	plan          *fault.Plan
	settings      []func(*settings.Settings)
	invalidBlocks bool
	fsmState      *blockchain.FSMStateType
}

// StackOption configures NewStack.
type StackOption func(*stackConfig)

// WithFaults wraps every store and the blockchain client in fault decorators sharing plan.
// The LocalClient is built over the decorated blockchain store, so a store fault also surfaces
// through the client, and the plan's log shows both calls in order.
func WithFaults(plan *fault.Plan) StackOption {
	return func(c *stackConfig) { c.plan = plan }
}

// WithSettings adjusts the test settings before any store is built.
func WithSettings(fn func(*settings.Settings)) StackOption {
	return func(c *stackConfig) { c.settings = append(c.settings, fn) }
}

// WithInvalidBlocksTopic points the invalid-blocks Kafka producer at a per-test in-memory
// topic and captures what is published to it, so a test asserts on the real producer path
// instead of a producer mock.
func WithInvalidBlocksTopic() StackOption {
	return func(c *stackConfig) { c.invalidBlocks = true }
}

// WithFSM runs the blockchain service's FSM over the stack's blockchain store, starting in
// state, and routes the client's FSM calls to it. A LocalClient alone always reports RUNNING
// and ignores every FSM event. The FSM is the Stack's FSM field.
func WithFSM(state blockchain.FSMStateType) StackOption {
	return func(c *stackConfig) { c.fsmState = &state }
}

var stackSeq atomic.Int64

// uniqueName returns a name unique within the process, derived from the test name, for
// sqlitememory databases and Kafka topics (both are shared process-wide by name).
func uniqueName(t testing.TB) string {
	name := strings.NewReplacer("/", "_", " ", "_", "#", "_").Replace(t.Name())
	return fmt.Sprintf("%s_%d", name, stackSeq.Add(1))
}

// NewStack builds the stack and registers its cleanup on t.
func NewStack(t testing.TB, opts ...StackOption) *Stack {
	t.Helper()

	var cfg stackConfig
	for _, o := range opts {
		o(&cfg)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	logger := ulogger.NewErrorTestLogger(t)
	tSettings := test.CreateBaseTestSettings(t)

	name := uniqueName(t)

	var capture *KafkaCapture
	if cfg.invalidBlocks {
		capture = newKafkaCapture(t, ctx, "invalid_blocks_"+name)
		tSettings.Kafka.InvalidBlocks = capture.Topic
		tSettings.Kafka.InvalidBlocksConfig = capture.URL
	}

	for _, fn := range cfg.settings {
		fn(tSettings)
	}

	utxoURL, err := url.Parse("sqlitememory:///" + name)
	require.NoError(t, err)

	innerUTXO, err := utxosql.New(ctx, logger, tSettings, utxoURL)
	require.NoError(t, err)

	t.Cleanup(func() { _ = innerUTXO.Close(context.Background()) })

	innerChainStore, err := blockchainstore.NewStore(logger, &url.URL{Scheme: "sqlitememory"}, tSettings)
	require.NoError(t, err)
	t.Cleanup(func() {
		logger.Shutdown()
		_ = innerChainStore.Close(context.Background())
	})

	innerSubtrees := blobmemory.New()
	innerTx := blobmemory.New()
	innerBlock := blobmemory.New()

	s := &Stack{
		Ctx:                  ctx,
		Logger:               logger,
		Settings:             tSettings,
		Plan:                 cfg.plan,
		InnerBlockchainStore: innerChainStore,
		InnerUTXOStore:       innerUTXO,
		InnerSubtreeStore:    innerSubtrees,
		InnerTxStore:         innerTx,
		InnerBlockStore:      innerBlock,
		BlockchainStore:      innerChainStore,
		UTXOStore:            innerUTXO,
		SubtreeStore:         innerSubtrees,
		TxStore:              innerTx,
		BlockStore:           innerBlock,
		InvalidBlocks:        capture,
	}

	if cfg.plan != nil {
		s.BlockchainStore = fault.NewBlockchainStore(innerChainStore, cfg.plan)
		s.UTXOStore = fault.NewUTXOStore(innerUTXO, cfg.plan)
		s.SubtreeStore = fault.NewBlobStore(innerSubtrees, cfg.plan)
		s.TxStore = fault.NewBlobStore(s.TxStore, cfg.plan)
		s.BlockStore = fault.NewBlobStore(s.BlockStore, cfg.plan)
	}

	// The real client reads the inner store, so setup through it is never faulted.
	s.InnerBlockchain, err = blockchain.NewLocalClient(logger, tSettings, innerChainStore, nil, nil)
	require.NoError(t, err)

	if cfg.fsmState != nil {
		s.FSM, err = blockchain.New(ctx, logger, tSettings, innerChainStore, nil, cfg.fsmState.String())
		require.NoError(t, err)
		require.NoError(t, s.FSM.Init(ctx))
		s.FSM.SetSubscriptionManagerReadyForTesting(true)

		s.InnerBlockchain = FSMClient{ClientI: s.InnerBlockchain, FSM: s.FSM}
	}

	s.Blockchain = s.InnerBlockchain

	if cfg.plan != nil {
		var client blockchain.ClientI

		client, err = blockchain.NewLocalClient(logger, tSettings, s.BlockchainStore, nil, nil)
		require.NoError(t, err)

		if s.FSM != nil {
			client = FSMClient{ClientI: client, FSM: s.FSM}
		}

		s.Blockchain = fault.NewBlockchainClient(client, cfg.plan)
	}

	return s
}

// FSMClient routes a client's FSM calls to the blockchain service in process, the way the gRPC
// client routes them to the service over the network. Every other call goes to the wrapped
// client. Errors come back unwrapped from their gRPC form, as the gRPC client returns them.
type FSMClient struct {
	blockchain.ClientI
	FSM *blockchain.Blockchain
}

// GetFSMCurrentState returns the service's current state.
func (c FSMClient) GetFSMCurrentState(ctx context.Context) (*blockchain.FSMStateType, error) {
	resp, err := c.FSM.GetFSMCurrentState(ctx, &emptypb.Empty{})
	if err != nil {
		return nil, unwrapGRPC(err)
	}

	return &resp.State, nil
}

// unwrapGRPC returns a nil error for nil; errors.UnwrapGRPC returns a typed nil pointer.
func unwrapGRPC(err error) error {
	if err == nil {
		return nil
	}

	return errors.UnwrapGRPC(err)
}

// IsFSMCurrentState reports whether the service is in state.
func (c FSMClient) IsFSMCurrentState(ctx context.Context, state blockchain.FSMStateType) (bool, error) {
	current, err := c.GetFSMCurrentState(ctx)
	if err != nil {
		return false, err
	}

	return *current == state, nil
}

// GetFSMCurrentStateForE2ETestMode returns the service's current state, or IDLE if it cannot
// be read.
func (c FSMClient) GetFSMCurrentStateForE2ETestMode() blockchain.FSMStateType {
	current, err := c.GetFSMCurrentState(context.Background())
	if err != nil {
		return blockchain.FSMStateIDLE
	}

	return *current
}

// WaitForFSMtoTransitionToGivenState polls the service until it is in state.
func (c FSMClient) WaitForFSMtoTransitionToGivenState(ctx context.Context, state blockchain.FSMStateType) error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		if ok, err := c.IsFSMCurrentState(ctx, state); err == nil && ok {
			return nil
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// WaitUntilFSMTransitionFromIdleState blocks until the service has left IDLE.
func (c FSMClient) WaitUntilFSMTransitionFromIdleState(ctx context.Context) error {
	_, err := c.FSM.WaitUntilFSMTransitionFromIdleState(ctx, &emptypb.Empty{})
	return unwrapGRPC(err)
}

// IsFullyReady reports whether the service has left IDLE with subscriptions ready.
func (c FSMClient) IsFullyReady(ctx context.Context) (bool, error) {
	return c.FSM.IsFullyReady(ctx)
}

// Run is the automatic promotion to RUNNING, refused from IDLE.
func (c FSMClient) Run(ctx context.Context, _ string) error {
	_, err := c.FSM.Run(ctx, &emptypb.Empty{})
	return unwrapGRPC(err)
}

// CatchUpBlocks is the automatic entry to CATCHINGBLOCKS, refused from IDLE.
func (c FSMClient) CatchUpBlocks(ctx context.Context) error {
	_, err := c.FSM.CatchUpBlocks(ctx, &emptypb.Empty{})
	return unwrapGRPC(err)
}

// Idle moves the service to IDLE, as an operator stop does.
func (c FSMClient) Idle(ctx context.Context) error {
	_, err := c.FSM.Idle(ctx, &emptypb.Empty{})
	return unwrapGRPC(err)
}

// SendFSMEvent sends an explicit event, as an operator does.
func (c FSMClient) SendFSMEvent(ctx context.Context, event blockchain.FSMEventType) error {
	_, err := c.FSM.SendFSMEvent(ctx, &blockchain_api.SendFSMEventRequest{Event: event})
	return unwrapGRPC(err)
}

// NotifyingClient sends the notifications the blockchain service's gRPC server sends and a
// LocalClient does not: BlockSubtreesSet after SetBlockSubtreesSet, Block and BlockMinedUnset
// after InvalidateBlock, and Block after RevalidateBlock. It sends them through the wrapped
// client's SendNotification, so a fault plan on that client can drop one, and like the server
// it ignores a failed send.
type NotifyingClient struct {
	blockchain.ClientI
}

// SetBlockSubtreesSet implements blockchain.ClientI.
func (c NotifyingClient) SetBlockSubtreesSet(ctx context.Context, blockHash *chainhash.Hash) error {
	if err := c.ClientI.SetBlockSubtreesSet(ctx, blockHash); err != nil {
		return err
	}

	c.notify(ctx, model.NotificationType_BlockSubtreesSet, blockHash)

	return nil
}

// InvalidateBlock implements blockchain.ClientI.
func (c NotifyingClient) InvalidateBlock(ctx context.Context, blockHash *chainhash.Hash) ([]chainhash.Hash, error) {
	invalidated, err := c.ClientI.InvalidateBlock(ctx, blockHash)
	if err != nil {
		return nil, err
	}

	c.notify(ctx, model.NotificationType_Block, blockHash)
	c.notify(ctx, model.NotificationType_BlockMinedUnset, blockHash)

	return invalidated, nil
}

// RevalidateBlock implements blockchain.ClientI.
func (c NotifyingClient) RevalidateBlock(ctx context.Context, blockHash *chainhash.Hash) error {
	if err := c.ClientI.RevalidateBlock(ctx, blockHash); err != nil {
		return err
	}

	c.notify(ctx, model.NotificationType_Block, blockHash)

	return nil
}

func (c NotifyingClient) notify(ctx context.Context, kind model.NotificationType, blockHash *chainhash.Hash) {
	_ = c.SendNotification(ctx, &blockchain_api.Notification{Type: kind, Hash: blockHash.CloneBytes()})
}

// NewPeer starts an HTTP server standing in for a peer's DataHub and closes it when the test
// ends. Its URL is the base URL Block Validation fetches from.
func NewPeer(t testing.TB, handler http.Handler) *httptest.Server {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	return srv
}

// KafkaCapture records the messages published to one in-memory Kafka topic. The broker hands
// them over through a 100-message buffer and drops a message when it is full, so a burst of more
// than 100 messages published faster than the capture drains them can lose some.
type KafkaCapture struct {
	Topic string
	URL   *url.URL

	mu       sync.Mutex
	messages []*inmemorykafka.Message
	arrived  chan struct{}
}

func newKafkaCapture(t testing.TB, ctx context.Context, topic string) *KafkaCapture {
	t.Helper()

	topicURL, err := url.Parse("memory://localhost/" + topic)
	require.NoError(t, err)

	c := &KafkaCapture{Topic: topic, URL: topicURL, arrived: make(chan struct{}, 1)}

	broker := inmemorykafka.GetSharedBroker()
	group := inmemorykafka.NewInMemoryConsumerGroup(broker, topic, topic+"_capture")

	go func() { _ = group.Consume(ctx, []string{topic}, c) }()

	t.Cleanup(func() {
		_ = group.Close()
		broker.DropTopic(topic)
	})

	// The broker drops messages produced before a consumer registers.
	require.Eventually(t, func() bool { return broker.HasConsumer(topic) }, 5*time.Second, time.Millisecond,
		"capture consumer for %s never registered", topic)

	return c
}

// Messages returns a copy of the messages captured so far.
func (c *KafkaCapture) Messages() []*inmemorykafka.Message {
	c.mu.Lock()
	defer c.mu.Unlock()

	out := make([]*inmemorykafka.Message, len(c.messages))
	copy(out, c.messages)

	return out
}

// WaitFor waits until at least n messages have been captured and returns them, failing the
// test after timeout.
func (c *KafkaCapture) WaitFor(t testing.TB, n int, timeout time.Duration) []*inmemorykafka.Message {
	t.Helper()

	deadline := time.After(timeout)

	for {
		if msgs := c.Messages(); len(msgs) >= n {
			return msgs
		}

		select {
		case <-c.arrived:
		case <-deadline:
			require.FailNow(t, "timed out waiting for Kafka messages", "topic %s: want %d, got %d", c.Topic, n, len(c.Messages()))
		}
	}
}

// Setup implements inmemorykafka.ConsumerGroupHandler.
func (c *KafkaCapture) Setup(inmemorykafka.ConsumerGroupSession) error { return nil }

// Cleanup implements inmemorykafka.ConsumerGroupHandler.
func (c *KafkaCapture) Cleanup(inmemorykafka.ConsumerGroupSession) error { return nil }

// ConsumeClaim implements inmemorykafka.ConsumerGroupHandler.
func (c *KafkaCapture) ConsumeClaim(session inmemorykafka.ConsumerGroupSession, claim inmemorykafka.ConsumerGroupClaim) error {
	// Messages starts a new reader of the topic on every call, so take the channel once.
	messages := claim.Messages()

	for {
		select {
		case msg, ok := <-messages:
			if !ok {
				return nil
			}

			c.mu.Lock()
			c.messages = append(c.messages, msg)
			c.mu.Unlock()

			select {
			case c.arrived <- struct{}{}:
			default:
			}
		case <-session.Context().Done():
			return nil
		}
	}
}
