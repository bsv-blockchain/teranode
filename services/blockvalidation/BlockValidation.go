// Package blockvalidation implements block validation for BSV Blockchain nodes in Teranode.
//
// This package provides the core functionality for validating Bitcoin blocks, managing block subtrees,
// and processing transaction metadata. It is designed for high-performance operation at scale,
// supporting features like:
//
// - Concurrent block validation with optimistic mining support
// - Subtree-based block organization and validation
// - Transaction metadata caching and management
// - Automatic chain catchup when falling behind
// - Integration with Kafka for distributed operation
//
// The package exposes gRPC interfaces for block validation operations,
// making it suitable for use in distributed Teranode deployments.
package blockvalidation

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"io/fs"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	txmap "github.com/bsv-blockchain/go-tx-map"
	"github.com/bsv-blockchain/teranode/errors"
	p2pconstants "github.com/bsv-blockchain/teranode/interfaces/p2p"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockassembly"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation/catchup"
	"github.com/bsv-blockchain/teranode/services/subtreevalidation"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	bloboptions "github.com/bsv-blockchain/teranode/stores/blob/options"
	blockchainoptions "github.com/bsv-blockchain/teranode/stores/blockchain/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/bump"
	"github.com/bsv-blockchain/teranode/util/expiringmap"
	"github.com/bsv-blockchain/teranode/util/kafka"
	kafkamessage "github.com/bsv-blockchain/teranode/util/kafka/kafka_message"
	"github.com/bsv-blockchain/teranode/util/retry"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/ordishs/gocore"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"
)

const (
	logValidateBlockGetBlockHeaders      = "[ValidateBlock][%s] GetBlockHeaders"
	logValidateBlockSetExistsCacheFailed = "[ValidateBlock][%s] failed to set block exists cache: %s"
)

// ValidateBlockOptions provides optional parameters for block validation.
// This is primarily used during catchup to optimize performance by reusing
// cached data rather than fetching it repeatedly.
type ValidateBlockOptions struct {
	// CachedHeaders provides pre-fetched headers to avoid redundant database queries.
	// When provided, ValidateBlock will use these headers instead of fetching them.
	CachedHeaders []*model.BlockHeader

	// IsCatchupMode indicates the block is being validated during catchup.
	// This enables optimizations like reduced logging and header reuse.
	IsCatchupMode bool

	// DisableOptimisticMining overrides the global optimistic mining setting.
	// This is typically set to true during catchup for better performance.
	DisableOptimisticMining bool

	// IsRevalidation indicates this is a revalidation of an invalid block.
	// When true, skips existence check and clears invalid flag after successful validation.
	IsRevalidation bool

	// IsRequeuedRetry marks an attempt that the revalidation worker started for a block that
	// failed BEFORE it was stored. It stops that retry from enqueuing itself again, and it makes
	// the retry return at once, without waiting, when another validation still owns the
	// block's validation slot or holds its write gate. It must NOT be confused with IsRevalidation, which asserts
	// the block is already on the chain and marked invalid, a precondition this path does not meet.
	IsRequeuedRetry bool

	// PeerID is the P2P peer identifier used for reputation tracking.
	// This is used to track peer behavior during subtree validation.
	PeerID string

	// HeaderProven is legacy netsync's proof that the block's hash sits in a header run that a
	// matched hardcoded checkpoint commits (headerCache.Proven). It is the same proof the unified
	// below-checkpoint route rests on, and it counts as checkpoint ancestry
	// (checkpointConfirmedAncestor). That gates the coinbase no-inflation skip and, with
	// OutpointOnlyBelowCheckpoint on, the validOrderAndBlessed skip, for every proven legacy block
	// that takes full validation. Every caller other than netsync leaves it false.
	HeaderProven bool

	// KeepBlockAssemblyHandoff asks subtree validation to hand the block's unseen transactions
	// to block assembly even though the FSM is in CATCHINGBLOCKS. Catchup sets it for a short
	// run that started from RUNNING, so a fork block's transactions reach the pool exactly as
	// they would had the block arrived on the normal path (issue 2067).
	KeepBlockAssemblyHandoff bool
}

// validationResult holds the result of a block validation for sharing between goroutines
type validationResult struct {
	done chan struct{} // Closed when validation completes
	err  error         // The validation result
	mu   sync.RWMutex  // Protects err

	// settled is closed after done, once the settle hook has run. Until then the block still
	// counts as validating, so children held behind it are not started before they have their
	// class. Nil in literals built by tests, which then fall back to done.
	settled chan struct{}
}

// validationDoneHooks run after a block's validation result is published: settle with the block
// and its validation error, then wake once the attempt has settled. A caller still waiting on the
// block keeps it counting as validating. The last one to leave also calls wake, from its own
// goroutine, which can be before the attempt has settled.
type validationDoneHooks struct {
	settle func(*chainhash.Hash, error)
	wake   func()
}

const (
	// setMinedMaxRetries caps consecutive setTxMined retries for the same block
	// hash before the worker bails out with a manual_intervention_required log
	// marker. Sized so the total backoff (1s+2s+4s+8s + 6×16s = 111s) gives a
	// transient I/O blip room to recover but doesn't burn a CPU forever on an
	// unrecoverable coverage-postcondition violation (e.g. historical-corrupt
	// block_ids state from pre-PR-850 bugs).
	setMinedMaxRetries = 10

	// setMinedBaseBackoff is the first sleep before the second attempt.
	setMinedBaseBackoff = 1 * time.Second

	// setMinedMaxBackoff caps the per-retry sleep once exponential doubling
	// would exceed it (after attempt 5).
	setMinedMaxBackoff = 16 * time.Second
)

// setMinedRequeueError is what setTxMinedStatus returns when the block's state moved
// under the run: its final mined_set write was refused because the generation moved, or
// the invalid flag changed before the run started. The run did not fail, so the setMined
// worker neither charges nor resets the block's retry counter. It re-queues the block
// through the backoff path, so a generation that keeps moving cannot drive back-to-back
// full re-tags of a large block.
type setMinedRequeueError struct {
	reason string
}

func (e *setMinedRequeueError) Error() string {
	return "set-mined run must be re-queued: " + e.reason
}

// storedRowsMarkError is a failed mined_set write of the stored-rows shortcut. The write may have
// committed before the failure came back, so the error carries no heal marker: the heal would delete
// the lane bitmaps files and re-tag the records of a block that may already be marked.
type storedRowsMarkError struct {
	err error
}

// Is matches what the failed write matched, so the worker still drops a block deleted under the run.
// There is no Unwrap: errors.As finds the first *errors.Error in a chain and never checks the outer
// error, so a wrapper that unwraps to one is not found by type.
func (e *storedRowsMarkError) Is(target error) bool { return errors.Is(e.err, target) }

func (e *storedRowsMarkError) Error() string {
	return "the stored-rows shortcut's mined_set write failed: " + e.err.Error()
}

// setMinedRetryBackoff computes the exponential-with-cap backoff for the
// (attempt)th retry. attempt is 1-indexed (1 = first retry after the initial
// failure). 1s, 2s, 4s, 8s, 16s, 16s, ...
func setMinedRetryBackoff(attempt int) time.Duration {
	if attempt < 1 {
		return setMinedBaseBackoff
	}
	d := setMinedBaseBackoff << (attempt - 1)
	if d <= 0 || d > setMinedMaxBackoff {
		return setMinedMaxBackoff
	}
	return d
}

// revalidateBlockData contains information needed to revalidate a block
// that previously failed validation or requires additional verification.
type revalidateBlockData struct {
	// block is the full block data to be revalidated
	block *model.Block

	// blockHeaders contains historical block headers needed for validation context
	blockHeaders []*model.BlockHeader

	// blockHeaderIDs contains the sequential IDs of the block headers
	blockHeaderIDs []uint32

	// baseURL is the source URL from which the block was originally retrieved
	baseURL string

	// queuedUnstored marks a block queued before any route stored it. If another route has
	// stored it by the time the worker runs, the worker leaves it: writing its records again
	// would bring back any the pruner has deleted (blockWriteGate).
	queuedUnstored bool

	// retries tracks the number of revalidation attempts
	retries int

	// parentNotMinedRetries counts the re-queues taken because the parent was not mined yet. It is
	// a budget separate from retries: a not-ready parent is not a failed attempt, and it needs a
	// delay between checks, where a failed attempt is retried at once.
	parentNotMinedRetries int

	// floaterWithheldRetries counts the re-queues taken because a caught-up floater's verdict was
	// withheld (floaterVerdictWithheldError). It has its own budget and delay, like
	// parentNotMinedRetries, so block assembly can finish a reorg before the block is checked again.
	floaterWithheldRetries int

	// floaterVerdictForced makes reValidateBlock apply the floater verdict without asking block
	// assembly, once floaterWithheldRetries is spent. The verdict is then what it was before
	// block validation checked block assembly.
	floaterVerdictForced bool

	// useFullValidation sends the worker back through ValidateBlockWithOptions instead of
	// reValidateBlock. Needed whenever the retry must reach a step reValidateBlock does not
	// perform: AddBlock for a block that failed before it was stored, and the invalid-flag
	// clearing that only runs under IsRevalidation.
	useFullValidation bool

	// headerProven carries legacy netsync's header proof (ValidateBlockOptions.HeaderProven) into
	// the from-scratch retry, so the retry keeps the checkpoint ancestry the first attempt had.
	headerProven bool

	// isRevalidation preserves an operator reconsider request across the re-queue. Without it
	// the retry re-enters with the flag false, trips the existence check, and is rejected with
	// "block already exists as invalid" on every attempt.
	isRevalidation bool

	// peerID carries the serving peer through a notYetAdded re-entry so the retried
	// validation attributes an invalid verdict to the same peer the first attempt would have.
	peerID string

	// disableOptimisticMining and isCatchupMode preserve the original caller's mode across a
	// notYetAdded re-entry. Without them the retry resolves optimistic mining from the global
	// setting, which defaults to on.
	disableOptimisticMining bool
	isCatchupMode           bool

	// optimisticallyAdded is true when this block was optimistically AddBlock'd (added to the chain
	// before block.Valid) and is being requeued from one of the optimistic goroutine's PRE-COMPLETION
	// failure paths — where block.Valid failed or never ran, so the on-chain body is unvalidated: a
	// GetBlockHeaderIDs failure, an ErrBlockInvalid or caught-up-floater verdict whose markBlockAsInvalid
	// failed, a transient storage/processing error, or a corrupt verdict whose InvalidateBlock failed
	// (bitcoin-sv/teranode#4692). It is the only condition under which a corrupt revalidation verdict may
	// invalidate the block, so it is NEVER set after block.Valid has already succeeded (a later bad local
	// read must not poison an already-validated block) nor on any ordinary retry/worker path — both
	// default it false.
	//
	// LICENSING INVARIANT — why a corrupt verdict on a flagged retry is attributable to the received
	// body rather than to local state. Every producer of FileTypeSubtreeToCheck binds content to key:
	// the two peer-keyed writers by verifying the bytes hash to the requested hash before storing
	// (get_blocks.go's fetchAndStoreSubtree, subtreevalidation/check_block_subtrees.go), and the legacy
	// writer by keying on the root it computes from the object it serialises
	// (legacy/netsync/handle_block.go — it has no requested hash to verify against, so no such check is
	// missing there). On the read side model.Block.GetAndValidateSubtrees re-binds every loaded file to
	// the key it was read under via ValidateSubtreeMatchesKey, and reports a mismatch as a STORAGE
	// error, not as corrupt. Consequence: a wrong or stale local blob yields a transient storage error
	// and a re-fetch, never a corrupt verdict — so a flagged retry cannot invalidate on local state,
	// and the merkle inputs that can produce corrupt are a function of the received body (header,
	// coinbase, subtree list) plus the canonical content of the hashes that body names.
	optimisticallyAdded bool
}

// BlockValidation handles the core validation logic for blocks in Teranode.
// It manages block validation and subtree processing.
type BlockValidation struct {
	// logger provides structured logging capabilities
	logger ulogger.Logger

	// floaterLabelTimeout bounds the reads that label a floater verdict; zero means
	// defaultFloaterLabelTimeout
	floaterLabelTimeout time.Duration

	// quickValidationHealed holds the blocks whose missing records healIncompleteQuickValidation
	// has written in this process, so it writes them at most once.
	quickValidationHealed sync.Map

	// minedNotSetAtStart holds the blocks this process's first mined-not-set pass found without
	// mined_set: a stop may have cut an earlier run of their mined step part way, so the step
	// brings their lane bitmaps files into line with their subtree files once (see
	// reconcileLaneBitmapsAfterStop). minedNotSetAtStartRecorded is set by that first pass.
	minedNotSetAtStart         sync.Map
	minedNotSetAtStartRecorded atomic.Bool
	// minedNotSetUnrecorded is set when a pass failed before any pass recorded: until one records,
	// every block's mined step reconciles, since a block a stop cut part way may be among them.
	minedNotSetUnrecorded atomic.Bool

	// settings contains operational parameters and feature flags
	settings *settings.Settings

	// oldBlockIDsPrefetchWindow is how many ancestors' block IDs the prefetch
	// route of checkOldBlockIDs loads. Zero means defaultOldBlockIDsPrefetchWindow;
	// tests shrink it so a chain past the window stays short.
	oldBlockIDsPrefetchWindow uint64

	// blockchainClient interfaces with the blockchain for operations
	blockchainClient blockchain.ClientI

	// stuckFlagJudge, when set, replaces the judge refusedSpendCheck builds for the lane migration
	// step, so a test can judge at rows and lanes without a lane index.
	stuckFlagJudge utxo.StuckFlagJudge
	// stuckFlagCheckTimeout bounds a refused spend's stuck-flag check; zero is the default bound.
	stuckFlagCheckTimeout time.Duration

	// subtreeStore provides persistent storage for block subtrees
	subtreeStore blob.Store

	// laneBitmapSlots bounds the lane bitmap reads in flight across every block, those a block
	// stopped waiting for included (lane_rows.go); laneBitmapReadSlots makes it.
	laneBitmapSlots     chan struct{}
	laneBitmapSlotsOnce sync.Once

	// laneMembershipChecked, when set, is told each block's lanes membership result: a test hook.
	laneMembershipChecked func(block *model.Block, res membershipResult)
	// laneSampler is the lanes sample check's queue, set at lanes only (startLaneSampler).
	laneSampler *laneSampler
	// laneSampleChecked, when set, is told each block's lanes sample result: a test hook.
	laneSampleChecked func(blockHash chainhash.Hash, res laneSampleResult)
	// quickLaneSlots bounds quick validation's lane position reads in flight across every block;
	// see quickLaneReadSlots.
	quickLaneSlots     chan struct{}
	quickLaneSlotsOnce sync.Once

	// subtreeBlockHeightRetention specifies how long subtrees should be retained
	subtreeBlockHeightRetention uint32

	// txStore handles permanent storage of transactions
	txStore blob.Store

	// utxoStore manages the UTXO set for transaction validation
	utxoStore utxo.Store

	// validatorClient handles transaction validation operations
	validatorClient validator.Interface

	// subtreeValidationClient manages subtree validation processes
	subtreeValidationClient subtreevalidation.Interface

	// p2pClient reports peer reputation events (e.g. striking a peer that served a
	// corrupt block body, bitcoin-sv/teranode#4692). Optional and may be nil when BlockValidation
	// runs without a P2P service; all uses are nil-guarded. Wired through NewBlockValidation's
	// variadic opts before any goroutine starts, so it is never written post-construction.
	p2pClient P2PClientI

	// blockAssemblyClient is told about a block from a peer once its header checks passed
	// (prepareBlockAssembly). Optional and may be nil; wired through NewBlockValidation's
	// variadic opts like p2pClient.
	blockAssemblyClient blockassembly.ClientI

	// subtreeRecovery fetches a stored block's subtree files from teranode peers when setMined
	// finds them gone from the subtree store. Optional and may be nil; wired through
	// NewBlockValidation's variadic opts like p2pClient.
	subtreeRecovery subtreeRecovery

	// setMinedDisabled leaves the mined status of blocks to another BlockValidation
	// on the same stores (see NoSetMined): nothing is queued for this instance's
	// setMined worker. Set from NewBlockValidation's variadic opts.
	setMinedDisabled bool

	// lastValidatedBlocks caches recently validated blocks for 2 minutes
	lastValidatedBlocks *expiringmap.ExpiringMap[chainhash.Hash, *model.Block]

	// blockExistsCache tracks validated block hashes for 2 hours
	blockExistsCache *expiringmap.ExpiringMap[chainhash.Hash, bool]

	// subtreeExistsCache tracks validated subtree hashes for 10 minutes
	subtreeExistsCache *expiringmap.ExpiringMap[chainhash.Hash, bool]

	// subtreeCount tracks the number of subtrees being processed
	subtreeCount atomic.Int32

	// blockHashesCurrentlyValidated tracks blocks in validation process (for setTxMined)
	blockHashesCurrentlyValidated *txmap.SwissMap

	// setMinedMu protects the check-and-claim operation for blockHashesCurrentlyValidated
	setMinedMu sync.Mutex

	// blocksCurrentlyValidating tracks blocks being validated to prevent concurrent validation
	blocksCurrentlyValidating *txmap.SyncedMap[chainhash.Hash, *validationResult]

	// validatingMu orders a waiter taking over a finished attempt's blocksCurrentlyValidating
	// entry against that attempt dropping it (takeOverValidation, dropValidationIfCurrent), and
	// guards validationWaiters.
	validatingMu sync.Mutex

	// validationWaiters counts, per block, the callers of runOncePerBlock waiting on another
	// attempt of it. While it is above zero the block still counts as validating: an attempt that
	// ended without a verdict is about to be taken over by one of them, and the block's children
	// must not be released before the takeover publishes. Nil until the first waiter.
	validationWaiters map[chainhash.Hash]int

	// writeGate lets one validation at a time, quick or full, write a block's UTXO records.
	writeGate blockWriteGate

	// validationDoneHooks, when set, run once a block's validation result is published. They
	// classify the children held behind a block validated outside the queue and wake the priority
	// queue, which otherwise releases those children only on an unrelated queue event.
	validationDoneHooks atomic.Pointer[validationDoneHooks]

	// setMinedChan receives block hashes that need to be marked as mined
	setMinedChan chan *chainhash.Hash

	// setMinedOverflow holds block hashes that could not be sent to setMinedChan
	// because its buffer was full. It is a set keyed by hash, so sustained
	// back-pressure costs at most one entry per distinct block — bounded and
	// deduped, instead of one parked goroutine per enqueue. The setMined worker
	// drains it via nextSetMinedHash once the channel empties.
	setMinedOverflow   map[chainhash.Hash]struct{}
	setMinedOverflowMu sync.Mutex

	// setMinedOverflowSignal wakes the setMined worker when an overflow entry is
	// added while it is blocked on an empty setMinedChan. Capacity 1; a pending
	// signal covers any number of overflow entries.
	setMinedOverflowSignal chan struct{}

	// minedNotSetFeederActive is the single-flight guard for the mined-not-set
	// backlog feeder: the periodic ticker must not stack a new feeder (re-querying
	// and re-enqueuing the same backlog) while a previous one is still draining.
	minedNotSetFeederActive atomic.Bool

	// setMinedRetries tracks consecutive setTxMined failures per block hash so
	// the retry loop can apply exponential backoff and bail out with a
	// manual_intervention_required marker instead of spinning forever on a
	// block whose historical state can never satisfy the new coverage
	// postcondition. Keyed by chainhash.Hash, value is the attempt counter
	// (uint64 stored as any). Reset on success / MinedSet shortcut.
	setMinedRetries sync.Map

	// setMinedRetryPending marks blocks whose setTxMined retry is currently waiting
	// out its backoff in a scheduleSetMinedRetry goroutine. Keyed by chainhash.Hash,
	// value is struct{}. While an entry is present the setMinedChan worker skips
	// re-processing that hash, so re-triggers arriving during the backoff window
	// (e.g. a child re-triggering its not-yet-mined parent) do not race a second
	// setTxMinedStatus and inflate setMinedRetries toward a premature drop. Set when
	// a retry is scheduled, cleared when it fires (just before the re-enqueue) or on
	// shutdown. Distinct from blockHashesCurrentlyValidated so the parent-finalization
	// wait in checkParentProcessingComplete is unaffected by the backoff window.
	setMinedRetryPending sync.Map

	// revalidateBlockChan receives blocks that need revalidation
	revalidateBlockChan chan revalidateBlockData

	// revalidateWorkerStopped is closed when the single revalidateBlockChan
	// consumer (started in start) exits, so producers can select on it and avoid
	// blocking forever on a full channel after the worker is gone at shutdown.
	revalidateWorkerStopped chan struct{}

	// revalidateWorkerRunning is set when that consumer is launched. It answers the case
	// revalidateWorkerStopped cannot: a worker that never STARTED never closes the stop
	// signal either, so a producer facing a full channel would have no consumer and no
	// escape and would park permanently. Set before the goroutine is spawned, so a producer
	// can never observe "not running" for a worker that is about to drain.
	revalidateWorkerRunning atomic.Bool

	// revalidateParentNotMinedDelay and revalidateParentNotMinedMaxRetries pace the re-queue of a
	// block whose parent is not mined yet (see processRevalidation). Fields rather than constants so
	// tests can shorten them.
	revalidateParentNotMinedDelay      time.Duration
	revalidateParentNotMinedMaxRetries int

	// stats tracks operational metrics for monitoring
	stats *gocore.Stat

	// invalidBlockKafkaProducer publishes invalid block events to Kafka
	invalidBlockKafkaProducer kafka.KafkaAsyncProducerI

	// backgroundTasks tracks background goroutines to ensure proper shutdown
	backgroundTasks sync.WaitGroup

	// backgroundTasksMu and backgroundTasksClosed let work that is not already covered by a
	// registered task join backgroundTasks without racing Wait. A WaitGroup Add from zero must
	// happen before Wait starts; trackBackgroundTask takes the mutex and refuses once Wait has
	// set backgroundTasksClosed, so every Add it makes is ordered before the Wait.
	backgroundTasksMu     sync.Mutex
	backgroundTasksClosed bool

	// mmapDir, when non-empty, enables mmap-backed subtree loading.
	mmapDir string

	// spendRetryBackoff overrides the pause between quick-validate spend retry
	// attempts; zero means spendRetryBackoffDefault. Settable in tests.
	spendRetryBackoff time.Duration

	// netFailures counts, per block hash, the failed UTXO writes of a block a netting store
	// applies below the checkpoint. Such a block cannot be written any other way, so a fault
	// that repeats is reported loudly once it passes netFailureLimit. See noteNetFailure.
	netFailures sync.Map
}

// heapSubtreeFromBytes is the heap loader subtreeFromBytesWithMmap uses. It is a var so
// tests can count the heap fallbacks.
var heapSubtreeFromBytes = subtreepkg.NewSubtreeFromBytes

// subtreeFromBytesWithMmap creates a subtree from bytes, using mmap if dir is non-empty.
// Falls back to heap allocation when isMmapInfraError classifies the mmap error as one
// worth retrying.
func subtreeFromBytesWithMmap(b []byte, mmapDir string) (*subtreepkg.Subtree, error) {
	if mmapDir != "" {
		st, err := subtreepkg.NewSubtreeFromReaderMmap(bytes.NewReader(b), mmapDir)
		if err != nil && isMmapInfraError(err) {
			// mmap failed — fall back to heap. This can happen if the mmap dir is
			// misconfigured or permissions are wrong. Malformed bytes are returned
			// as-is: the heap loader cannot do better.
			return heapSubtreeFromBytes(b)
		}
		return st, err
	}
	return heapSubtreeFromBytes(b)
}

// isMmapInfraError reports whether an mmap deserialization error is worth one retry on
// the heap loader. It matches the error classes go-subtree's mmap setup produces: the
// *fs.PathError from os.CreateTemp / Truncate, the syscall.Errno from mmap,
// ErrMmapUnsupported and ErrMmapPanic. Count and short-body errors from the subtree
// bytes do not match and are returned as-is.
//
// The match is by class, not by origin, so two other sources also take the one retry:
//   - a read error from the source reader (readSubtreeStructure reads a file-backed blob,
//     whose I/O errors are *fs.PathError), and
//   - a hostile count: on a non-seekable reader any count up to go-subtree's 1<<28
//     ceiling sizes the scratch file, so Truncate can fail with ENOSPC or EFBIG and mmap
//     with ENOMEM, and a hostile conflicting-nodes trailer can come back as ErrMmapPanic.
//
// Both cost one extra bounded heap read: go-subtree v1.6.4 bounds the heap loader's count
// and caps its up-front allocation.
func isMmapInfraError(err error) bool {
	if errors.Is(err, subtreepkg.ErrMmapUnsupported) || errors.Is(err, subtreepkg.ErrMmapPanic) {
		return true
	}

	var pathErr *fs.PathError
	if errors.As(err, &pathErr) {
		return true
	}

	var errno syscall.Errno

	return errors.As(err, &errno)
}

// newSubtreeFromBytes creates a subtree from bytes, using mmap when configured.
func (u *BlockValidation) newSubtreeFromBytes(b []byte) (*subtreepkg.Subtree, error) {
	return subtreeFromBytesWithMmap(b, u.mmapDir)
}

// subtreeStoreWrapper wraps blob.Store to implement model.SubtreeStoreWriter
// This allows the subtree store to be used with the meta regenerator
type subtreeStoreWrapper struct {
	store blob.Store
}

// GetIoReader implements model.SubtreeStoreReader
func (w *subtreeStoreWrapper) GetIoReader(ctx context.Context, key []byte, fileType fileformat.FileType, opts ...bloboptions.FileOption) (io.ReadCloser, error) {
	return w.store.GetIoReader(ctx, key, fileType, opts...)
}

// Set implements model.SubtreeStoreWriter
func (w *subtreeStoreWrapper) Set(ctx context.Context, key []byte, fileType fileformat.FileType, value []byte, opts ...bloboptions.FileOption) error {
	return w.store.Set(ctx, key, fileType, value, opts...)
}

// createMetaRegenerator creates a SubtreeMetaRegenerator with the given peer URLs.
// This is used to regenerate missing subtree meta files during block validation.
// peerURLs are DataHub base URLs, which already carry the peer's API prefix.
// Returns nil (regeneration not available) when there is no source to regenerate
// from — peerURLs empty and subtreeStore nil — or when utxoStore is nil, since
// storeRegeneratedMeta needs its block height to compute the meta file's DAH.
func (u *BlockValidation) createMetaRegenerator(peerURLs []string) model.SubtreeMetaRegeneratorI {
	if u.subtreeStore == nil && len(peerURLs) == 0 {
		return nil
	}

	if u.utxoStore == nil {
		return nil
	}

	wrapper := &subtreeStoreWrapper{store: u.subtreeStore}
	return model.NewSubtreeMetaRegenerator(u.logger, wrapper, peerURLs,
		u.utxoStore.GetBlockHeight, u.subtreeBlockHeightRetention,
		u.settings.BlockValidation.SubtreeMetaPeerFetchTimeout)
}

// NoSetMined, passed to NewBlockValidation, leaves setting the mined status of
// blocks' transactions to another BlockValidation on the same stores. Two
// setMined workers on one block race: one's set can land after the other's
// unset of an invalidated block and leave its transactions marked mined.
type NoSetMined struct{}

// NewBlockValidation creates a new block validation instance with the provided dependencies.
// It initializes all required components and starts background processing goroutines for
// handling block validation tasks.
//
// Parameters:
//   - ctx: Context for lifecycle management
//   - logger: Structured logging interface
//   - tSettings: Validation configuration parameters
//   - blockchainClient: Interface to blockchain operations
//   - subtreeStore: Storage for block subtrees
//   - txStore: Storage for transactions
//   - utxoStore: Storage for utxos and transaction metadata
//   - validatorClient: Transaction validation interface
//   - subtreeValidationClient: Subtree validation interface
//   - opts: Optional parameters: a P2PClientI, a blockassembly.ClientI, NoSetMined
//
// Returns a configured BlockValidation instance ready for use.
func NewBlockValidation(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings, blockchainClient blockchain.ClientI, subtreeStore blob.Store,
	txStore blob.Store, utxoStore utxo.Store, validatorClient validator.Interface, subtreeValidationClient subtreevalidation.Interface, opts ...interface{},
) *BlockValidation {
	// The background goroutines below set package metrics; a BlockValidation built
	// without the Server, such as the test daemon's, must not find them nil.
	initPrometheusMetrics()

	logger.Infof("optimisticMining = %v", tSettings.BlockValidation.OptimisticMining)
	if tSettings.BlockValidation.OptimisticMining && !tSettings.BlockValidation.OptimisticMiningPeerBlocks {
		logger.Warnf("optimistic mining is enabled but stays off on every validation path until blockvalidation_optimistic_mining_peer_blocks is also set (bitcoin-sv/teranode#4692)")
	}
	// Initialize Kafka producer for invalid blocks if configured
	var invalidBlockKafkaProducer kafka.KafkaAsyncProducerI

	if tSettings.Kafka.InvalidBlocks != "" {
		logger.Infof("Initializing Kafka producer for invalid blocks topic: %s", tSettings.Kafka.InvalidBlocks)

		var err error

		invalidBlockKafkaProducer, err = initialiseInvalidBlockKafkaProducer(ctx, logger, tSettings)
		if err != nil {
			logger.Errorf("Failed to create Kafka producer for invalid blocks: %v", err)
		} else {
			// Start the producer with a message channel
			go invalidBlockKafkaProducer.Start(ctx, make(chan *kafka.Message, 100))
		}
	} else {
		logger.Infof("No Kafka topic configured for invalid blocks, using interface handler only")
	}

	bv := &BlockValidation{
		logger:                      logger,
		settings:                    tSettings,
		blockchainClient:            blockchainClient,
		subtreeStore:                subtreeStore,
		subtreeBlockHeightRetention: tSettings.GetSubtreeValidationBlockHeightRetention(),
		txStore:                     txStore,
		utxoStore:                   utxoStore,
		validatorClient:             validatorClient,
		subtreeValidationClient:     subtreeValidationClient,
		lastValidatedBlocks: expiringmap.New[chainhash.Hash, *model.Block](2 * time.Minute).
			WithEvictionFunction(evictLastValidatedBlock),
		blockExistsCache:              expiringmap.New[chainhash.Hash, bool](120 * time.Minute), // we keep this for 2 hours
		invalidBlockKafkaProducer:     invalidBlockKafkaProducer,
		subtreeExistsCache:            expiringmap.New[chainhash.Hash, bool](10 * time.Minute), // we keep this for 10 minutes
		subtreeCount:                  atomic.Int32{},
		blockHashesCurrentlyValidated: txmap.NewSwissMap(0),
		blocksCurrentlyValidating:     txmap.NewSyncedMap[chainhash.Hash, *validationResult](),
		setMinedChan:                  make(chan *chainhash.Hash, 1000),
		setMinedOverflow:              make(map[chainhash.Hash]struct{}),
		setMinedOverflowSignal:        make(chan struct{}, 1),
		revalidateBlockChan:           make(chan revalidateBlockData, 2),
		revalidateWorkerStopped:       make(chan struct{}),
		stats:                         gocore.NewStat("blockvalidation"),
		mmapDir:                       tSettings.BlockValidation.SubtreeMmapDir,
	}

	bv.revalidateParentNotMinedDelay = revalidateParentNotMinedDelay
	bv.revalidateParentNotMinedMaxRetries = revalidateParentNotMinedMaxRetries

	// Wire the optional peer-reputation client from the variadic opts BEFORE any goroutine
	// (stats ticker, blockchain subscription, revalidate worker) launches, so no worker can
	// observe a half-initialised field. Callers that run without a P2P service pass none and
	// bv.p2pClient stays nil (all uses are nil-guarded).
	for _, o := range opts {
		if c, ok := o.(P2PClientI); ok {
			bv.p2pClient = c
		}

		if c, ok := o.(blockassembly.ClientI); ok {
			bv.blockAssemblyClient = c
		}

		if _, ok := o.(NoSetMined); ok {
			bv.setMinedDisabled = true
		}

		if c, ok := o.(subtreeRecovery); ok {
			bv.subtreeRecovery = c
		}
	}

	bv.startLaneSampler(ctx)

	go func() {
		// update stats for the expiring maps every 5 seconds
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				prometheusBlockValidationLastValidatedBlocksCache.Set(float64(bv.lastValidatedBlocks.Len()))
				prometheusBlockValidationBlockExistsCache.Set(float64(bv.blockExistsCache.Len()))
				prometheusBlockValidationSubtreeExistsCache.Set(float64(bv.subtreeExistsCache.Len()))
			}
		}
	}()

	var (
		subscribeCtx    context.Context
		subscribeCancel context.CancelFunc
	)

	// The subscription only feeds the setMined worker, so a NoSetMined instance skips it.
	if bv.blockchainClient != nil && !bv.setMinedDisabled {
		go func() {
			for {
				select {
				case <-ctx.Done():
					bv.logger.Warnf("[BlockValidation:setMined] exiting setMined goroutine: %s", ctx.Err())
					return
				default:
					bv.logger.Infof("[BlockValidation:setMined] subscribing to blockchain for setTxMined signal")

					subscribeCtx, subscribeCancel = context.WithCancel(ctx)

					blockchainSubscription, err := bv.blockchainClient.Subscribe(subscribeCtx, blockchain.SubscriberBlockValidation)
					if err != nil {
						// Check if context is done before logging
						select {
						case <-ctx.Done():
							return
						default:
						}

						bv.logger.Errorf("[BlockValidation:setMined] failed to subscribe to blockchain: %s", err)

						// Cancel context before retrying to prevent leak
						subscribeCancel()

						// backoff for 5 seconds and try again
						time.Sleep(5 * time.Second)

						continue
					}

				subscriptionLoop:
					for {
						select {
						case <-ctx.Done():
							subscribeCancel()
							return

						case notification, ok := <-blockchainSubscription:
							if !ok {
								// Channel closed, reconnect
								bv.logger.Warnf("[BlockValidation:setMined] subscription channel closed, reconnecting")
								subscribeCancel()
								time.Sleep(1 * time.Second)
								break subscriptionLoop
							}

							if notification == nil {
								continue
							}

							// IMPORTANT: We listen for BlockSubtreesSet, NOT NotificationType_Block.
							//
							// HOW THIS NOTIFICATION IS TRIGGERED:
							// The full-validation paths call updateSubtreesDAH() after validation completes:
							//
							// Normal Validation (ValidateBlock):
							//   ValidateBlock() → updateSubtreesDAH() → SetBlockSubtreesSet() → notification
							//
							// Quick Validation (Catchup) sends no BlockSubtreesSet: its commitBlock inserts
							// the block with subtrees_set true, and with mined_set true when lanes are off, so
							// this worker would skip the block on its MinedSet guard anyway. At shadow its
							// commit runs the mined step itself, or queues the block here when that fails.
							//
							// TIMING GUARANTEES:
							// BlockSubtreesSet is sent AFTER:
							// 1. Block validation completes (all consensus rules checked)
							// 2. All goroutines that write to block.SubtreeSlices have finished (errgroup.Wait)
							// 3. updateSubtreesDAH() has updated the DAH values for all subtrees
							// 4. blockchainClient.SetBlockSubtreesSet() is called and sends this notification
							//
							// WHY THIS PREVENTS DATA RACES:
							// Using NotificationType_Block (sent when block is added to chain) would trigger
							// setTxMined too early, before validation goroutines complete. This caused:
							// - Thread A (validation): Spawns goroutines writing to block.SubtreeSlices
							// - Thread A: Caches the block with SubtreeSlices populated
							// - Thread B (setTxMined): Retrieves the SAME block instance from cache
							// - Thread B: Reads/modifies block.SubtreeSlices while Thread A's goroutines are still writing
							// - Result: Data race on block.SubtreeSlices access (detected by race detector)
							//
							// By using BlockSubtreesSet (sent after goroutines complete), we ensure sequential
							// access to block.SubtreeSlices without needing expensive locks everywhere.
							if notification.Type == model.NotificationType_BlockSubtreesSet {
								cHash := chainhash.Hash(notification.Hash)
								bv.logger.Infof("[BlockValidation:setMined] received BlockSubtreesSet notification: %s", cHash.String())
								// push block hash to the setMinedChan (non-blocking; worker is sole drainer)
								bv.enqueueSetMined(&cHash)
							}

							// Listen for BlockMinedUnset notifications (sent by InvalidateBlock RPC)
							// This triggers immediate processing instead of waiting for periodic job
							if notification.Type == model.NotificationType_BlockMinedUnset {
								cHash := chainhash.Hash(notification.Hash)
								bv.logger.Infof("[BlockValidation:setMined] received BlockMinedUnset notification: %s", cHash.String())
								// push block hash to the setMinedChan for immediate processing (non-blocking)
								bv.enqueueSetMined(&cHash)
							}
						}
					}
				}
			}
		}()
	}

	// Register the setMinedChan worker in backgroundTasks here - synchronously, before
	// start() is launched - so Wait() can never observe a zero counter during the startup
	// window. start() runs asynchronously and only reaches the worker launch after the
	// (potentially long) mined-not-set recovery g.Wait(); registering there would leave a
	// window in which Server.Stop() -> Wait() sees zero, returns without waiting for the
	// worker, and races the later Add from zero (illegal WaitGroup use, can panic). start()
	// balances this Add: the worker goroutine defers Done(), and the single early-return
	// path that never launches the worker calls Done() itself.
	bv.backgroundTasks.Add(1)

	go func() {
		if err := bv.start(ctx); err != nil {
			// Check if context is done before logging
			select {
			case <-ctx.Done():
				// Context canceled, don't log
			default:
				logger.Errorf("[BlockValidation:start] failed to start: %s", err)
			}
		}
	}()

	return bv
}

func initialiseInvalidBlockKafkaProducer(ctx context.Context, logger ulogger.Logger, tSettings *settings.Settings) (*kafka.KafkaAsyncProducer, error) {
	logger.Infof("Initializing Kafka producer for invalid blocks topic: %s", tSettings.Kafka.InvalidBlocks)

	invalidBlockKafkaProducer, err := kafka.NewKafkaAsyncProducerFromURL(ctx, logger, tSettings.Kafka.InvalidBlocksConfig, &tSettings.Kafka)
	if err != nil {
		return nil, err
	}

	return invalidBlockKafkaProducer, nil
}

// start initializes the block validation system and begins processing.
// It handles the recovery of unprocessed blocks and starts background workers
// for block validation tasks.
func (u *BlockValidation) start(ctx context.Context) error {
	g, gCtx := errgroup.WithContext(ctx)

	if u.blockchainClient != nil {
		// check whether all old blocks have their subtrees_set set
		u.processSubtreesNotSet(gCtx, g)

		// check whether all old blocks have their mined_set set. This pass is
		// fire-and-forget: the backlog is fed to the setMinedChan worker from a
		// background goroutine, so g.Wait() below does not gate startup on it.
		// Deliberately ctx, not gCtx: errgroup cancels gCtx the moment g.Wait()
		// returns, which would kill the feeder before an over-buffer backlog has
		// drained; the feeder must live as long as the service context.
		u.processBlockMinedNotSet(ctx)

		// wait for all blocks to be processed
		if err := g.Wait(); err != nil {
			// The setMinedChan worker (registered in backgroundTasks by NewBlockValidation
			// before start() was launched) never starts on this early-return path, so
			// release its registration here to keep Wait() balanced.
			u.backgroundTasks.Done()

			// we cannot start the block validation, we are in a bad state
			return errors.NewServiceError("[BlockValidation:start] failed to start, process old block mined/subtrees sets", err)
		}
	}

	// start a ticker that checks periodically whether there are subtrees/mined that need to be set
	// this is a light routine for periodic cleanup and handling of invalidated blocks
	go func() {
		interval := u.settings.BlockValidation.PeriodicProcessingInterval
		if interval == 0 {
			interval = 1 * time.Minute // default to 1 minute if not set
		}
		u.logger.Infof("[BlockValidation:start] starting periodic block processing goroutine (interval: %v)", interval)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				u.logger.Warnf("[BlockValidation:start] exiting periodic block processing goroutine: %s", ctx.Err())
				return
			case <-ticker.C:
				u.processSubtreesNotSet(ctx, g)
				u.processBlockMinedNotSet(ctx)
			}
		}
	}()

	// start a worker to process the setMinedChan
	u.logger.Infof("[BlockValidation:start] starting setMined goroutine")

	// This worker is registered in backgroundTasks by NewBlockValidation (before start()
	// was launched, so shutdown cannot race the registration on a zero counter); this
	// goroutine owns the matching Done(). scheduleSetMinedRetry does its own Add(1)/Done()
	// from inside this worker, always while this registration keeps the counter positive,
	// so those never transition the counter from zero either.
	go func() {
		defer u.backgroundTasks.Done()
		defer u.logger.Infof("[BlockValidation:start] setMinedChan worker stopped")

		for {
			// nextSetMinedHash drains setMinedChan first and falls back to the
			// overflow set; it returns nil only when ctx is done.
			blockHash := u.nextSetMinedHash(ctx)
			if blockHash == nil {
				u.logger.Warnf("[BlockValidation:start] exiting setMined goroutine: %s", ctx.Err())

				return
			}

			u.logger.Infof("[BlockValidation:start][%s] setMinedChan size: %d", blockHash.String(), len(u.setMinedChan))

			startTime := time.Now()

			// check whether the block needs the tx mined, or it has already been done
			_, blockHeaderMeta, err := u.blockchainClient.GetBlockHeader(ctx, blockHash)
			if err != nil {
				// Don't log errors if context was cancelled, sometimes causes panic in tests
				if !errors.Is(err, context.Canceled) {
					u.logger.Errorf("[BlockValidation:start][%s] failed to get block header: %s", blockHash.String(), err)
				}
				continue
			}

			if blockHeaderMeta == nil {
				u.logger.Errorf("[BlockValidation:start][%s] blockHeaderMeta is nil", blockHash.String())
				continue
			}

			if blockHeaderMeta.MinedSet {
				u.logger.Infof("[BlockValidation:start][%s] block already has mined_set true, skipping setTxMined", blockHash.String())
				u.setMinedRetries.Delete(*blockHash)
				continue
			}

			// A retry for this block is already waiting out its backoff; the scheduled
			// goroutine will re-enqueue it when it fires. Skip re-processing so re-triggers
			// during the backoff window don't race a second setTxMinedStatus and inflate
			// the retry counter (tripping the manual_intervention_required drop early).
			if _, retryPending := u.setMinedRetryPending.Load(*blockHash); retryPending {
				u.logger.Debugf("[BlockValidation:start][%s] setTxMined retry already pending, skipping", blockHash.String())
				continue
			}

			// Atomically check and claim the block to prevent duplicate processing
			if !u.tryClaimBlockForSetMined(blockHash) {
				u.logger.Debugf("[BlockValidation:start][%s] block already being processed, skipping", blockHash.String())
				continue
			}

			// Process in anonymous function to ensure cleanup via defer
			func() {
				// Ensure cleanup happens regardless of success, error, panic, or context cancellation
				defer func() {
					if deleteErr := u.blockHashesCurrentlyValidated.Delete(*blockHash); deleteErr != nil {
						u.logger.Errorf("[BlockValidation:start][%s] failed to delete blockHash from blockHashesCurrentlyValidated: %s", blockHash.String(), deleteErr)
					}
				}()

				err = u.setMinedAndSample(ctx, blockHash, blockHeaderMeta.Invalid)

				if err != nil {
					// Check if context is done before logging
					select {
					case <-ctx.Done():
						return
					default:
					}

					var requeue *setMinedRequeueError
					if errors.As(err, &requeue) {
						// The block's state moved under the run; it did not fail. Leave the
						// retry counter as it is, neither charged nor reset, so a block that
						// is also failing for real still reaches setMinedMaxRetries. Wait at
						// the backoff for the attempts already made (1s at least) rather than
						// re-queueing at once, so repeated resets cannot drive back-to-back
						// full re-tags.
						var attempt uint64
						if prev, ok := u.setMinedRetries.Load(*blockHash); ok {
							attempt = prev.(uint64)
						}

						backoff := setMinedRetryBackoff(int(attempt))
						u.logger.Warnf("[BlockValidation:start][%s] setTxMined re-queued in %s, retry counter unchanged at %d: %s", blockHash.String(), backoff, attempt, err)
						u.scheduleSetMinedRetry(ctx, blockHash, backoff)

						return
					}

					u.logger.Errorf("[BlockValidation:start][%s] failed setTxMined: %s", blockHash.String(), err)

					if errors.Is(err, errors.ErrBlockNotFound) {
						// Block is gone; nothing to retry. Drop the counter
						// so a future notification for this hash starts fresh.
						u.setMinedRetries.Delete(*blockHash)
						return
					}

					// Bounded exponential-backoff retry. Track per-block
					// attempts so a block whose historical state can never
					// satisfy the coverage postcondition stops burning the
					// worker (and operator log volume) and instead surfaces
					// as a manual_intervention_required signal.
					prev, _ := u.setMinedRetries.LoadOrStore(*blockHash, uint64(0))
					attempt := prev.(uint64) + 1
					u.setMinedRetries.Store(*blockHash, attempt)

					prometheusBlockValidationSetMinedRetries.Inc()

					if attempt >= setMinedMaxRetries {
						u.logger.Errorf("[BlockValidation:start][%s] manual_intervention_required: setTxMined exceeded %d retries; dropping from setMinedChan. Last error: %s", blockHash.String(), setMinedMaxRetries, err)
						prometheusBlockValidationSetMinedDrops.Inc()
						u.setMinedRetries.Delete(*blockHash)
						return
					}

					backoff := setMinedRetryBackoff(int(attempt))
					u.logger.Warnf("[BlockValidation:start][%s] setTxMined retry %d/%d in %s", blockHash.String(), attempt, setMinedMaxRetries, backoff)

					// Off-load the backoff wait + re-enqueue to a dedicated goroutine so this
					// worker keeps draining setMinedChan (and its overflow) during the backoff
					// instead of sleeping inline. The re-enqueue still goes through the
					// non-blocking, overflow-backed enqueueSetMined.
					u.scheduleSetMinedRetry(ctx, blockHash, backoff)
					return
				}

				// Success: reset the retry counter so the next failure (if
				// any) starts a fresh backoff sequence.
				u.setMinedRetries.Delete(*blockHash)
			}()

			u.logger.Debugf("[BlockValidation:start][%s] block setTxMined DONE in %s", blockHash.String(), time.Since(startTime))
		}
	}()

	// start a worker to revalidate blocks
	u.logger.Infof("[BlockValidation:start] starting reValidation goroutine")

	// Set before the spawn, not inside it: a producer that saw "not running" for a worker
	// already on its way would drop a block the worker was about to drain.
	u.revalidateWorkerRunning.Store(true)

	go func() {
		// Signal producers (site 1's re-enqueue and ReValidateBlock) that this sole
		// consumer is gone, so they don't block forever on a full channel at shutdown.
		defer close(u.revalidateWorkerStopped)
		defer u.logger.Infof("[BlockValidation:start] revalidateBlockChan worker stopped")

		for {
			select {
			case <-ctx.Done():
				u.logger.Warnf("[BlockValidation:start] exiting reValidation goroutine: %s", ctx.Err())

				return
			case blockData := <-u.revalidateBlockChan:
				u.processRevalidation(ctx, blockData)
			}
		}
	}()

	return nil
}

// revalidateParentNotMinedDelay is how long a block whose parent is not mined yet waits, off the
// worker, before it is queued for another check. revalidateParentNotMinedMaxRetries bounds those
// re-queues. Together they give the parent about 160 seconds, the same budget
// ValidateBlockWithOptions waits at default settings (two waits of about 80 seconds), without
// holding the revalidation worker for any of it.
const (
	revalidateParentNotMinedDelay      = 5 * time.Second
	revalidateParentNotMinedMaxRetries = 32
)

// retryOptions rebuilds the options of the full-validation retry from the carried fields.
func (d revalidateBlockData) retryOptions() *ValidateBlockOptions {
	return &ValidateBlockOptions{
		PeerID:                  d.peerID,
		IsRequeuedRetry:         true,
		IsRevalidation:          d.isRevalidation,
		DisableOptimisticMining: d.disableOptimisticMining,
		IsCatchupMode:           d.isCatchupMode,
		HeaderProven:            d.headerProven,
	}
}

// processRevalidation runs one revalidateBlockChan item on the revalidation worker and schedules
// its re-queue on failure. It must not block on anything slow: the worker is the channel's only
// consumer, the channel holds 2, and once it is full enqueueRevalidation blocks its callers inside
// ValidateBlockWithOptions.
func (u *BlockValidation) processRevalidation(ctx context.Context, blockData revalidateBlockData) {
	startTime := time.Now()

	u.logger.Infof("[BlockValidation:start][%s] block revalidation Chan", blockData.block.String())

	// A block that never reached AddBlock has to go back through full validation:
	// reValidateBlock re-checks an already-stored block and has no AddBlock on any
	// path, so sending a not-yet-added block there would validate it and discard it.
	// IsRequeuedRetry stops the retried attempt from enqueuing itself again, so the
	// worker's retry counter below stays the only retry budget.
	var err error
	if blockData.useFullValidation {
		err = u.ValidateBlockWithOptions(ctx, blockData.block, blockData.baseURL, blockData.retryOptions())
	} else {
		err = u.reValidateBlock(ctx, blockData)
	}

	defer func() {
		u.logger.Infof("[BlockValidation:start][%s] block revalidation Chan DONE in %s", blockData.block.String(), time.Since(startTime))
	}()

	if err == nil {
		prometheusBlockValidationReValidateBlock.Observe(float64(time.Since(startTime).Microseconds() / 1_000_000))
		return
	}

	prometheusBlockValidationReValidateBlockErr.Observe(float64(time.Since(startTime).Microseconds() / 1_000_000))
	// Check if context is done before logging
	select {
	case <-ctx.Done():
		return
	default:
	}

	// This attempt wrote nothing because the block's validation slot is taken or its write gate is
	// held. Wait off the worker until that attempt has finished and the gate is free, then queue the
	// block again without spending a retry. A not-yet-added
	// retry also waits out the grace window, as below, so it does not read its own busy result.
	var gateBusy *blockWriteGateBusyError
	if errors.As(err, &gateBusy) {
		u.logger.Infof("[BlockValidation:start][%s] another validation of this block still owns its validation slot or holds its write gate, revalidating once that attempt has finished and the gate is free", blockData.block.String())

		var delay time.Duration
		if blockData.useFullValidation {
			delay = revalidateFromScratchDelay
		}

		go u.requeueRevalidationWhenGateFree(ctx, blockData, delay)

		return
	}

	// reValidateBlock withheld a caught-up floater's verdict because block assembly may have removed
	// a parent coinbase. Check again after a delay, from a goroutine, so block assembly can finish
	// its reorg. Once the budget is spent, revalidate once more with the verdict forced.
	var withheld *floaterVerdictWithheldError
	if !blockData.useFullValidation && errors.As(err, &withheld) {
		if blockData.floaterWithheldRetries >= u.revalidateParentNotMinedMaxRetries {
			u.logger.Errorf("[BlockValidation:start][%s] block assembly did not settle on the block's chain after %d checks, applying the floater verdict: %s", blockData.block.String(), blockData.floaterWithheldRetries+1, err)

			blockData.floaterVerdictForced = true

			go u.requeueRevalidationAfter(ctx, blockData, 0)

			return
		}

		blockData.floaterWithheldRetries++

		u.logger.Warnf("[BlockValidation:start][%s] floater verdict withheld, checking again in %s (%d/%d)", blockData.block.String(), u.revalidateParentNotMinedDelay, blockData.floaterWithheldRetries, u.revalidateParentNotMinedMaxRetries)

		go u.requeueRevalidationAfter(ctx, blockData, u.revalidateParentNotMinedDelay)

		return
	}

	// reValidateBlock found the parent not mined yet, so it read nothing and has no verdict. Check
	// again after a delay, from a goroutine, so the worker goes straight back to the channel. This
	// does not spend the ordinary retry budget below, which re-queues at once.
	if !blockData.useFullValidation && errors.Is(err, errors.ErrBlockParentNotMined) {
		if blockData.parentNotMinedRetries >= u.revalidateParentNotMinedMaxRetries {
			u.logger.Errorf("[BlockValidation:start][%s] failed block revalidation, parent still not mined after %d checks, giving up: %s", blockData.block.String(), blockData.parentNotMinedRetries+1, err)
			return
		}

		blockData.parentNotMinedRetries++

		u.logger.Warnf("[BlockValidation:start][%s] parent not mined yet, checking again in %s (%d/%d)", blockData.block.String(), u.revalidateParentNotMinedDelay, blockData.parentNotMinedRetries, u.revalidateParentNotMinedMaxRetries)

		go u.requeueRevalidationAfter(ctx, blockData, u.revalidateParentNotMinedDelay)

		return
	}

	u.logger.Errorf("[BlockValidation:start][%s] failed block revalidation, retrying: %s", blockData.block.String(), err)

	if blockData.retries >= 3 {
		u.logger.Errorf("[BlockValidation:start][%s] failed block revalidation, retries exhausted: %s", blockData.block.String(), err)
		return
	}

	blockData.retries++

	// A not-yet-added retry runs inside its own runOncePerBlock closure, so re-enqueuing
	// immediately would collide with that attempt's own gate entry and short-circuit again.
	// Wait out the grace window, off the worker.
	var delay time.Duration
	if blockData.useFullValidation {
		delay = revalidateFromScratchDelay
	}

	go u.requeueRevalidationAfter(ctx, blockData, delay)
}

// requeueRevalidationAfter puts blockData back on revalidateBlockChan after delay. It runs in its
// own goroutine, never on the worker. Both the wait and the send stop at shutdown: the worker, the
// channel's only consumer, exits then, so an unguarded send would leak this goroutine forever on a
// full channel.
func (u *BlockValidation) requeueRevalidationAfter(ctx context.Context, blockData revalidateBlockData, delay time.Duration) {
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return
		}
	}

	select {
	case u.revalidateBlockChan <- blockData:
	case <-ctx.Done():
	}
}

// requeueRevalidationWhenGateFree puts blockData back on revalidateBlockChan once no other
// attempt is validating the block and no validation holds its write gate, and delay has passed
// after that. It runs in its own goroutine, never on the worker, and stops at shutdown.
func (u *BlockValidation) requeueRevalidationWhenGateFree(ctx context.Context, blockData revalidateBlockData, delay time.Duration) {
	if inFlight, ok := u.blocksCurrentlyValidating.Get(*blockData.block.Hash()); ok {
		finished := inFlight.settled
		if finished == nil {
			finished = inFlight.done
		}

		select {
		case <-finished:
		case <-ctx.Done():
			return
		}
	}

	if err := u.writeGate.waitFree(ctx, *blockData.block.Hash()); err != nil {
		return
	}

	u.requeueRevalidationAfter(ctx, blockData, delay)
}

// processBlockMinedNotSet enqueues every block the blockchain reports as still needing
// setTxMined onto setMinedChan for the dedicated worker to process serially.
//
// Why serial (not parallel goroutines, as it used to be):
//
// SetTxMined for a block fans out into per-subtree errgroup workers and ultimately into
// SetMinedMulti / SetMinedMultiWithExpressions, each of which pushes 1024-key Aerospike
// batches through aerospike-client-go/v8. The client's per-node nodeStats map updates the
// result-code histogram under a global RWMutex.Lock() on every batch result. Running
// multiple SetTxMined operations in parallel produces a thundering herd on that mutex and
// throughput collapses to near zero — observed in production as 4+ in-flight operations
// running for 20+ minutes with no completions while the queue grew.
//
// Routing through setMinedChan reuses the existing serial setMinedChan worker,
// which already handles the MinedSet guard, tryClaim dedup, retry-on-error, and cleanup.
// We deliberately do NOT call tryClaimBlockForSetMined here because the claim must be
// released by the consumer, and the worker owns that lifecycle.
func (u *BlockValidation) processBlockMinedNotSet(ctx context.Context) {
	if u.blockchainClient == nil || u.setMinedDisabled {
		return
	}

	// Single-flight: the periodic ticker calls this every minute, and when the worker
	// drains slowly the previous feeder is still parked on the channel with the same
	// backlog. Stacking another feeder would re-query the same list and enqueue
	// duplicates; skip the pass instead — the still-running feeder already covers it.
	if !u.minedNotSetFeederActive.CompareAndSwap(false, true) {
		u.logger.Debugf("[BlockValidation:start] mined-not-set feeder still running, skipping this pass")
		return
	}

	blocksMinedNotSet, err := u.blockchainClient.GetBlocksMinedNotSet(ctx)
	if err != nil {
		u.minedNotSetFeederActive.Store(false)
		u.minedNotSetUnrecorded.Store(true)
		u.logger.Errorf("[BlockValidation:start] failed to get blocks mined not set: %s", err)

		return
	}

	// The blocks are stored before the flag, so a mined step never sees it set without its block.
	// Passes are single-flight (minedNotSetFeederActive).
	if !u.minedNotSetAtStartRecorded.Load() {
		for _, block := range blocksMinedNotSet {
			u.minedNotSetAtStart.Store(*block.Hash(), struct{}{})
		}

		u.minedNotSetAtStartRecorded.Store(true)
	}

	if len(blocksMinedNotSet) == 0 {
		u.minedNotSetFeederActive.Store(false)
		return
	}

	u.logger.Infof("[BlockValidation:start] found %d blocks mined not set, queuing for serial setMined processing", len(blocksMinedNotSet))

	// Enqueue the backlog from a background goroutine so start() is never blocked. This
	// runs during start() BEFORE the setMinedChan worker is launched, and the backlog
	// (GetBlocksMinedNotSet has no SQL LIMIT) can exceed the channel buffer, so a blocking
	// send on the caller's goroutine would deadlock boot. One goroutine feeds the worker at
	// its drain rate (not one per over-buffer block); the worker dedups via MinedSet/tryClaim.
	go func() {
		defer u.minedNotSetFeederActive.Store(false)

		for _, block := range blocksMinedNotSet {
			select {
			case <-ctx.Done():
				return
			case u.setMinedChan <- block.Hash():
			}
		}
	}()
}

// enqueueSetMined schedules blockHash for the setMinedChan worker without ever blocking
// the caller. The worker is the sole drainer of setMinedChan, so a blocking send would
// wedge mined finalization — most acutely from the worker's own retry path, where a
// blocking self-send into a full channel deadlocks the one goroutine that drains it.
//
// A direct send is attempted first; if the buffer is full the hash is parked in the
// setMinedOverflow set instead of spawning a goroutine per call. The set is keyed by
// hash, so a saturated channel costs at most one entry per distinct block no matter how
// often producers re-present it — bounded and deduped under exactly the sustained-stall
// scenario this code path exists for. The worker drains the set via nextSetMinedHash
// once the channel empties, and dedups via the MinedSet/tryClaim guards, so overflow
// reordering is harmless.
func (u *BlockValidation) enqueueSetMined(blockHash *chainhash.Hash) {
	if u.setMinedDisabled {
		return
	}

	select {
	case u.setMinedChan <- blockHash:
	default:
		u.setMinedOverflowMu.Lock()
		u.setMinedOverflow[*blockHash] = struct{}{}
		u.setMinedOverflowMu.Unlock()

		// Counted so operators can see back-pressure: producers outpacing the
		// serial setMined worker.
		prometheusBlockValidationSetMinedEnqueueOverflow.Inc()

		// Wake the worker in case it is blocked on an empty channel (the channel
		// can drain completely between the failed send above and this point).
		select {
		case u.setMinedOverflowSignal <- struct{}{}:
		default:
		}
	}
}

// nextSetMinedHash returns the next block hash for the setMined worker to process,
// preferring setMinedChan and falling back to the overflow set. It blocks until a hash
// is available and returns nil only when ctx is done. Only the setMined worker calls
// this.
func (u *BlockValidation) nextSetMinedHash(ctx context.Context) *chainhash.Hash {
	for {
		select {
		case blockHash := <-u.setMinedChan:
			return blockHash
		default:
		}

		if blockHash := u.popSetMinedOverflow(); blockHash != nil {
			return blockHash
		}

		select {
		case <-ctx.Done():
			return nil
		case blockHash := <-u.setMinedChan:
			return blockHash
		case <-u.setMinedOverflowSignal:
			// re-check the overflow set
		}
	}
}

// popSetMinedOverflow removes and returns one hash from the overflow set, or nil if the
// set is empty. Order is unspecified; correctness relies on the worker's idempotent
// MinedSet/tryClaim guards, not FIFO delivery.
func (u *BlockValidation) popSetMinedOverflow() *chainhash.Hash {
	u.setMinedOverflowMu.Lock()
	defer u.setMinedOverflowMu.Unlock()

	for h := range u.setMinedOverflow {
		delete(u.setMinedOverflow, h)

		blockHash := h

		return &blockHash
	}

	return nil
}

// scheduleSetMinedRetry waits out backoff in a dedicated goroutine and then re-enqueues
// blockHash for the setMinedChan worker, rather than sleeping on the worker itself.
//
// The worker is the sole drainer of setMinedChan (and its overflow set); sleeping there
// stops it draining for the whole backoff, so mined-status notifications back up behind a
// single failing block. Off-loading keeps the worker draining while the retry waits. The
// re-enqueue goes through enqueueSetMined, which never blocks (it falls back to the
// overflow set), so only the timer is a cancellable wait.
//
// The goroutine is registered with backgroundTasks and cancellable via ctx so it can
// never outlive shutdown. The block is marked retry-pending (setMinedRetryPending) for
// the whole backoff window: while a retry is pending the worker skips re-processing the
// same hash, so a re-trigger arriving during the backoff (e.g. a child re-triggering its
// not-yet-mined parent) does not race a second setTxMinedStatus and inflate the retry
// counter toward a premature manual_intervention_required drop. This restores the dedup
// the old inline time.Sleep provided implicitly.
func (u *BlockValidation) scheduleSetMinedRetry(ctx context.Context, blockHash *chainhash.Hash, backoff time.Duration) {
	u.setMinedRetryPending.Store(*blockHash, struct{}{})

	u.backgroundTasks.Add(1)

	go func() {
		defer u.backgroundTasks.Done()

		t := time.NewTimer(backoff)
		defer t.Stop()

		select {
		case <-t.C:
			// Clear the pending marker before re-enqueueing so the worker re-claims and
			// re-processes this hash; the tiny window between clear and re-pickup can at
			// most let one already-queued duplicate through, which is equivalent to the
			// retry itself (same hash) and still advances the counter by exactly one.
			u.setMinedRetryPending.Delete(*blockHash)
			u.enqueueSetMined(blockHash)
		case <-ctx.Done():
			u.setMinedRetryPending.Delete(*blockHash)
		}
	}()
}

// isParentFinalizing reports whether blockHash is still going through setTxMined
// finalization: either actively being processed by the setMinedChan worker
// (blockHashesCurrentlyValidated) or waiting out a retry backoff in a
// scheduleSetMinedRetry goroutine (setMinedRetryPending). checkParentProcessingComplete
// uses this so a child keeps waiting across its parent's whole retry window - the
// backoff is now off-loaded and releases the blockHashesCurrentlyValidated claim
// immediately, so without also consulting setMinedRetryPending a child would fall
// straight through to the bounded parent-mined wait and give up (block-found churn)
// while a transiently-failing parent is still retrying.
func (u *BlockValidation) isParentFinalizing(blockHash *chainhash.Hash) bool {
	if u.blockHashesCurrentlyValidated.Exists(*blockHash) {
		return true
	}

	_, retryPending := u.setMinedRetryPending.Load(*blockHash)

	return retryPending
}

func (u *BlockValidation) processSubtreesNotSet(ctx context.Context, g *errgroup.Group) {
	if u.blockchainClient == nil {
		return
	}

	// get all blocks that have subtrees not set
	blocksSubtreesNotSet, err := u.blockchainClient.GetBlocksSubtreesNotSet(ctx)
	if err != nil {
		u.logger.Errorf("[BlockValidation:start] failed to get blocks subtrees not set: %s", err)
	}

	if len(blocksSubtreesNotSet) > 0 {
		u.logger.Infof("[BlockValidation:start] found %d blocks subtrees not set", len(blocksSubtreesNotSet))

		// Best-effort current height, used only to tell a block whose missing subtree file is an
		// anomaly worth surfacing (Warn) from one whose files are certainly gone for good (Debug):
		// see the comment at the Warnf/Debugf choice below. A failure here just leaves haveHeight
		// false, so every miss stays at Warn - the safe default.
		currentHeight, haveHeight := uint32(0), false
		if _, meta, bhErr := u.blockchainClient.GetBestBlockHeader(ctx); bhErr == nil && meta != nil {
			currentHeight, haveHeight = meta.Height, true
		}

		for _, block := range blocksSubtreesNotSet {
			block := block

			g.Go(func() error {
				// A panic is logged and swallowed like every other failure in this sweep, so one
				// bad block cannot stop the service from starting. Its subtrees_set stays false.
				defer recoverChildPanic(u.logger, recoveredPanicPathService, nil, nil, "[BlockValidation:start][%s] subtrees_set sweep", block.Hash().String())

				// See subtreeFilesReady for why the sweep, and only the sweep, needs this check.
				ready, missing, err := u.subtreeFilesReady(ctx, block)
				if err != nil {
					u.logger.Errorf("[BlockValidation:start][%s] failed to check subtree files, leaving subtrees_set false: %s", block.Hash().String(), err)
					return nil
				}

				if !ready {
					// Subtree files are written with a DAH of block.Height +
					// subtreeBlockHeightRetention (quick_validate.go) or of the UTXO store's
					// height at write time + the same retention (subtreevalidation's
					// storeSubtreeFiles, where that height is normally below block.Height), so
					// once currentHeight passes block.Height + retention the DAH sweeper has
					// normally already deleted the file and this block can never satisfy
					// subtreeFilesReady - it is stuck, not merely slow, and Warn every minute
					// forever for it would be noise. The one exception is a lower-height fork
					// block validated while the UTXO store is ahead of it; its files expire a
					// little later, so a miss there is logged at Debug slightly early. Below that
					// height a missing file usually means a genuine anomaly on a validation path
					// that already wrote its files before the block was added (see
					// subtreeFilesReady) - a transient storage error, or a write still in flight -
					// so it is still worth a Warn. One path skips validation entirely: the
					// blockchain service's raw RevalidateBlock (its /revalidate/:hash endpoint, or
					// a direct gRPC call; RevalidateBlock.go) clears invalid without writing or
					// checking any file. That does not usually land here, though. Every
					// storeInvalidBlock record that names subtrees is written only after
					// validateBlockSubtrees has stored its files, so inside the retention window
					// the files are normally still present and the sweep sets the flag (see
					// subtreeFilesReady); past it they have normally expired and the miss is
					// logged at Debug like any other stuck block.
					logf := u.logger.Warnf
					if haveHeight && currentHeight > block.Height+u.subtreeBlockHeightRetention {
						logf = u.logger.Debugf
					}

					logf("[BlockValidation:start][%s] %d of %d subtree files missing, leaving subtrees_set false for a later sweep", block.Hash().String(), missing, len(block.Subtrees))

					return nil
				}

				u.logger.Infof("[BlockValidation:start] processing block subtrees DAH not set: %s", block.Hash().String())

				if err := u.updateSubtreesDAH(ctx, block); err != nil {
					u.logger.Errorf("[BlockValidation:start] failed to update subtrees DAH: %s", err)
				}

				return nil
			})
		}
	}
}

// subtreeFilesReady reports whether every subtree file referenced by block already exists in
// subtreeStore. processSubtreesNotSet calls this before calling updateSubtreesDAH; the three
// callers that reach updateSubtreesDAH directly (ValidateBlock, its optimistic-mining background
// goroutine, and quick-validation's commitBlock) do not need it because they call immediately
// after their own validation has confirmed the subtrees - an extra Exists check there would cost
// a syscall per subtree per block for no new information. The sweep has no such guarantee: it
// runs on its own ticker, including after a restart, independently of whatever put the block at
// subtrees_set=false.
//
// This restores a guarantee PR #506 ("make block persister the authority for permanent file
// promotion") removed as a side effect: before that PR, updateSubtreesDAH looped over
// block.Subtrees calling subtreeStore.SetDAH(..., 0), which failed with ErrNotFound for a missing
// file and so implicitly blocked subtrees_set until every file existed. PR #506 removed that loop
// (it was leaking permanent files for orphaned blocks) and, with it, the implicit check.
// subtrees_set=true is what setMined and p2p block announcement (services/p2p/Server.go,
// announceBlock) both trust as proof the files exist, so do not remove this on the assumption
// updateSubtreesDAH still guards it - it no longer does.
//
// This is a defensive backstop, not a gate on background validation: every validation path that
// inserts a non-invalid block with subtrees_set=false (ValidateBlock, both optimistic and not,
// which the legacy-sync route also uses, always non-optimistically) writes the subtree files
// synchronously, BEFORE the block is added, so they are normally already present the instant the
// sweep would see the block. Two block-arrival inserts never reach the sweep at all, because they
// write subtrees_set=true in the insert itself: block assembly's own
// (services/blockassembly/Server.go) and quick validation's commitBlock, which catch-up and the
// legacy unified route use. (The genesis insert in stores/blockchain/sql/sql.go and the
// cmd/seeder headers-only import do the same, but neither block names any subtrees.) One route
// bypasses validation altogether: the blockchain service's raw RevalidateBlock, reached through
// its HTTP /revalidate/:hash endpoint or by calling the gRPC method of that name directly
// (services/blockchain/Server.go -> Blockchain.RevalidateBlock ->
// stores/blockchain/sql/RevalidateBlock.go). It clears invalid without fetching or checking a
// single file. Every storeInvalidBlock record that names subtrees was written only after
// validateBlockSubtrees stored them (a coinbase-only record names none), so inside the retention
// window the sweep normally finds every file and sets subtrees_set on a block whose last verdict
// was invalid and that nothing has validated since; past the window the files have normally
// expired and the block stays at subtrees_set=false, logged at Debug - see the Warnf/Debugf
// choice above. (blockvalidation's own reconsider path also ends in that gRPC call, but only
// after ValidateBlock has validated the block and written its files.) Elsewhere, what optimistic
// mining defers to a background goroutine is the later, heavier block.Valid() consensus check,
// not subtree file writing - so a missing file on a validation-path block almost always means a
// genuine anomaly (crash mid-write, storage error, expired retention), not "still validating."
// See the KNOWN LIMITATION note on updateSubtreesDAH for the real, still-open gap this does NOT
// close: the files existing is not proof that block.Valid() - including any revalidation it
// takes to reach a verdict - ever succeeded.
func (u *BlockValidation) subtreeFilesReady(ctx context.Context, block *model.Block) (ready bool, missing int, err error) {
	for _, hash := range block.Subtrees {
		exists, existsErr := u.subtreeStore.Exists(ctx, hash[:], fileformat.FileTypeSubtree)
		if existsErr != nil {
			return false, 0, errors.NewStorageError("[subtreeFilesReady][%s] failed to check subtree file %s", block.Hash().String(), hash.String(), existsErr)
		}

		if !exists {
			missing++
		}
	}

	return missing == 0, missing, nil
}

// SetBlockExists marks a block as existing in the validation system's cache.
//
// This function updates the internal block existence cache to indicate that a block
// with the specified hash is known to exist. This is typically called after a block
// has been successfully validated or when its existence has been confirmed through
// other means, helping to optimize future existence checks.
//
// The function provides a simple caching mechanism that avoids repeated expensive
// lookups to the blockchain client for blocks that are known to exist.
//
// Parameters:
//   - hash: Hash of the block to mark as existing
//
// Returns:
//   - error: Always returns nil in the current implementation
func (u *BlockValidation) SetBlockExists(hash *chainhash.Hash) error {
	u.blockExistsCache.Set(*hash, true)
	return nil
}

// GetBlockExists checks whether a block exists in the validation system.
// It first checks the internal cache, then falls back to the blockchain client
// if necessary.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Hash of the block to check
//
// Returns:
//   - bool: Whether the block exists
//   - error: Any error encountered during the check
func (u *BlockValidation) GetBlockExists(ctx context.Context, hash *chainhash.Hash) (bool, error) {
	start := time.Now()
	stat := gocore.NewStat("GetBlockExists")

	defer func() {
		stat.AddTime(start)
	}()

	_, ok := u.blockExistsCache.Get(*hash)
	if ok {
		return true, nil
	}

	exists, err := u.blockchainClient.GetBlockExists(ctx, hash)
	if err != nil {
		return false, err
	}

	if exists {
		u.blockExistsCache.Set(*hash, true)
	}

	return exists, nil
}

// SetSubtreeExists marks a subtree as existing in the validation system's cache.
//
// This function updates the internal subtree existence cache to indicate that a subtree
// with the specified hash is known to exist. This is typically called after a subtree
// has been successfully validated or when its existence has been confirmed through
// other means, helping to optimize future existence checks.
//
// The function provides a simple caching mechanism that avoids repeated expensive
// lookups to the blockchain client for subtrees that are known to exist. The cache
// is implemented as an expiring map, where entries are automatically removed after
// a specified retention period.
//
// Parameters:
//   - hash: Hash of the subtree to mark as existing
//
// Returns:
//   - error: Any error encountered during the cache update
func (u *BlockValidation) SetSubtreeExists(hash *chainhash.Hash) error {
	u.subtreeExistsCache.Set(*hash, true)
	return nil
}

// GetSubtreeExists checks whether a subtree exists in the validation system.
// It first checks the internal cache, then falls back to the subtree store
// if necessary.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Hash of the subtree to check
//
// Returns:
//   - bool: Whether the subtree exists
//   - error: Any error encountered during the check
func (u *BlockValidation) GetSubtreeExists(ctx context.Context, hash *chainhash.Hash) (bool, error) {
	ctx, _, deferFn := tracing.Tracer("blockvalidation").Start(ctx, "GetSubtreeExists")
	defer deferFn()

	_, ok := u.subtreeExistsCache.Get(*hash)
	if ok {
		return true, nil
	}

	exists, err := u.subtreeStore.Exists(ctx, hash[:], fileformat.FileTypeSubtree)
	if err != nil {
		exists, err = u.subtreeStore.Exists(ctx, hash[:], fileformat.FileTypeSubtreeToCheck)
		if err != nil {
			return false, err
		}
	}

	if exists {
		u.subtreeExistsCache.Set(*hash, true)
	}

	return exists, nil
}

// hasValidSubtrees checks if a block has all its subtrees properly loaded.
// A block is considered to have valid subtrees when:
// - The number of SubtreeSlices equals the number of Subtrees
// - There is at least one subtree
// - None of the SubtreeSlices are nil
//
// Parameters:
//   - block: The block to check
//
// Returns:
//   - bool: true if all subtrees are valid and loaded, false otherwise
func (u *BlockValidation) hasValidSubtrees(block *model.Block) bool {
	if block == nil {
		return false
	}

	return block.SubtreesLoaded()
}

// tryClaimBlockForSetMined atomically checks if a block is already being processed for setTxMined
// and claims it if not. Returns true if the block was successfully claimed, false if already in progress.
// This prevents duplicate processing when multiple sources (Kafka notifications, periodic jobs, retries)
// attempt to process the same block concurrently.
func (u *BlockValidation) tryClaimBlockForSetMined(blockHash *chainhash.Hash) bool {
	u.setMinedMu.Lock()
	defer u.setMinedMu.Unlock()

	if u.blockHashesCurrentlyValidated.Exists(*blockHash) {
		return false
	}
	_ = u.blockHashesCurrentlyValidated.Put(*blockHash)
	return true
}

// subtreeAbsent reports whether a subtree store read failed because the subtree
// is not there. A storage error is the store failing while it looked, whatever
// it wraps, so it never counts as absent: errors.Is walks the chain, and a
// storage error over a not-found would otherwise be skipped as a missing
// subtree. Same rule as writeStoreError in stores/blob/server.go.
func subtreeAbsent(err error) bool {
	return errors.Is(err, errors.ErrNotFound) && !errors.Is(err, errors.ErrStorageError)
}

// reloadSubtreesForInvalidBlock reloads an invalid block's subtrees from the
// store. Each subtree is read as FileTypeSubtree and then as
// FileTypeSubtreeToCheck, and the first copy that reads, parses and whose root
// matches the subtree hash is used. A subtree with no usable copy is left nil,
// because a retry cannot bring one back: an absent copy stays absent, and a
// corrupt one (a bad header, a body that does not parse, or a body whose nodes
// hash to another root) reads the same bytes every time, since the stores
// write blobs whole. Any other read failure is returned: it may be transient, and
// skipping it would let the revert finish with that subtree's tags in place.
//
// A skipped subtree whose copies were corrupt, not just absent, leaves its
// transactions tagged with the invalid block, so it is logged with
// manual_intervention_required and counted in revert_subtree_corrupt_total.
// Retrying instead would keep the block at mined_set=false and hold block
// assembly's WaitForPendingBlocks until an operator repaired the file.
//
// On that error the subtrees already loaded are closed before returning. They
// never reach the block, and an mmap-backed subtree has no finalizer, so they
// would otherwise keep their mapping and temp backing file until process exit.
func (u *BlockValidation) reloadSubtreesForInvalidBlock(ctx context.Context, block *model.Block) (err error) {
	reloaded := make([]*subtreepkg.Subtree, len(block.Subtrees))

	defer func() {
		if err == nil {
			return
		}

		for i, st := range reloaded {
			if closeErr := st.Close(); closeErr != nil {
				u.logger.Warnf("[setTxMined][%s] failed closing reloaded subtree %d after read failure: %v", block.Hash().String(), i, closeErr)
			}
		}
	}()

	for subtreeIdx, subtreeHash := range block.Subtrees {
		subtree, err := u.reloadSubtreeForInvalidBlock(ctx, block, subtreeIdx, subtreeHash)
		if err != nil {
			return err
		}

		reloaded[subtreeIdx] = subtree
	}

	// Built locally and swapped in under the block's mutex. The store reads above
	// deliberately stay outside it: holding the block's subtree mutex across
	// store I/O is what makes an eviction of the same block stall the whole
	// lastValidatedBlocks cache.
	block.ReplaceSubtreeSlices(reloaded)

	return nil
}

// reloadSubtreeForInvalidBlock reads one subtree of an invalid block for the
// revert, trying FileTypeSubtree and then FileTypeSubtreeToCheck. It returns
// the first copy that reads, parses and whose root matches subtreeHash, nil
// with no error when no copy is
// usable, and an error only for a read failure a retry might clear. See
// reloadSubtreesForInvalidBlock for the rule.
func (u *BlockValidation) reloadSubtreeForInvalidBlock(ctx context.Context, block *model.Block, subtreeIdx int, subtreeHash *chainhash.Hash) (*subtreepkg.Subtree, error) {
	var corrupt []string

	for _, fileType := range []fileformat.FileType{fileformat.FileTypeSubtree, fileformat.FileTypeSubtreeToCheck} {
		subtreeBytes, err := u.subtreeStore.Get(ctx, subtreeHash[:], fileType)
		if err != nil {
			switch {
			case errors.IsBlobCorrupt(err):
				corrupt = append(corrupt, fmt.Sprintf("%s: %v", fileType, err))
				continue
			case subtreeAbsent(err):
				continue
			default:
				return nil, errors.NewProcessingError("[setTxMined][%s] failed to read subtree %d/%s as %s", block.Hash().String(), subtreeIdx, subtreeHash.String(), fileType, err)
			}
		}

		subtree, err := u.newSubtreeFromBytes(subtreeBytes)
		if err != nil {
			corrupt = append(corrupt, fmt.Sprintf("%s: failed to parse: %v", fileType, err))
			continue
		}

		// The revert unmines the transactions this list names, so it must be the subtree the
		// block commits to. A copy whose nodes hash to another root is as unusable as one that
		// does not parse.
		// ValidateSubtreeNodesMatchKey hashes the node list: a deserialized subtree's RootHash
		// is the root field stored in the file, which damaged node bytes would leave intact.
		if err := model.ValidateSubtreeNodesMatchKey(subtree, subtreeHash); err != nil {
			corrupt = append(corrupt, fmt.Sprintf("%s: %v", fileType, err))

			if closeErr := subtree.Close(); closeErr != nil {
				u.logger.Warnf("[setTxMined][%s] failed closing mismatched subtree %d/%s: %v", block.Hash().String(), subtreeIdx, subtreeHash.String(), closeErr)
			}

			continue
		}

		u.logger.Debugf("[setTxMined][%s] loaded subtree %d/%s from store as %s", block.Hash().String(), subtreeIdx, subtreeHash.String(), fileType)

		return subtree, nil
	}

	if len(corrupt) == 0 {
		u.logger.Warnf("[setTxMined][%s] subtree %d/%s not in store", block.Hash().String(), subtreeIdx, subtreeHash.String())
		return nil, nil
	}

	prometheusBlockValidationRevertSubtreeCorrupt.Inc()

	u.logger.Errorf("[setTxMined][%s] manual_intervention_required: subtree %d/%s has no usable copy, its transactions keep this invalid block's tag: %s", block.Hash().String(), subtreeIdx, subtreeHash.String(), strings.Join(corrupt, "; "))

	return nil, nil
}

// setTxMinedStatus marks all transactions within a block as mined in the blockchain system.
//
// This function updates the mining status of all transactions contained within the specified
// block, transitioning them from validated to mined state. This is a critical operation
// that occurs after a block has been successfully validated and accepted into the blockchain.
//
// The function performs several key operations:
// 1. Retrieves transaction metadata for all transactions in the block
// 2. Updates the mining status in the transaction store
// 3. Manages state transitions for transaction lifecycle tracking
// 4. Ensures consistency between block validation and transaction mining states
//
// Parameters:
//   - ctx: Context for the operation, enabling cancellation and timeout handling
//   - blockHash: Hash of the block containing transactions to mark as mined
//
// Returns:
//   - error: Any error encountered during the mining status update process
func (u *BlockValidation) setTxMinedStatus(ctx context.Context, blockHash *chainhash.Hash, unsetMined ...bool) (err error) {
	ctx, _, deferFn := tracing.Tracer("blockvalidation").Start(ctx, "setTxMined",
		tracing.WithParentStat(u.stats),
		tracing.WithLogMessage(u.logger, "[setTxMined][%s] setting tx mined", blockHash.String()),
	)
	defer deferFn()

	var (
		block           *model.Block
		blockHeaderMeta *model.BlockHeaderMeta
		onLongestChain  bool
		ids             []uint32
	)

	// Take the block out of the cache in one step. Whoever removes a block from
	// lastValidatedBlocks owns it from then on and is the only one that may release
	// its subtrees. ValidateBlock's updateSubtreesDAH failure path races this worker
	// for the same entry when SetBlockSubtreesSet commits but reports an error; a
	// Get followed by a separate Delete let both sides believe they had it.
	cachedBlock, blockWasAlreadyCached := u.lastValidatedBlocks.GetAndDelete(*blockHash)

	if blockWasAlreadyCached && cachedBlock != nil {
		// Verify the cached block has subtrees loaded
		if u.hasValidSubtrees(cachedBlock) {
			u.logger.Debugf("[setTxMined][%s] using cached block with subtrees", blockHash.String())
			block = cachedBlock
		} else {
			u.logger.Warnf("[setTxMined][%s] cached block has invalid subtrees, fetching from blockchain", blockHash.String())
			blockWasAlreadyCached = false

			// Taken out of the cache, so the eviction function will never see it:
			// release whatever subtrees it still holds before dropping it.
			releaseBlockNodes(cachedBlock)
		}
	}

	if !blockWasAlreadyCached || block == nil {
		// get the block from the blockchain
		if block, err = u.blockchainClient.GetBlock(ctx, blockHash); err != nil {
			return errors.NewServiceError("[setTxMined][%s] failed to get block from blockchain", blockHash.String(), err)
		}
	}

	// A failed attempt is retried; its subtree files must still be there for the retry. A re-queue
	// is not a failure: the block's state moved, and the worker picks it up again after a backoff.
	defer func() {
		var requeue *setMinedRequeueError
		if err != nil && !errors.As(err, &requeue) {
			u.keepSubtreeFiles(ctx, block)
		}
	}()

	_, blockHeaderMeta, err = u.blockchainClient.GetBlockHeader(ctx, blockHash)
	if err != nil {
		return errors.NewServiceError("[setTxMined][%s] failed to get block header from blockchain", blockHash.String(), err)
	}

	// Capture the generation before any work. Everything this run decides (tag or untag,
	// on the longest chain or not) is read after this point, so a reset that lands later
	// moves the generation and the final SetBlockMinedSet is refused.
	minedSetGeneration := blockHeaderMeta.MinedSetGeneration

	// The caller read the invalid flag earlier, in its own GetBlockHeader. If an invalidate
	// or revalidate landed between that read and this one, the generation above already
	// counts it, so the guard cannot catch a run started on the stale flag. Ask the
	// worker to re-queue instead; the next pick-up reads both together.
	if startedInvalid := len(unsetMined) > 0 && unsetMined[0]; startedInvalid != blockHeaderMeta.Invalid {
		u.logger.Warnf("[setTxMined][%s] block invalid flag changed before the run started (caller saw %t, now %t), re-queueing", blockHash.String(), startedInvalid, blockHeaderMeta.Invalid)

		// A block taken from lastValidatedBlocks may hold mmap-backed subtrees, which
		// have no finalizer; release them before dropping the block.
		if releaseErr := block.ReleaseSubtreeNodes(nil); releaseErr != nil {
			u.logger.Warnf("[setTxMined][%s] failed closing subtrees before re-queue: %v", blockHash.String(), releaseErr)
		}

		return &setMinedRequeueError{reason: fmt.Sprintf("invalid flag changed before the run started (caller saw %t, now %t)", startedInvalid, blockHeaderMeta.Invalid)}
	}

	if u.settings.UtxoStore.LaneMigration.StopsMinedWrites() {
		return u.setLaneMinedStatus(ctx, block, blockHeaderMeta, minedSetGeneration, len(unsetMined) > 0 && unsetMined[0])
	}

	onLongestChain, err = u.blockchainClient.CheckBlockIsInCurrentChain(ctx, []uint32{blockHeaderMeta.ID})
	if err != nil {
		return errors.NewServiceError("[setTxMined][%s] failed to check if block is on longest chain", blockHash.String(), err)
	}

	if len(unsetMined) > 0 && unsetMined[0] {
		u.logger.Warnf("[setTxMined][%s] block is marked as invalid, will attempt to unset tx mined", block.Hash().String())

		// A block taken from lastValidatedBlocks arrives here with its subtrees
		// still loaded. Overwriting SubtreeSlices below drops the only reference
		// to them, and an mmap-backed subtree has no finalizer — its mapping and
		// its temp backing file would survive until process exit. Release first.
		//
		// A full release, unlike the reload in model.GetAndValidateSubtrees which
		// closes only mmap-backed subtrees. The difference is ownership, not
		// oversight: this block is exclusively ours. It reached the cache only
		// after its validation finished, so the SubtreeWriteJobs that shared
		// quick_validate's subtrees have all been drained, and blockassembly's
		// blocks never enter this cache. Gutting the heap-backed nodes here is
		// the point — it returns the memory of a block being discarded.
		if releaseErr := block.ReleaseSubtreeNodes(nil); releaseErr != nil {
			u.logger.Warnf("[setTxMined][%s] failed closing subtrees before unset-mined reload: %v", block.Hash().String(), releaseErr)
		}

		if err = u.reloadSubtreesForInvalidBlock(ctx, block); err != nil {
			return err
		}

		// The reloaded subtrees belong to this call alone, so release them on
		// every exit. The revert can now fail, and each retry reloads them; an
		// early return that skipped the release below would leak one set of
		// mmap mappings and temp files per attempt. On success the explicit
		// release below has already run and this one finds only nil entries.
		defer func() {
			if releaseErr := block.ReleaseSubtreeNodes(nil); releaseErr != nil {
				u.logger.Warnf("[setTxMined][%s] failed closing reloaded subtrees after unset-mined revert: %v", block.Hash().String(), releaseErr)
			}
		}()
	} else {
		// All subtrees should already be available for fully processed blocks. When one is gone,
		// it is fetched from a peer and the load tried again, up to maxSubtreeRecoveries times.
		storedTxCount := block.TransactionCount

		_, err = block.GetSubtrees(ctx, u.logger, u.subtreeStore, u.settings.Block.GetAndValidateSubtreesConcurrency)

		// GetSubtrees counts the loaded nodes into TransactionCount. When that differs from the stored
		// count, a peer's unvalidated list with the right root and a repeated or zero node is dropped
		// and fetched the same way as a missing one; a list with other wrong nodes is kept. A
		// validated FileTypeSubtree is left in place, and the block goes on with it.
		for attempt := 0; u.subtreeRecovery != nil; attempt++ {
			if err == nil && block.TransactionCount != storedTxCount {
				err = u.dropWrongSubtreeLists(ctx, block, storedTxCount)
			}

			if err == nil || !errors.Is(err, errors.ErrNotFound) || attempt == maxSubtreeRecoveries {
				break
			}

			if recoverErr := u.recoverMissingSubtrees(ctx, block, storedTxCount); recoverErr != nil {
				return errors.NewProcessingError("[setTxMined][%s] subtrees of the block are missing and could not be fetched from a peer", block.Hash().String(), recoverErr)
			}

			_, err = block.GetSubtrees(ctx, u.logger, u.subtreeStore, u.settings.Block.GetAndValidateSubtreesConcurrency)
		}

		if err != nil {
			return errors.NewProcessingError("[setTxMined][%s] failed to get subtrees from block", block.Hash().String(), err)
		}
	}

	// Get recent ancestor block IDs for fast-path double-spend checking
	// Use configurable limit instead of math.MaxInt32 to reduce memory usage
	recentBlockIDsLimit := uint64(50000) // Default fallback
	if u.settings.BlockValidation.RecentBlockIDsLimit > 0 {
		recentBlockIDsLimit = u.settings.BlockValidation.RecentBlockIDsLimit
	}
	if ids, err = u.blockchainClient.GetBlockHeaderIDs(ctx, blockHash, recentBlockIDsLimit); err != nil || len(ids) == 0 {
		if err != nil {
			return errors.NewServiceError("[setTxMined][%s] failed to get block header ids", blockHash.String(), err)
		}
		return errors.NewServiceError("[setTxMined][%s] failed to get block header ids", blockHash.String())
	}

	// Records quick validation wrote carry the id it reserved; queried keeps the ids the slow path
	// asks about, so a stored block whose records name an id no block holds is found below.
	queried := &ancestorQueryRecorder{client: u.blockchainClient}

	// At shadow the mined write also returns each member's own lane position, for the membership
	// check once the block's rows are in (storeMinedLaneRows).
	members := u.minedLanePositions(blockHeaderMeta, len(unsetMined) > 0 && unsetMined[0])
	minedCtx := model.ContextWithMinedLanePositions(ctx, members)

	// The block's lane bitmaps files are read before the mined write, which passes over the
	// transactions they list as stored without a record; the mined step's rows come from them too.
	var laneFiles *minedLaneFiles

	if members != nil {
		if laneFiles, err = u.readMinedLaneFiles(ctx, block); err != nil {
			// A block refused at strict lane input is tried again, loading its subtrees each time.
			if releaseErr := block.ReleaseSubtreeNodes(nil); releaseErr != nil {
				u.logger.Warnf("[setTxMined][%s] failed closing subtrees after the lane bitmaps read failed: %v", blockHash.String(), releaseErr)
			}

			return err
		}

		minedCtx = model.ContextWithTxsWithoutRecord(minedCtx, laneFiles.noRecordBySubtree())
	}

	// add the transactions in this block to the block IDs in the utxo store
	if err = shadowLaneDuplicates(ctx, block, ids[0], unsetMined, model.UpdateTxMinedStatus(
		minedCtx,
		u.logger,
		u.settings,
		u.utxoStore,
		block,
		ids[0],
		ids[0:], // recent ancestor block IDs - older blocks checked via blockchain client
		onLongestChain,
		queried, // blockchain client for slow-path checks of older block IDs
		unsetMined...,
	)); err != nil {
		// Nothing uses the block's subtrees after this run; one taken from lastValidatedBlocks may hold
		// mmap-backed subtrees, which have no finalizer.
		defer func() {
			if releaseErr := block.ReleaseSubtreeNodes(nil); releaseErr != nil {
				u.logger.Warnf("[setTxMined][%s] failed closing subtrees after the mined write failed: %v", block.Hash().String(), releaseErr)
			}
		}()

		// check whether we got already mined errors and mark the block as invalid
		if errors.Is(err, errors.ErrBlockInvalid) {
			// mark the block as invalid in the blockchain
			// setTxMined no longer knows which peer supplied the block, so no
			// provenance is attached; the p2p consumer falls back to its peer map.
			return u.markBlockAsInvalid(ctx, block, "contains transactions already on our chain: "+err.Error(), "", "")
		} else if errors.Is(err, errors.ErrBlockParentNotMined) {
			u.logger.Warnf("[setTxMined][%s] skipping, already in progress of setMined for block", block.Hash().String())
			return nil
		}

		// The stored-rows shortcut, only after a write that left records unmarked and found nothing
		// else (markMinedAfterIncompleteWrite). Unless the block's header meta refuses it, it reads the
		// block's lane map rows, and only a block with stored rows goes on to read the block ids of its
		// records other than the coinbase. A block refused after those reads pays them again on every
		// retry. A failed read leaves the block to the failure path. A failed mined_set write returns without
		// the heal marker, since the write may have committed.
		// At strict lane input the stored rows must be proven, and this shortcut never compares them
		// with the block, so the block takes the failure path.
		if !u.settings.UtxoStore.LaneStrict() && hasErrorMarker(err, model.MinedWriteIncompleteKey) {
			marked, shortcutErr := u.markMinedAfterIncompleteWrite(ctx, block, blockHeaderMeta, ids, queried.ids())

			var (
				requeue   *setMinedRequeueError
				markWrite *storedRowsMarkError
			)

			switch {
			case marked:
				u.logger.Warnf("[setTxMined][%s] kept the block's stored lane map rows after the mined write left records unmarked: %v", block.Hash().String(), err)

				return nil
			case errors.As(shortcutErr, &requeue), errors.As(shortcutErr, &markWrite):
				u.logger.Warnf("[setTxMined][%s] the stored-rows shortcut's mined_set write did not go through (%v) after the mined write left records unmarked: %v", block.Hash().String(), shortcutErr, err)

				return shortcutErr
			case shortcutErr != nil:
				u.logger.Warnf("[setTxMined][%s] the stored-rows shortcut could not judge the block, leaving it to the failure path: %v", block.Hash().String(), shortcutErr)
			}
		}

		return markMinedStatusNotWritten(errors.NewProcessingError("[setTxMined][%s] error updating tx mined status", block.Hash().String(), err))
	}

	// Close mmap-backed subtrees and clear to free memory. Routed through
	// ReleaseSubtreeNodes so the entries are nil-ed under the block's subtree
	// mutex. A block taken from lastValidatedBlocks is no longer reachable there
	// (GetAndDelete above), so nothing else releases it. Nodes are not pooled here
	// (put is nil): a block fetched fresh from the blockchain has no node
	// allocator, so its slices never came from the pool. A block taken from
	// lastValidatedBlocks does carry pool-allocated slices — recycling those is
	// a possible improvement, not a requirement, and is left out of this change.
	if releaseErr := block.ReleaseSubtreeNodes(nil); releaseErr != nil {
		u.logger.Warnf("[setTxMined][%s] failed closing subtrees after setting mined: %v", block.Hash().String(), releaseErr)
	}

	// Unmarking runs only for an invalid block, which the heal refuses as off the main chain, so
	// skipping it here saves only the lookups.
	if len(unsetMined) == 0 || !unsetMined[0] {
		healed, healErr := u.healIfRecordsNameAnUnstoredBlock(ctx, blockHash, queried.ids())
		if healErr != nil {
			return healErr
		}

		// The heal can write records the mined write above passed over, and at shadow it deletes the
		// lane bitmaps files this run read, so the step runs again, as retrySetMinedAfterHeal runs it.
		if healed {
			return u.setTxMinedStatus(ctx, blockHash, false)
		}
	}

	// update block mined_set to true, but only if the block's mined_set generation is still
	// the one this run started from. ClearBlockMinedSet, InvalidateBlock and RevalidateBlock
	// clear mined_set so the block is processed again, and bump the generation. Overwriting
	// mined_set here would make the worker's MinedSet guard and the mined-not-set sweep both
	// skip the block for good, leaving its transactions tagged for a chain state that no
	// longer holds.
	// At shadow the block's lane map rows go in before mined_set goes true, as the last step before
	// it, so records an earlier step finished are in them.
	if err = u.storeMinedLaneRows(ctx, block, blockHeaderMeta, len(unsetMined) > 0 && unsetMined[0], laneFiles, members, false); err != nil {
		// At strict lane input the rows must be proven: a refusal found them wrong, and a failed insert
		// may meet different stored rows. Neither leaves stored rows to stand for the block.
		if u.settings.UtxoStore.LaneStrict() {
			return err
		}

		// As at the mined write: the shortcut's mined_set write failures are the run's result, and a
		// failed read of its own leaves the row step's error as the result.
		marked, markErr := u.markMinedIfLaneRowsStored(ctx, block, blockHeaderMeta)

		var (
			requeue   *setMinedRequeueError
			markWrite *storedRowsMarkError
		)

		switch {
		case marked:
			u.logger.Warnf("[setTxMined][%s] kept the block's stored lane map rows after the row step failed: %v", block.Hash().String(), err)

			return nil
		case errors.As(markErr, &requeue), errors.As(markErr, &markWrite):
			u.logger.Warnf("[setTxMined][%s] the stored-rows shortcut's mined_set write did not go through (%v) after the row step failed: %v", block.Hash().String(), markErr, err)

			return markErr
		case markErr != nil:
			u.logger.Warnf("[setTxMined][%s] the stored-rows shortcut could not judge the block after the row step failed: %v", block.Hash().String(), markErr)
		}

		return err
	}

	return u.setBlockMinedSetAt(ctx, blockHash, minedSetGeneration)
}

// setBlockMinedSetAt sets blockHash's mined_set if its generation is still generation, the one the
// run started from. A generation that moved is returned as setMinedRequeueError.
func (u *BlockValidation) setBlockMinedSetAt(ctx context.Context, blockHash *chainhash.Hash, generation uint64) error {
	if err := u.blockchainClient.SetBlockMinedSet(ctx, blockHash, generation); err != nil {
		if errors.Is(err, errors.ErrStateError) {
			// Not a failure of this run: the block must be processed again under its new
			// state. The worker re-queues it after a backoff and leaves the retry counter alone.
			u.logger.Warnf("[setTxMined][%s] block mined_set was cleared during the run, re-queueing: %v", blockHash.String(), err)

			return &setMinedRequeueError{reason: "mined_set generation moved during the run: " + err.Error()}
		}

		return errors.NewServiceError("[setTxMined][%s] failed to set block mined", blockHash.String(), err)
	}

	return nil
}

// setLaneMinedStatus is the mined step at utxostore_laneMigration lanes, where the mined write has
// stopped: no record is marked or unmarked, so the block's subtrees are not loaded, and the heal,
// which finishes records a mined write could not mark, has nothing to run on. The block's lane map
// rows are built from its lane bitmaps files and checked against its chain for transactions already
// mined there before they go in (storeMinedLaneRows). The files a reorg undoes the block from are
// then kept as long as a reorg can need them (keepReorgFiles), and mined_set is set. A repeat
// invalidates the block, as the mined write's did; an invalid block takes no rows.
func (u *BlockValidation) setLaneMinedStatus(ctx context.Context, block *model.Block, meta *model.BlockHeaderMeta, generation uint64, unsetMined bool) error {
	// A block taken from lastValidatedBlocks may hold mmap-backed subtrees, which have no finalizer.
	if releaseErr := block.ReleaseSubtreeNodes(nil); releaseErr != nil {
		u.logger.Warnf("[setTxMined][%s] failed closing subtrees at lanes: %v", block.Hash().String(), releaseErr)
	}

	if err := u.storeMinedLaneRows(ctx, block, meta, unsetMined, nil, nil, !unsetMined); err != nil {
		if errors.Is(err, errors.ErrBlockInvalid) {
			return u.markBlockAsInvalid(ctx, block, "contains transactions already on our chain: "+err.Error(), "", "")
		}

		return err
	}

	// On every run, one whose rows an earlier run stored included: that run may have stopped before this.
	if err := u.keepReorgFiles(ctx, block, meta, unsetMined); err != nil {
		return err
	}

	return u.setBlockMinedSetAt(ctx, block.Hash(), generation)
}

// isParentMined verifies if a block's parent has been successfully mined and committed to the blockchain.
//
// This function performs a critical validation step in the block processing pipeline by
// ensuring that a block's parent has completed the mining process before allowing the
// current block to proceed with validation. This maintains proper blockchain ordering
// and prevents validation of orphaned or premature blocks.
//
// The function directly queries the blockchain client to check the mined_set status of
// the parent block, using the HashPrevBlock field from the provided block header.
// This check is essential for maintaining chain consistency and proper block sequencing.
//
// Note: This checks only the mined_set flag, not subtrees_set status. This means
// it will wait for the parent to be marked as mined even if its subtrees are still
// being processed, ensuring proper ordering of block validation and mining operations.
//
// Parameters:
//   - ctx: Context for the operation, enabling cancellation and timeout handling
//   - blockHeader: Header of the block whose parent mining status needs verification
//
// Returns:
//   - bool: True if the parent block has been mined, false otherwise
//   - error: Any error encountered during the mining status verification
func (u *BlockValidation) isParentMined(ctx context.Context, blockHeader *model.BlockHeader) (bool, error) {
	parentBlockMined, err := u.blockchainClient.GetBlockIsMined(ctx, blockHeader.HashPrevBlock)
	if err != nil {
		return false, errors.NewServiceError("[isParentMined][%s] failed to get parent mined status", blockHeader.Hash().String(), err)
	}

	return parentBlockMined, nil
}

// IsValidating reports whether the block is being validated, on any path, its settle hook has
// not finished yet, or a caller still waits on one of its attempts and may take it over. A settled
// validation whose entry is still kept for the validationResultGrace window does not count: its
// outcome is already in the store, and the window serves only duplicate arrivals.
func (u *BlockValidation) IsValidating(blockHash *chainhash.Hash) bool {
	u.validatingMu.Lock()
	defer u.validatingMu.Unlock()

	waiting := u.validationWaiters[*blockHash] > 0

	if waiting {
		return true
	}

	result, ok := u.blocksCurrentlyValidating.Get(*blockHash)
	if !ok {
		return false
	}

	finished := result.settled
	if finished == nil {
		finished = result.done
	}

	select {
	case <-finished:
		return false
	default:
		return true
	}
}

// SetValidationDoneHooks sets the hooks run, on their own goroutine, each time a block's
// validation result is published: settle with the block and the validation error, then wake once
// the attempt has settled. A caller still waiting on the block keeps it counting as validating.
// The last one to leave also calls wake, from its own goroutine, which can be before the attempt
// has settled. Either may be nil.
func (u *BlockValidation) SetValidationDoneHooks(settle func(*chainhash.Hash, error), wake func()) {
	u.validationDoneHooks.Store(&validationDoneHooks{settle: settle, wake: wake})
}

// runOncePerBlock ensures validation runs only once per block.
// Another caller waits; if the finished attempt's result is caller-specific
// (isCallerSpecificResult) and this caller's context is still active, this caller validates the
// block unless another caller has already taken the entry over, in which case it waits for that
// attempt; otherwise it returns the finished attempt's result. A waiting caller keeps the block
// counting as validating until it returns or its takeover is published, so the block's children
// are not released in between.
// validationResultGrace is how long a finished validation's result that is not caller-specific
// stays published for concurrent arrivals of the same block before runOncePerBlock drops the
// entry, and a re-entry in that window is answered from it. A caller-specific result is dropped
// once the attempt has settled.
const validationResultGrace = 100 * time.Millisecond

// revalidateFromScratchDelay is how long a not-yet-stored block waits before being queued for
// another attempt. It MUST exceed validationResultGrace: the re-queue is raised from inside the
// runOncePerBlock closure, so an attempt scheduled any sooner is answered by the failure that
// caused it and never reaches AddBlock. Derived from the grace window rather than written as a
// second independent timeout, so the two cannot drift apart.
const revalidateFromScratchDelay = 2 * validationResultGrace

// prepareBlockAssemblyTimeout bounds the hint to block assembly in prepareBlockAssembly, which
// nothing waits on. Block assembly only starts a goroutine, so this only matters when it is
// unreachable.
const prepareBlockAssemblyTimeout = 2 * time.Second

func (u *BlockValidation) runOncePerBlock(ctx context.Context, blockHash *chainhash.Hash, opts *ValidateBlockOptions, validate func(opts *ValidateBlockOptions) error) (err error) {
	result := &validationResult{
		done:    make(chan struct{}),
		settled: make(chan struct{}),
	}

	existingResult, wasFirst := u.claimValidation(*blockHash, result)

	waiting := !wasFirst
	if waiting {
		// A waiter that returns, or panics, stops holding the block's children. One that takes
		// over is uncounted by takeOverValidation as its own attempt is published.
		defer func() {
			if waiting {
				u.stopWaiting(*blockHash)
			}
		}()
	}

	for !wasFirst {
		// The revalidation worker's retry does not wait for another attempt, which can itself wait
		// minutes on the block's write gate. processRevalidation queues it again once that attempt
		// is done and the gate is free.
		if opts != nil && opts.IsRequeuedRetry {
			return newBlockWriteGateBusyError("ValidateBlock", blockHash)
		}

		// Another thread is validating, wait for result
		u.logger.Debugf("[ValidateBlock][%s] waiting for concurrent validation", blockHash.String())
		<-existingResult.done

		existingResult.mu.RLock()
		existingErr := existingResult.err
		existingResult.mu.RUnlock()

		// A cancelled or turned-back attempt says nothing about the block, so a caller whose own
		// context is alive validates it here instead of taking that attempt's error as its own.
		if !isCallerSpecificResult(existingErr) || ctx.Err() != nil {
			return existingErr
		}

		u.logger.Infof("[ValidateBlock][%s] another attempt ended without a verdict (%v), validating the block here", blockHash.String(), existingErr)

		existingResult, wasFirst = u.takeOverValidation(*blockHash, existingResult, result)
		waiting = !wasFirst
	}

	// Store and broadcast the result, and remove the entry after the grace window. This is a
	// defer so that it also runs when validate panics (BV-STARTUP-007). Without it the entry has
	// no TTL and its done channel never closes, so each later validation of this hash waits for
	// ever above. On a panic the waiters get the error from newConcurrentValidationPanicError, and
	// the panic continues to the caller, which logs it with the stack.
	defer func() {
		r := recover()
		if r != nil {
			err = newConcurrentValidationPanicError(blockHash)
		}

		result.mu.Lock()
		result.err = err
		result.mu.Unlock()
		close(result.done)

		// The entry is dropped only after settle, however long it takes: without the entry, and
		// with no caller waiting on it, the block no longer counts as validating, and its children
		// would be released before they have their class. A panic in settle is logged, not fatal (BV-STARTUP-007), and still
		// releases the children.
		go func(err error) {
			hooks := u.validationDoneHooks.Load()

			defer func() {
				if r := recover(); r != nil {
					u.logger.Errorf("[ValidateBlock][%s] PANIC in the validation-done settle hook: %v stack=%q", blockHash.String(), r, debug.Stack())
				}

				close(result.settled)

				if hooks != nil && hooks.wake != nil {
					hooks.wake()
				}

				// A cancelled or turned-back attempt is not published for the grace window, so a
				// later arrival validates the block instead of reading that attempt's error.
				if !isCallerSpecificResult(err) {
					time.Sleep(validationResultGrace)
				}

				u.dropValidationIfCurrent(*blockHash, result)
			}()

			if hooks != nil && hooks.settle != nil {
				hooks.settle(blockHash, err)
			}
		}(err)

		if r != nil {
			panic(r)
		}
	}()

	// We're first - run validation
	return validate(opts)
}

// isCallerSpecificResult reports whether a validation result describes the attempt that produced
// it rather than the block: its context was cancelled or ran out, locally or across gRPC, or it
// was turned back because another validation held the block's write gate. A caller of
// runOncePerBlock whose context is still active is not given such a result; a caller whose own
// context has ended still receives it.
func isCallerSpecificResult(err error) bool {
	if err == nil {
		return false
	}

	var gateBusy *blockWriteGateBusyError

	return errors.Is(err, context.Canceled) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, errors.ErrContextCanceled) ||
		errors.As(err, &gateBusy)
}

// claimValidation inserts result as hash's attempt, or returns the attempt already there and
// counts the caller as waiting on hash. Both happen under validatingMu, so the caller is counted
// before that attempt can drop its entry.
func (u *BlockValidation) claimValidation(hash chainhash.Hash, result *validationResult) (*validationResult, bool) {
	u.validatingMu.Lock()
	defer u.validatingMu.Unlock()

	existing, wasFirst := u.blocksCurrentlyValidating.SetIfNotExists(hash, result)
	if !wasFirst {
		if u.validationWaiters == nil {
			u.validationWaiters = make(map[chainhash.Hash]int)
		}

		u.validationWaiters[hash]++
	}

	return existing, wasFirst
}

// stopWaiting uncounts a waiter on hash that returns without taking the validation over. The
// last one wakes the queue: a wake while it still waited found the block validating.
func (u *BlockValidation) stopWaiting(hash chainhash.Hash) {
	u.validatingMu.Lock()
	last := u.uncountWaiterLocked(hash)
	u.validatingMu.Unlock()

	if !last {
		return
	}

	if hooks := u.validationDoneHooks.Load(); hooks != nil && hooks.wake != nil {
		hooks.wake()
	}
}

// uncountWaiterLocked drops one waiter on hash and reports whether it was the last. The caller
// holds validatingMu.
func (u *BlockValidation) uncountWaiterLocked(hash chainhash.Hash) bool {
	u.validationWaiters[hash]--
	if u.validationWaiters[hash] > 0 {
		return false
	}

	delete(u.validationWaiters, hash)

	return true
}

// takeOverValidation replaces a finished attempt's entry with next, so the caller runs the
// validation itself. When another caller has replaced the entry, that entry is returned with took
// false and the caller waits on it. When the entry is already gone, next is inserted and took is
// true, unless a newer attempt landed first, in which case that attempt is returned with took false.
// A caller that takes over stops counting as a waiter in the same step, so the block counts as
// validating throughout.
func (u *BlockValidation) takeOverValidation(hash chainhash.Hash, finished, next *validationResult) (current *validationResult, took bool) {
	u.validatingMu.Lock()
	defer u.validatingMu.Unlock()

	current, ok := u.blocksCurrentlyValidating.Get(hash)

	switch {
	case !ok:
		current, took = u.blocksCurrentlyValidating.SetIfNotExists(hash, next)
	case current != finished:
		return current, false
	default:
		u.blocksCurrentlyValidating.Set(hash, next)
		current, took = next, true
	}

	if took {
		u.uncountWaiterLocked(hash)
	}

	return current, took
}

// dropValidationIfCurrent removes hash's entry only while it is still result, so an attempt that
// took over the entry keeps it.
func (u *BlockValidation) dropValidationIfCurrent(hash chainhash.Hash, result *validationResult) {
	u.validatingMu.Lock()
	defer u.validatingMu.Unlock()

	if current, ok := u.blocksCurrentlyValidating.Get(hash); ok && current == result {
		u.blocksCurrentlyValidating.Delete(hash)
	}
}

// ValidateBlock performs comprehensive validation of a Bitcoin block.
// It verifies block size, parent block status, subtrees, and transactions while
// supporting optimistic mining for improved performance.
//
// The method can operate in two modes:
//   - Standard validation: Complete verification before accepting the block
//   - Optimistic mining: Preliminary acceptance with background validation
//
// Parameters:
//   - ctx: Context for the validation operation
//   - block: Block to validate
//   - baseURL: Source URL for additional data retrieval
//   - disableOptimisticMining: Optional flag to force standard validation
//
// Returns an error if validation fails or nil on success.

// buildAddBlockOpts returns AddBlock options for a peer block, stored by full validation or by
// optimistic mining.
//
// A block can reach full validation already holding an id when a ProcessBlock caller sends one.
// Catch-up's quick validation reserves one too, but a local failure after that is retried by quick
// validation and does not fall through here. The block is stored under that id, because its
// transactions may already carry it and the store refuses any other id for a reserved hash.
//
// mined_set is never set here. Full validation does not tag the block's transactions as
// mined; the setMinedChan worker does, and it skips any block already marked mined_set.
// Setting it up front left the transactions untagged and skipped the post-storage
// double-spend cross-check in setTxMinedStatus. Quick validation sets mined_set itself in
// commitBlock, after it has stamped every transaction. Tagging a transaction that quick
// validation already stamped with the same id adds no second block entry in any UTXO store.
// The rest of setMined (clearing the locked and unmined markers, stamping the
// delete-at-height) runs as it does for any fully validated block, except on Aerospike with
// aerospike_enable_setmined_filter_expressions on: that path filters out a record already
// holding the id and only unlocks it.
//
// A block with no id (block.ID == 0) gets no WithID, so the store assigns one, and no options at
// all. The block's lane map rows go in at the mined step, not with the store (storeMinedLaneRows).
func (u *BlockValidation) buildAddBlockOpts(ctx context.Context, block *model.Block) []blockchainoptions.StoreBlockOption {
	var opts []blockchainoptions.StoreBlockOption

	if block.ID != 0 {
		opts = append(opts, blockchainoptions.WithID(uint64(block.ID)))
	}

	return opts
}

func (u *BlockValidation) ValidateBlock(ctx context.Context, block *model.Block, baseURL string, disableOptimisticMining ...bool) error {
	// Convert legacy parameters to options
	opts := &ValidateBlockOptions{}
	if len(disableOptimisticMining) > 0 {
		opts.DisableOptimisticMining = disableOptimisticMining[0]
	}
	return u.ValidateBlockWithOptions(ctx, block, baseURL, opts)
}

// ValidateBlockWithOptions performs comprehensive validation of a Bitcoin block with additional options.
// This method provides the same functionality as ValidateBlock but allows for performance optimizations
// during catchup operations by accepting cached data.
//
// Parameters:
//   - ctx: Context for the validation operation
//   - block: Block to validate
//   - baseURL: Source URL for additional data retrieval
//   - opts: Optional parameters for validation optimization
//
// Returns an error if validation fails or nil on success.
func (u *BlockValidation) ValidateBlockWithOptions(ctx context.Context, block *model.Block, baseURL string, opts *ValidateBlockOptions) error {
	if opts == nil {
		opts = &ValidateBlockOptions{}
	}
	ctx, _, deferFn := tracing.Tracer("blockvalidation").Start(ctx, "ValidateBlock",
		tracing.WithParentStat(u.stats),
		tracing.WithHistogram(prometheusBlockValidationValidateBlock),
		tracing.WithLogMessage(u.logger, "[ValidateBlock][%s] validating block from %s", block.Hash().String(), baseURL),
	)
	defer deferFn()

	// Install the pooled NodeAllocator so each subtree's []Node is drawn from
	// the size-class pool defined in pools.go. Only the heap-backed
	// (non-mmap) deserialize path consults the allocator; mmap subtrees are
	// loaded outside GetAndValidateSubtrees and bypass the pool.
	block.SetNodeAllocator(NodeAllocFromPool)

	// Use helper to ensure block is validated only once
	blockHash := block.Hash()
	return u.runOncePerBlock(ctx, blockHash, opts, func(opts *ValidateBlockOptions) error {
		var err error

		// Use context-aware logger for trace correlation
		ctxLogger := u.logger.WithTraceContext(ctx)

		// Wait for a quick validation of this block to finish before checking whether it is
		// stored, so this validation never writes records beside one (blockWriteGate). The
		// revalidation worker's retry takes the gate only if it is free: another validation can
		// hold it for minutes, and the worker is its queue's only consumer.
		var acquired func()

		if opts.IsRequeuedRetry {
			var free bool
			if acquired, free = u.writeGate.tryAcquire(*blockHash); !free {
				return newBlockWriteGateBusyError("ValidateBlock", blockHash)
			}
		} else {
			var gateErr error
			if acquired, gateErr = u.writeGate.acquire(ctx, *blockHash); gateErr != nil {
				return errors.NewServiceError("[ValidateBlock][%s] stopped waiting for another validation of this block", blockHash.String(), gateErr)
			}
		}

		// Released early before a revalidation is queued: the queue can block, and the queued
		// attempt takes the gate itself.
		release := sync.OnceFunc(acquired)
		defer release()

		// Check if block already exists to prevent duplicate validation (unless revalidating)
		if !opts.IsRevalidation {
			blockExists, err := u.GetBlockExists(ctx, block.Header.Hash())
			if err != nil {
				return errors.NewServiceError("[ValidateBlock][%s] failed to check whether the block is stored", block.Header.Hash().String(), err)
			} else if blockExists {
				// Block exists - check if it's invalid
				_, blockMeta, err := u.blockchainClient.GetBlockHeader(ctx, block.Header.Hash())
				if err != nil {
					return errors.NewServiceError("[ValidateBlock][%s] failed to get block metadata for existing block", block.Header.Hash().String(), err)
				}

				if blockMeta != nil && blockMeta.Invalid {
					ctxLogger.Warnf("[ValidateBlock][%s] block already exists and is marked as invalid", block.Header.Hash().String())

					existsInvalidErr := errors.NewBlockInvalidError("[ValidateBlock][%s] block already exists as invalid", block.Header.Hash().String())

					// Inherited only when the parent is invalid too. A peer that serves its own bad
					// block again has a valid parent here, so it stays chargeable.
					if _, parentMeta, parentErr := u.blockchainClient.GetBlockHeader(ctx, block.Header.HashPrevBlock); parentErr == nil && u.checkParentInvalid(parentMeta) {
						existsInvalidErr = markInheritedInvalid(existsInvalidErr)
					}

					return existsInvalidErr
				}

				// A stored valid block can be a fork accepted before the tip passed a
				// checkpoint above it. It is not validated again, but it is no longer valid.
				if blockMeta != nil {
					if err = u.rejectStoredForkBelowCheckpoint(ctx, block.Header, blockMeta.Height); err != nil {
						return err
					}
				}

				ctxLogger.Warnf("[ValidateBlock][%s] tried to validate existing valid block", block.Header.Hash().String())
				return nil
			}
		} else {
			// If this is a revalidation, verify the block is actually marked as invalid
			_, blockMeta, err := u.blockchainClient.GetBlockHeader(ctx, block.Header.Hash())
			if err != nil {
				ctxLogger.Warnf("[ValidateBlock][%s] revalidation requested but couldn't get block metadata: %v", block.Header.Hash().String(), err)
				return errors.NewServiceError("[ValidateBlock][%s] failed to get block metadata for revalidation", block.Header.Hash().String(), err)
			}

			if !blockMeta.Invalid {
				ctxLogger.Warnf("[ValidateBlock][%s] revalidation requested but block is not marked as invalid", block.Header.Hash().String())
				return errors.NewProcessingError("[ValidateBlock][%s] cannot revalidate block that is not marked as invalid", block.Header.Hash().String())
			}

			ctxLogger.Infof("[ValidateBlock][%s] revalidating invalid block", block.Header.Hash().String())
		}

		// check the size of the block; 0 is unlimited so the shared predicate skips the check.
		//
		// excessiveblocksize is a local POLICY knob (settings/policy_settings.go), not a consensus
		// rule: a block other miners have legitimately mined and proven with real work may still
		// exceed THIS node's limit. So this is a plain policy decline, not evidence about the block
		// or the peer (bitcoin-sv/teranode#4692): NO peer strike (the peer served the honest chain),
		// NOT corrupt (no re-download — a fresh copy is the same size and is not counted toward the
		// corrupt cap), and NOT invalid=true (never poison the hash). It also does not condemn the
		// block: the size judged here is still the peer-supplied block.SizeInBytes; the authoritative
		// size is recomputed post-subtree-load (model.Block, from the loaded body).
		//
		// This is the authoritative decline for every caller (catchup, revalidation, the direct
		// ValidateBlock RPC). The RUNNING peer path additionally declines earlier in
		// processBlockFound, where it owns an attempt counter that bounds repeat deliveries; both
		// sites read the same predicate so they cannot drift.
		if excessiveBlockSizeDeclined(u.settings, block) {
			return errors.NewBlockPolicyDeclinedError("[ValidateBlock][%s] block size %d exceeds excessiveblocksize %d (local policy)", block.Header.Hash().String(), block.SizeInBytes, u.settings.Policy.ExcessiveBlockSize)
		}

		// NOTE on block-version (BIP34/66/65) enforcement and error ordering:
		// The mandatory version floor is enforced authoritatively by model.CheckBlockVersion inside
		// block.Valid (and on the quick-validation catchup path), which runs with the block's settled
		// height. We deliberately do NOT also run it as an outer prefilter here. svnode rejects
		// bad-version in ContextualCheckBlockHeader ahead of the body/coinbase checks; teranode does not
		// replicate that exact error ordering at this outer stage. A complete below-floor block is
		// rejected by block.Valid with the bad-version token; a below-floor block that ALSO fails the
		// outer nil-coinbase precheck below returns earlier with the documented non-parity reason
		// (block-incomplete) instead. Either way the block is rejected.
		if coinbaseNotDelivered(block) {
			// Use BlockIncomplete rather than BlockInvalid — a missing coinbase likely means the peer
			// doesn't have full block data (e.g. seeded peer). Don't store as invalid so we can
			// accept the valid version from another peer later. A coinbase with no inputs that the
			// header commits to is not missing: it falls through and block.Valid condemns it (see
			// coinbaseNotDelivered).
			//
			// This is the ABSENT-DATA ErrBlockIncomplete, distinct from the FLOATER ErrBlockIncomplete
			// that the caught-up handlers poison (bitcoin-sv/teranode#4692). This return is an outer
			// pre-check that fires BEFORE block.Valid runs, so it never reaches the isCaughtUp->poison
			// sites below (those live in the block.Valid result handler, which this early return
			// bypasses); its callers treat it as re-fetch/retry (no invalid=true, no peer strike). So
			// the "ErrBlockIncomplete means only a floater at the block.Valid handlers" invariant reads
			// honestly: this absent-coinbase case is a separate, gentler path.
			return errors.NewBlockIncompleteError("[ValidateBlock][%s] coinbase tx is nil or empty", block.Header.Hash().String())
		}

		// Header-only proof-of-work gates, run FIRST. HasMetPowLimit and HasMetTargetDifficulty are
		// pure functions of the 80 header bytes — no height, no parent, no chain state, no store
		// access — so they are hoisted above the checkpoint, parent-invalid and expected-nBits
		// checks below (bitcoin-sv/teranode#4844). Those checks are more expensive, and the
		// parent-invalid one persists a peer-supplied body when it is bound; a header nobody paid for
		// must never reach them.
		//
		// The header hash must meet the target its OWN nBits declares. This is enforced for
		// every block, including below-checkpoint ones: it is what makes the chainwork the
		// block contributes (computed from those same declared bits in
		// getCumulativeChainWork) honestly earned, and it is the cheap gate that stops a
		// peer buying (fail-open) subtree validation with a garbage header. The subtree-validation
		// path sets the fail-open WithUnconfirmedParentsAtCandidateHeight validator option, whose
		// contract requires the tx to come from a locally-held, PoW-checked block — so the
		// difficulty checks must run before it. Unlike the expected-nBits rule below there is no
		// historical exception to it — no block on any chain has ever been valid without meeting
		// its own target — so enforcing it here cannot reject a real block. model.Block.Valid
		// step 1 runs the identical check on every route that permanently accepts a block, so the
		// accepted-block set is unchanged; running it here only moves the rejection earlier, ahead
		// of the optimistic-mining AddBlock that would otherwise put the block on the chain first.
		// This matters because BelowCheckpoint is true for EVERY height in 1..highestCheckpoint,
		// not just the checkpoint heights themselves.
		//
		// Bound the target the header DECLARES before checking the hash against it.
		// HasMetTargetDifficulty alone only asks whether the hash meets the target the
		// header chose for itself, which a fabricated header answers in about two
		// hashes by declaring nBits=0x207fffff (GHSA-gggq-8f59-4jm9).
		//
		// NOT A STRONG WORK GATE, and nothing below may assume it is: HasMetPowLimit bounds the
		// DECLARED target by the network's EASIEST permitted target, so a header that clears both
		// gates costs difficulty 1 — seconds on commodity hardware, far less on an ASIC. It stops
		// free fabrication; it is not mainnet-strength.
		if limitErr := block.Header.HasMetPowLimit(u.settings.ChainCfgParams); limitErr != nil {
			if !opts.IsRevalidation {
				u.rejectFinalHeaderVerdict(block, opts.PeerID, baseURL, "block declares a target easier than the network proof-of-work limit")
			}

			return errors.NewBlockInvalidError("[ValidateBlock][%s] block declares a target easier than the network proof-of-work limit", block.Header.Hash().String(), limitErr)
		}

		headerValid, _, err := block.Header.HasMetTargetDifficulty()
		if !headerValid {
			reason := "block does not meet target difficulty"
			if err != nil {
				reason = fmt.Sprintf("block does not meet target difficulty: %s", err.Error())
			}

			if !opts.IsRevalidation {
				u.rejectFinalHeaderVerdict(block, opts.PeerID, baseURL, reason)
			}

			return errors.NewBlockInvalidError("[ValidateBlock][%s] block does not meet target difficulty: %s", block.Header.Hash().String(), err)
		}

		// The bad-coinbase-length check used to also run here, on the unbound body, before
		// block.Valid ever ran — but that intercepted every bad-length body, including a
		// merkle-bound one whose coinbase is the miner's own committed (and thus genuinely
		// invalid) coinbase, before step 4b's binding-aware classification (model.Block.Valid,
		// bindClassifiedError) could ever run. It has been removed so every body flows into
		// block.Valid: an unbound body still returns corrupt (re-download, strike, never
		// persisted) exactly as before, and a bound body with a bad coinbase length is now
		// correctly condemned as invalid instead of being indefinitely re-downloaded under the
		// corrupt-attempt cap (bitcoin-sv/teranode#4692).

		// Checkpoint enforcement (defense-in-depth): a block whose height matches a hardcoded
		// checkpoint MUST match the checkpoint hash, mirroring the catchup header pipeline.
		// Without this the difficulty-skip below would let a fabricated block AT a checkpoint
		// height reach subtree validation with the expected-nBits check skipped and no
		// checkpoint assertion. See gap-analysis 4697. block.Height is settled against the
		// parent before this function runs (Server.deriveBlockHeight on the peer route; catchup
		// and the operator revalidation endpoint carry authoritative heights), so this reads a
		// trusted height. Run before the (expensive) header/subtree work so a checkpoint-
		// conflicting block costs nothing. On the catchup path the header was already checked,
		// so this is a cheap, harmless re-assertion. Forks below a checkpoint at non-checkpoint
		// heights are rejected by rejectForkBelowCheckpoint, right below.
		if err = catchup.ValidateHeaderAgainstCheckpoints(block.Header, block.Height, u.settings.ChainCfgParams.Checkpoints); err != nil {
			if !opts.IsRevalidation {
				u.rejectFinalHeaderVerdict(block, opts.PeerID, baseURL, err.Error())
			}

			return errors.NewBlockInvalidError("[ValidateBlock][%s] block conflicts with hardcoded checkpoint", block.Hash().String(), err)
		}

		// Fork-below-checkpoint rule, before any subtree work. The non-optimistic path runs it
		// again just before the block is stored, in case the tip passes a checkpoint while the
		// subtrees validate.
		if err = u.rejectForkBelowCheckpoint(ctx, block, opts, baseURL); err != nil {
			return err
		}

		// Use cached headers if available (during catchup), otherwise fetch from blockchain.
		//
		// PRECONDITION: a caller passing CachedHeaders MUST also set DisableOptimisticMining.
		// The cached run must not be used for the median-time-past window:
		// HeaderChainCache.collectPreviousHeaders returns only the headers preceding the block
		// WITHIN the batch, so blocks 2..11 of a batch get a 1..10-header run whose oldest entry
		// is the common ancestor rather than genesis — too short to evaluate the rule against,
		// and CheckHeaderContextual rejects it as such (issue #1467). Only the OPTIMISTIC branch
		// runs CheckHeaderContextual against this run; the non-optimistic branch below re-fetches a
		// full run from the store, which is why forcing the mode off is what keeps the short run
		// harmless. One caller passes CachedHeaders — catchup's validateBlocksOnChannel — and it
		// sets DisableOptimisticMining: true unconditionally, not from the operator opt-in, so the
		// precondition holds by construction rather than by coincidence. The one requeue path that
		// re-enters after a header-context failure (ReValidateBlockFromScratch) deliberately drops
		// CachedHeaders instead. A new caller must do one or the other, or first make the cache top
		// up short windows from the store — see issue #1499.
		var (
			blockHeaders []*model.BlockHeader
			parentMeta   *model.BlockHeaderMeta
		)

		if opts.CachedHeaders != nil && len(opts.CachedHeaders) > 0 {
			// Use provided cached headers
			blockHeaders = opts.CachedHeaders
			if opts.IsCatchupMode {
				ctxLogger.Debugf("[ValidateBlock][%s] using %d cached headers", block.Header.Hash().String(), len(blockHeaders))
			} else {
				ctxLogger.Infof("[ValidateBlock][%s] using %d cached headers", block.Header.Hash().String(), len(blockHeaders))
			}

			// For catchup mode with cached headers, we need to query parent metadata
			_, cachedParentMeta, parentMetaErr := u.blockchainClient.GetBlockHeader(ctx, block.Header.HashPrevBlock)
			if parentMetaErr != nil {
				ctxLogger.Warnf("[ValidateBlock][%s] failed to get parent block metadata: %v, continuing with validation", block.Hash().String(), parentMetaErr)
				// Continue with validation - this is defensive programming
			}

			parentMeta = cachedParentMeta
		} else {
			// Fetch headers from blockchain service
			if opts.IsCatchupMode {
				ctxLogger.Debugf(logValidateBlockGetBlockHeaders, block.Header.Hash().String())
			} else {
				ctxLogger.Infof(logValidateBlockGetBlockHeaders, block.Header.Hash().String())
			}

			// get all X previous block headers, 100 is the default
			previousBlockHeaderCount := u.settings.BlockValidation.PreviousBlockHeaderCount

			var parentBlockHeadersMeta []*model.BlockHeaderMeta
			blockHeaders, parentBlockHeadersMeta, err = u.parentHeaderRun(ctx, block, previousBlockHeaderCount)
			if err != nil {
				ctxLogger.Errorf("[ValidateBlock][%s] failed to get block headers: %s", block.String(), err)
				release()
				u.reValidateUnstoredBlock(block, baseURL)

				return errors.NewServiceError("[ValidateBlock][%s] failed to get block headers", block.String(), err)
			}

			// Take the parent's metadata from the run we just got
			if len(parentBlockHeadersMeta) > 0 {
				parentMeta = parentBlockHeadersMeta[0]
			}
		}

		// Expected-nBits, for EVERY block and every caller. Height is settled against the parent
		// before this function runs.
		//
		// This runs ONCE, above the parent-invalid check below, on both header sources
		// (bitcoin-sv/teranode#4844). It is the only thing that closes the cheapest mass-spam
		// route to a persisted body: a header that clears the two proof-of-work gates above still
		// only costs difficulty 1, and built on the current tip it carries the wrong nBits — so it
		// is rejected here, persisting nothing, instead of reaching the parent-invalid check, which
		// must keep the real body for reconsideration and would otherwise be spammable at that
		// price.
		//
		// THE CHECKPOINT-PREFIX SHORTCUT THAT USED TO GUARD THIS IS GONE, and it must not come back
		// in any height-only form. It skipped this rule for a block sitting below the highest
		// CONFIGURED checkpoint while the node was still building that prefix. Height below a
		// checkpoint does not establish that a block is ON the checkpointed chain — BelowCheckpoint
		// is true for EVERY height in 1..highest — and the two places that were supposed to cover
		// the gap do not:
		//
		//   - Catch-up's header precheck (validateCatchupHeaderDifficulty) used to DEFER every header
		//     whose full 144-block window was not inside the fetched run — the first header and
		//     roughly its first 146 successors — plus every pre-DAA header, and it returned
		//     immediately on chains with no difficulty adjustment, naming this check as the cover for
		//     exactly those headers. It now judges every header against the store
		//     (#2084), but only for blocks that arrive through catch-up, and this
		//     check stays authoritative for the rest.
		//   - Catch-up routes blocks certified by a checkpoint verified IN THIS RUN to
		//     quickValidateBlock, which gates on catchupCtx.highestCheckpointHeight — the verified
		//     height, not the configured one. That routing is not absolute: tryQuickValidation falls
		//     back to full validation when block assembly is not ready, or when quick validation
		//     itself fails. So a certified block CAN arrive here, and the shortcut still could not
		//     tell it apart from an uncertified one, because the predicate only ever saw height.
		//
		// A block's own proof-of-work floor is no substitute for this rule: it bounds how easy a
		// declared target may be, not whether it is the correct one for that chain position
		// (GHSA-gggq-8f59-4jm9). Running it unconditionally costs one GetNextWorkRequired per block
		// — a parent header read plus the DAA's ancestor walk, against whatever store the node is
		// configured with. That is ordinary per-block validation work, of the same kind this node
		// already does for every block above the highest checkpoint and for every block once synced,
		// and it is not worth a hole a peer can walk a difficulty-1 chain through.
		//
		// GetNextWorkRequired reads the parent's stored row and follows parent_id ancestry without
		// filtering invalid rows, so it is safe for a block whose parent is marked invalid — which
		// only this ordering makes reachable — and for an operator reconsidering a block whose
		// ancestors were invalidated. It does not consume opts.CachedHeaders, so the catchup branch
		// above needs nothing more than the parent's header row, which sequential catchup has
		// already stored by the time this runs.
		expectedNBits, nBitsErr := u.blockchainClient.GetNextWorkRequired(ctx, block.Header.HashPrevBlock, int64(block.Header.Timestamp))
		if nBitsErr != nil {
			return errors.NewServiceError("[ValidateBlock][%s] failed to get expected work required", block.Header.Hash().String(), nBitsErr)
		}

		// Compare the block's nBits with the expected nBits
		if expectedNBits != nil && block.Header.Bits != *expectedNBits {
			reason := fmt.Sprintf("incorrect difficulty bits: got %v, expected %v", block.Header.Bits, *expectedNBits)
			if !opts.IsRevalidation {
				u.rejectFinalHeaderVerdict(block, opts.PeerID, baseURL, reason)
			}

			return errors.NewBlockInvalidError("[ValidateBlock][%s] block has incorrect difficulty bits: got %v, expected %v",
				block.Header.Hash().String(), block.Header.Bits, expectedNBits)
		}

		// Check if parent block is invalid - if so, child is automatically invalid.
		// This optimization skips expensive validation when parent is already invalid.
		//
		// Parent-invalid is inherited and reversible, and RevalidateBlock reloads the stored block, so
		// a record is only reconsiderable if it keeps the real body. But the record is written only
		// when that body is BOUND to the header (bitcoin-sv/teranode#4844): a coinbase-only body,
		// whose merkle root must be its coinbase txid. A body carrying subtrees cannot be bound
		// before its subtrees are fetched, so no record is written for it — otherwise replaying an
		// honest header under a condemned parent would let a peer persist its own coinbase for free.
		// The cheap spam route into this site is closed by the expected-nBits check hoisted above it.
		//
		// What skipping the record costs, exactly:
		//   - checkParentInvalid sees only the immediate parent's metadata, so a grandchild whose
		//     parent is the unstored child does NOT get this cheap verdict.
		//   - The direct path instead finds that parent missing and queues catch-up. Catch-up walks
		//     the peer's headers back to the last stored one, which is the stored invalid ancestor,
		//     and aborts on its invalid common ancestor; if that ancestor sits above the local tip,
		//     validating it fails as "already exists as invalid". Either way the chain is rejected
		//     without a new row.
		//   - So each such descendant announcement costs one catch-up header round instead of one
		//     parent-row lookup, and only for chains built on a block this node already condemned.
		//     The verdict is marked inherited (markInheritedInvalid), both here and where the
		//     catch-up header walk aborts on a stored invalid header that the served headers prove
		//     is an ancestor of the announced block (invalidStoredHeaderError), so the catch-up
		//     consensus failure path does not report the announcing peer malicious for it.
		//   - Once the parent is reconsidered, the child returns through normal sync; it is not
		//     available from the local store for an operator reconsider.
		if u.checkParentInvalid(parentMeta) {
			if !opts.IsRevalidation {
				reason := fmt.Sprintf("parent block %s is invalid", block.Header.HashPrevBlock.String())

				// CoinbaseTx is non-nil here: the coinbaseNotDelivered precheck at the top of this
				// function rejects a block without one.
				if len(block.Subtrees) == 0 && block.CheckCoinbaseOnlyBodyBound() == nil {
					if refused := u.storeInvalidBlock(ctx, block, opts.PeerID, baseURL, reason); refused != nil {
						return refused
					}
				} else {
					// Not rejectFinalHeaderVerdict: that one states the verdict is final, and this
					// one is not — it is lifted if the parent is reconsidered.
					u.logger.Warnf("[ValidateBlock][%s] not persisting parent-invalid verdict: body not bound to header: %s", block.Hash().String(), reason)
					u.kafkaNotifyBlockInvalid(block, reason, opts.PeerID, baseURL)
				}
			}

			return markInheritedInvalid(errors.NewBlockInvalidError("[ValidateBlock][%s] parent block is invalid", block.Hash().String()))
		}

		// Wait for reValidationBlock to do its thing
		// When waitForPreviousBlocksToBeProcessed is done, all the previous blocks will be processed
		if err = u.waitForPreviousBlocksToBeProcessed(ctx, block, blockHeaders); err != nil {
			// Parent block isn't mined yet - re-trigger the setMinedChan for the parent block.
			// A NoSetMined instance queues nothing here and waits on the BlockValidation
			// that owns setMined to mark the parent mined.
			u.enqueueSetMined(block.Header.HashPrevBlock)

			if err = u.waitForPreviousBlocksToBeProcessed(ctx, block, blockHeaders); err != nil {
				// Give up, the parent block isn't being fully validated
				return errors.NewBlockError("[ValidateBlock][%s] given up waiting on previous blocks to be ready %s", block.Hash().String(), block.Header.HashPrevBlock.String())
			}
		}

		// validate all the subtrees in the block
		ctxLogger.Infof("[ValidateBlock][%s] validating %d subtrees", block.Hash().String(), len(block.Subtrees))

		// Snapshot which SubtreeToCheck/Subtree blobs already exist, BEFORE the body is handed to
		// CheckBlockSubtrees. This bounds the corrupt-verdict cleanup below to the blobs this attempt
		// can have written, so an untrusted body cannot name another block's subtree hashes and have
		// them deleted (bitcoin-sv/teranode#4692). Read by ONE site: the subtree-validation corrupt
		// verdict just below. The block.Valid merkle verdict further down deliberately performs no
		// cleanup — see the comment on that branch — so nothing else consumes this snapshot.
		//
		// Both file types are probed because CheckBlockSubtrees' own missing-subtree gate keys on
		// FileTypeSubtree alone (subtreevalidation/check_block_subtrees.go), so a hash carrying only
		// that type is never handed to the fetch branch and this attempt writes nothing for it.
		subtreeToCheckPresentBefore := u.subtreeToCheckPresentBefore(ctx, block)

		// Read before any parent of the block is looked up, for the floater verdicts below.
		blockAssemblyBefore := u.markBlockAssembly(ctx)

		if err = u.validateBlockSubtrees(ctx, block, opts.PeerID, baseURL, opts.KeepBlockAssemblyHandoff); err != nil {
			// Corrupt subtree body (bitcoin-sv/teranode#4692): a body-derived failure surfaced during subtree
			// validation (e.g. a CVE-2012-2459 duplicate tx in the received subtree, subtreevalidation
			// ValidateSubtreeInternal) — not bound to the header, so it cannot condemn the hash.
			// Checked FIRST so it never reaches the ErrTxInvalid storeInvalidBlock below: strike the
			// serving peer and return corrupt for re-download; never persist invalid=true. The corrupt
			// code survives the CheckBlockSubtrees gRPC boundary via WrapGRPC (IsBlockCorrupt unwraps it).
			if errors.IsBlockCorrupt(err) {
				// Skip the strike on revalidation (stale announcing-peer ID, bitcoin-sv/teranode#4692);
				// mirrors the neighbouring storeInvalidBlock gating on the ErrTxInvalid branch below.
				if !opts.IsRevalidation {
					u.penalizeCorruptBlockPeer(ctx, opts.PeerID, block, "corrupt subtree body during subtree validation")
				}
				// A peer-supplied FileTypeSubtreeToCheck is bound to its key but has NOT been
				// duplicate-scanned, and a CVE-2012-2459 duplicate-last mutation preserves the subtree
				// root — so this blob can hold a mutated node list under an honest hash. The duplicate is
				// caught in ValidateSubtreeInternal before storeSubtreeFiles writes the scanned
				// FileTypeSubtree, so the mutated fallback is the only local copy and every retry re-reads
				// it until its own delete-at height lapses. Dropping it is what lets an honest re-delivery
				// recover promptly rather than after the retention window (bitcoin-sv/teranode#4692).
				// Bounded to the hashes that had no local copy when this attempt started, so a doctored
				// body cannot delete a concurrent block's blobs. A delete failure only logs — it must not
				// downgrade the corrupt classification (mirrors the catchup path).
				if delErr := u.removePeerSuppliedSubtreeToCheck(ctx, block, subtreeToCheckPresentBefore); delErr != nil {
					u.logger.Warnf("[ValidateBlock][%s] failed to clear failed subtree blobs: %v", block.Hash().String(), delErr)
				}
				return err
			}

			// An invalid transaction in the received subtrees. This CANNOT condemn the hash
			// (bitcoin-sv/teranode#4844): subtree validation runs above block.Valid, and it binds
			// block.Subtrees to Header.HashMerkleRoot only when it reuses a cached subtree or takes
			// the batched catch-up path, so in general the body is still whatever the serving peer
			// chose. Relaying a genuine fresh header with a doctored subtree list
			// costs nothing, and persisting on it both stores the peer's coinbase and poisons a real
			// block hash so the honest body is later refused as already-invalid.
			//
			// The binding is not computable here either, so this is not gated on a binding check:
			// CheckBlockSubtrees batches the MISSING subtrees and pipelines the load of batch N+1
			// against the UTXO-mutating process of batch N, a structure that exists to bound memory,
			// so an early-batch failure leaves later subtrees unfetched. A binding attempt would
			// report "not bound" for a genuinely bound consensus-invalid block and misclassify it.
			// The one route where the binding is already known is the legacy route, handled inside
			// the branch below.
			//
			// Cost of this, stated plainly: a consensus-invalid block whose fault is an invalid
			// transaction is no longer REMEMBERED as invalid. On the direct peer path the verdict is
			// corrupt, so the block is re-downloaded on re-announcement, bounded by the
			// corrupt-attempt counter. Catch-up classifies this verdict as a consensus rejection
			// instead (isUnboundTxInvalidVerdict): it reports the primary malicious and keeps the
			// verified subtree blobs. It then walks the alternative peers (processCatchupChItem),
			// each fetching its own copy of the block and subtree list, because the list is unbound
			// and may be the primary's own, while another peer's may validate. That walk is bounded
			// by CatchupMaxAttemptsPerBlock. Either way a block whose real body is invalid is
			// rejected every time, and the hash is not remembered.
			if errors.Is(err, errors.ErrTxInvalid) {
				// Infrastructure first, and inside this branch rather than ahead of it:
				// processTransactionsInLevels wraps its failures in a processing error, so a blanket
				// ErrProcessing test placed above ErrTxInvalid would swallow every genuine verdict. A
				// storage failure or a cancelled context is not evidence of peer misconduct, so it
				// must neither strike the peer nor produce a corrupt verdict — return it retryable.
				// ERR_CONTEXT_CANCELED is the code subtree validation wraps its own cancellations
				// in (settledError); it is not the stdlib context.Canceled, so it needs its own test.
				if errors.Is(err, context.Canceled) ||
					errors.Is(err, context.DeadlineExceeded) ||
					errors.Is(err, errors.ErrContextCanceled) ||
					errors.Is(err, errors.ErrStorageError) ||
					errors.Is(err, errors.ErrServiceError) {
					ctxLogger.Warnf("[ValidateBlock][%s] local failure during subtree transaction validation, will retry: %s", block.Hash().String(), err)

					return err
				}

				// On the legacy route the premise above does not hold: the subtree list IS bound.
				// The legacy pipeline sink checked the merkle root against the header before the
				// record existed and derived every subtree hash from the bytes it wrote
				// (services/legacy/netsync/pipeline_sink.go), so there is no doctored list for a
				// corrupt verdict to protect against. A corrupt verdict here would land on the
				// legacy caller's RecordCorrupt row (block_park_policy.go), which drops the record
				// with no mark and no blame so the block is downloaded again, and the same block
				// would then be downloaded, validated in full and dropped on every wanted-range
				// pass. A judgement goes back as one. The hash is still not persisted as invalid
				// from here: ErrBlockInvalid lands on the caller's BlockInvalid row
				// (block_park_policy.go), which remembers the hash for recentlyFailedBlocksTTL,
				// rejects it to the peer once RUNNING and drops the delivering association, as the
				// base did for an invalid block. That is the same bound the legacy route's own
				// unpersisted invalid verdicts (proof of work in commitPreparedBlock, height in
				// processBlockFound) have today. No strike from here: the serving connection is the
				// legacy service's to judge, and penalizeCorruptBlockPeer is a no-op for its peer IDs.
				if baseURL == "legacy" {
					ctxLogger.Warnf("[ValidateBlock][%s] invalid transaction in a sink-bound subtree list on the legacy route, rejecting without persisting: %s", block.Hash().String(), err)

					return errors.NewBlockInvalidError("[ValidateBlock][%s] block contains invalid transactions", block.Hash().String(), err)
				}

				ctxLogger.Warnf("[ValidateBlock][%s] invalid transaction in an unbound subtree list, rejecting without persisting: %s", block.Hash().String(), err)

				// Skip the strike on revalidation (stale announcing-peer ID), mirroring the corrupt
				// branch above.
				if !opts.IsRevalidation {
					u.penalizeCorruptBlockPeer(ctx, opts.PeerID, block, "invalid transaction in an unbound subtree list")
				}

				return errors.NewBlockCorruptError("[ValidateBlock][%s] block contains invalid transactions", block.Hash().String(), err)
			}

			// Catchup-state errors: a parent transaction is not yet in our store because we
			// have not yet absorbed the block that contains it. This is a transient ordering
			// problem, NOT a consensus violation. Do NOT persist the block as invalid (that
			// poisons the DB permanently and stalls sync); signal incomplete so catchup
			// retries another peer. See issue #1031.
			if errors.Is(err, errors.ErrTxMissingParent) || errors.Is(err, errors.ErrTxNotFound) {
				ctxLogger.Warnf("[ValidateBlock][%s] transient missing-data during subtree validation, will retry: %s", block.Hash().String(), err)
				// Transient LOCAL ordering gap, not the serving peer's fault: mark it so the
				// catchup penalty path does not demote an honest (possibly sole-source) peer.
				return errors.NewBlockIncompleteTransientError("[ValidateBlock][%s] transient missing-data during subtree validation: %s", block.Hash().String(), err)
			}

			return err
		}

		ctxLogger.Infof("[ValidateBlock][%s] validating %d subtrees DONE", block.Hash().String(), len(block.Subtrees))

		// Both flags, here and not only at the peer entry gate (bitcoin-sv/teranode#4844): a caller
		// that passes no override (the ValidateBlock wrapper, the revalidation worker) must not turn
		// optimistic on the default-true global flag alone.
		useOptimisticMining := u.settings.BlockValidation.OptimisticMining && u.settings.BlockValidation.OptimisticMiningPeerBlocks
		if opts.DisableOptimisticMining {
			// if the disableOptimisticMining is set to true, then we don't use optimistic mining, even if it is enabled
			useOptimisticMining = false
			if !opts.IsCatchupMode {
				ctxLogger.Infof("[ValidateBlock][%s] useOptimisticMining override: %v", block.Header.Hash().String(), useOptimisticMining)
			}
		}

		// A block whose coinbase is not coinbase-shaped (for instance a coinbase with no inputs,
		// which the precheck lets through when the header commits to it or the body carries
		// subtrees) must not be added to the chain before block.Valid runs. Valid condemns it when
		// the header commits to it and returns corrupt when it does not. Under optimistic mining it
		// would otherwise be added first: from BIP34 activation the store's coinbase height read
		// fails AddBlock as a storage error, and below activation the block is published and only
		// condemned later in the background. Validate it synchronously. This keys on coinbase
		// shape only; a correctly shaped coinbase with the wrong BIP34 height passes here and is
		// caught by the integrity floor below.
		//
		// The same goes for a coinbase-only body claiming more than one transaction, because Valid
		// checks the count last: a peer's count must not turn a condemnable body into a corrupt one.
		if useOptimisticMining && (!model.IsConsensusCoinbase(block.CoinbaseTx) || block.CheckCoinbaseOnlyBodyCount() != nil) {
			useOptimisticMining = false
		}

		// The checks that must pass before an optimistic add. They run ahead of
		// prepareBlockAssembly so that a block the integrity floor turns away still prepares block
		// assembly on its way to full validation.
		if useOptimisticMining {
			// Run the contextual header checks (2h-future timestamp, median-time-past, block-version
			// floor) synchronously at receipt time BEFORE optimistically adding the block. The full
			// block.Valid() runs later in the background goroutine below, where a drifted time.Now()
			// would evaluate the 2-hours-in-the-future bound against background-execution time and
			// let a too-far-future block be transiently accepted then reverted (issue #1149). These
			// checks use the same blockHeaders snapshot the background Valid() consumes.
			if err = block.CheckHeaderContextual(blockHeaders, u.settings, ctxLogger); err != nil {
				if errors.Is(err, errors.ErrBlockInvalid) {
					// Persist nothing (bitcoin-sv/teranode#4844). This is a header-only verdict on a
					// body that has not been bound to the header, and the 2-hours-in-the-future rule
					// it can fail is TIME-DEPENDENT: persisting it invalid would mean a block that
					// becomes valid on the wall clock could never be accepted afterwards.
					if !opts.IsRevalidation {
						u.rejectFinalHeaderVerdict(block, opts.PeerID, baseURL, err.Error())
					}

					return errors.NewBlockInvalidError("[ValidateBlock][%s] block header failed contextual validation", block.Header.Hash().String(), err)
				}

				// Anything else is not the block's fault, so it must not be marked bad for it —
				// and it has not been added yet, so returning alone would drop it until a peer
				// re-announces. A header-context failure gets one more full attempt through the
				// from-scratch path, which ends in AddBlock; shouldRequeueForHeaderContext holds
				// the decision, shared with the non-optimistic site below.
				//
				// Reaching here means the run could not be repaired: parentHeaderRun already
				// re-derived it by hash walk, which is not range-memoized, and that run was
				// unusable too (or the walk itself failed). So the retry is the last resort it
				// claims to be rather than the first — it exists for a cause transient enough to
				// clear on its own, e.g. the store still settling after a restart. It cannot
				// clear a stale batched answer; the hash walk above is what does that.
				if shouldRequeueForHeaderContext(err, opts) {
					u.ReValidateBlockFromScratch(block, baseURL, opts)
				}

				return err
			}

			// Bind a subtree-less body before it is published (bitcoin-sv/teranode#4844). The check
			// is pure (header plus coinbase) and returns nil for any body carrying subtrees, so an
			// honest multi-transaction block is never rejected here. Nothing has been added yet, so
			// this matches the non-optimistic corrupt branch: strike the serving peer and return
			// corrupt for re-download, under the corrupt-attempt cap. A body carrying subtrees is bound
			// by the integrity floor below.
			if err = block.CheckCoinbaseOnlyBodyBound(); err != nil {
				if !opts.IsRevalidation {
					u.penalizeCorruptBlockPeer(ctx, opts.PeerID, block, err.Error())
				}

				return err
			}

			// The integrity floor: bind a body carrying subtrees to the header through its first and
			// last subtrees, then run the coinbase rules (shape, the common transaction rules, length,
			// finality, BIP34) on the coinbase that binding proves is the block's own. Without it such
			// a body is added before anything ties its coinbase to the header, and a coinbase that
			// breaks a rule is caught only after the block is on the chain. A failure is not a verdict
			// and strikes no peer: the block simply is not added early, and the full validation below
			// decides it exactly as it would with the opt-in off.
			if floorErr := block.CheckIntegrityFloor(ctx, u.subtreeStore, blockHeaders, u.settings, ctxLogger); floorErr != nil {
				ctxLogger.Infof("[ValidateBlock][%s] integrity floor failed, validating fully before adding: %v", block.Hash().String(), floorErr)

				useOptimisticMining = false
			}
		}

		// At lanes the full validation judges the block's outside parents from its subtrees' lane
		// positions files. Without them it cannot, so such a block is not added first.
		if useOptimisticMining && u.settings.UtxoStore.LaneMigration.StoresReorgFiles() && !u.hasLanePositionsFiles(ctx, block) {
			useOptimisticMining = false
		}

		// The block's subtrees are in the subtree store now. Under optimistic mining the block is
		// added straight away, so block assembly has nothing to get ahead of.
		if !useOptimisticMining && !opts.IsCatchupMode && !opts.IsRevalidation {
			u.prepareBlockAssembly(block)
		}

		var optimisticMiningWg sync.WaitGroup

		oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()

		if useOptimisticMining {
			// NOTE: We do NOT cache the block here as subtrees are not yet loaded.
			// The block will be cached after subtrees are validated in the background goroutine.

			ctxLogger.Infof("[ValidateBlock][%s] adding block optimistically to blockchain", block.Hash().String())

			if err := u.computeAndSetCoinbaseBUMP(ctx, block); err != nil {
				ctxLogger.Warnf("[ValidateBlock][%s] failed to compute coinbase BUMP: %v", block.Hash().String(), err)
			}

			addBlockOpts := u.buildAddBlockOpts(ctx, block)
			if err = u.blockchainClient.AddBlock(ctx, block, opts.PeerID, addBlockOpts...); err != nil {
				return u.storeBlockError(block, opts, baseURL, err)
			}

			ctxLogger.Infof("[ValidateBlock][%s] adding block optimistically to blockchain DONE", block.Hash().String())

			if err = u.SetBlockExists(block.Header.Hash()); err != nil {
				ctxLogger.Errorf(logValidateBlockSetExistsCacheFailed, block.Header.Hash().String(), err)
			}

			// decouple the tracing context to not cancel the context when finalize the block processing in the background
			decoupledCtx, _, endSpanFn := tracing.DecoupleTracingSpan(ctx, "ValidateBlock", "decoupled")
			defer endSpanFn()

			optimisticMiningWg.Add(1)

			go func() {
				defer optimisticMiningWg.Done()

				blockHeaderIDs, err := u.blockchainClient.GetBlockHeaderIDs(decoupledCtx, block.Header.HashPrevBlock, u.settings.BlockValidation.MaxPreviousBlockHeadersToCheck)
				if err != nil {
					u.logger.Errorf("[ValidateBlock][%s] failed to get block header ids: %v", block.String(), err)

					u.reValidateOptimisticallyAddedBlock(block, baseURL)

					return
				}

				u.logger.Infof("[ValidateBlock][%s] GetBlockHeaders DONE", block.Header.Hash().String())

				u.logger.Infof("[ValidateBlock][%s] validating block in background", block.Hash().String())

				// Create meta regenerator with peer URL for potential meta file recovery
				metaRegenerator := u.createMetaRegenerator([]string{baseURL})
				block.SetCheckpointConfirmedAncestor(u.checkpointConfirmedAncestor(decoupledCtx, block, opts.HeaderProven))
				if ok, err := block.Valid(u.laneParentsContext(decoupledCtx, block), u.logger, u.subtreeStore, u.utxoStore, oldBlockIDsMap, blockHeaders, blockHeaderIDs, u.settings, metaRegenerator); !ok {
					u.logger.Errorf("[ValidateBlock][%s] InvalidateBlock block is not valid in background: %v", block.String(), err)

					// Block will not be cached on the optimistic-mining failure path —
					// return pooled []Node slices before re-validation or invalidation.
					releaseBlockNodes(block)

					// Corrupt body (bitcoin-sv/teranode#4692): checked FIRST. This is the optimistic
					// path, where the body was already AddBlock'd BEFORE block.Valid ran. Unlike the
					// non-optimistic path (which never AddBlock'd, so it can simply strike + return
					// corrupt for re-download), here the corrupt body is already accepted and there is
					// no non-poisoning removal primitive. Leaving it accepted would be a silently
					// accepted corrupt tip — worse than poisoning — so on this one opt-in path the
					// corrupt body takes the INVALIDATE ROUTE (poison-loudly, never silently accept).
					// The integrity floor ran before the add, so the body is bound and its coinbase
					// passed; what lands here is a defect the floor does not check, such as a repeated
					// transaction or a middle subtree of the wrong length.
					// InvalidateBlock is called directly (not markBlockAsInvalid) so no second,
					// mis-attributed Kafka strike lands on the announcing peer — the serving peer is
					// already struck above by penalizeCorruptBlockPeer.
					if errors.IsBlockCorrupt(err) {
						// Skip the strike on revalidation (stale announcing-peer ID, bitcoin-sv/teranode#4692);
						// mirrors the two sibling corrupt sites (the subtree-validation verdict and the
						// non-optimistic block.Valid verdict), which gate identically. The invalidate route
						// below stays UNGATED: a corrupt body already on-chain must be taken down whatever
						// triggered the revalidation. The combination is unreachable from the only
						// IsRevalidation:true producer, which sets DisableOptimisticMining:true in the same
						// options literal — the gate exists so a future call site cannot reintroduce the
						// divergence, the same reasoning optimisticMiningDisabledForPeerPath's helper-level
						// hard-disable carries.
						if !opts.IsRevalidation {
							u.penalizeCorruptBlockPeer(decoupledCtx, opts.PeerID, block, err.Error())
						}

						if _, invErr := u.blockchainClient.InvalidateBlock(decoupledCtx, block.Header.Hash()); invErr != nil {
							// Invalidation failed → the block is still on-chain. Do NOT return silently.
							// Re-queue revalidation to converge on invalidation once the store recovers.
							// Flags the requeue optimisticallyAdded, like the other pre-completion
							// re-queues on this optimistic path (block.Valid failed or never ran, so the
							// body was AddBlock'd before it validated): a repeat corrupt verdict here MAY
							// invalidate (bitcoin-sv/teranode#4692). Revalidation callers outside this
							// pre-completion path leave the flag false so an already-accepted block that
							// passed block.Valid is never poisoned on a later corrupt read.
							u.logger.Errorf("[ValidateBlock][%s] corrupt body optimistically added and InvalidateBlock FAILED; re-queuing revalidation to avoid a silently-accepted corrupt tip: %v", block.String(), invErr)
							u.reValidateOptimisticallyAddedBlock(block, baseURL)
						} else {
							u.logger.Errorf("[ValidateBlock][%s] corrupt body optimistically added; invalidated (invalidate route, not silently accepted) under opt-in optimistic peer mining", block.String())
						}

						return
					}

					if errors.Is(err, errors.ErrBlockInvalid) {
						reason := p2pconstants.ReasonInvalidBlock.String()
						if err = u.markBlockAsInvalid(decoupledCtx, block, reason, opts.PeerID, baseURL); err != nil {
							u.logger.Errorf("[ValidateBlock][%s][InvalidateBlock] failed to invalidate block: %v", block.String(), err)
							// we should try again to re-validate the block, as we failed to mark it as invalid
							u.reValidateOptimisticallyAddedBlock(block, baseURL)
						}
					} else if errors.Is(err, errors.ErrBlockIncomplete) && u.isCaughtUp(decoupledCtx) && u.missingParentIsTheBlocks(decoupledCtx, block, blockAssemblyBefore) {
						// RUNNING: a not-in-block parent with empty/absent BlockIDs is a floater that
						// will never confirm (SetMinedMulti->MinedSet invariant: all accepted-ancestor
						// txs are durably stamped before waitForPreviousBlocksToBeProcessed returns).
						// Consensus-invalid -> roll back the optimistically-added block. In sync states
						// isCaughtUp is false, so this stays the #1031 retry path below.
						reason := p2pconstants.ReasonInvalidBlock.String()
						if mErr := u.markBlockAsInvalid(decoupledCtx, block, reason, opts.PeerID, baseURL); mErr != nil {
							u.logger.Errorf("[ValidateBlock][%s][InvalidateBlock] failed to invalidate floater block: %v", block.String(), mErr)
							u.reValidateOptimisticallyAddedBlock(block, baseURL)
						}

						// The label only goes to the log, so it is read after the invalidation attempt, whatever its outcome.
						u.logger.Errorf("[ValidateBlock][%s] floater verdict, %s: %v", block.String(), u.floaterReason(decoupledCtx, block, err), err)
					} else {
						// storage or processing error, or transient incomplete state during catchup;
						// block is not really invalid, but we need to re-validate.
						// Flagged like the sibling pre-completion requeues: a corrupt verdict on the
						// retry from here is body-derived (see the LICENSING INVARIANT on
						// revalidateBlockData.optimisticallyAdded), and the alternative — leaving the
						// flag false — silently accepts an unvalidated on-chain body, because
						// block.Valid has not succeeded for this block at any point.
						u.reValidateOptimisticallyAddedBlock(block, baseURL)
					}

					return
				}

				// check the old block IDs and invalidate the block if needed
				if err = u.checkOldBlockIDs(decoupledCtx, oldBlockIDsMap, block); err != nil {
					u.logger.Errorf("[ValidateBlock][%s] failed to check old block IDs: %s", block.String(), err)

					// Block will not be cached on the optimistic-mining failure path.
					releaseBlockNodes(block)

					if errors.Is(err, errors.ErrBlockInvalid) {
						if _, invalidateBlockErr := u.blockchainClient.InvalidateBlock(decoupledCtx, block.Header.Hash()); invalidateBlockErr != nil {
							u.logger.Errorf("[ValidateBlock][%s][InvalidateBlock] failed to invalidate block: %v", block.String(), invalidateBlockErr)
						}
					} else {
						// some other error, re-validate the block
						u.ReValidateBlock(block, baseURL)
					}

					return
				}

				// Block validation succeeded - cache it with subtrees loaded BEFORE sending notification
				// This ensures the setMined worker can use the cached block when it receives the
				// BlockSubtreesSet notification (sent by updateSubtreesDAH)
				u.logger.Debugf("[ValidateBlock][%s] background validation complete, caching block", block.Hash().String())
				u.lastValidatedBlocks.Set(*block.Hash(), block)

				// Update subtrees DAH now that we know the block is valid
				// This sends the BlockSubtreesSet notification which triggers setMined
				if err := u.updateSubtreesDAH(decoupledCtx, block); err != nil {
					u.logger.Errorf("[ValidateBlock][%s] failed to update subtrees DAH [%s]", block.Hash().String(), err)

					// Trigger revalidation to ensure block is retried. This is
					// consistent with other error handling in this goroutine.
					// When the setMined worker took the block first, this
					// goroutine no longer owns it and must not hand the same
					// object to a revalidation that reloads its subtrees.
					if u.reclaimBlockAfterFailedSubtreesSet(block, true) {
						u.ReValidateBlock(block, baseURL)
					} else {
						u.ReValidateBlock(detachedBlockCopy(block), baseURL)
					}

					return
				}
			}()
		} else {
			// get all X previous block headers on the main chain, 100 is the default
			u.logger.Infof(logValidateBlockGetBlockHeaders, block.Header.Hash().String())

			blockHeaders, blockHeadersMeta, err := u.parentHeaderRun(ctx, block, u.settings.BlockValidation.PreviousBlockHeaderCount)
			if err != nil {
				u.logger.Errorf("[ValidateBlock][%s] failed to get block headers: %s", block.String(), err)
				release()
				u.reValidateUnstoredBlock(block, baseURL)

				return errors.NewServiceError("[ValidateBlock][%s] failed to get block headers", block.String(), err)
			}

			blockHeaderIDs := make([]uint32, len(blockHeadersMeta))
			for i, blockHeaderMeta := range blockHeadersMeta {
				blockHeaderIDs[i] = blockHeaderMeta.ID
			}

			u.logger.Infof("[ValidateBlock][%s] GetBlockHeaderIDs DONE", block.Header.Hash().String())

			// validate the block
			u.logger.Infof("[ValidateBlock][%s] validating block", block.Hash().String())

			// Create meta regenerator with peer URL for potential meta file recovery
			metaRegenerator := u.createMetaRegenerator([]string{baseURL})
			block.SetCheckpointConfirmedAncestor(u.checkpointConfirmedAncestor(ctx, block, opts.HeaderProven))
			if ok, bodyBoundToHeader, err := block.ValidWithBinding(u.laneParentsContext(ctx, block), u.logger, u.subtreeStore, u.utxoStore, oldBlockIDsMap, blockHeaders, blockHeaderIDs, u.settings, metaRegenerator); !ok {
				reason := "unknown"
				if err != nil {
					reason = err.Error()
				}

				// Block will not be cached — return pooled []Node slices now so
				// the next block can reuse the same backing storage.
				releaseBlockNodes(block)

				// Corrupt body (bitcoin-sv/teranode#4692): checked FIRST so a body-derived failure never
				// reaches the storeInvalidBlock catch-all below. The received body is not bound
				// to the header, so it cannot condemn the hash — do NOT persist invalid=true.
				// Strike the serving peer and return corrupt so the caller re-downloads from
				// another peer (block was never AddBlock'd on this non-optimistic path, and
				// SetBlockExists was never set). Restores checkParentInvalid's cascade invariant.
				if errors.IsBlockCorrupt(err) {
					// Skip the strike on revalidation (stale announcing-peer ID, bitcoin-sv/teranode#4692);
					// mirrors the neighbouring storeInvalidBlock gating below.
					if !opts.IsRevalidation {
						u.penalizeCorruptBlockPeer(ctx, opts.PeerID, block, reason)
					}
					// NO blob cleanup on this branch, and the reason is presence and lookup order —
					// not blob contents (bitcoin-sv/teranode#4692). validateBlockSubtrees succeeded to
					// reach here, so every subtree of this block has a FileTypeSubtree: either the
					// missing-subtree gate observed it, or the hash was missing and storeSubtreeFiles
					// wrote it (a failure there returns from CheckBlockSubtrees and lands on the
					// subtree-validation branch above, not here). A retry therefore finds nothing
					// missing — so long as those FileTypeSubtree files are still present — and
					// CheckBlockSubtrees returns early without ever consulting the SubtreeToCheck
					// fallback, while model.Block.GetAndValidateSubtrees reads FileTypeSubtree first.
					// Deleting the FileTypeSubtreeToCheck fallback here therefore changes no byte any
					// reader of this block sees while that holds.
					//
					// It does not hold forever: FileTypeSubtree is written with a finite delete-at
					// height and can also be removed by the catch-up cleanup, and once it lapses the
					// hash is missing again and the fallback IS consulted — so a delete performed here
					// would cost a later attempt a local read it could have had. Block assembly and
					// the block persister also read SubtreeToCheck directly. The asset service does
					// not: it serves validated subtrees only (bitcoin-sv/teranode#4842).
					return err
				}

				// Check if we had an infrastructure error (storage, service, or processing);
				// if so do not mark the block as invalid - these are transient issues
				if errors.Is(err, errors.ErrStorageError) ||
					errors.Is(err, errors.ErrServiceError) ||
					errors.Is(err, errors.ErrProcessing) ||
					errors.Is(err, errors.ErrContextCanceled) {
					// Re-queue ONLY the header-context case (issue #1467): the parent-header run
					// our own store returned was unanchored, unlinked or too short, and
					// parentHeaderRun's hash-walk rebuild could not repair it either, so all
					// that is left is to hope the cause clears. The block was never added, so
					// returning alone would lose it. shouldRequeueForHeaderContext carries the
					// reasoning and is shared with the optimistic site above.
					if shouldRequeueForHeaderContext(err, opts) {
						u.ReValidateBlockFromScratch(block, baseURL, opts)
					}

					return err
				}

				// ErrBlockIncomplete from block.Valid means a not-in-block parent had
				// empty/absent BlockIDs (model.getParentTxMetaBlockIDs). The meaning
				// depends on FSM state:
				//   - caught up (RUNNING): a floater that will never confirm
				//     (SetMinedMulti->MinedSet invariant) — consensus-invalid, persist
				//     invalid so we never retry it, unless the store refuses because an id
				//     reservation for the block is held; that refusal is returned.
				//   - sync (CATCHINGBLOCKS): a #1031 catchup-ordering
				//     parent we have not absorbed yet — stay incomplete so catchup
				//     retries another peer; never poison the DB.
				//   - caught up, but block assembly left the block's chain or removed
				//     coinbases while it was validated (missingParentIsTheBlocks): the
				//     parent can be a coinbase block assembly deleted, so retry likewise.
				if errors.Is(err, errors.ErrBlockIncomplete) {
					if u.isCaughtUp(ctx) && u.missingParentIsTheBlocks(ctx, block, blockAssemblyBefore) {
						// storeInvalidBlock, with the label the error alone gives, runs before the
						// label's store reads, so those reads add no time before its write or its
						// notification. Under IsRevalidation nothing is stored here. The label the
						// reads give goes to the log and the returned error.
						if !opts.IsRevalidation {
							if refused := u.storeInvalidBlock(ctx, block, opts.PeerID, baseURL, parentStateReason(err)+": "+err.Error()); refused != nil {
								return refused
							}
						}

						verdict := u.floaterReason(ctx, block, err)
						u.logger.Errorf("[ValidateBlock][%s] floater verdict, %s: %v", block.String(), verdict, err)

						return errors.NewBlockInvalidError("[ValidateBlock][%s] block is invalid, %s", block.Hash().String(), verdict, err)
					}

					// Transient LOCAL catchup-ordering gap (unabsorbed parent, issue 1031), not
					// the serving peer's fault: mark it so the catchup penalty path does not
					// demote an honest (possibly sole-source) ahead peer.
					return errors.NewBlockIncompleteTransientError("[ValidateBlock][%s] block validation hit transient missing-data state: %s", block.Hash().String(), err)
				}

				// Persist only when THIS Valid invocation bound the body to the header
				// (bitcoin-sv/teranode#4844). Valid runs its contextual header checks BEFORE the
				// merkle binding, so a contextual failure reaches this catch-all with a body the
				// serving peer still chose freely; persisting it would store that body's coinbase and
				// condemn a hash on evidence about the delivery rather than about the block. A bound
				// body IS the miner's committed body, so the record is correct and keeps its full
				// body for RevalidateBlock to reconsider. The returned error class is unchanged
				// either way, except that a store refused because an id reservation for the
				// block is held returns that refusal instead.
				if !opts.IsRevalidation {
					if bodyBoundToHeader {
						if refused := u.storeInvalidBlock(ctx, block, opts.PeerID, baseURL, reason); refused != nil {
							return refused
						}
					} else {
						u.logger.Warnf("[ValidateBlock][%s] not persisting invalid verdict: this validation did not bind the body to the header: %s", block.Hash().String(), reason)
					}
				}

				return errors.NewBlockInvalidError("[ValidateBlock][%s] block is not valid", block.String(), err)
			}

			if iterationError := u.checkOldBlockIDs(ctx, oldBlockIDsMap, block); iterationError != nil {
				// Block will not be cached on this path either.
				releaseBlockNodes(block)

				if errors.Is(iterationError, errors.ErrBlockInvalid) && !opts.IsRevalidation {
					reason := iterationError.Error()
					if refused := u.storeInvalidBlock(ctx, block, opts.PeerID, baseURL, reason); refused != nil {
						return refused
					}
				}

				return iterationError
			}

			u.logger.Infof("[ValidateBlock][%s] validating block DONE", block.Hash().String())

			// Re-check the checkpoint fork rule: the tip can pass a checkpoint while the
			// subtrees validate. Like the store below, it must not fail on a cancelled
			// parent context after the subtree work is done.
			recheckCtx, recheckCancel := context.WithTimeout(context.Background(), 30*time.Second)
			err = u.rejectForkBelowCheckpoint(recheckCtx, block, opts, baseURL)
			recheckCancel()

			if err != nil {
				releaseBlockNodes(block)
				return err
			}

			// if valid, store the block (or update it if revalidating)
			u.logger.Infof("[ValidateBlock][%s] adding block to blockchain", block.Hash().String())

			if opts.IsRevalidation {
				// For reconsidered blocks, we need to clear the invalid flag
				// The block data already exists, so we just update its status
				u.logger.Infof("[ValidateBlock][%s] clearing invalid flag for successfully revalidated block", block.Hash().String())

				// Use background context for critical database operation
				// Once we've validated the block, we MUST complete the storage operation
				// even if the parent context (e.g., catchup) is canceled
				storeCtx, storeCancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer storeCancel()

				if err = u.blockchainClient.RevalidateBlock(storeCtx, block.Header.Hash()); err != nil {
					releaseBlockNodes(block)
					return errors.NewServiceError("[ValidateBlock][%s] failed to clear invalid flag after successful revalidation", block.Hash().String(), err)
				}
			} else {
				// Normal case - add new block
				addBlockOpts := u.buildAddBlockOpts(ctx, block)

				// Use background context for critical database operation
				// This prevents cascading cancellation from parent operations (e.g., fetch timeouts)
				// ensuring data consistency by completing the write even if catchup is canceled
				storeCtx, storeCancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer storeCancel()

				if err := u.computeAndSetCoinbaseBUMP(storeCtx, block); err != nil {
					u.logger.Warnf("[ValidateBlock][%s] failed to compute coinbase BUMP: %v", block.Hash().String(), err)
				}

				if err = u.blockchainClient.AddBlock(storeCtx, block, opts.PeerID, addBlockOpts...); err != nil {
					releaseBlockNodes(block)
					return u.storeBlockError(block, opts, baseURL, err)
				}
			}

			if err = u.SetBlockExists(block.Header.Hash()); err != nil {
				u.logger.Errorf(logValidateBlockSetExistsCacheFailed, block.Header.Hash().String(), err)
			}

			u.logger.Infof("[ValidateBlock][%s] adding block to blockchain DONE", block.Hash().String())
		}

		u.logger.Infof("[ValidateBlock][%s] storing coinbase in tx store: %s", block.Hash().String(), block.CoinbaseTx.TxIDChainHash().String())

		if u.txStore != nil {
			if err = u.txStore.Set(ctx, block.CoinbaseTx.TxIDChainHash()[:], fileformat.FileTypeTx, block.CoinbaseTx.Bytes()); err != nil {
				u.logger.Errorf("[ValidateBlock][%s] failed to store coinbase transaction [%s]", block.Hash().String(), err)
			}
		}

		u.logger.Infof("[ValidateBlock][%s] storing coinbase in tx store: %s DONE", block.Hash().String(), block.CoinbaseTx.TxIDChainHash().String())

		// decouple the tracing context to not cancel the context when finalize the block processing in the background
		decoupledCtx, _, _ := tracing.DecoupleTracingSpan(ctx, "ValidateBlock", "decoupled")

		// Cache the block BEFORE updating subtrees DAH to avoid race condition
		// The setMined worker needs the block cached when it receives the BlockSubtreesSet notification
		//
		// Both are skipped under optimistic mining, which does them in its
		// background validation goroutine instead. That goroutine may still be
		// inside block.Valid on this same *Block, and nothing waits on
		// optimisticMiningWg, so caching the block here would expose it to the
		// 2-minute TTL eviction — whose callback releases the block's subtree
		// nodes, nil-ing SubtreeSlices entries and returning pooled []Node
		// slices while that validation is still reading them. The goroutine
		// caches the block once Valid returns, which is the only Set on this
		// path with a lifetime that outlives its reader.
		if !useOptimisticMining {
			blockCached := false

			if u.hasValidSubtrees(block) {
				u.logger.Debugf("[ValidateBlock][%s] caching block with %d subtrees loaded", block.Hash().String(), block.GetSubtreeSlicesCount())
				u.lastValidatedBlocks.Set(*block.Hash(), block)
				blockCached = true
			} else {
				u.logger.Warnf("[ValidateBlock][%s] not caching block - subtrees not loaded (%d slices, %d hashes)", block.Hash().String(), block.GetSubtreeSlicesCount(), len(block.Subtrees))
			}

			// it's critical that we call updateSubtreesDAH() only when we know the block is valid
			// This sends the BlockSubtreesSet notification which triggers setMined
			if err := u.updateSubtreesDAH(decoupledCtx, block); err != nil {
				u.reclaimBlockAfterFailedSubtreesSet(block, blockCached)
				return errors.NewProcessingError("[ValidateBlock][%s] failed to update subtrees DAH", block.Hash().String(), err)
			}
		}

		return nil
	})
}

// reclaimBlockAfterFailedSubtreesSet is the updateSubtreesDAH failure path's half
// of the lastValidatedBlocks handover, and reports whether ValidateBlock still owns
// block afterwards.
//
// The failure is ambiguous. SetBlockSubtreesSet can commit on the blockchain server
// and still return an error (a deadline, or a connection reset during a blockchain
// restart). The server has then already sent BlockSubtreesSet, and the setMined
// worker may have taken the block out of the cache and be reading its subtrees.
// Releasing it here would return node arrays to the pool under that worker, so the
// hashes it tags as mined could come from another block's subtree.
//
// So the block goes to whichever side removes it from the cache. If this call
// removes it, it releases it, as the old Delete-then-release did. If the entry is
// already gone, the caller must not touch the block's subtrees again. The setMined
// worker, the cache's eviction function, or a reclaim call for another object
// with the same hash may have removed it. Another validation may also have
// overwritten it. Some worker early returns skip release (a separate cleanup
// bug). A block that was never cached (cached false) is still only ValidateBlock's,
// so it is released directly.
//
// The cache can also hold a different object for the same hash: a revalidation of
// the block, or the optimistic-mining goroutine, which runs outside
// runOncePerBlock, cached its own. Set overwrites without calling the eviction
// function, so this call cannot tell whether block was replaced while it sat in
// the cache or the setMined worker took it first and the other object was cached
// after. The worker may still be reading block's subtrees, so only the object this
// call removed is released, and block is left as if taken. If it was really
// replaced, nobody releases it: heap-backed nodes go to the GC, and an mmap-backed
// subtree keeps its mapping until the process exits and leaves its
// subtree-nodes-* temp file in blockvalidation_subtreeMmapDir after that, since
// nothing removes those files at startup. An operator invalidate and reconsider
// can cache a second object before the worker takes the first, even when the
// validation calls do not overlap and optimistic mining is disabled. The
// optimistic-mining goroutine also caches outside runOncePerBlock, so it can
// overwrite an entry while another validation is still running. An overwrite
// does not need a failed SetBlockSubtreesSet: if both calls succeed, this helper
// never runs and an overwritten, untaken block leaks without a warning. A lost
// reply can instead let the worker take block before the overwrite, in which
// case the worker owns block.
// After an overwrite, the other object can itself be taken or evicted before this
// call, which then finds the entry gone, as if the worker had taken block.
// A possible leak is the safe side of the trade against tagging another block's
// hashes. Both exits here that leave block unreleased log at Warn with the block
// hash and say a leak is possible. These warnings do not trace overwrites on the
// successful validation path.
func (u *BlockValidation) reclaimBlockAfterFailedSubtreesSet(block *model.Block, cached bool) bool {
	if !cached {
		releaseBlockNodes(block)
		return true
	}

	taken, removed := u.lastValidatedBlocks.GetAndDelete(*block.Hash())
	if !removed {
		u.logger.Warnf("[ValidateBlock][%s] block already taken from the validated-blocks cache after a failed subtrees_set, leaving its release to the taker; if another validation overwrote it first, its subtrees are never released", block.Hash().String())
		return false
	}

	releaseBlockNodes(taken)

	if taken != block {
		u.logger.Warnf("[ValidateBlock][%s] validated-blocks cache held another object for this block after a failed subtrees_set, released that one and left ours to the setMined worker; if no worker took it, its subtrees are never released", block.Hash().String())
		return false
	}

	return true
}

// detachedBlockCopy returns a new *model.Block with block's header, coinbase and
// subtree list but none of its loaded subtrees, for a caller that has given up the
// original object and still needs to queue the block for another attempt. The
// header and coinbase are shared and read-only on every path that takes them.
func detachedBlockCopy(block *model.Block) *model.Block {
	copied := &model.Block{
		Header:           block.Header,
		CoinbaseTx:       block.CoinbaseTx,
		TransactionCount: block.TransactionCount,
		SizeInBytes:      block.SizeInBytes,
		Subtrees:         slices.Clone(block.Subtrees),
		Height:           block.Height,
		ID:               block.ID,
		CoinbaseBUMP:     slices.Clone(block.CoinbaseBUMP),
	}
	copied.SetNodeAllocator(block.NodeAllocator())

	return copied
}

// prepareBlockAssembly hands a block whose header checks passed and whose subtrees are in the
// subtree store to block assembly, which binds the subtree list to the header itself and builds
// the block's transaction map while the block is validated, so it has less to do once the block
// is added. It is only a hint: it does not wait for block assembly, and an error is logged.
func (u *BlockValidation) prepareBlockAssembly(block *model.Block) {
	if u.blockAssemblyClient == nil || len(block.Subtrees) == 0 {
		return
	}

	// a copy, so the call does not read the block while validation updates it
	prepared, err := model.NewBlock(block.Header, block.CoinbaseTx, slices.Clone(block.Subtrees), block.TransactionCount, block.SizeInBytes, block.Height, 0)
	if err != nil {
		u.logger.Warnf("[ValidateBlock][%s] failed to copy the block for block assembly: %v", block.Hash().String(), err)
		return
	}

	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), prepareBlockAssemblyTimeout)
		defer cancel()

		if err := u.blockAssemblyClient.PrepareBlock(ctx, prepared); err != nil {
			u.logger.Warnf("[ValidateBlock][%s] failed to prepare block assembly for the block: %v", prepared.Hash().String(), err)
		}
	}()
}

// isCaughtUp reports whether the node is provably in the steady RUNNING state.
//
// It returns true ONLY for FSMStateRUNNING. This is the distinguishing signal
// between a genuine floater (a not-in-block parent with empty/absent BlockIDs
// that surfaces as ErrBlockIncomplete in RUNNING — provably permanent via the
// SetMinedMulti->MinedSet invariant) and a legitimate #1031 catchup-ordering
// parent (transient during sync, must be retried, never persisted invalid).
//
// Matching only RUNNING (rather than "!= CATCHINGBLOCKS") keeps every other
// state on the fail-safe side: IDLE, a GetFSMCurrentState error or nil state, and
// any future FSM enum addition all return false (treat as not-caught-up => retry,
// never wrongly invalidate). Only the one state we can prove is caught up
// authorizes invalidating a floater.
func (u *BlockValidation) isCaughtUp(ctx context.Context) bool {
	st, err := u.blockchainClient.GetFSMCurrentState(ctx)
	if err != nil || st == nil {
		return false
	}

	return *st == blockchain.FSMStateRUNNING
}

// blockAssemblyMark is block assembly's processed block as block validation read it before a
// block's subtree and parent checks. ok is false when there was nothing to read.
type blockAssemblyMark struct {
	processed blockassembly.ProcessedBlock
	ok        bool
}

// markBlockAssembly reads block assembly's processed block for missingParentIsTheBlocks. A
// failed read leaves the mark unset, which makes a later floater verdict a retry.
func (u *BlockValidation) markBlockAssembly(ctx context.Context) blockAssemblyMark {
	if u.blockAssemblyClient == nil {
		return blockAssemblyMark{}
	}

	processed, err := blockassembly.ReadProcessedBlock(ctx, u.blockAssemblyClient)
	if err != nil {
		u.logger.Warnf("[ValidateBlock] could not read block assembly's processed block before validating: %v", err)

		return blockAssemblyMark{}
	}

	return blockAssemblyMark{processed: processed, ok: true}
}

// missingParentIsTheBlocks reports whether a parent found missing while caught up can be blamed
// on the block (a floater) rather than on block assembly. Block assembly creates coinbases and a
// reorg deletes them, and the block can spend only coinbases at or below its height minus the
// coinbase maturity. So the verdict stands when block assembly's generation did not change
// between the two reads and its block was at or above that height, on the block's chain there.
// Without a block assembly client, or with one that reports no processed block (and so no
// generation), the verdict stands as it did before.
func (u *BlockValidation) missingParentIsTheBlocks(ctx context.Context, block *model.Block, before blockAssemblyMark) bool {
	if u.blockAssemblyClient == nil {
		return true
	}

	if !before.ok {
		return false
	}

	if !before.processed.GenerationKnown {
		return true
	}

	now, err := blockassembly.ReadProcessedBlock(ctx, u.blockAssemblyClient)
	if err != nil {
		u.logger.Warnf("[ValidateBlock][%s] floater verdict withheld, could not read block assembly's processed block: %v", block.Hash().String(), err)

		return false
	}

	if !now.GenerationKnown || now.Generation != before.processed.Generation {
		return false
	}

	_, parentMeta, err := u.blockchainClient.GetBlockHeader(ctx, block.Header.HashPrevBlock)
	if err != nil || parentMeta == nil {
		u.logger.Warnf("[ValidateBlock][%s] floater verdict withheld, could not read the parent header: %v", block.Hash().String(), err)

		return false
	}

	blockHeight := uint64(parentMeta.Height) + 1
	maturity := uint64(u.settings.ChainCfgParams.CoinbaseMaturity)

	// No coinbase above genesis is spendable yet, and genesis's never is.
	if blockHeight <= maturity {
		return true
	}

	// A maturity of 0 would put the window above the parent, whose coinbase is the highest the
	// UTXO store can hold.
	window := min(uint32(blockHeight-maturity), parentMeta.Height)
	if before.processed.Height < window {
		return false
	}

	onBlockChain, err := u.blockchainClient.GetHashOfAncestorBlock(ctx, block.Header.HashPrevBlock, int(parentMeta.Height-window))
	if err != nil {
		u.logger.Warnf("[ValidateBlock][%s] floater verdict withheld, could not read the block's chain at height %d: %v", block.Hash().String(), window, err)

		return false
	}

	onBlockAssemblyChain, err := u.blockchainClient.GetHashOfAncestorBlock(ctx, &before.processed.Hash, int(before.processed.Height-window))
	if err != nil {
		u.logger.Warnf("[ValidateBlock][%s] floater verdict withheld, could not read block assembly's chain at height %d: %v", block.Hash().String(), window, err)

		return false
	}

	return onBlockChain.IsEqual(onBlockAssemblyChain)
}

// floaterVerdictWithheldError marks a revalidation whose block failed as a caught-up floater
// while missingParentIsTheBlocks could not blame the block. The worker checks it again later.
type floaterVerdictWithheldError struct{}

func (*floaterVerdictWithheldError) Error() string {
	return "floater verdict withheld: block assembly may have removed a parent coinbase"
}

// newFloaterVerdictWithheldError returns a ServiceError that errors.As finds as a
// *floaterVerdictWithheldError.
func newFloaterVerdictWithheldError(hash *chainhash.Hash, cause error) error {
	err := errors.NewServiceError("[reValidateBlock][%s] floater verdict withheld, block assembly may have removed a parent coinbase: %v", hash.String(), cause)
	err.SetWrappedErr(&floaterVerdictWithheldError{})

	return err
}

func (u *BlockValidation) markBlockAsInvalid(ctx context.Context, block *model.Block, reason string, peerID string, peerURL string) error {
	// Log the invalidation event - this is the key entry point for automatic invalidation
	u.logger.Warnf("[ValidateBlock] Marking block %s as invalid - Reason: %s", block.Hash().String(), reason)

	// Only use Kafka for reporting invalid blocks
	u.kafkaNotifyBlockInvalid(block, reason, peerID, peerURL)

	if _, invalidateBlockErr := u.blockchainClient.InvalidateBlock(ctx, block.Header.Hash()); invalidateBlockErr != nil {
		return errors.NewProcessingError("[ValidateBlock][%s] Failed to invalidate block: %v", block.String(), invalidateBlockErr)
	}

	return nil
}

// hasLanePositionsFiles reports whether every subtree of block has its lane positions file. A check
// that fails counts as missing.
func (u *BlockValidation) hasLanePositionsFiles(ctx context.Context, block *model.Block) bool {
	for _, hash := range block.Subtrees {
		if hash == nil {
			return false
		}

		exists, err := u.subtreeStore.Exists(ctx, hash[:], fileformat.FileTypeSubtreeLanePositions)
		if err != nil || !exists {
			u.logger.Infof("[ValidateBlock][%s] no lane positions file for subtree %s, validating fully before adding (%v)", block.Hash().String(), hash.String(), err)

			return false
		}
	}

	return true
}

// defaultFloaterLabelTimeout bounds the reads floaterReason makes.
const defaultFloaterLabelTimeout = 5 * time.Second

// floaterReason labels a caught-up floater verdict, whose cause is err, by what the UTXO store
// shows. The verdict is the same whatever the label; the label tells the operator where to look.
//
//   - repeat: the transaction is already mined in an ancestor of the block, so the block mines it a
//     second time. Its parent is usually gone because it was spent on chain and pruned.
//   - missing parent: the parent has no record, and the lookup did not find the transaction mined in
//     an ancestor. That includes a failed or timed-out lookup, so the transaction may still be mined.
//   - floater: the parent's record exists but lists no block, or the error does not say which.
//
// At utxostore_laneMigration lanes the store is not read, and the label is the one the parent's state
// alone gives. Reading the store is best effort: a failed or timed-out read gives that label too.
// The reads get their own deadline, at most half the caller's remaining time, so a store that
// honours its context cannot use up the caller's deadline.
func (u *BlockValidation) floaterReason(ctx context.Context, block *model.Block, err error) string {
	missing, ok := model.MissingParentFrom(err)
	// At lanes block validation reads no record to judge a parent, and none to label the verdict.
	if !ok || (u.settings != nil && u.settings.UtxoStore.LaneMigration.StoresReorgFiles()) {
		return parentStateReason(err)
	}

	timeout := u.floaterLabelTimeout
	if timeout <= 0 {
		timeout = defaultFloaterLabelTimeout
	}

	// Leave the caller at least half its remaining time.
	if deadline, ok := ctx.Deadline(); ok {
		timeout = min(timeout, time.Until(deadline)/2)
	}

	labelCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	if earlier, ok := u.minedInAncestor(labelCtx, block, &missing.TxHash); ok {
		return fmt.Sprintf("repeat: transaction %s is already mined in %s on this block's chain, so the block mines it again",
			missing.TxHash.String(), earlier)
	}

	return parentStateReason(err)
}

// parentStateReason is the label the error alone gives, with no store read: "missing parent" when
// the parent has no record, else "floater".
func parentStateReason(err error) string {
	missing, ok := model.MissingParentFrom(err)
	if !ok || missing.ParentUnmined {
		return "floater: parent not in block and not on chain"
	}

	return fmt.Sprintf("missing parent: parent %s of transaction %s is not in the block and not in the UTXO store",
		missing.ParentTxHash.String(), missing.TxHash.String())
}

// minedInAncestor reports whether the UTXO store lists txHash as mined in an ancestor of block, and
// names that block by the height the record stores beside the block's id. The ancestry is anchored at
// the block's parent, so the block's own id, which a revalidation may already have stamped, never
// counts.
//
// cmd/seedimport stores a restored record under the seed block's id with the record's own height,
// which is on the seed block's chain, so the height is right there too. cmd/seeder stores a restored
// record under the genesis id, which is on every chain, so that entry never shows a repeat; another
// block the record lists later still can.
func (u *BlockValidation) minedInAncestor(ctx context.Context, block *model.Block, txHash *chainhash.Hash) (string, bool) {
	if block.Header == nil || block.Header.HashPrevBlock == nil {
		return "", false
	}

	txMeta, err := u.utxoStore.Get(ctx, txHash, fields.BlockIDs, fields.BlockHeights)
	if err != nil {
		if !errors.Is(err, errors.ErrTxNotFound) {
			u.logger.Warnf("[ValidateBlock][%s] could not read transaction %s to label the verdict: %v", block.Hash().String(), txHash.String(), err)
		}

		return "", false
	}

	for i, blockID := range txMeta.BlockIDs {
		if blockID == model.GenesisBlockID || i >= len(txMeta.BlockHeights) {
			continue
		}

		isAncestor, err := u.blockchainClient.CheckBlockIsAncestorOfBlock(ctx, []uint32{blockID}, block.Header.HashPrevBlock)
		if err != nil {
			u.logger.Warnf("[ValidateBlock][%s] could not check the chain of transaction %s to label the verdict: %v", block.Hash().String(), txHash.String(), err)

			return "", false
		}

		if isAncestor {
			return fmt.Sprintf("the block at height %d", txMeta.BlockHeights[i]), true
		}
	}

	return "", false
}

// storeInvalidBlock stores a block marked as invalid in the blockchain database.
// This helper function centralizes the logic for persisting invalid blocks and updating caches.
// NOTE: This must NOT be called during block revalidation, as the block already
// exists in the database. Calling AddBlock (INSERT) for an existing block will
// fail with a duplicate key constraint violation.
//
// The store refuses the record when the block carries no id and an id reservation for it is held,
// since the verdict may come from what a cut quick validation left; a block that
// carries the id is stored under it. A failed store that left no invalid row is returned without an
// invalid notification, so the caller retries the block rather than returning an invalid verdict.
func (u *BlockValidation) storeInvalidBlock(ctx context.Context, block *model.Block, peerID string, peerURL string, reason string) error {
	u.logger.Warnf("[ValidateBlock][%s] storing block as invalid: %s", block.Hash().String(), reason)

	// Store the block marked as invalid so we have a record of it. A block that
	// already had an id reserved (quick validation, or legacy sync handing one
	// over) may have transactions stamped with that id in the UTXO store, so the
	// row must be written under it. Without WithID, a hash that still holds its
	// reservation is refused; one with none gets a fresh id.
	storeOpts := []blockchainoptions.StoreBlockOption{blockchainoptions.WithInvalid(true)}
	if block.ID != 0 {
		storeOpts = append(storeOpts, blockchainoptions.WithID(uint64(block.ID)))
	}

	if storeErr := u.blockchainClient.AddBlock(ctx, block, peerID, storeOpts...); errors.Is(storeErr, errors.ErrBlockQuickValidationUnfinished) {
		u.logger.Warnf("[ValidateBlock][%s] not storing the invalid verdict: an id reservation for this block is held: %v", block.Hash().String(), storeErr)

		// A ServiceError, as the valid store's refusal is, so catch-up reads it as a local fault.
		return errors.NewServiceError("[ValidateBlock][%s] not storing the invalid verdict: an id reservation for this block is held", block.Hash().String(), storeErr)
	} else if storeErr != nil {
		if err := u.invalidBlockStoredAfterError(ctx, block, storeErr); err != nil {
			return err
		}
	} else {
		// Update cache to reflect that block exists
		if cacheErr := u.SetBlockExists(block.Header.Hash()); cacheErr != nil {
			u.logger.Errorf(logValidateBlockSetExistsCacheFailed, block.Header.Hash().String(), cacheErr)
		}
	}

	u.kafkaNotifyBlockInvalid(block, reason, peerID, peerURL)

	return nil
}

// invalidBlockStoredAfterError returns nil when the invalid row committed although AddBlock failed,
// as a lost reply leaves it, so the caller still announces the verdict; a retry would find the block
// stored and never announce it. Otherwise it returns a retryable local error.
func (u *BlockValidation) invalidBlockStoredAfterError(ctx context.Context, block *model.Block, storeErr error) error {
	if stored, probeErr := u.blockStoredAfterAddBlockError(ctx, block); probeErr == nil && stored {
		probeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), postCommitProbeTimeout)
		defer cancel()

		if _, meta, err := u.blockchainClient.GetBlockHeader(probeCtx, block.Header.Hash()); err == nil && meta.Invalid {
			u.logger.Warnf("[ValidateBlock][%s] storing the invalid block returned an error but the block is stored invalid: %v", block.Hash().String(), storeErr)

			return nil
		}
	}

	u.logger.Errorf("[ValidateBlock][%s] failed to store invalid block: %v", block.Hash().String(), storeErr)

	return errors.NewServiceError("[ValidateBlock][%s] failed to store invalid block", block.Hash().String(), storeErr)
}

// rejectForkBelowCheckpoint applies bitcoin-sv's bad-fork-prior-to-checkpoint rule
// (gap-analysis 4697): a block below a checkpoint the tip has already passed is invalid.
// Such a block is validated at its own height, so below Genesis or Chronicle its txs get
// the older script rules. Only blocks at or below the highest checkpoint can
// trip it, so the tip lookup is skipped for every block above it. ValidateBlock runs it
// before subtree work and, on the non-optimistic path, again just before storing the
// block, since the tip can pass a checkpoint in between during initial sync. The
// optimistic path stores the block before any subtree work, right after the first check.
func (u *BlockValidation) rejectForkBelowCheckpoint(ctx context.Context, block *model.Block, opts *ValidateBlockOptions, baseURL string) error {
	checkpoints := u.settings.ChainCfgParams.Checkpoints
	if !model.BelowCheckpoint(checkpoints, block.Height) {
		return nil
	}

	_, tipMeta, err := u.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		return errors.NewServiceError("[ValidateBlock][%s] failed to get best block header for the checkpoint fork rule", block.Hash().String(), err)
	}

	if !model.ForkBelowCheckpoint(checkpoints, block.Height, tipMeta.Height) {
		return nil
	}

	reason := fmt.Sprintf("bad-fork-prior-to-checkpoint: block height %d is below a checkpoint the tip (height %d) has passed", block.Height, tipMeta.Height)

	if !opts.IsRevalidation {
		u.rejectFinalHeaderVerdict(block, opts.PeerID, baseURL, reason)
	}

	return errors.NewBlockInvalidError("[ValidateBlock][%s] %s", block.Hash().String(), reason)
}

// storeBlockError returns the error for a failed AddBlock. The store rejects a fork below a
// checkpoint the best block has passed as BlockInvalid, under its own lock, so it catches a tip
// that passes the checkpoint after rejectForkBelowCheckpoint ran. That is a verdict on the block:
// it is sent to p2p like rejectForkBelowCheckpoint's and returned as BlockInvalid. Any other
// failure is this node's own.
func (u *BlockValidation) storeBlockError(block *model.Block, opts *ValidateBlockOptions, baseURL string, err error) error {
	if errors.Is(err, errors.ErrBlockInvalid) {
		if !opts.IsRevalidation {
			u.rejectFinalHeaderVerdict(block, opts.PeerID, baseURL, err.Error())
		}

		return errors.NewBlockInvalidError("[ValidateBlock][%s] the store rejected the block", block.Hash().String(), err)
	}

	return errors.NewServiceError("[ValidateBlock][%s] failed to store block", block.Hash().String(), err)
}

// rejectStoredForkBelowCheckpoint applies the checkpoint fork rule to a block already stored as
// valid at height: one below a checkpoint the tip has passed that is not the main-chain block
// at its height is a fork, and is refused. A main-chain block there is an ancestor of the
// checkpoint and passes. Nothing is persisted and no peer is struck: the block was valid when
// it was stored.
func (u *BlockValidation) rejectStoredForkBelowCheckpoint(ctx context.Context, header *model.BlockHeader, height uint32) error {
	checkpoints := u.settings.ChainCfgParams.Checkpoints
	if !model.BelowCheckpoint(checkpoints, height) {
		return nil
	}

	_, tipMeta, err := u.blockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		return errors.NewServiceError("[ValidateBlock][%s] failed to get best block header for the checkpoint fork rule", header.Hash().String(), err)
	}

	if !model.ForkBelowCheckpoint(checkpoints, height, tipMeta.Height) {
		return nil
	}

	// The block's own id, then whether that id is on the main chain. Height alone does not
	// say: the store keeps fork blocks at the same heights.
	ids, err := u.blockchainClient.GetBlockHeaderIDs(ctx, header.Hash(), 1)
	if err != nil || len(ids) == 0 {
		return errors.NewServiceError("[ValidateBlock][%s] failed to get the block id for the checkpoint fork rule", header.Hash().String(), err)
	}

	onMainChain, err := u.blockchainClient.CheckBlockIsInCurrentChain(ctx, ids[:1])
	if err != nil {
		return errors.NewServiceError("[ValidateBlock][%s] failed to check the block is on the main chain for the checkpoint fork rule", header.Hash().String(), err)
	}

	if onMainChain {
		return nil
	}

	return errors.NewBlockInvalidError("[ValidateBlock][%s] bad-fork-prior-to-checkpoint: stored block at height %d is below a checkpoint the tip (height %d) has passed and is not on the main chain", header.Hash().String(), height, tipMeta.Height)
}

// rejectFinalHeaderVerdict handles a FINAL verdict reached before the body is bound to the
// header: the header declares a target easier than the network limit, fails to meet the target
// it declares, conflicts with a hardcoded checkpoint, carries the wrong difficulty bits for its
// parent, or fails a contextual header rule. Two properties make persisting the wrong choice.
// The verdict is final, so there is nothing a later state change could recover — no record is
// needed for reconsideration. And a header that satisfies only the network proof-of-work LIMIT
// (difficulty 1, not the chain's expected difficulty) is cheap enough to fabricate at scale that
// a database row per announcement is itself the denial of service, and that row would carry the
// peer's chosen coinbase as presentation data (bitcoin-sv/teranode#4844).
// Re-deriving the verdict on each delivery is cheaper than the row we decline to write; repeat
// delivery is bounded by the peer strike the invalid-block notification drives.
func (u *BlockValidation) rejectFinalHeaderVerdict(block *model.Block, peerID, peerURL, reason string) {
	u.logger.Warnf("[ValidateBlock][%s] rejecting without persisting: %s", block.Hash().String(), reason)
	u.kafkaNotifyBlockInvalid(block, reason, peerID, peerURL)
}

// penalizeCorruptBlockPeer strikes the peer that served a corrupt block body for a
// valid block hash (bitcoin-sv/teranode#4692), attributing the penalty to the serving peerID.
// Unlike storeInvalidBlock it NEVER persists invalid=true and NEVER calls AddBlock:
// the body is not bound to the header, so the hash is not condemned — only the
// connection is scored (ReasonCorruptBlockBody) and the body re-downloaded. This
// mirrors svnode's CorruptionOrDoS stance (bitcoin-sv/src/consensus/validation.h) of
// punishing the connection without failing the header. Nil-safe: a nil p2pClient or
// empty peerID is a no-op, so single-peer / in-process deployments still function.
func (u *BlockValidation) penalizeCorruptBlockPeer(ctx context.Context, peerID string, block *model.Block, reason string) {
	u.logger.Warnf("[ValidateBlock][%s] corrupt block body from peer %s: %s", block.Hash().String(), peerID, reason)

	// A "legacy:"-namespaced peerID is gated the same as an empty one: legacy fault attribution is
	// the legacy service's own, because only it can enforce. See isLegacyPeerID for why
	// (bitcoin-sv/teranode#4692).
	if u.p2pClient == nil || peerID == "" || isLegacyPeerID(peerID) {
		return
	}

	if err := u.p2pClient.AddBanScore(ctx, peerID, p2pconstants.ReasonCorruptBlockBody.String()); err != nil {
		u.logger.Warnf("[ValidateBlock][%s] failed to add ban score to peer %s for corrupt block body: %v", block.Hash().String(), peerID, err)
	}
}

// removePeerSuppliedSubtreeToCheck deletes ONLY the unvalidated FileTypeSubtreeToCheck blobs for the
// block's subtrees after a corrupt-body verdict raised INSIDE SUBTREE VALIDATION on the RUNNING
// validation path (bitcoin-sv/teranode#4692). That is its whole scope: the block.Valid merkle branch
// deliberately performs no cleanup, because by the time it runs every subtree already has a
// FileTypeSubtree that every reader prefers — see the comment on that branch.
//
// WHY THIS BRANCH NEEDS IT — the duplicate-scan asymmetry. CheckBlockSubtrees stores each
// peer-supplied subtree under FileTypeSubtreeToCheck after checking only that the bytes hash to the
// requested subtree root. A root check is not a content check: a CVE-2012-2459 duplicate-last
// mutation PRESERVES the merkle root (see model.CheckSubtreeSlicesForDuplicateTxs), so this blob can
// hold a mutated node list under an honest hash. The duplicate is caught later, by
// ValidateSubtreeInternal's own scan, which returns BEFORE storeSubtreeFiles writes the scanned
// FileTypeSubtree — so on this branch the mutated fallback is the ONLY local copy, and every retry
// re-reads it until its own delete-at height lapses. Deleting it is what lets an honest re-delivery
// recover promptly rather than after the retention window.
//
// It deliberately does NOT touch FileTypeSubtreeData, FileTypeSubtree or FileTypeSubtreeMeta, for two
// independent reasons.
//
// First, data loss. Unlike the peer-supplied SubtreeToCheck marker (only ever written WithDeleteAt,
// never promoted), those three can hold live, promoted-permanent data: the block persister promotes
// FileTypeSubtreeData and FileTypeSubtree with SetDAH(…, 0) and the asset service serves them, and
// block assembly and the block persister read them too. Deleting any of them by a PEER-SUPPLIED
// subtree hash on a RUNNING corrupt verdict could destroy permanent data of an already-persisted
// block or data being served.
//
// Second, a widened delete would not reach the blobs that could motivate it. Deletion is bounded by
// presentBefore (below), so it can only fire on blobs this attempt is LICENSED to have written —
// modulo the sibling-write residual documented below — and this attempt's
// FileTypeSubtree comes from storeSubtreeFiles, which both root-checks and duplicate-scans before
// writing. A poisoned FileTypeSubtree left behind by some earlier, already-committed attempt is by
// definition pre-existing, so it lands in presentBefore and is skipped. Removing such a blob safely
// needs write tracking, which is what the catchup helper (removeCatchupSubtreeFiles) has and this
// path does not.
//
// DELETION IS BOUNDED BY PRE-EXISTENCE. presentBefore is the snapshot subtreeToCheckPresentBefore
// took before this attempt handed the body to CheckBlockSubtrees; every hash in it is skipped. That
// is the same freshness rule the catch-up twin (removeCatchupSubtreeFiles) applies, reached by an
// equivalence rather than by tracking writes. CheckBlockSubtrees' missing-subtree gate keys on
// Exists(FileTypeSubtree) alone; a hash it reports present is never handed to the fetch branch, so
// nothing is written for it. The snapshot probes BOTH file types, which is strictly the more
// conservative side of that gate: a hash carrying only FileTypeSubtree is recorded as pre-existing
// and skipped even though the gate would also have written nothing for it. "Absent under both when
// this attempt started" is therefore a subset of "possibly written by this attempt".
//
// This closes the attack the deletion previously allowed: a doctored body replaying an honest header
// could name the subtree hashes of a block being validated concurrently and delete its blobs, and on
// the legacy route the victim could not re-fetch them (the synthetic baseURL="legacy" has no scheme,
// so the HTTP fetch fails outright — see findLocalSubtreeFile) and failed rather than recovering. Any
// hash CheckBlockSubtrees could LOAD locally was by definition present at snapshot time, so it is
// now skipped.
//
// RESIDUAL: a sibling block that writes the same hash BETWEEN the snapshot and this delete is still
// exposed. The catch-up twin (removeCatchupSubtreeFiles) closes the committed-dependency half of
// that window with a run-scoped set of hashes an already-committed block depends on; the RUNNING
// path has no run scope to hang such a set on, so it keeps the full window, and a second, divergent
// freshness mechanism here would be worse than the documented residual. Tracked as follow-up in the
// pull request rather than bundled here. The cost
// of that residual is bounded to a re-fetch or a retryable StorageError, because FileTypeSubtree is
// the primary lookup and SubtreeToCheck is only the fallback (model.Block's subtree read path) —
// never a corrupt or invalid verdict, and never a peer strike, so no hash is poisoned by it.
//
// A nil presentBefore means "nothing was pre-existing", which is what nil-map lookups already give,
// so a caller with no snapshot to offer gets the previous unconditional behaviour rather than a
// silent no-op.
//
// A missing file is not an error.
func (u *BlockValidation) removePeerSuppliedSubtreeToCheck(ctx context.Context, block *model.Block, presentBefore map[chainhash.Hash]struct{}) error {
	for _, subtreeHash := range block.Subtrees {
		if _, existed := presentBefore[*subtreeHash]; existed {
			// Not ours to delete: it was on disk before this attempt started, so CheckBlockSubtrees
			// read it rather than writing it, and some other block may still need it.
			continue
		}

		if err := u.subtreeStore.Del(ctx, subtreeHash[:], fileformat.FileTypeSubtreeToCheck); err != nil {
			if !errors.Is(err, errors.ErrNotFound) {
				return errors.NewProcessingError("[ValidateBlock] failed to remove %s file %s", fileformat.FileTypeSubtreeToCheck, subtreeHash.String(), err)
			}
		}
	}

	return nil
}

// subtreeToCheckPresentBefore snapshots which of the block's subtree hashes already had a local copy
// before this attempt handed the body to CheckBlockSubtrees. Only hashes ABSENT here can have been
// written by this attempt, which is the same freshness rule removeCatchupSubtreeFiles applies on the
// catch-up path (bitcoin-sv/teranode#4692).
//
// Fails SAFE: a probe error records the hash as present, so a store hiccup can only fail to delete
// something, never delete the wrong thing. Returns nil for a block with no subtrees, which nil-map
// lookups then treat as "nothing was pre-existing" — correct, because there is nothing to skip.
//
// Probed CONCURRENTLY, bounded by SubtreeFetchConcurrency. This runs on EVERY validation but its
// result is only ever read on the corrupt branch, and each probe is one or two blob-store Exists
// calls — potentially remote. A block at scale carries thousands of subtrees, so serially this
// would add thousands of sequential round-trips to the happy path of every block. Probe errors are
// folded into the result as "present" rather than propagated, so there is nothing for the group to
// return and the fail-safe direction is preserved.
func (u *BlockValidation) subtreeToCheckPresentBefore(ctx context.Context, block *model.Block) map[chainhash.Hash]struct{} {
	if len(block.Subtrees) == 0 {
		return nil
	}

	// Written by index, one writer per element, so no synchronisation is needed on the slice.
	present := make([]bool, len(block.Subtrees))

	// A plain group, not errgroup.WithContext: no probe ever returns an error, so there is nothing
	// to cancel siblings for. Nil-tolerant on settings, which several BlockValidation literals in
	// tests leave unset.
	concurrency := 8
	if u.settings != nil && u.settings.BlockValidation.SubtreeFetchConcurrency > 0 {
		concurrency = u.settings.BlockValidation.SubtreeFetchConcurrency
	}

	var g errgroup.Group

	g.SetLimit(concurrency)

	for i, subtreeHash := range block.Subtrees {
		idx, hash := i, *subtreeHash

		g.Go(func() error {
			// Present until the probe says otherwise, so a probe that panics fails safe like one
			// that errors. The group's error is discarded, so the panic is only logged and counted.
			present[idx] = true

			defer recoverChildPanic(u.logger, recoveredPanicPathBlockValidation, nil, nil, "[subtreeToCheckPresentBefore][%s] subtree %s", block.Hash().String(), hash.String())

			_, exists, err := findLocalSubtreeFile(ctx, u.subtreeStore, hash)
			present[idx] = exists || err != nil

			return nil
		})
	}

	// Never returns an error: every probe swallows its own (fail-safe above).
	_ = g.Wait()

	presentBefore := make(map[chainhash.Hash]struct{}, len(block.Subtrees))

	for i, subtreeHash := range block.Subtrees {
		if present[i] {
			presentBefore[*subtreeHash] = struct{}{}
		}
	}

	return presentBefore
}

// checkParentInvalid checks if the parent block is invalid. This is an optimization
// to skip expensive validation when the parent is already invalid.
//
// NOTE (#1031, bitcoin-sv/teranode#4692): this deliberately cascades on the bare Invalid flag without
// inspecting WHY the parent is invalid. That is correct because neither transient
// catchup-state errors (#1031) nor corrupt-body failures (bitcoin-sv/teranode#4692) persist
// invalid=true any longer (see the validateBlockSubtrees and block.Valid handlers,
// model.getParentTxMetaBlockIDs, and the ERR_BLOCK_CORRUPT reclassification) — a parent
// marked invalid is invalid for a genuine consensus reason, so a child built on it is
// genuinely invalid too. This restores the cascade invariant: a merely corrupt body can no
// longer become an invalid parent, so it can never trigger a false descendant cascade.
// Reason-based classification is not possible here anyway: BlockHeaderMeta carries no
// invalid-reason field. Do not "fix" this to suppress cascades without first re-checking
// that invariant.
//
// EXCEPTION (bitcoin-sv/teranode#4692): the invariant "a corrupt body never becomes an invalid
// parent" holds on every default path but NOT on the opt-in optimistic peer/catch-up route. When
// the operator sets blockvalidation_optimistic_mining_peer_blocks, a corrupt body found by the
// background block.Valid AFTER the optimistic AddBlock takes the invalidate route (InvalidateBlock),
// so it CAN become an invalid parent and legitimately cascade to descendants. That tradeoff is
// documented on the setting's longdesc; it is deliberate and disabled by default. The integrity floor
// that runs before the optimistic AddBlock narrows it to defects the floor does not check (repeated
// transactions, middle subtree lengths); it does not remove it.
//
// Parameters:
//   - parentMeta: Metadata of the parent block (can be nil)
//
// Returns true if the parent block is marked as invalid, false otherwise.
func (*BlockValidation) checkParentInvalid(parentMeta *model.BlockHeaderMeta) bool {
	return parentMeta != nil && parentMeta.Invalid
}

// shouldRequeueForHeaderContext reports whether a validation failure should be re-queued for
// another full attempt through ReValidateBlockFromScratch.
//
// Only a header-context failure qualifies (issue #1467): the parent-header run our own store
// returned was unusable and parentHeaderRun's hash-walk rebuild could not repair it either, so the
// block is not at fault and has not been added — returning alone would drop it until a peer
// re-announces.
//
// Deliberately NOT every retryable error. The revalidation worker is a single goroutine draining a
// two-slot channel that retries three times with no backoff, so widening this turns a storage
// outage into four full validation passes per block with catchup blocking on the send — and a
// permanent failure such as model.Block.Valid's target-difficulty check, which is also reported as
// a processing error, fails identically on every one of them.
//
// One predicate rather than the condition written out at each call site: the two sites answered
// this differently for several commits, each defensible in isolation, and that is precisely the
// drift a shared decision makes impossible.
func shouldRequeueForHeaderContext(err error, opts *ValidateBlockOptions) bool {
	return errors.Is(err, errors.ErrBlockHeaderContext) && !opts.IsRequeuedRetry
}

// parentHeaderRun returns the run of the block's ancestor headers that validation measures the
// median-time-past rule over, newest-first, with their metadata.
//
// It fetches the run the cheap way — one batched blockchainClient.GetBlockHeaders — and then asks
// model.Block.MedianTimeWindow whether what came back can actually carry the rule. When it cannot,
// the run is re-derived by walking parent hashes and the walked run is used instead.
//
// The fallback is the point. GetBlockHeaders memoizes its answer per (startHash, count) key for up
// to the store's chainWalkCacheTTL — ten minutes — so a caller that discovers the problem only when
// the check fails cannot fix it by asking the same question again: every retry inside that window
// replays the same unusable run. walkParentChain asks a different question, keyed by hash, which is
// neither range-memoized nor sensitive to which block is canonical. netsync, subtreevalidation and
// block assembly already reach for the same fallback when re-anchoring their own median windows.
//
// A walk that fails, or that produces a run no better than the batched one, is not an error here:
// the batched run is returned unchanged and the usual header checks report on it as they always
// did. The fallback can only turn a failure into a success, never reshape one.
func (u *BlockValidation) parentHeaderRun(ctx context.Context, block *model.Block, count uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	headers, meta, err := u.blockchainClient.GetBlockHeaders(ctx, block.Header.HashPrevBlock, count)
	if err != nil {
		return nil, nil, err
	}

	// An empty run is the caller's signal to skip the median-time-past rule entirely, not a run
	// to repair — matching CheckHeaderContextual and block.Valid.
	if len(headers) == 0 {
		return headers, meta, nil
	}

	_, windowErr := block.MedianTimeWindow(headers)
	if windowErr == nil {
		return headers, meta, nil
	}

	u.logger.Warnf("[ValidateBlock][%s] batched parent-header run cannot carry the median-time-past window, re-deriving it by hash walk: %s", block.Hash().String(), windowErr)

	walked, walkedMeta, walkErr := u.walkParentChain(ctx, block.Header.HashPrevBlock, count)
	if walkErr != nil {
		u.logger.Warnf("[ValidateBlock][%s] hash-walk fallback failed, keeping the batched run: %s", block.Hash().String(), walkErr)

		return headers, meta, nil
	}

	if _, windowErr := block.MedianTimeWindow(walked); windowErr != nil {
		u.logger.Warnf("[ValidateBlock][%s] hash-walk fallback is no better than the batched run, keeping it: %s", block.Hash().String(), windowErr)

		return headers, meta, nil
	}

	u.logger.Infof("[ValidateBlock][%s] rebuilt a %d-header parent run by hash walk", block.Hash().String(), len(walked))

	return walked, walkedMeta, nil
}

// walkParentChain fetches up to depth block headers starting at startHash and walking backwards
// via HashPrevBlock, stopping early at genesis. Each hop uses blockchainClient.GetBlockHeader,
// which is keyed by hash rather than by (start, count) range — so unlike GetBlockHeaders it is
// neither memoized per range nor dependent on which block is canonical at a given height, and
// block contents are immutable once stored. That is what makes it a usable second opinion.
//
// Returned headers are ordered newest-first, matching blockchainClient.GetBlockHeaders' order, so
// the two are interchangeable to callers.
//
// The cost is depth round-trips on a cold cache against one batched query, which is why this is a
// fallback rather than the default. It runs only when the batched run cannot carry the
// median-time-past window at all.
//
// Mirrors the same-named helpers in services/legacy/netsync and services/subtreevalidation —
// duplicated by design (small, internal, avoids a new shared util package), differing only in also
// returning the header metadata that block validation needs for block header IDs.
func (u *BlockValidation) walkParentChain(ctx context.Context, startHash *chainhash.Hash, depth uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	headers := make([]*model.BlockHeader, 0, depth)
	metas := make([]*model.BlockHeaderMeta, 0, depth)
	cur := startHash

	for i := uint64(0); i < depth; i++ {
		if cur == nil {
			return nil, nil, errors.NewProcessingError("walkParentChain: nil prev-block link at depth %d (walked off the chain)", i)
		}

		header, meta, err := u.blockchainClient.GetBlockHeader(ctx, cur)
		if err != nil {
			return nil, nil, errors.NewProcessingError("walkParentChain: failed at depth %d (hash %s)", i, cur.String(), err)
		}

		if header == nil || meta == nil {
			return nil, nil, errors.NewProcessingError("walkParentChain: nil header or metadata at depth %d (hash %s) — possible transient cache miss", i, cur.String())
		}

		headers = append(headers, header)
		metas = append(metas, meta)

		// Stop at genesis. Its HashPrevBlock is the all-zero hash, not nil, so the nil guard
		// above never fires — without this the walk asks GetBlockHeader for the zero hash and
		// fails with "failed at depth N". A run that ends at genesis is a complete window.
		if header.HashPrevBlock == nil || header.HashPrevBlock.IsEqual(&chainhash.Hash{}) {
			break
		}

		cur = header.HashPrevBlock
	}

	return headers, metas, nil
}

// kafkaNotifyBlockInvalid publishes the invalid-block event that drives peer
// banning in the p2p service. peerID and peerURL carry the block's provenance
// when the caller knows it: the p2p consumer's only other attribution source
// is its gossip peer map, whose entries are evicted under announcement
// pressure, so a flood (or the offending peer itself) can erase the map entry
// before validation reports. Either field may be empty (e.g. the setTxMined
// path, where the block's origin is no longer known); the consumer then falls
// back to its peer map.
func (u *BlockValidation) kafkaNotifyBlockInvalid(block *model.Block, reason string, peerID string, peerURL string) {
	// "legacy" is a routing sentinel, not a fetchable URL: the p2p consumer
	// resolves peer_url by exact match against registry DataHub URLs, so the
	// sentinel could never match and would only pollute the field.
	if peerURL == "legacy" {
		peerURL = ""
	}

	// A legacy-namespaced peerID is cleared here: this producer drives p2p's ban scoring, and the
	// consumer takes the message peerID as its strongest attribution source
	// (services/p2p/server_helpers.go's processInvalidBlockMessage). See isLegacyPeerID for why such
	// an id must not reach it, including the hash-keyed dedupe that would then suppress scoring the
	// real p2p announcer. Sending an empty peerID is what this path did before provenance was
	// threaded through, so nothing is lost (bitcoin-sv/teranode#4692).
	if isLegacyPeerID(peerID) {
		peerID = ""
	}

	if u.invalidBlockKafkaProducer != nil {
		u.logger.Infof("[ValidateBlock][%s] publishing invalid block to Kafka in background", block.Hash().String())
		msg := &kafkamessage.KafkaInvalidBlockTopicMessage{
			BlockHash: block.Hash().String(),
			Reason:    reason,
			PeerId:    peerID,
			PeerUrl:   peerURL,
		}

		msgBytes, err := proto.Marshal(msg)
		if err != nil {
			u.logger.Errorf("[ValidateBlock][%s] failed to marshal invalid block message: %v", block.Hash().String(), err)
		} else {
			kafkaMsg := &kafka.Message{
				Key:   []byte(block.Hash().String()),
				Value: msgBytes,
			}
			u.invalidBlockKafkaProducer.Publish(kafkaMsg)
		}
	}
}

// waitForPreviousBlocksToBeProcessed ensures:
// 1. a block's parents are mined before validation.
// It implements retry logic with configurable backoff for parent processing verification.
// Parameters:
//   - ctx: Context for the operation
//   - block: Block whose parent needs verification
//
// Returns an error if parent mining verification fails.
func (u *BlockValidation) waitForPreviousBlocksToBeProcessed(ctx context.Context, block *model.Block, currentChainBlockHeaders []*model.BlockHeader) error {
	// Caution, in regtest, when mining initial blocks, this logic wants to retry over and over as fast as possible to ensure it keeps up
	checkParentBlock := func() (bool, error) {
		parentBlockMined, err := u.isParentMined(ctx, block.Header)
		if err != nil {
			return false, err
		}

		if !parentBlockMined {
			return false, errors.NewBlockParentNotMinedError("[BlockValidation:isParentMined][%s] parent block %s not mined yet", block.Hash().String(), block.Header.HashPrevBlock.String())
		}

		return true, nil
	}

	_, err := retry.Retry(
		ctx,
		u.logger,
		checkParentBlock,
		retry.WithBackoffDurationType(u.settings.BlockValidation.IsParentMinedRetryBackoffDuration),
		retry.WithBackoffMultiplier(u.settings.BlockValidation.IsParentMinedRetryBackoffMultiplier),
		retry.WithRetryCount(u.settings.BlockValidation.IsParentMinedRetryMaxRetry),
	)

	return err
}

// ReValidateBlock queues a block for revalidation after a previous validation failure.
//
// This function is called when a block that previously failed validation needs to be
// reprocessed, typically after resolving dependency issues or when new information
// becomes available that might allow the block to pass validation. The function
// operates asynchronously by queuing the block for revalidation rather than
// performing the validation immediately.
//
// The revalidation process is handled by a separate goroutine that processes the
// revalidation queue, allowing this function to return quickly without blocking
// the caller. This design prevents cascading delays when multiple blocks need
// revalidation.
//
// Parameters:
//   - block: The block that needs to be revalidated
//   - baseURL: Source URL for retrieving additional block data if needed during revalidation
//
// The function logs the revalidation attempt and queues the block for processing.
// No return value is provided as the operation is asynchronous.
// ReValidateBlockFromScratch re-queues a block that failed BEFORE it was stored. The worker
// re-enters ValidateBlockWithOptions, which ends in AddBlock — unlike ReValidateBlock, whose
// worker path only re-checks blocks already on the chain and would validate this one and then
// throw it away, leaving it absent until a peer re-announces it.
func (u *BlockValidation) ReValidateBlockFromScratch(block *model.Block, baseURL string, opts *ValidateBlockOptions) {
	data := revalidateBlockData{
		block:             block,
		baseURL:           baseURL,
		peerID:            opts.PeerID,
		useFullValidation: true,
		// Carried so an operator reconsider request stays a reconsider request. Dropping it
		// makes the retry trip the existence check and fail as "already exists as invalid"
		// every attempt, and leaves the invalid flag uncleared.
		isRevalidation: opts.IsRevalidation,
		// Carry the caller's mode through. Rebuilding the options from scratch would resolve
		// optimistic mining from the global setting (default true), handing a caller that
		// deliberately disabled it — catchup does — the AddBlock-before-full-Valid branch it
		// opted out of, and flipping its per-block logging from debug to info.
		disableOptimisticMining: opts.DisableOptimisticMining,
		isCatchupMode:           opts.IsCatchupMode,
		headerProven:            opts.HeaderProven,
		// CachedHeaders is deliberately NOT carried: the run it holds is what failed, and the
		// retry should re-fetch a fresh one from the store.
	}

	// Wait out the result-grace window off the caller's goroutine and off the worker: the
	// re-queue is raised from inside the runOncePerBlock closure, so enqueuing immediately
	// gets the retry answered from the failure that caused it. Waiting here rather than in the
	// drain loop also keeps the single worker free and takes the blocking send off catchup.
	go func() {
		select {
		case <-time.After(revalidateFromScratchDelay):
		case <-u.revalidateWorkerStopped:
			return
		}

		u.enqueueRevalidation(data)
	}()
}

func (u *BlockValidation) ReValidateBlock(block *model.Block, baseURL string) {
	// Public entry point: an ordinary revalidation was NOT optimistically added, so
	// optimisticallyAdded stays false and a corrupt verdict here can never invalidate the
	// block (bitcoin-sv/teranode#4692).
	u.enqueueRevalidation(revalidateBlockData{block: block, baseURL: baseURL})
}

// reValidateUnstoredBlock is ReValidateBlock for a block no route had stored when it was queued.
func (u *BlockValidation) reValidateUnstoredBlock(block *model.Block, baseURL string) {
	u.enqueueRevalidation(revalidateBlockData{block: block, baseURL: baseURL, queuedUnstored: true})
}

// reValidateOptimisticallyAddedBlock re-queues a block that was already optimistically
// AddBlock'd (so it is on-chain) but has NOT successfully completed block.Valid, for
// revalidation. Unlike ReValidateBlock it carries optimisticallyAdded=true, so a corrupt
// verdict on the retry invalidates the on-chain body rather than leaving a
// silently-accepted corrupt tip (bitcoin-sv/teranode#4692). Use ONLY on the pre-completion
// failure paths — never after block.Valid has already succeeded, where a later corrupt
// local read would wrongly poison a block that genuinely passed validation.
func (u *BlockValidation) reValidateOptimisticallyAddedBlock(block *model.Block, baseURL string) {
	u.enqueueRevalidation(revalidateBlockData{block: block, baseURL: baseURL, optimisticallyAdded: true})
}

func (u *BlockValidation) enqueueRevalidation(data revalidateBlockData) {
	block := data.block

	u.logger.Errorf("[ValidateBlock][%s] re-validating block", block.String())

	// Prefer an immediate enqueue whenever the channel has space (this also lets a
	// stopped-worker test observe the routing decision). Only when the channel is
	// full do we guard the blocking send: if the sole consumer has stopped
	// (shutdown), drop rather than block the caller forever.
	select {
	case u.revalidateBlockChan <- data:
	default:
		// A worker that never started never closes revalidateWorkerStopped, so the guarded
		// send below would have neither a consumer nor an escape and would park this
		// goroutine permanently. Blocking for backpressure is only correct while something
		// is draining.
		if !u.revalidateWorkerRunning.Load() {
			u.logger.Warnf("[ReValidateBlock][%s] dropped: revalidation worker never started", block.String())

			return
		}

		select {
		case u.revalidateBlockChan <- data:
		case <-u.revalidateWorkerStopped:
			u.logger.Warnf("[ReValidateBlock][%s] dropped: revalidation worker stopped", block.String())
		}
	}
}

// The checkpoint-prefix shortcut for the expected-nBits rule used to live here, as
// skipExpectedDifficulty, over a model.SkipExpectedDifficulty height predicate. Both have been
// REMOVED (bitcoin-sv/teranode#4844) and the rule must not be made conditional again on height
// alone; the reasoning is recorded on the expected-nBits block in ValidateBlockWithOptions.

// checkpointConfirmedAncestor reports whether block b is an ancestor of the block with the
// highest hardcoded checkpoint hash, by the stored headers or by legacy sync's header proof. It is the ancestry predicate gating the
// below-checkpoint coinbase no-inflation skip in model.checkBlockRewardAndFees (threaded via
// Block.SetCheckpointConfirmedAncestor): only an ancestor of the pinned checkpoint may skip,
// because the pinned hash then transitively commits its coinbase.
//
// The proof is linkage, not arrival. It starts at the stored block with the pinned hash and
// follows parent links back to b's height, so it holds for b whether b is on the main chain or has
// been invalidated since (reconsiderblock), and it is false for any other block at b's height: a
// fork below the checkpoint never leads to the pinned hash. It does not ask the store which block
// sits at a height, because that answer lists every stored block there, forks and invalidated
// blocks included, in no defined order.
//
// It returns false, forcing full no-inflation enforcement, for any block above the checkpoint
// (the skip cannot fire there anyway). Without headerProven it also returns false while the block with the pinned hash is not yet stored (a
// forward sync that has not reached the checkpoint), and for a block the walk does not land on.
// Fail-safe: any lookup error yields false, so the no-inflation check runs.
//
// Without headerProven it also returns false for a block that is not in the blockchain store yet: the walk only ever
// lands on a stored block. That case costs one indexed existence lookup, and it covers every block
// arriving for the first time, a peer-served fork below the checkpoint included.
//
// headerProven is the other proof of the same fact, and it is the one a block arriving for the
// first time can carry: legacy netsync's header cache saw the block's hash in a header run that a
// matched hardcoded checkpoint commits. When it is true the predicate holds without the lookups,
// so both skips it gates apply: the coinbase no-inflation skip and, with OutpointOnlyBelowCheckpoint
// on, the validOrderAndBlessed skip (model.skipOrderAndBlessedBelowCheckpoint).
// This is what lets full validation accept a proven legacy block whose fees were recorded as 0 by
// an earlier outpoint-only quick attempt that never committed: the attempt's transaction records
// stay in the UTXO store with fee 0, and subtree validation reuses those fees as they stand.
//
// Cost: for a stored block, one recursive query over the stored blocks between the checkpoint and
// b, up to the checkpoint height in rows; a query for a pinned hash that is not stored returns at
// once. Only a block already in the blockchain store pays it: revalidation, reconsiderblock, the
// gRPC ValidateBlock path run on a stored block (cmd/checkblock), and the opt-in optimistic peer
// path, which stores a block before validating it. The walk grows with the block's age: an early
// mainnet block walks close to the checkpoint height in rows, where the old check made two
// indexed lookups.
func (u *BlockValidation) checkpointConfirmedAncestor(ctx context.Context, b *model.Block, headerProven bool) bool {
	// The below-checkpoint no-inflation skip requires store fast-path support too, so the
	// ancestry predicate cannot change the outcome on a store that never produces fee=0
	// blocks. Short-circuit before any blockchain lookup on such stores (the unconfigured
	// default and most unit-test mocks).
	if u.utxoStore == nil || !u.utxoStore.SupportsOutpointOnlySpend() {
		return false
	}

	checkpoints := u.settings.ChainCfgParams.Checkpoints

	highest := model.HighestCheckpointHeight(checkpoints)
	if highest == 0 || b.Height > highest {
		return false
	}

	pinned := model.HighestCheckpointHash(checkpoints)
	if pinned == nil {
		return false
	}

	if headerProven {
		return true
	}

	// The walk below can only land on a stored block, and it costs up to the checkpoint height in
	// rows, so a block that is not stored yet (any block arriving for the first time) stops here.
	stored, err := u.blockchainClient.GetBlockExists(ctx, b.Header.Hash())
	if err != nil || !stored {
		return false
	}

	ancestor, err := u.blockchainClient.GetHashOfAncestorBlock(ctx, pinned, int(highest-b.Height))
	if err != nil || ancestor == nil {
		return false
	}

	return ancestor.IsEqual(b.Header.Hash())
}

// reValidateBlock performs a full block revalidation.
// This method handles blocks that failed initial validation or need reverification.
//
// Parameters:
//   - ctx: the revalidation worker's context, so shutdown cancels the store reads and validation.
//   - blockData: Contains the block and context for revalidation
//
// Returns an error if revalidation fails.
func (u *BlockValidation) reValidateBlock(ctx context.Context, blockData revalidateBlockData) error {
	ctx, _, deferFn := tracing.Tracer("blockvalidation").Start(ctx, "reValidateBlock",
		tracing.WithParentStat(u.stats),
		tracing.WithLogMessage(u.logger, "[reValidateBlock][%s] validating block from %s", blockData.block.Hash().String(), blockData.baseURL),
	)
	defer deferFn()

	// Checkpoint enforcement, mirroring ValidateBlockWithOptions: this path is reachable
	// before that guard runs (the GetBlockHeaders-failure branch enqueues here) and carries
	// the same difficulty skip, so assert the checkpoint hash-match here too. block.Height is
	// already settled against the parent by the time a block reaches this worker (every
	// ReValidateBlock call site sits inside ValidateBlockWithOptions, downstream of
	// Server.deriveBlockHeight). No storeInvalidBlock: this is a revalidation path.
	if err := catchup.ValidateHeaderAgainstCheckpoints(blockData.block.Header, blockData.block.Height, u.settings.ChainCfgParams.Checkpoints); err != nil {
		return errors.NewBlockInvalidError("[reValidateBlock][%s] block conflicts with hardcoded checkpoint", blockData.block.Hash().String(), err)
	}

	// The checkpoint fork rule, before the subtree work below, as ValidateBlockWithOptions
	// applies it. A revalidation: no verdict is sent for it. The optimistic paths queue blocks
	// they already stored, and height alone does not tell a stored main-chain block, an
	// ancestor of the checkpoint, from a fork.
	if model.BelowCheckpoint(u.settings.ChainCfgParams.Checkpoints, blockData.block.Height) {
		stored, err := u.blockchainClient.GetBlockExists(ctx, blockData.block.Hash())
		if err != nil {
			return errors.NewServiceError("[reValidateBlock][%s] failed to check whether the block is stored for the checkpoint fork rule", blockData.block.Hash().String(), err)
		}

		if stored {
			err = u.rejectStoredForkBelowCheckpoint(ctx, blockData.block.Header, blockData.block.Height)
		} else {
			err = u.rejectForkBelowCheckpoint(ctx, blockData.block, &ValidateBlockOptions{IsRevalidation: true}, blockData.baseURL)
		}

		if err != nil {
			return err
		}
	}

	// The header hash must meet the target its own nBits declares, below checkpoint or not
	// — see the matching block in ValidateBlockWithOptions for why this half of the old
	// skip is never safe to take. Enforced before the subtree work below.
	// Same floor as ValidateBlockWithOptions, and for the same reason: this path
	// runs validateBlockSubtrees (UTXO-mutating) below, so the declared target must
	// be bounded here rather than left to block.Valid afterwards.
	if limitErr := blockData.block.Header.HasMetPowLimit(u.settings.ChainCfgParams); limitErr != nil {
		return errors.NewBlockInvalidError("[reValidateBlock][%s] block declares a target easier than the network proof-of-work limit", blockData.block.Header.Hash().String(), limitErr)
	}

	if headerValid, _, err := blockData.block.Header.HasMetTargetDifficulty(); !headerValid {
		return errors.NewBlockInvalidError("[reValidateBlock][%s] block does not meet target difficulty: %s", blockData.block.Header.Hash().String(), err)
	}

	// Apply the same expected-nBits policy as ordinary validation: it runs for every block, with
	// no checkpoint-prefix shortcut (bitcoin-sv/teranode#4844). See the matching block in
	// ValidateBlockWithOptions for why a height-only exemption is not safe here either.
	expectedNBits, err := u.blockchainClient.GetNextWorkRequired(ctx, blockData.block.Header.HashPrevBlock, int64(blockData.block.Header.Timestamp))
	if err != nil {
		return errors.NewServiceError("[reValidateBlock][%s] failed to get expected work required", blockData.block.Header.Hash().String(), err)
	}

	// Compare the block's nBits with the expected nBits
	if expectedNBits != nil && blockData.block.Header.Bits != *expectedNBits {
		return errors.NewBlockInvalidError("[reValidateBlock][%s] block has incorrect difficulty bits: got %v, expected %v",
			blockData.block.Header.Hash().String(), blockData.block.Header.Bits, expectedNBits)
	}

	// get all X previous block headers, 100 is the default
	previousBlockHeaderCount := u.settings.BlockValidation.PreviousBlockHeaderCount

	blockHeaders, blockHeadersMeta, err := u.parentHeaderRun(ctx, blockData.block, previousBlockHeaderCount)
	if err != nil {
		u.logger.Errorf("[reValidateBlock][%s] failed to get block headers: %s", blockData.block.String(), err)

		return errors.NewServiceError("[reValidateBlock][%s] failed to get block headers", blockData.block.String(), err)
	}

	// Extract block header IDs from the fresh block headers metadata
	blockHeaderIDs := make([]uint32, len(blockHeadersMeta))
	for i, blockHeaderMeta := range blockHeadersMeta {
		blockHeaderIDs[i] = blockHeaderMeta.ID
	}

	// Check if parent block is invalid during revalidation
	// If parent is invalid, no point revalidating the child
	if len(blockHeadersMeta) > 0 && blockHeadersMeta[0].Invalid {
		u.logger.Warnf("[reValidateBlock][%s] parent block %s is invalid, child cannot be revalidated as valid", blockData.block.Hash().String(), blockData.block.Header.HashPrevBlock.String())
		return errors.NewBlockInvalidError("[reValidateBlock][%s] parent block is invalid", blockData.block.Hash().String())
	}

	// setTxMined must have run on the parent before block.Valid reads the parent txs' BlockIDs, as
	// ValidateBlockWithOptions waits for. Until it has run, a parent tx first mined in a losing fork
	// block still reads BlockIDs=[fork], and the ancestor check below says INVALID for an honest
	// block. The parentHeaderRun-failure enqueue in ValidateBlockWithOptions reaches this worker
	// before that function's own wait, so nothing else guarantees it here. The parent's mined flag
	// cannot be taken from blockHeadersMeta: with the in-memory chain check on, GetBlockHeaders is
	// served from a cache that SetBlockMinedSet does not clear. isParentMined reads GetBlockIsMined,
	// whose cache it does clear.
	//
	// Check once and do not wait. This runs on the single revalidation worker, and a wait here would
	// hold it while the channel fills and its producers block. When the parent is not mined, nudge
	// its setTxMined and return ErrBlockParentNotMined with no verdict read. processRevalidation
	// checks again after a delay, off the worker.
	parentMined, err := u.isParentMined(ctx, blockData.block.Header)
	if err != nil {
		return err
	}

	if !parentMined {
		u.enqueueSetMined(blockData.block.Header.HashPrevBlock)

		return errors.NewBlockParentNotMinedError("[reValidateBlock][%s] parent block %s not mined yet", blockData.block.Hash().String(), blockData.block.Header.HashPrevBlock.String())
	}

	// The subtree pass writes the block's records, so it takes the block's write gate like quick
	// and full validation do (blockWriteGate). It does not wait for it: another validation can hold
	// it for minutes, and this is the single revalidation worker. processRevalidation queues the
	// block again once the gate is free.
	release, acquired := u.writeGate.tryAcquire(*blockData.block.Hash())
	if !acquired {
		return newBlockWriteGateBusyError("reValidateBlock", blockData.block.Hash())
	}

	defer release()

	if blockData.queuedUnstored {
		stored, existsErr := u.blockchainClient.GetBlockExists(ctx, blockData.block.Hash())
		if existsErr != nil {
			return errors.NewServiceError("[reValidateBlock][%s] failed to check whether the block is stored", blockData.block.Hash().String(), existsErr)
		}

		if stored {
			u.logger.Infof("[reValidateBlock][%s] another route stored the block after it was queued, not writing its records again", blockData.block.Hash().String())

			return nil
		}
	}

	// The forced pass has already spent its retry budget and does not need another
	// block assembly read to apply the floater verdict.
	var blockAssemblyBefore blockAssemblyMark
	if !blockData.floaterVerdictForced {
		// Read before any parent of the block is looked up, for the floater verdict below.
		blockAssemblyBefore = u.markBlockAssembly(ctx)
	}

	// validate all the subtrees in the block
	u.logger.Infof("[ReValidateBlock][%s] validating %d subtrees", blockData.block.Hash().String(), len(blockData.block.Subtrees))

	if err = u.validateBlockSubtrees(ctx, blockData.block, "", blockData.baseURL, false); err != nil {
		// A corrupt verdict raised INSIDE subtree validation must still reach the invalidate decision
		// (bitcoin-sv/teranode#4692). This early return previously skipped it, so an optimistically-added
		// block whose retry failed corrupt here stayed on-chain unvalidated once the bounded retries
		// exhausted — the silently-accepted corrupt tip the flag exists to prevent. The condition is
		// IDENTICAL BY CONSTRUCTION to invalidateCorruptOnChain on the block.Valid branch below; see the
		// reasoning there for why optimisticallyAdded is the only licence to invalidate on a corrupt
		// verdict, and why it can never be set once block.Valid has already succeeded. When the flag is
		// false, behaviour is unchanged: the corrupt verdict returns unwrapped and no hash is poisoned.
		if errors.IsBlockCorrupt(err) && blockData.optimisticallyAdded {
			if _, invalidateBlockErr := u.blockchainClient.InvalidateBlock(ctx, blockData.block.Header.Hash()); invalidateBlockErr != nil {
				u.logger.Errorf("[ReValidateBlock][%s][InvalidateBlock] failed to invalidate block: %s", blockData.block.Hash().String(), invalidateBlockErr)
			}
		}

		return err
	}

	u.logger.Infof("[ReValidateBlock][%s] validating %d subtrees DONE", blockData.block.Hash().String(), len(blockData.block.Subtrees))

	oldBlockIDsMap := txmap.NewSyncedMap[chainhash.Hash, []uint32]()

	// Create meta regenerator with peer URL for potential meta file recovery during revalidation
	metaRegenerator := u.createMetaRegenerator([]string{blockData.baseURL})
	blockData.block.SetCheckpointConfirmedAncestor(u.checkpointConfirmedAncestor(ctx, blockData.block, false))
	if ok, err := blockData.block.Valid(u.laneParentsContext(ctx, blockData.block), u.logger, u.subtreeStore, u.utxoStore, oldBlockIDsMap, blockHeaders, blockHeaderIDs, u.settings, metaRegenerator); !ok {
		u.logger.Errorf("[ReValidateBlock][%s] InvalidateBlock block is not valid in background: %v", blockData.block.String(), err)

		// A corrupt error normally means "nothing was added, re-download" — invalidating would poison a
		// hash we hold no bound evidence against. The one exception is the opt-in optimistic peer path,
		// where the body was AddBlock'd before block.Valid ran and a failed InvalidateBlock re-queued us
		// here with optimisticallyAdded set: there the block IS on-chain, so returning without
		// invalidating leaves a silently accepted corrupt tip, which is what the re-queue exists to
		// prevent. Gate on that explicit requeue flag — NOT on GetBlockExists, which any already-accepted
		// block that has ALREADY PASSED block.Valid and is later re-validated to a corrupt verdict would
		// satisfy and be wrongly poisoned (bitcoin-sv/teranode#4692). That is exactly what the flag keeps
		// out: it is never set once block.Valid has succeeded. For a flagged block, whose block.Valid
		// failed or never ran, the corrupt verdict is the body's — see the LICENSING INVARIANT on
		// revalidateBlockData.optimisticallyAdded for why local state cannot produce one. When the flag
		// is false a corrupt verdict returns unwrapped without invalidating: the direction that never
		// poisons an honest hash.
		invalidateCorruptOnChain := errors.IsBlockCorrupt(err) && blockData.optimisticallyAdded

		// ErrBlockIncomplete in a caught-up state is a floater (see isCaughtUp /
		// the ValidateBlock handlers): invalidate so the revalidate worker
		// converges to rollback in RUNNING instead of silently exhausting its
		// bounded retries with the block left optimistically accepted. In sync
		// states isCaughtUp is false, so it stays the #1031 retry/exhaust path.
		// A caught-up floater whose missing parent may be a coinbase block assembly removed is
		// handed back to the worker, which checks it again later and, once its budget is spent,
		// forces the verdict (floaterVerdictForced).
		caughtUpIncomplete := errors.Is(err, errors.ErrBlockIncomplete) && u.isCaughtUp(ctx)
		floater := caughtUpIncomplete && (blockData.floaterVerdictForced || u.missingParentIsTheBlocks(ctx, blockData.block, blockAssemblyBefore))
		if errors.Is(err, errors.ErrBlockInvalid) || floater || invalidateCorruptOnChain {
			if _, invalidateBlockErr := u.blockchainClient.InvalidateBlock(ctx, blockData.block.Header.Hash()); invalidateBlockErr != nil {
				u.logger.Errorf("[ReValidateBlock][%s][InvalidateBlock] failed to invalidate block: %s", blockData.block.String(), invalidateBlockErr)
			}

			// The label only goes to the log, so it is read after the invalidation attempt, whatever its outcome.
			if floater {
				u.logger.Errorf("[ReValidateBlock][%s] floater verdict, %s: %v", blockData.block.String(), u.floaterReason(ctx, blockData.block, err), err)
			}

			return err
		}

		if caughtUpIncomplete {
			return newFloaterVerdictWithheldError(blockData.block.Hash(), err)
		}

		return err
	}

	// An INVALID ancestor verdict (a parent tx mined only off this block's chain) is a consensus
	// verdict on the hash, so it is acted on whatever optimisticallyAdded says. Returning it unacted
	// left an optimistically added block on-chain, with no invalid-block notification, once the
	// worker's retries ran out (bitcoin-sv/teranode#4980).
	//
	// checkOldBlockIDs answers "is a parent's block an ancestor of this block", so its verdict holds
	// whichever chain this block's parent is on, the main chain or a fork. The verdict relies on the
	// parent txs' BlockIDs being complete, which the isParentMined check above guarantees.
	err = u.checkOldBlockIDs(ctx, oldBlockIDsMap, blockData.block)
	if errors.Is(err, errors.ErrBlockInvalid) {
		reason := p2pconstants.ReasonInvalidBlock.String()
		if markErr := u.markBlockAsInvalid(ctx, blockData.block, reason, blockData.peerID, blockData.baseURL); markErr != nil {
			u.logger.Errorf("[ReValidateBlock][%s][InvalidateBlock] failed to invalidate block: %s", blockData.block.String(), markErr)
		}
	}

	return err
}

// quickValidateSkipsUtxoLock reports whether quick validation should create UTXOs
// unlocked and skip the unlock pass before AddBlock for this block. Gated by the
// BlockValidation.QuickValidateSkipUtxoLock setting (default off) AND restricted to
// blocks at or below the highest checkpoint. Uses the standard chain-config checkpoints
// (not the catchup override) so it fails safe — keeping the lock for any block above the
// real checkpoint. See issue #1103.
//
// Nil chain params and missing checkpoints now fail closed, and height 0 is excluded — via the shared model.BelowCheckpoint boundary.
func (u *BlockValidation) quickValidateSkipsUtxoLock(block *model.Block) bool {
	if !u.settings.BlockValidation.QuickValidateSkipUtxoLock {
		return false
	}

	if u.settings.ChainCfgParams == nil {
		return false
	}

	return model.BelowCheckpoint(u.settings.ChainCfgParams.Checkpoints, block.Height)
}

// quickValidateOutpointOnly reports whether this block may use the below-checkpoint
// outpoint-only fast path: skip decorate, zero fees, minimal create, and spend with
// the UTXO-hash checksum disabled. model.OutpointOnlyEligible decides, from the setting,
// the store's readiness (utxo.OutpointOnlySpendReady) and the block's height against the
// standard chain-config checkpoints (not the catchup override), so it never engages above
// the real checkpoint.
func (u *BlockValidation) quickValidateOutpointOnly(block *model.Block) bool {
	return model.OutpointOnlyEligible(u.settings, u.utxoStore, u.settings.ChainCfgParams, block.Height)
}

// updateSubtreesDAH sets block.subtrees_set to true, which fires the BlockSubtreesSet
// notification that setMined and p2p block announcement (services/p2p/Server.go,
// announceBlock) both treat as proof the block's subtree files are on disk. Subtrees
// themselves keep their finite DAH from assembly/validation here - no DAH update happens
// in this function; the block persister promotes them to permanent (DAH=0) when the block
// is confirmed on the main chain.
//
// PRECONDITION: the caller must already know every file the block's Subtrees hashes name
// exists in subtreeStore - this function no longer checks that itself. See subtreeFilesReady
// for why, and for the PR #506 history behind that precondition.
//
// KNOWN LIMITATION: "files exist" is not "block.Valid() has succeeded." Under optimistic
// mining the sweep can set subtrees_set (and fire setMined) while block.Valid() is still
// running in the background goroutine started by ValidateBlock's optimistic-mining branch -
// exactly as it could before PR #506. The window is wider than that goroutine's lifetime,
// though: several of its exits leave the block on-chain with invalid=false,
// subtrees_set=false and re-queue it to the revalidation worker instead of resolving it
// there - a failed GetBlockHeaderIDs call, a non-invalid error from block.Valid() itself, a
// failed markBlockAsInvalid or InvalidateBlock call, a non-invalid error from
// checkOldBlockIDs, or a failure in this very function. The worker's retry path
// (reValidateBlock) never calls updateSubtreesDAH itself, on either outcome, so once a block
// takes one of these exits the sweep is the only remaining code that ever sets the flag -
// regardless of what the retry later concludes, including once its bounded retries are
// exhausted. One exit does not even re-queue: when checkOldBlockIDs reports a
// consensus-invalid verdict and the InvalidateBlock call that should follow it also fails,
// the goroutine only logs, leaving a block already judged invalid at invalid=false for the
// sweep to mark subtrees_set on regardless. Neither existing in-memory tracking set covers
// any of this: blockHashesCurrentlyValidated only tracks setMined finalization, and
// blocksCurrentlyValidating's entry for a block is deleted ~100ms after
// ValidateBlockWithOptions returns, which under optimistic mining happens right after the
// block is added, well before block.Valid() - or any revalidation it takes afterwards -
// resolves. A marker closing this gap would have to be held until the block's validation,
// including any revalidation, has actually succeeded, and would still have to let the sweep
// set the flag after a successful reValidateBlock, since nothing else does.
//
// Parameters:
//   - ctx: Context for the operation
//   - block: Block containing subtrees to update
//
// Returns an error if the update fails.
func (u *BlockValidation) updateSubtreesDAH(ctx context.Context, block *model.Block) (err error) {
	ctx, _, deferFn := tracing.Tracer("blockvalidation").Start(ctx, "BlockValidation:updateSubtreesDAH",
		tracing.WithLogMessage(u.logger, "[updateSubtreesDAH][%s] updating subtrees DAH", block.Hash().String()),
	)

	defer deferFn()

	// update block subtrees_set to true
	u.logger.Debugf("[updateSubtreesDAH][%s] setting block subtrees_set to true", block.Hash().String())

	if err = u.blockchainClient.SetBlockSubtreesSet(ctx, block.Hash()); err != nil {
		return errors.NewServiceError("[updateSubtreesDAH][%s] failed to set block subtrees_set", block.Hash().String(), err)
	}

	// Keep at INFO. This line confirms that SetBlockSubtreesSet succeeded, the
	// write that triggers setMined. The enclosing ValidateBlock and
	// updateSubtreesDAH spans end with a bare deferFn(), so their DONE lines fire
	// on failure too and cannot stand in for it. It is not proof that block.Valid
	// finished: under opt-in optimistic mining the periodic sweep can reach it
	// first (see KNOWN LIMITATION above).
	u.logger.Infof("[ValidateBlock][%s] set block subtrees_set", block.Hash().String())

	return nil
}

// validateBlockSubtrees ensures all subtrees in a block are valid.
// It manages concurrent validation and retrieval of missing subtrees.
//
// Parameters:
//   - ctx: Context for the operation
//   - block: Block containing subtrees to validate
//   - peerID: P2P peer identifier for reputation tracking
//   - baseURL: Source URL for missing subtree retrieval
//   - keepBlockAssemblyHandoff: hand unseen transactions to block assembly even in CATCHINGBLOCKS
//
// Returns an error if subtree validation fails.
func (u *BlockValidation) validateBlockSubtrees(ctx context.Context, block *model.Block, peerID, baseURL string, keepBlockAssemblyHandoff bool) error {
	if len(block.Subtrees) == 0 {
		return nil
	}

	return u.subtreeValidationClient.CheckBlockSubtrees(ctx, block, peerID, baseURL, keepBlockAssemblyHandoff)
}

// computeAndSetCoinbaseBUMP computes the coinbase BUMP for a block if it doesn't already have one.
// This is needed for peer-received blocks, which don't have a BUMP computed during block assembly.
// It loads subtree 0 from the blob store, computes the within-subtree proof for the coinbase,
// and combines it with the block-level proof from the subtree hashes.
func (u *BlockValidation) computeAndSetCoinbaseBUMP(ctx context.Context, block *model.Block) error {
	if len(block.CoinbaseBUMP) > 0 || len(block.Subtrees) == 0 {
		return nil
	}

	reader, err := u.subtreeStore.GetIoReader(ctx, block.Subtrees[0][:], fileformat.FileTypeSubtree)
	if err != nil {
		return errors.NewProcessingError("failed to load subtree 0 for coinbase BUMP", err)
	}
	defer reader.Close()

	subtree0, err := subtreepkg.NewSubtreeFromReader(reader)
	if err != nil {
		return errors.NewProcessingError("failed to parse subtree 0 for coinbase BUMP", err)
	}

	// Replace coinbase placeholder with real coinbase txid (same as blockassembly does
	// in Server.go:1352). The stored subtree has 0xFFFF...FF at Nodes[0] because the
	// coinbase wasn't known when the subtree was written during validation.
	if block.CoinbaseTx != nil {
		coinbaseTxID := block.CoinbaseTx.TxIDChainHash()
		subtree0.ReplaceRootNode(coinbaseTxID, 0, uint64(block.CoinbaseTx.Size()))
	}

	// The block's top-level merkle tree (model.Block.CheckMerkleRoot) lifts the final
	// subtree's root to the first subtree's height when the final subtree is shorter,
	// and blockassembly.createMerkleTreeFromSubtrees does the same before computing the
	// coinbase BUMP. The BUMP's block-level proof MUST be built from those same lifted
	// roots; otherwise it does not reconcile to the header merkle root for peer-received
	// multi-subtree blocks whose final subtree is smaller than the first.
	subtreeHashes := block.Subtrees
	if len(block.Subtrees) > 1 {
		subtreeHashes, err = u.liftFinalSubtreeRootForBUMP(ctx, block, subtree0)
		if err != nil {
			return err
		}
	}

	bumpBytes, err := bump.ComputeCoinbaseBUMP(subtree0, subtreeHashes, block.Height)
	if err != nil {
		return errors.NewProcessingError("failed to compute coinbase BUMP", err)
	}

	block.CoinbaseBUMP = bumpBytes
	return nil
}

// liftFinalSubtreeRootForBUMP returns a copy of block.Subtrees in which the final
// subtree's root is lifted (padded) to the first subtree's height when the final
// subtree holds fewer leaves than the first. This mirrors the top-tree composition
// in model.Block.CheckMerkleRoot and blockassembly.createMerkleTreeFromSubtrees, so
// the coinbase BUMP's block-level proof matches the block-header merkle root. The
// already-loaded first subtree is passed in as subtree0.
func (u *BlockValidation) liftFinalSubtreeRootForBUMP(ctx context.Context, block *model.Block, subtree0 *subtreepkg.Subtree) ([]*chainhash.Hash, error) {
	lastIdx := len(block.Subtrees) - 1

	reader, err := u.subtreeStore.GetIoReader(ctx, block.Subtrees[lastIdx][:], fileformat.FileTypeSubtree)
	if err != nil {
		return nil, errors.NewProcessingError("failed to load final subtree for coinbase BUMP", err)
	}
	defer reader.Close()

	finalSubtree, err := subtreepkg.NewSubtreeFromReader(reader)
	if err != nil {
		return nil, errors.NewProcessingError("failed to parse final subtree for coinbase BUMP", err)
	}

	subtreeHashes := make([]*chainhash.Hash, len(block.Subtrees))
	copy(subtreeHashes, block.Subtrees)

	// Only the final subtree may be shorter than the first; non-final subtrees are
	// always full-size, so their roots already sit at the first subtree's height.
	if finalSubtree.Length() < subtree0.Length() {
		liftedRoot, err := finalSubtree.RootHashPadded(subtree0.Height)
		if err != nil {
			return nil, errors.NewProcessingError("failed to lift final subtree root for coinbase BUMP", err)
		}

		subtreeHashes[lastIdx] = liftedRoot
	}

	return subtreeHashes, nil
}

// checkOldBlockIDs verifies that each transaction's parent is mined in this block's own history:
// at least one of its parent block IDs must be the block's parent or an ancestor of it.
//
// Parameters:
//   - ctx: Context for the operation
//   - oldBlockIDsMap: Map of parent transaction IDs to the block IDs each is mined in
//   - block: Block to check IDs for
//
// Returns an error if block verification fails.
func (u *BlockValidation) checkOldBlockIDs(ctx context.Context, oldBlockIDsMap *txmap.SyncedMap[chainhash.Hash, []uint32],
	block *model.Block,
) (iterationError error) {
	// Both routes below dereference block.Header and (transitively, via
	// block.Hash() inside logging/tracing) require a usable header — guard
	// once up-front, before any tracing or logging touches the block, so
	// each route can assume a valid block and we never panic dereferencing
	// a nil header.
	//
	// The prefetch route additionally needs HashPrevBlock as the anchor
	// for GetBlockHeaderIDs. The two call sites of checkOldBlockIDs
	// differ in whether the block has been committed yet — normal path:
	// block is NOT in the chain yet (AddBlock runs after this); optimistic
	// path: block IS in the chain. HashPrevBlock works in both cases. An
	// earlier version used block.Hash(), which returned empty in the
	// normal path and defeated the fast-path map.
	//
	// Avoid block.String() / block.Hash() in this guard: both dereference
	// block.Header, so calling them here would panic on the very nil
	// header we are reporting.
	if block.Header == nil || block.Header.HashPrevBlock == nil {
		return errors.NewServiceError("[Block Validation][checkOldBlockIDs] block header or HashPrevBlock is nil")
	}

	ctx, _, deferFn := tracing.Tracer("blockvalidation").Start(ctx, "BlockValidation:checkOldBlockIDs",
		tracing.WithDebugLogMessage(u.logger, "[checkOldBlockIDs][%s] checking %d old block IDs", block.Hash().String(), oldBlockIDsMap.Length()),
	)

	defer deferFn()

	// Two strategies, identical result. For every tx in the block we
	// need to answer "is at least one of this tx's parent block IDs an
	// ancestor of this block?", meaning the block's parent or one below it.
	// It is NOT "is it on the main chain": a fork block may only spend
	// outputs mined in its own history, and a main-chain block above the
	// fork point is not in that history.
	//
	//   ON-CHAIN PREFETCH (this function, default):
	//     - Fetch the 10,000 nearest ancestors of the block's parent via
	//       GetBlockHeaderIDs.
	//     - Build a local map and check each tx's parent block IDs
	//       against it. Membership in that ancestor set is a SOUND positive.
	//     - The window is truncated, so on a miss fall back to a per-set
	//       CheckBlockIsAncestorOfBlock RPC anchored at the block's parent.
	//
	//   IN-MEMORY CHAIN CHECK (checkOldBlockIDsInMemoryChainCheck, gated by
	//   blockchain_use_in_memory_chain_check):
	//     - Holds NO local set. Every distinct parent-block-ID set is resolved
	//       by the same CheckBlockIsAncestorOfBlock RPC anchored at the
	//       block's parent.
	//
	// When no on_main_chain rebuild holds the store's guard, the store
	// answers a yes with one indexed probe at any depth. For a block whose
	// parent is on a fork it first walks from the parent down to the fork
	// point, one row per fork block. A lookup during a rebuild and every
	// false answer take a recursive walk down parent links that costs one
	// row per block below the anchor.
	//
	// The prefetch saves the round trip: most parents are recent, and a hit in
	// the 10,000-ID set costs no RPC. The in-memory route was added to
	// drop the prefetch, which live profiling on betfair-pc mainnet showed
	// holding ~35% of inuse heap (464 MB) and ~16% of CPU on its own, back when
	// its fallback was an in-memory main-chain lookup.
	if u.settings != nil && u.settings.BlockChain.UseInMemoryChainCheck {
		return u.checkOldBlockIDsInMemoryChainCheck(ctx, oldBlockIDsMap, block)
	}

	lookupHash := block.Header.HashPrevBlock

	prefetchWindow := u.oldBlockIDsPrefetchWindow
	if prefetchWindow == 0 {
		prefetchWindow = defaultOldBlockIDsPrefetchWindow
	}

	currentChainBlockIDs, err := u.blockchainClient.GetBlockHeaderIDs(ctx, lookupHash, prefetchWindow)
	if err != nil {
		return errors.NewServiceError("[Block Validation][checkOldBlockIDs][%s] failed to get block header ids", block.String(), err)
	}

	currentChainBlockIDsMap := make(map[uint32]struct{}, len(currentChainBlockIDs))
	for _, blockID := range currentChainBlockIDs {
		currentChainBlockIDsMap[blockID] = struct{}{}
	}

	if u.logger != nil {
		u.logger.Infof("[checkOldBlockIDs][%s] prefetch route: loaded %d chain block IDs, checking %d old block ID entries", block.Hash().String(), len(currentChainBlockIDs), oldBlockIDsMap.Length())
	}

	// Fast pre-check: parent block IDs that appear in the freshly-fetched
	// ancestor set short-circuit before the dedupe cache and the RPC.
	fastPath := func(blockIDs []uint32) bool {
		for _, blockID := range blockIDs {
			if _, ok := currentChainBlockIDsMap[blockID]; ok {
				return true
			}
		}
		return false
	}

	iterationError, fastPathCount, lookupCount, cacheHitCount :=
		u.iterateOldBlockIDsWithCachedLookup(ctx, oldBlockIDsMap, block, fastPath, u.isAncestorOfParentLookup(block))

	if u.logger != nil {
		// "lookup" is the per-set CheckBlockIsAncestorOfBlock reached on a fast-path
		// miss. Both routes use the same label for this counter so logs are
		// directly comparable across the on-chain and off-chain prefetch paths.
		u.logger.Infof("[checkOldBlockIDs][%s] prefetch route done: fastPath=%d, lookup=%d, cacheHit=%d", block.Hash().String(), fastPathCount, lookupCount, cacheHitCount)
	}

	return
}

// isAncestorOfParentLookup returns the per-set lookup both checkOldBlockIDs routes use: it
// reports whether any of blockIDs is the block's parent or an ancestor of it. The anchor is
// HashPrevBlock because the block itself is not stored yet on the normal path, while on the
// optimistic path it is; the parent is stored on both. The answer is ANY-of for one set, so it
// must be asked per transaction's set, never once over every set in the block.
func (u *BlockValidation) isAncestorOfParentLookup(block *model.Block) func(ctx context.Context, blockIDs []uint32) (bool, error) {
	anchor := block.Header.HashPrevBlock

	return func(ctx context.Context, blockIDs []uint32) (bool, error) {
		return u.blockchainClient.CheckBlockIsAncestorOfBlock(ctx, blockIDs, anchor)
	}
}

// checkOldBlockIDsInMemoryChainCheck is the in-memory-chain-check variant of
// checkOldBlockIDs (gated by blockchain_use_in_memory_chain_check). It answers
// the same per-tx question — "is at least one of this tx's parent block IDs an
// ancestor of this block?" — but, unlike the default on-chain-prefetch route,
// holds NO local set: every distinct parent-block-ID set is resolved by
// CheckBlockIsAncestorOfBlock anchored at the block's parent.
//
// Earlier versions asked CheckBlockIsInCurrentChain, "is it on the main chain".
// That accepts a fork block spending an output mined only on the main chain
// above the fork point, and rejects an honest block on a fork that a reorg moved
// off the main chain. The history below is why the route holds no local set.
//
// #1055: the earlier version prefetched the off-chain (forked) set once via
// OffChainBlockIDs and treated a parent absent from that set as on-chain. That
// is UNSOUND — a non-existent (phantom / id-sequence-gap) id <= maxBlockID is
// absent from the off-chain set yet has no on_main_chain row, so a
// useInMemoryChainCheck=on node ACCEPTED a dangling id the authoritative store
// route (and an off node) REJECTS: a chain-split. The off-chain (negative) set
// cannot drive a sound accept HERE, in this service, because a prefetched copy
// of it is a snapshot with no guard over it.
//
// The store's ancestor walk is the single authority. It follows committed
// parent links from the block's parent, so a gap id, which has no blocks row,
// is never found and is rejected on both routes. Deferring every decision to
// it, rather than caching a prefetched set in this service and deciding
// locally, also avoids the snapshot-skew window a local decision would carry
// across a concurrent reorg. The per-call dedupe cache collapses identical
// parent-block-ID sets (sibling txs spending outputs from the same parent
// block), so this is one lookup per DISTINCT set, not per tx.
func (u *BlockValidation) checkOldBlockIDsInMemoryChainCheck(ctx context.Context,
	oldBlockIDsMap *txmap.SyncedMap[chainhash.Hash, []uint32],
	block *model.Block,
) (iterationError error) {
	iterationError, _, lookupCount, cacheHitCount :=
		u.iterateOldBlockIDsWithCachedLookup(ctx, oldBlockIDsMap, block, nil, u.isAncestorOfParentLookup(block))

	if u.logger != nil {
		u.logger.Infof("[checkOldBlockIDs][%s] in-memory-chain-check route (authoritative per-set lookup): lookup=%d, cacheHit=%d", block.Hash().String(), lookupCount, cacheHitCount)
	}

	return iterationError
}

// iterateOldBlockIDsWithCachedLookup is the shared per-tx iterator used by
// both checkOldBlockIDs (on-chain prefetch route) and
// checkOldBlockIDsInMemoryChainCheck (which passes a nil fastPath and defers
// every set to the lookup). For each (txID, blockIDs) entry it:
//
//  1. Rejects an empty blockIDs slice as a processing error.
//  2. (prefetch only) invokes fastPath(blockIDs) and short-circuits true if
//     a parent is already known to be an ancestor via a SOUND positive set. fastPath
//     may be nil to skip this step, in which case every set is resolved by the
//     authoritative lookup (the in-memory-chain-check route passes nil).
//  3. Builds a sorted string key from blockIDs and consults a per-call
//     dedupe cache. Identical blockIDs slices across sibling txs (a parent
//     block referenced by many children) hit the cache and skip the lookup.
//  4. On cache miss, calls lookup(ctx, blockIDs) (the
//     CheckBlockIsAncestorOfBlock RPC), caches the result, and either
//     continues iteration on hit or records a BlockInvalidError on miss.
//
// Returns the iteration error (or nil) plus counters. lookupCount counts
// how many times the lookup callback was actually invoked (i.e. cache
// misses that weren't short-circuited by fastPath); both routes report it
// under the same "lookup" log label so their logs are directly comparable.
//
// oldBlockIDsCacheHintCap bounds the up-front size hint for the dedupe
// cache so a block with a very high tx count cannot force a large map
// allocation. It matches the prefetch route's historical implicit cap
// (len(currentChainBlockIDs) <= 10_000).
const oldBlockIDsCacheHintCap = 10_000

// defaultOldBlockIDsPrefetchWindow is how many ancestors' block IDs the prefetch
// route of checkOldBlockIDs loads unless oldBlockIDsPrefetchWindow is set.
const defaultOldBlockIDsPrefetchWindow = 10_000

func (u *BlockValidation) iterateOldBlockIDsWithCachedLookup(
	ctx context.Context,
	oldBlockIDsMap *txmap.SyncedMap[chainhash.Hash, []uint32],
	block *model.Block,
	fastPath func(blockIDs []uint32) bool,
	lookup func(ctx context.Context, blockIDs []uint32) (bool, error),
) (iterationError error, fastPathCount, lookupCount, cacheHitCount int) {
	// The dedupe cache is keyed by the sorted parent-block-ID slice, so it
	// only ever holds as many entries as there are *distinct* parent-block
	// sets referenced by the block's txs — typically a handful, bounded by
	// the number of recent blocks, not by the tx count. Sizing the hint to
	// oldBlockIDsMap.Length() (which scales with tx count, up to millions on
	// large blocks) would reserve a large map up-front for almost no
	// occupancy. Cap the hint to keep per-block heap pressure bounded; the
	// map still grows if more distinct sets actually appear.
	cacheHint := oldBlockIDsMap.Length()
	if cacheHint > oldBlockIDsCacheHintCap {
		cacheHint = oldBlockIDsCacheHintCap
	}

	cache := make(map[string]bool, cacheHint)
	var builder strings.Builder

	// The parent block ids are this node's store keys, not block hashes or heights.
	// They go to the log; the verdict, which crosses to RPC and is stored as the
	// block's invalid reason, names the parent transaction. The map is keyed by the
	// parent, so every parent is checked on its own.
	notOnCurrentChain := func(txID chainhash.Hash, blockIDs []uint32, how string) error {
		if u.logger != nil {
			u.logger.Warnf("[Block Validation][checkOldBlockIDs][%s] parent transaction %s is mined in blocks %v, which are not on the current chain%s", block.String(), txID, blockIDs, how)
		}

		return errors.NewBlockInvalidError("[Block Validation][checkOldBlockIDs][%s] block is not valid. Parent transaction (%v) is mined in blocks that are not from current chain%s", block.String(), txID, how)
	}

	oldBlockIDsMap.Iterate(func(txID chainhash.Hash, blockIDs []uint32) bool {
		if len(blockIDs) == 0 {
			iterationError = errors.NewProcessingError("[Block Validation][checkOldBlockIDs][%s] blockIDs is empty for txID: %v", block.String(), txID)
			return false
		}

		if fastPath != nil && fastPath(blockIDs) {
			fastPathCount++
			return true
		}

		slices.Sort(blockIDs)
		builder.Reset()
		for i, id := range blockIDs {
			if i > 0 {
				builder.WriteString(",")
			}
			builder.WriteString(strconv.Itoa(int(id)))
		}
		blockIDsString := builder.String()

		if blocksPartOfCurrentChain, ok := cache[blockIDsString]; ok {
			cacheHitCount++
			if !blocksPartOfCurrentChain {
				iterationError = notOnCurrentChain(txID, blockIDs, " using cache")
				return false
			}
			return true
		}

		lookupCount++
		blocksPartOfCurrentChain, err := lookup(ctx, blockIDs)
		if err != nil {
			iterationError = errors.NewProcessingError("[Block Validation][checkOldBlockIDs][%s] failed to check if old blocks are part of the current chain", block.String(), err)
			return false
		}

		cache[blockIDsString] = blocksPartOfCurrentChain

		if !blocksPartOfCurrentChain {
			iterationError = notOnCurrentChain(txID, blockIDs, "")
			return false
		}

		return true
	})

	return
}

// Wait blocks until all background tasks complete or ctx is cancelled, whichever
// happens first. It must honour ctx: the setMinedChan worker is now tracked in
// backgroundTasks and only exits when its own (Init-scoped) ctx is cancelled. The
// daemon cancels that shared ctx before Server.Stop() runs, so tasks drain promptly
// there; but embedded/test shutdown paths may tear the server down without cancelling
// it first. Returning on ctx.Done() bounds Wait() to the caller's stop deadline in
// those cases (the still-running worker is reaped at process exit) instead of hanging
// forever and silently discarding the deadline.
//
// Two accepted costs on those abnormal paths (ctx fires before the tasks drain),
// deliberately traded for not hanging shutdown:
//   - Wait() now blocks for the full stop budget rather than returning promptly (it did
//     before the worker was tracked).
//   - the inner backgroundTasks.Wait() goroutine and its done channel leak until the
//     worker eventually exits. sync.WaitGroup has no cancellable wait, and on these paths
//     the worker itself is already leaking (its ctx was never cancelled), so this adds
//     nothing that outlives the worker.
//
// The daemon path can reach ctx first too, since commitBlock registers its commit tail here: a
// store that hangs past the stop deadline holds the tail for up to postCommitTimeout twice, once for
// the unlock and once for the mined step's lane rows. Server.Stop
// passes a ctx that ends before its own deadline (stopWaitContext), so Close still runs. Wait then
// returns on ctx, the commit tail keeps running until the process exits, and the inner goroutine
// ends with it.
func (u *BlockValidation) Wait(ctx context.Context) {
	// Close registration first, so trackBackgroundTask cannot Add from zero while
	// backgroundTasks.Wait below is running.
	u.backgroundTasksMu.Lock()
	u.backgroundTasksClosed = true
	u.backgroundTasksMu.Unlock()

	done := make(chan struct{})

	go func() {
		defer close(done)
		u.backgroundTasks.Wait()
	}()

	select {
	case <-done:
	case <-ctx.Done():
		u.logger.Warnf("[BlockValidation] Wait aborted before background tasks drained: %s", ctx.Err())
	}
}

// trackBackgroundTask registers one unit of work with backgroundTasks, so Wait waits for it, and
// returns the func that ends it. It returns ok false, and registers nothing, once Wait has started:
// work begun after that is not waited for. Use it for work on a goroutine that no registered task
// already covers, where a bare backgroundTasks.Add could start from zero during Wait.
func (u *BlockValidation) trackBackgroundTask() (done func(), ok bool) {
	u.backgroundTasksMu.Lock()
	defer u.backgroundTasksMu.Unlock()

	if u.backgroundTasksClosed {
		return nil, false
	}

	u.backgroundTasks.Add(1)

	return u.backgroundTasks.Done, true
}

// StopCaches stops the background cleanup goroutines for all expiring caches.
func (u *BlockValidation) StopCaches() {
	u.lastValidatedBlocks.Stop()
	u.blockExistsCache.Stop()
	u.subtreeExistsCache.Stop()
}

// Close releases the resources owned by BlockValidation. DC11: it stops the async
// invalid-block Kafka producer so its final flush runs during shutdown. The
// producer's Stop() flush does not honour a deadline, so the owning Server races
// this Close() against its stop ctx — a wedged broker can't stall shutdown, and
// the outstanding Stop() finishes the flush later if it can. Guarded and idempotent
// (producer.Stop() is a no-op once already stopped).
func (u *BlockValidation) Close() error {
	if u.invalidBlockKafkaProducer != nil {
		if err := u.invalidBlockKafkaProducer.Stop(); err != nil {
			u.logger.Errorf("[BlockValidation] failed to stop invalid block kafka producer gracefully: %v", err)
		}
	}

	return nil
}
