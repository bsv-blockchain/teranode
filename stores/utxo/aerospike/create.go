// Package aerospike provides an Aerospike-based implementation of the UTXO store interface.
// It offers high performance, distributed storage capabilities with support for large-scale
// UTXO sets and complex operations like freezing, reassignment, and batch processing.
//
// # Architecture
//
// The implementation uses a combination of Aerospike Key-Value store and Lua scripts
// for atomic operations. Transactions are stored with the following structure:
//   - Main Record: Contains transaction metadata and up to utxostore_utxoBatchSize UTXOs (default 128)
//   - Pagination Records: Additional records for transactions with more outputs than utxostore_utxoBatchSize (default 128)
//   - External Storage: Optional blob storage for large transactions
//
// # Features
//
//   - Efficient UTXO lifecycle management (create, spend, unspend)
//   - Support for batched operations with LUA scripting
//   - Automatic cleanup of spent UTXOs through DAH
//   - Alert system integration for freezing/unfreezing UTXOs
//   - Metrics tracking via Prometheus
//   - Support for large transactions through external blob storage
//
// # Usage
//
//	store, err := aerospike.New(ctx, logger, settings, &url.URL{
//	    Scheme: "aerospike",
//	    Host:   "localhost:3000",
//	    Path:   "/test/utxos",
//	    RawQuery: "expiration=3600&set=txmeta",
//	})
//
// # Database Structure
//
// Normal Transaction:
//   - inputs: Transaction input data
//   - outputs: Transaction output data
//   - utxos: List of UTXO hashes
//   - totalUtxos: Total number of UTXOs
//   - spentUtxos: Number of spent UTXOs
//   - blockIDs: Block references
//   - isCoinbase: Coinbase flag
//   - spendingHeight: Coinbase maturity height
//   - frozen: Frozen status
//
// Large Transaction with External Storage:
//   - Same as normal but with external=true
//   - Transaction data stored in blob storage
//   - Multiple records when outputs exceed utxostore_utxoBatchSize
//
// # Thread Safety
//
// The implementation is fully thread-safe and supports concurrent access through:
//   - Atomic operations via Lua scripts
//   - Batched operations for better performance
//   - Lock-free reads with optimistic concurrency
package aerospike

import (
	"bytes"
	"context"
	"crypto/rand"
	"os"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-batcher/v2/completion"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/ordishs/gocore"
)

// Used for NOOP batch operations. New sets it once, in the namespace of the first store.
var (
	placeholderKey     *aerospike.Key
	placeholderKeyOnce sync.Once
)

// LockRecordIndex is a special index value for lock records
// Uses high uint32 values to avoid conflict with actual sub-records (0, 1, 2, ...)
// Version history:
//   - v1: 0xFFFFFFFF (had TTL bug - locks never expired)
//   - v2: 0xFFFFFFFE (TTL fix applied)
const LockRecordIndex = uint32(0xFFFFFFFE)

// LockRecordBaseTTL is the minimum time-to-live for lock records in seconds
const LockRecordBaseTTL = uint32(30)

// LockRecordPerRecordTTL is the additional TTL per record
const LockRecordPerRecordTTL = uint32(2)

// LockRecordMaxTTL is the maximum time-to-live for lock records in seconds
const LockRecordMaxTTL = uint32(300)

// BatchStoreItem represents a transaction to be stored in a batch operation.
type BatchStoreItem struct {
	// TxHash is the transaction ID
	txHash *chainhash.Hash

	// Tx contains the full transaction data
	tx *bt.Tx

	// BlockHeight is the height where this transaction appears
	blockHeight uint32
	// IsCoinbase indicates if this is a coinbase transaction
	isCoinbase bool
	// skipExtended is utxo.WithSkipExtendedInputs: the inputs carry no parent output, so the record
	// gets fee 0 and zeroed parent data for each input, as the SQL store writes them. It shares the
	// word of blockHeight and isCoinbase.
	skipExtended bool

	// BlockIDs contains all blocks where this transaction appears
	blockIDs []uint32

	// BlockHeights contains all blocks where this transaction appears
	blockHeights []uint32

	// subtreeIdxs contains all subtree indexes where this transaction appears
	subtreeIdxs []int

	// LockTime is the transaction's lock time
	lockTime uint32

	// Conflicting indicates if this transaction is conflicting with another transaction
	conflicting bool

	// proven is utxo.WithCheckpointProven: block validation's quick path created the transaction,
	// so an inline body may be skipped or a large transaction's external file trimmed
	proven bool

	// Locked indicates if this transaction is locked for spending
	locked bool

	// creating indicates this transaction is stored in the tentative create-first
	// state: the creating bin is written and NOT cleared by the create phase-2 (the
	// validator's FinalizeTransaction clears it), so its outputs stay unspendable
	// until the inputs have been spent and the tx finalized.
	// It shares the word of lockTime, conflicting and locked.
	creating bool

	// lanes is the record's lane positions (util/lane), written to the master record, or nil for
	// none, which writes no lane bin. It is a pointer, in the word the bare position took, so the
	// item stays the size it was and a create with lane positions off allocates nothing for it;
	// TestBatchStoreItemSize holds it.
	lanes *batchStoreLanes

	// createdAfter is utxo.WithCreatedAfter: the parents' latest createdAt, which the record's
	// createdAt is stamped after. Zero sets no floor.
	createdAfter int64

	// attempt is the token of this create-first attempt. It is written next to the creating bin
	// on every record the attempt creates, and every write that ends the attempt is filtered on
	// it. Nil unless creating.
	attempt []byte

	// group signals completion of the whole batch; the producer waits on it
	// once instead of one channel receive per item.
	group *completion.Group

	// completed guards exactly-once completion. It also lets a sweep (panic
	// recovery) or a goroutine that took ownership of this item complete it
	// without racing a second write into result.
	completed atomic.Bool

	// result carries the terminal error for this item. Written by the CAS
	// winner, after the CAS and before group.Done() (see complete), so it is
	// safe to read only after group.Wait returns nil.
	result error
}

// complete writes err into the item's result slot and marks the shared group's
// completion counter. Idempotent: only the first call has any effect, so a
// panic-recovery sweep over an already-completed item, or a goroutine that took
// ownership of the item's result, never double-signals or races a second write
// into result. The slot write happens inside the CAS-winner branch, after the
// CAS succeeds and before group.Done(); group.Done()'s eventual channel close
// synchronizes-with a nil group.Wait(), making the slot safe to read only after
// group.Wait returns nil. completed is the exactly-once guard (CAS), not a
// publication flag by itself.
func (b *BatchStoreItem) complete(err error) {
	if b.completed.CompareAndSwap(false, true) {
		b.result = err
		if b.group != nil {
			b.group.Done()
		}
	}
}

// Create stores a new transaction's outputs as UTXOs.
// It queues the transaction for batch processing.
//
// The function:
//  1. Creates metadata
//  2. Prepares a BatchStoreItem
//  3. Queues for batch processing
//  4. Waits for completion
//
// Parameters:
//   - ctx: Context for cancellation
//   - tx: Transaction to store
//   - blockHeight: Current block height
//   - opts: Additional creation options
//
// Returns:
//   - Transaction metadata
//   - Any error that occurred
func (s *Store) Create(ctx context.Context, tx *bt.Tx, blockHeight uint32, opts ...utxo.CreateOption) (_ *meta.Data, err error) {
	createOptions := &utxo.CreateOptions{}
	for _, opt := range opts {
		opt(createOptions)
	}

	_, _, deferFn := tracing.Tracer("aerospike").Start(ctx, "aerospike:Create")
	defer deferFn()

	// First, so a create that cannot get a position writes nothing, not even a parent's conflict note.
	lanePosition, err := s.Take(ctx, createOptions)
	if err != nil {
		return nil, err
	}

	// A position this call took from the source is its own to record if the create fails. A
	// caller that stopped waiting gets a context or outcome-unknown error while the batch may
	// still write the record, and LaneBurnReason says so.
	if utxo.TookLanePosition(createOptions.LanePosition, lanePosition) {
		defer func() {
			s.BurnCreateLanePosition(createOptions, lanePosition, err, nil)
		}()
	}

	var txMeta *meta.Data
	if createOptions.SkipExtendedInputs {
		txMeta, err = util.TxMetaDataFromTxNoFee(tx)
	} else {
		txMeta, err = util.TxMetaDataFromTx(tx)
	}

	if err != nil {
		return nil, errors.NewProcessingError("failed to get tx meta data", err)
	}

	txMeta.Conflicting = createOptions.Conflicting

	txMeta.Locked = createOptions.Locked

	txMeta.Creating = createOptions.Creating

	var attempt []byte

	if createOptions.Creating {
		attempt = make([]byte, attemptTokenLength)
		if _, err = rand.Read(attempt); err != nil {
			return nil, errors.NewProcessingError("failed to generate the create-first attempt token", err)
		}

		txMeta.Attempt = attempt
	}

	// when creating conflicting transactions, we must set the conflictingChildren in all the parents
	// we should do this before we store the transaction, so we are sure the parents have been updated properly
	if txMeta.Conflicting {
		if err = s.updateParentConflictingChildren(tx); err != nil {
			return nil, errors.NewProcessingError("failed to update parent conflicting children", err)
		}
	}

	// One shared completion group for this single-item batch. The dispatcher
	// completes the item exactly once (CAS-guarded), so Create can depart on a
	// timeout / cancel without leaving a dangling send: complete simply writes
	// the result slot and decrements the group whenever the dispatcher gets
	// there, whether or not this caller is still waiting.
	group := completion.NewGroup(1)

	var txHash *chainhash.Hash
	if createOptions.TxID != nil {
		txHash = createOptions.TxID
	} else {
		txHash = tx.TxIDChainHash()
	}

	isCoinbase := txMeta.IsCoinbase

	if createOptions.IsCoinbase != nil {
		isCoinbase = *createOptions.IsCoinbase
	}

	blockIds := make([]uint32, 0)
	blockHeights := make([]uint32, 0)
	subtreeIdxs := make([]int, 0)

	if len(createOptions.MinedBlockInfos) > 0 {
		for _, blockMeta := range createOptions.MinedBlockInfos {
			blockIds = append(blockIds, blockMeta.BlockID)
			blockHeights = append(blockHeights, blockMeta.BlockHeight)
			subtreeIdxs = append(subtreeIdxs, blockMeta.SubtreeIdx)
		}
	}

	item := &BatchStoreItem{
		txHash:       txHash,
		isCoinbase:   isCoinbase,
		tx:           tx,
		blockHeight:  blockHeight,
		lockTime:     tx.LockTime,
		blockIDs:     blockIds,
		blockHeights: blockHeights,
		subtreeIdxs:  subtreeIdxs,
		conflicting:  createOptions.Conflicting,
		proven:       createOptions.CheckpointProven,
		locked:       createOptions.Locked,
		skipExtended: createOptions.SkipExtendedInputs,
		lanes:        newBatchStoreLanes(lanePosition, createOptions.ParentLanePositions, createOptions.SlotMovesOwed),
		creating:     createOptions.Creating,
		createdAfter: createOptions.CreatedAfter,
		attempt:      attempt,
		group:        group,
	}

	// Guard the enqueue: Store.Close closes the store batcher first, so a Create
	// racing shutdown would otherwise panic. Complete the item so the shared wait
	// below returns and the existing item.result read surfaces the error.
	if enqueueErr := safeBatcherPutCtx(s.storeBatcher, ctx, item, "store"); enqueueErr != nil {
		item.complete(enqueueErr)
	}

	// One shared wait for the item instead of a per-item timer + select.
	// s.batcherWait <= 0 means unbounded (ctx-only) — Group.Wait treats a
	// non-positive timeout the same way, mirroring the previous nil timeout
	// channel arm (Store built without New) exactly.
	if waitErr := group.Wait(ctx, s.batcherWait); waitErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			// Matches the previous select: a canceled/expired context surfaces
			// the raw context error, not a wrapped teranode error type.
			return nil, ctxErr
		}

		// The item is still queued and the dispatcher writes it regardless, so the
		// record may yet be committed: the outcome is unknown, not a failure.
		return nil, utxo.MarkCreateOutcomeUnknown(errors.NewServiceUnavailableError("aerospike store batch did not complete within %s", s.batcherWait))
	}

	// group.Wait returned nil: the item has completed, so its result slot is
	// safe to read.
	if item.result != nil {
		// return raw err, should already be wrapped
		return nil, item.result
	}

	prometheusUtxostoreCreate.Inc()

	// The position the record was written with, zero with lane positions off, so the validator can
	// publish it in the transaction's metadata without reading the record back.
	txMeta.LanePosition = lanePosition

	if s.laneShadow() {
		utxo.CountLaneRecord(laneStoreName, lanePosition != lane.None, !isCoinbase, item.parentLanes() != nil)
	}

	return txMeta, nil
}

// batchStoreLanes is a create's lane positions, its own and its parents', and the slot moves it
// records as owed.
type batchStoreLanes struct {
	position uint64
	parents  []uint64
	owed     utxo.OwedSlotMoves
}

// newBatchStoreLanes is the lanes a create carries, nil when it has neither its own position nor
// valid parent positions, which is every create with lane positions off. owed is kept only beside a
// position of its own: a record that holds none has no position for its slots to move to.
func newBatchStoreLanes(position uint64, parents []uint64, owed *[]uint32) *batchStoreLanes {
	parents = validParentLanes(parents)
	if position == lane.None && parents == nil {
		return nil
	}

	b := &batchStoreLanes{position: position, parents: parents}
	if owed != nil && position != lane.None {
		b.owed = validSlotMovesOwed(*owed)
	}

	return b
}

// lanePosition is the item's own lane position, lane.None for none.
func (b *BatchStoreItem) lanePosition() uint64 {
	if b.lanes == nil {
		return lane.None
	}

	return b.lanes.position
}

// parentLanes is the item's parents' lane positions, nil for none.
func (b *BatchStoreItem) parentLanes() []uint64 {
	if b.lanes == nil {
		return nil
	}

	return b.lanes.parents
}

// longParentLanes is the item's parents' lane positions when there are more than one record holds
// (maxParentLanePositions), so they are stored in parts, and nil otherwise.
func (b *BatchStoreItem) longParentLanes() []uint64 {
	if positions := b.parentLanes(); len(positions) > maxParentLanePositions {
		return positions
	}

	return nil
}

// slotMovesOwed is the slot moves the item's create records as owed.
func (b *BatchStoreItem) slotMovesOwed() utxo.OwedSlotMoves {
	if b.lanes == nil {
		return utxo.OwedSlotMoves{}
	}

	return b.lanes.owed
}

// maxSlotMovesOwed is the most owed slot moves a create records as input indexes: the bin limit
// over the largest input index, a 5-byte msgpack integer. A longer list is recorded as owing every
// input. A variable only so a test can lower it.
var maxSlotMovesOwed = parentLanePositionsBinLimit / 5

// validSlotMovesOwed is owed as a create records it: the indexes, or every input when there are
// more than maxSlotMovesOwed.
func validSlotMovesOwed(owed []uint32) utxo.OwedSlotMoves {
	if len(owed) > maxSlotMovesOwed {
		return utxo.OwedSlotMoves{All: true}
	}

	return utxo.OwedSlotMoves{Inputs: owed}
}

// parentLanePositionsBinLimit bounds the parentLanePos bin, in bytes, well under the server's write
// block (8 MiB by default). The transaction body can go to external storage, but this bin stays on
// the master record and grows with the parent count, so without a bound a valid transaction with a
// million distinct parents would fail its create at shadow and stall the block it is in.
const parentLanePositionsBinLimit = 1 << 20

// maxParentLanePositions is the most parent positions one record's bin holds: the bin limit over the
// largest packed position, a 9-byte msgpack integer. A longer list is stored in part records
// (lane_parts.go). A variable only so a test can lower it.
var maxParentLanePositions = parentLanePositionsBinLimit / 9

// validParentLanes is positions when every one is a valid lane position, and nil otherwise, so a
// parent read that found no position leaves the record without a parentLanePos bin rather than
// with a zero in it.
func validParentLanes(positions []uint64) []uint64 {
	if len(positions) == 0 {
		return nil
	}

	for _, position := range positions {
		if !lane.Valid(position) {
			return nil
		}
	}

	return positions
}

// withParentLanes adds to the master record's bins the parentLanePos bin when the item carries its
// parents' positions, and the slotMovesOwed bin when it records owed slot moves. A list stored in
// parts is left to storeExternallyWithLock, which writes the parts and then the marker.
func withParentLanes(bins [][]*aerospike.Bin, item *BatchStoreItem) ([][]*aerospike.Bin, error) {
	if len(bins) == 0 {
		return bins, nil
	}

	if positions := item.parentLanes(); positions != nil && item.longParentLanes() == nil {
		bin, err := parentLanePositionsBin(positions)
		if err != nil {
			return nil, err
		}

		bins[0] = append(bins[0], bin)
	}

	if owed := item.slotMovesOwed(); !owed.None() {
		bins[0] = append(bins[0], slotMovesOwedBin(owed))
	}

	return bins, nil
}

// sendStoreBatch processes a batch of transaction storage requests.
// It handles automatic switching between in-database and external storage
// based on transaction size and configuration.
//
// The process flow:
//  1. For each transaction in the batch:
//     - Create Aerospike key
//     - Check if external storage is needed
//     - Prepare Aerospike bins
//     - Handle pagination if needed
//  2. Execute batch operation
//  3. Process results and handle errors
//  4. Signal completion to callers
//
// Flow diagram for each transaction:
//
//	Check Size ──┬──> Small ──> Store in Aerospike
//	             │
//	             └──> Large ──> Store in External Blob
//	                         ├─> Full Transaction (.tx)
//	                         └─> Partial Transaction (.outputs)
//
// Parameters:
//   - batch: Array of BatchStoreItems to process
func (s *Store) sendStoreBatch(batch []*BatchStoreItem) {
	// resultHandledElsewhere[idx] == true means batch[idx] has already been
	// completed by this iteration of sendStoreBatch (either directly via
	// complete below or via a goroutine that takes ownership of the result), so
	// subsequent error/success loops MUST NOT complete it a second time.
	// Declared up front so the panic guard below can skip already-handled items.
	// (complete is CAS-guarded, so a redundant call is harmless; the skip
	// preserves the invariant that a handed-off item is completed only by the
	// goroutine that owns it.)
	resultHandledElsewhere := make([]bool, len(batch))

	// go-batcher recovers panics raised in this fn; without re-completing the
	// not-yet-handled items, a panic (e.g. a nil tx) would orphan every
	// remaining waiting caller on group.Wait permanently. Items already handed
	// to a goroutine are skipped — that goroutine owns their completion.
	defer func() {
		r := recover()
		if r == nil {
			return
		}

		if prometheusUtxoMapErrors != nil {
			prometheusUtxoMapErrors.WithLabelValues("Batch", "PanicRecovered").Inc()
		}

		s.logger.Errorf("[sendStoreBatch] recovered panic, failing batch items: %v\n%s", r, debug.Stack())

		var err error = errors.NewProcessingError("panic in sendStoreBatch: %v", r)
		for idx, bItem := range batch {
			if !resultHandledElsewhere[idx] {
				bItem.complete(err)
			}
		}
	}()

	start := time.Now()

	stat := gocore.NewStat("sendStoreBatch")

	ctx, _, deferFn := tracing.Tracer("aerospike").Start(s.ctx, "sendStoreBatch",
		tracing.WithParentStat(gocoreStat),
		tracing.WithHistogram(prometheusUtxoCreateBatch),
	)

	defer func() {
		prometheusUtxoCreateBatchSize.Observe(float64(len(batch)))
		deferFn()
	}()

	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)

	batchWritePolicy := util.GetAerospikeBatchWritePolicy(s.settings)
	batchWritePolicy.RecordExistsAction = aerospike.CREATE_ONLY

	batchRecords := make([]aerospike.BatchRecordIfc, len(batch))

	if s.settings.UtxoStore.VerboseDebug {
		s.logger.Debugf("[STORE_BATCH] sending batch of %d txMetas", len(batch))
	}

	var (
		key         *aerospike.Key
		binsToStore [][]*aerospike.Bin
		err         error
	)

	arena := getCreateArena()
	defer putCreateArena(arena)

	for idx, bItem := range batch {
		key, err = aerospike.NewKey(s.namespace, s.setName, bItem.txHash[:])
		if err != nil {
			bItem.complete(err)
			resultHandledElsewhere[idx] = true

			// NOOP for this record
			batchRecords[idx] = aerospike.NewBatchRead(nil, placeholderKey, nil)

			continue
		}

		// We calculate the bin that we want to store, but we may get back lots of bin batches
		// because we have had to split the UTXOs into multiple records

		external := s.settings.UtxoStore.ExternalizeAllTransactions

		// also check whether the tx is too big and needs to be stored externally
		var extendedSize int

		if len(batch[idx].tx.Inputs) == 0 {
			// This is a partial transaction, and we calculate the size of the outputs only
			for _, output := range batch[idx].tx.Outputs {
				if output != nil {
					extendedSize += output.Size()
				}
			}
		} else {
			// tx.Size() omits the extended per-input data; extendedTxSize adds it
			// (matches len(tx.ExtendedBytes()) without serializing).
			extendedSize = extendedTxSize(batch[idx].tx)
		}

		if extendedSize > MaxTxSizeInStoreInBytes {
			external = true
		}

		// A parent list over the limit is written in parts before the master record, which only the
		// route under the creation lock does, so the transaction is external whatever its size.
		longList := bItem.longParentLanes() != nil
		if longList {
			external = true
		}

		binsToStore, err = s.getBinsToStore(bItem.tx, bItem.blockHeight, bItem.blockIDs, bItem.blockHeights, bItem.subtreeIdxs, external, bItem.txHash, bItem.isCoinbase, bItem.conflicting, bItem.locked, bItem.creating, bItem.proven, bItem.skipExtended, bItem.lanePosition(), bItem.createdAfter, arena) // false is to say this is a normal record, not external.
		if err == nil {
			binsToStore, err = withParentLanes(binsToStore, bItem)
		}
		if err != nil {
			bItem.complete(errors.NewProcessingError("could not get bins to store", err))
			resultHandledElsewhere[idx] = true

			// NOOP for this record
			batchRecords[idx] = aerospike.NewBatchRead(nil, placeholderKey, nil)

			continue
		}

		start = stat.NewStat("GetBinsToStore").AddTime(start)

		if len(binsToStore) > 1 || longList {
			// This tx splits into multiple records, or stores its parent list in parts, and is persisted by a goroutine
			// that outlives sendStoreBatch (and the per-batch arena). Rebuild its
			// bins with heap-owned backing (nil arena) so the deferred arena reset
			// cannot corrupt the bytes the goroutine still references.
			binsToStore, err = s.getBinsToStore(bItem.tx, bItem.blockHeight, bItem.blockIDs, bItem.blockHeights, bItem.subtreeIdxs, external, bItem.txHash, bItem.isCoinbase, bItem.conflicting, bItem.locked, bItem.creating, bItem.proven, bItem.skipExtended, bItem.lanePosition(), bItem.createdAfter, nil)
			if err == nil {
				binsToStore, err = withParentLanes(binsToStore, bItem)
			}
			if err != nil {
				bItem.complete(errors.NewProcessingError("could not rebuild bins for external store", err))
				resultHandledElsewhere[idx] = true
				batchRecords[idx] = aerospike.NewBatchRead(nil, placeholderKey, nil)

				continue
			}

			// Make this batch item a NOOP and persist all of these to be written via a queue
			batchRecords[idx] = aerospike.NewBatchRead(nil, placeholderKey, nil)
			// Goroutine takes ownership of bItem's completion; the per-record loop must not touch it.
			resultHandledElsewhere[idx] = true

			if len(batch[idx].tx.Inputs) == 0 {
				// This will also create the aerospike records
				go s.StorePartialTransactionExternally(ctx, batch[idx], binsToStore)
			} else {
				// This will also create the aerospike records
				go s.StoreTransactionExternally(ctx, batch[idx], binsToStore)
			}

			continue
		} else if external {
			if len(batch[idx].tx.Inputs) == 0 {
				nonNilOutputs := utxopersister.UnpadSlice(bItem.tx.Outputs)

				wrapper := utxopersister.UTXOWrapper{
					TxID:     *bItem.txHash,
					Height:   bItem.blockHeight,
					Coinbase: bItem.isCoinbase,
					UTXOs:    make([]*utxopersister.UTXO, 0, len(nonNilOutputs)),
				}

				for i, output := range bItem.tx.Outputs {
					if output == nil {
						continue
					}

					iUint32, err := safeconversion.IntToUint32(i)
					if err != nil {
						s.logger.Errorf("Could not convert i (%d) to uint32", i)
					}

					wrapper.UTXOs = append(wrapper.UTXOs, &utxopersister.UTXO{
						Index:  iUint32,
						Value:  output.Satoshis,
						Script: *output.LockingScript,
					})
				}

				timeStart := time.Now()

				setOptions := []options.FileOption{}

				if err = s.writeExternalFile(
					ctx,
					bItem.txHash,
					fileformat.FileTypeOutputs,
					wrapper.Bytes(),
					setOptions...,
				); err != nil && !errors.Is(err, errors.ErrBlobAlreadyExists) {
					bItem.complete(errors.NewStorageError("error writing outputs to external store [%s]", bItem.txHash.String(), err))
					resultHandledElsewhere[idx] = true
					// NOOP for this record
					batchRecords[idx] = aerospike.NewBatchRead(nil, placeholderKey, nil)

					continue
				}

				prometheusTxMetaAerospikeMapSetExternal.Observe(float64(time.Since(timeStart).Microseconds()) / 1_000_000)
			} else {
				timeStart := time.Now()

				// store the tx data externally, it is not in our aerospike record
				blob, fileType := s.externalTxBlob(bItem)
				if fileType == fileformat.FileTypeOutputs {
					binsToStore[0] = append(binsToStore[0], s.trimmedRecordBin(bItem.tx.Inputs))
				}

				if err = s.writeExternalFile(
					ctx,
					bItem.txHash,
					fileType,
					blob,
					externalFileOverwrite(fileType)...,
				); err != nil && !errors.Is(err, errors.ErrBlobAlreadyExists) {
					bItem.complete(errors.NewStorageError("[sendStoreBatch] error batch writing transaction to external store [%s]", bItem.txHash.String(), err))
					resultHandledElsewhere[idx] = true
					// NOOP for this record
					batchRecords[idx] = aerospike.NewBatchRead(nil, placeholderKey, nil)

					continue
				}

				prometheusTxMetaAerospikeMapSetExternal.Observe(float64(time.Since(timeStart).Microseconds()) / 1_000_000)
			}
		}

		putOps := make([]*aerospike.Operation, len(binsToStore[0]))
		for i, bin := range binsToStore[0] {
			putOps[i] = aerospike.PutOp(bin)
		}

		if bItem.conflicting {
			if dah, ok := s.deleteAtHeightFor(bItem.blockHeight); ok {
				putOps = append(putOps, aerospike.PutOp(aerospike.NewBin(fields.DeleteAtHeight.String(), dah)))
			}
		}

		if bItem.attempt != nil {
			putOps = append(putOps, aerospike.PutOp(aerospike.NewBin(fields.Attempt.String(), bItem.attempt)), s.spendLeaseOp(bItem.attempt))
		}

		batchRecords[idx] = aerospike.NewBatchWrite(batchWritePolicy, key, putOps...)

	}

	batchID := s.batchID.Add(1)

	err = s.batchOperate(batchPolicy, batchRecords)
	if err != nil {
		var aErr *aerospike.AerospikeError

		ok := errors.As(err, &aErr)
		if ok {
			if aErr.ResultCode == types.KEY_EXISTS_ERROR {
				// Send a TxExistsError to each item using ITS OWN txHash. The previous
				// code hard-coded batch[0].txHash for the whole batch, which produced
				// misleading error messages whenever the batcher grouped >1 item.
				for idx, bItem := range batch {
					if resultHandledElsewhere[idx] {
						continue
					}
					bItem.complete(errors.NewTxExistsError("[sendStoreBatch-1] %v already exists in store", bItem.txHash))
				}

				return
			}
		}

		s.logger.Errorf("[STORE_BATCH][batch:%d] error in aerospike map store batch records: %v", batchID, err)

		batchInDoubt := isInDoubt(err)

		for idx, bItem := range batch {
			if resultHandledElsewhere[idx] {
				continue
			}

			// A batch spans nodes, and the error names one of them: a record
			// another node wrote is OK, or KEY_EXISTS from an earlier attempt,
			// while the call failed.
			if batchInDoubt || recordMayExist(batchRecords[idx].BatchRec()) {
				bItem.complete(createMayHaveCommittedError(err))
				continue
			}

			// A StorageError, not the bare client error: a bare error carries no
			// teranode code, so quick validation would not retry it and legacy sync
			// would read it as a verdict on the block.
			bItem.complete(errors.NewStorageError("[STORE_BATCH][batch:%d] aerospike batch write failed", batchID, err))
		}

		// MUST return here. The previous code fell through to the per-record loop
		// after a top-level non-KEY_EXISTS error, where SafeSend(nil) was called for
		// any record whose per-record Err happened to be unset — producing spurious
		// success notifications on top of the real error.
		return
	}

	start = stat.NewStat("BatchOperate").AddTime(start)

	// batchOperate may have no errors, but some of the records may have failed
	for idx, batchRecord := range batchRecords {
		// Items that were already notified directly (key/bins errors) or that handed
		// ownership of their done channel to a goroutine (multi-record external path)
		// must not be touched again here. KEY_NOT_FOUND_ERROR is the expected per-record
		// outcome for the NOOP placeholder reads — when resultHandledElsewhere is true
		// we skip without trying to classify the error.
		if resultHandledElsewhere[idx] {
			continue
		}

		err = batchRecord.BatchRec().Err
		if err != nil {
			if aErr, ok := err.(*aerospike.AerospikeError); ok {
				if aErr.ResultCode == types.KEY_EXISTS_ERROR {
					batch[idx].complete(errors.NewTxExistsError("[sendStoreBatch-2] %v already exists in store", batch[idx].txHash))
					continue
				}

				if aErr.ResultCode == types.RECORD_TOO_BIG {
					binsToStore, err = s.getBinsToStore(batch[idx].tx, batch[idx].blockHeight, batch[idx].blockIDs, batch[idx].blockHeights, batch[idx].subtreeIdxs, true, batch[idx].txHash, batch[idx].isCoinbase, batch[idx].conflicting, batch[idx].locked, batch[idx].creating, batch[idx].proven, batch[idx].skipExtended, batch[idx].lanePosition(), batch[idx].createdAfter, nil) // true is to say this is a big record
					if err == nil {
						binsToStore, err = withParentLanes(binsToStore, batch[idx])
					}
					if err != nil {
						batch[idx].complete(errors.NewProcessingError("could not get bins to store", err))
						continue
					}

					// The goroutine owns the done channel from here on.
					resultHandledElsewhere[idx] = true
					if len(batch[idx].tx.Inputs) == 0 {
						go s.StorePartialTransactionExternally(ctx, batch[idx], binsToStore)
					} else {
						go s.StoreTransactionExternally(ctx, batch[idx], binsToStore)
					}

					continue
				}
			}

			// Fallback: any other per-record error — including const aerospike.Error
			// sentinels that fail the *AerospikeError type assertion (e.g. ErrTimeout)
			// and KEY_NOT_FOUND_ERROR on a real BatchWrite (which is NOT a NOOP) — must
			// be surfaced. Previously the SafeSend was nested inside the type-asserted
			// branch and a non-matching error left the caller hung on <-errCh.
			if writeMayHaveApplied(batchRecord.BatchRec()) {
				batch[idx].complete(createMayHaveCommittedError(err))
				continue
			}

			batch[idx].complete(errors.NewStorageError("[STORE_BATCH][%s:%d] error in aerospike store batch record for tx (will retry): %d", batch[idx].txHash.String(), idx, batchID, err))
			continue
		}

		// No per-record error and not handled elsewhere — the BatchWrite succeeded,
		// so notify success. The previous code gated this on an outputs<=batchSize
		// comparison that was supposed to be an indirect proxy for "not offloaded";
		// the resultHandledElsewhere flag now makes that proxy redundant. If outputs
		// > batchSize the item would already have set resultHandledElsewhere=true and
		// been skipped above, so reaching this point means we owe the caller a result.
		batch[idx].complete(nil)
	}

	stat.NewStat("postBatchOperate").AddTime(start)
}

// splitIntoBatches splits a set of UTXOs into batches of the configured size.
// Each batch includes common metadata bins plus the UTXO-specific data.
//
// This is used to handle transactions with large numbers of outputs
// by splitting them into multiple records to stay within Aerospike size limits.
//
// Parameters:
//   - utxos: Array of UTXO data to split
//   - commonBins: Metadata bins shared across batches
//
// Returns:
//   - Array of bin batches, where each batch contains:
//   - Common metadata (version, locktime, etc)
//   - UTXOs for that batch
//   - Count of non-nil UTXOs in batch
func (s *Store) splitIntoBatches(utxos []interface{}, commonBins []*aerospike.Bin) [][]*aerospike.Bin {
	// Pre-calculate number of batches to avoid reallocation
	numBatches := (len(utxos) + s.utxoBatchSize - 1) / s.utxoBatchSize
	batches := make([][]*aerospike.Bin, 0, numBatches)

	// Pre-allocate the batch slice to avoid reallocation during append
	batchCap := len(commonBins) + 2 // +2 for utxos and totalUtxos bins

	for start := 0; start < len(utxos); start += s.utxoBatchSize {
		end := start + s.utxoBatchSize
		if end > len(utxos) {
			end = len(utxos)
		}

		// Count non-nil UTXOs while creating the batch slice
		totalUtxos := 0
		batchUtxos := utxos[start:end]

		for _, utxo := range batchUtxos {
			if utxo != nil {
				totalUtxos++
			}
		}

		// Pre-allocate the batch with exact capacity needed
		batch := make([]*aerospike.Bin, 0, batchCap)
		batch = append(batch, commonBins...)
		batch = append(batch,
			aerospike.NewBin(fields.Utxos.String(), aerospike.NewListValue(batchUtxos)),
			aerospike.NewBin(fields.RecordUtxos.String(), aerospike.NewIntegerValue(totalUtxos)),
		)
		batches = append(batches, batch)
	}

	return batches
}

// appendOutputInto serializes output in standard format (satoshis(8 LE) +
// VarInt(scriptLen) + script) into an arena-backed slice. Replicates go-bt's
// unexported Output.appendTo. When arena is nil it allocates via make. Zero
// heap allocations on the arena path (output.Size() gives the exact length).
func appendOutputInto(arena *bt.Arena, o *bt.Output) []byte {
	size := o.Size()
	var buf []byte
	if arena != nil {
		buf = arena.Alloc(size)[:0]
	} else {
		buf = make([]byte, 0, size)
	}
	buf = append(buf,
		byte(o.Satoshis), byte(o.Satoshis>>8), byte(o.Satoshis>>16), byte(o.Satoshis>>24),
		byte(o.Satoshis>>32), byte(o.Satoshis>>40), byte(o.Satoshis>>48), byte(o.Satoshis>>56))
	buf = bt.VarInt(uint64(len(*o.LockingScript))).AppendTo(buf)
	return append(buf, *o.LockingScript...)
}

// appendInputExtendedInto serializes input in the store's extended format
// (standard input bytes + PreviousTxSatoshis(8 LE) + VarInt(prevScriptLen) +
// prevScript; nil prevScript => single 0x00) into an arena-backed slice.
// Matches the previous manual layout in GetBinsToStore. When arena is nil it
// allocates via make.
func appendInputExtendedInto(arena *bt.Arena, in *bt.Input) []byte {
	size := in.Size() + 8
	if in.PreviousTxScript == nil {
		size += 1
	} else {
		l := len(*in.PreviousTxScript)
		size += bt.VarInt(uint64(l)).Length() + l
	}

	var buf []byte
	if arena != nil {
		buf = arena.Alloc(size)[:0]
	} else {
		buf = make([]byte, 0, size)
	}

	// standard input layout (previousTxIDHash + outindex + unlocking script + sequence)
	if in.PreviousTxIDChainHash() != nil {
		buf = append(buf, in.PreviousTxIDChainHash()[:]...)
	}
	buf = append(buf,
		byte(in.PreviousTxOutIndex), byte(in.PreviousTxOutIndex>>8),
		byte(in.PreviousTxOutIndex>>16), byte(in.PreviousTxOutIndex>>24))
	if in.UnlockingScript == nil {
		buf = append(buf, 0x00)
	} else {
		buf = bt.VarInt(uint64(len(*in.UnlockingScript))).AppendTo(buf)
		buf = append(buf, *in.UnlockingScript...)
	}
	buf = append(buf,
		byte(in.SequenceNumber), byte(in.SequenceNumber>>8),
		byte(in.SequenceNumber>>16), byte(in.SequenceNumber>>24))

	// extended suffix
	buf = append(buf,
		byte(in.PreviousTxSatoshis), byte(in.PreviousTxSatoshis>>8), byte(in.PreviousTxSatoshis>>16), byte(in.PreviousTxSatoshis>>24),
		byte(in.PreviousTxSatoshis>>32), byte(in.PreviousTxSatoshis>>40), byte(in.PreviousTxSatoshis>>48), byte(in.PreviousTxSatoshis>>56))
	if in.PreviousTxScript == nil {
		buf = append(buf, 0x00)
	} else {
		buf = bt.VarInt(uint64(len(*in.PreviousTxScript))).AppendTo(buf)
		buf = append(buf, *in.PreviousTxScript...)
	}
	return buf
}

// extendedTxSize returns len(tx.ExtendedBytes()) without serializing the tx.
// Mirrors go-bt's extended layout: standard size, plus the 6-byte EF marker,
// plus per-input PreviousTxSatoshis(8) and the previous-script varint+bytes
// (a nil PreviousTxScript serializes as a single 0x00 == VarInt(0)).
//
// bt.Input.Size() counts 32 bytes for the previous txid unconditionally, but
// ExtendedBytes() omits them when previousTxIDHash is nil; the correction below
// keeps this exact for inputs with an unset hash too (production txs always set
// it — via decode or WireTxToGoBtTx — but we don't rely on that).
func extendedTxSize(tx *bt.Tx) int {
	size := tx.Size() + 6
	for _, in := range tx.Inputs {
		if in.PreviousTxIDChainHash() == nil {
			size -= 32
		}
		size += 8
		if in.PreviousTxScript == nil {
			size += 1
		} else {
			l := len(*in.PreviousTxScript)
			size += bt.VarInt(uint64(l)).Length() + l
		}
	}
	return size
}

// GetBinsToStore prepares Aerospike bins for storage, handling transaction data
// and UTXO organization.
//
// The function:
//  1. Calculates fees and UTXO hashes
//  2. Prepares transaction data
//  3. Organizes UTXOs
//  4. Splits into batches if needed
//  5. Handles external storage decisions
//
// Parameters:
//   - tx: Transaction to process
//   - blockHeight: Current block height
//   - blockIDs: Blocks containing this transaction
//   - external: Whether to use external storage
//   - txHash: Transaction ID
//   - isCoinbase: Whether this is a coinbase transaction
//
// Returns:
//   - Array of bin batches
//   - Whether the transaction has UTXOs
//   - Any error that occurred
func (s *Store) GetBinsToStore(tx *bt.Tx, blockHeight uint32, blockIDs, blockHeights []uint32, subtreeIdxs []int, external bool,
	txHash *chainhash.Hash, isCoinbase bool, isConflicting bool, isLocked bool, isCreating bool, lanePosition uint64, arena *bt.Arena) ([][]*aerospike.Bin, error) {
	return s.getBinsToStore(tx, blockHeight, blockIDs, blockHeights, subtreeIdxs, external, txHash, isCoinbase, isConflicting, isLocked, isCreating, false, false, lanePosition, 0, arena)
}

// getBinsToStore is GetBinsToStore for a create, with checkpointProven (utxo.WithCheckpointProven)
// and skipExtended (utxo.WithSkipExtendedInputs) from its options. With skipExtended the inputs
// carry no parent output: the fee is 0 and only the outputs are hashed. createdAt is stamped after
// createdAfter (utxo.WithCreatedAfter).
func (s *Store) getBinsToStore(tx *bt.Tx, blockHeight uint32, blockIDs, blockHeights []uint32, subtreeIdxs []int, external bool,
	txHash *chainhash.Hash, isCoinbase bool, isConflicting bool, isLocked bool, isCreating bool, checkpointProven bool, skipExtended bool, lanePosition uint64,
	createdAfter int64, arena *bt.Arena) ([][]*aerospike.Bin, error) {
	var (
		fee          uint64
		utxoHashes   []*chainhash.Hash
		err          error
		size         int
		extendedSize int
	)

	if len(tx.Outputs) == 0 {
		return nil, errors.NewProcessingError("tx %s has no outputs", txHash)
	}

	if len(tx.Inputs) == 0 {
		fee = 0
		utxoHashes, err = utxo.GetUtxoHashes(tx, txHash)
	} else if skipExtended {
		size = tx.Size()
		extendedSize = extendedTxSize(tx)
		utxoHashes, err = utxo.GetUtxoHashes(tx, txHash)
	} else {
		size = tx.Size()
		extendedSize = extendedTxSize(tx)
		fee, utxoHashes, err = utxo.GetFeesAndUtxoHashes(context.Background(), tx, blockHeight)
	}

	if err != nil {
		if e, ok := err.(*errors.Error); ok {
			prometheusTxMetaAerospikeMapErrors.WithLabelValues("Store", e.Code().Enum().String()).Inc()
		} else if e, ok := err.(*aerospike.AerospikeError); ok {
			prometheusTxMetaAerospikeMapErrors.WithLabelValues("Store", e.ResultCode.String()).Inc()
		} else {
			prometheusTxMetaAerospikeMapErrors.WithLabelValues("Store", "unknown").Inc()
		}
		return nil, errors.NewProcessingError("failed to get fees and utxo hashes for %s", txHash, err)
	}

	// Decided before the inputs are built, so a body-less create never builds them. A transaction
	// that splits into page records becomes external below and leaves this unused.
	skipBody := !external && s.skipsTxBodyAtCreate(tx, blockHeight, blockIDs, blockHeights, isConflicting, isCreating, checkpointProven)

	var inputs []interface{}

	if !external && !skipBody {
		// create a tx interface[] map
		inputs = make([]interface{}, len(tx.Inputs))

		for i, input := range tx.Inputs {
			inputs[i] = appendInputExtendedInto(arena, input)
		}
	}

	outputs := make([]interface{}, len(tx.Outputs))
	utxos := make([]interface{}, len(tx.Outputs))

	for i, output := range tx.Outputs {
		if output != nil {
			outputs[i] = appendOutputInto(arena, output)

			// store only spendable outputs (era-aware, value-agnostic; matches SV Node IsUnspendable)
			if utxo.ShouldStoreOutputAsUTXO(output, blockHeight, s.settings.ChainCfgParams.GenesisActivationHeight) {
				utxos[i] = aerospike.NewBytesValue(utxoHashes[i][:])
			}
		}
	}

	feeInt, err := safeconversion.Uint64ToInt(fee)
	if err != nil {
		return nil, err
	}

	commonBins := []*aerospike.Bin{
		aerospike.NewBin(fields.TxID.String(), aerospike.NewBytesValue(txHash[:])),
		aerospike.NewBin(fields.Version.String(), aerospike.NewIntegerValue(int(tx.Version))),
		aerospike.NewBin(fields.LockTime.String(), aerospike.NewIntegerValue(int(tx.LockTime))),
		aerospike.NewBin(fields.Fee.String(), aerospike.NewIntegerValue(feeInt)),
		aerospike.NewBin(fields.SizeInBytes.String(), aerospike.NewIntegerValue(size)),
		aerospike.NewBin(fields.ExtendedSize.String(), aerospike.NewIntegerValue(extendedSize)),
		aerospike.NewBin(fields.SpentUtxos.String(), aerospike.NewIntegerValue(0)),
		aerospike.NewBin(fields.IsCoinbase.String(), isCoinbase),
	}

	if isCoinbase {
		// TODO - verify this is correct.  You cannot spend outputs that were created in a coinbase transaction
		// until 100 blocks have been mined on top of the block containing the coinbase transaction.
		// Bitcoin has a 100 block coinbase maturity period and the block in which the coinbase transaction is included is block 0.
		// counts as the 1st confirmation, so we need to wait for 99 more blocks to be mined before the coinbase outputs can be spent.
		// So, for instance an output from the coinbase transaction in block 9 can be spent in block 109.
		commonBins = append(commonBins, aerospike.NewBin(fields.SpendingHeight.String(), aerospike.NewIntegerValue(int(blockHeight+uint32(s.settings.ChainCfgParams.CoinbaseMaturity)))))
	}

	// add the conflicting bin to all the records
	commonBins = append(commonBins, aerospike.NewBin(fields.Conflicting.String(), isConflicting))

	// add the locked bin to all the records
	commonBins = append(commonBins, aerospike.NewBin(fields.Locked.String(), isLocked))

	// add the creating bin ONLY when set (bin absence == not creating; the flag is
	// cleared by writing nil, never by writing false). The multi-record/external path
	// forces this on via ensureCreatingBin regardless; this covers the single-record path.
	if isCreating {
		commonBins = append(commonBins, aerospike.NewBin(fields.Creating.String(), true))
	}

	// Split utxos into batches
	batches := s.splitIntoBatches(utxos, commonBins)

	// Record 0 is the master: the mined-state bins below live only here. classifyCreateBatchResults
	// depends on that to decide whether a writer created the transaction, so moving them off
	// batches[0] would silently change what Create reports to its callers.
	batches[0] = append(batches[0], aerospike.NewBin(fields.TotalExtraRecs.String(), aerospike.NewIntegerValue(len(batches)-1)))
	batches[0] = append(batches[0], aerospike.NewBin(fields.BlockIDs.String(), blockIDs))
	batches[0] = append(batches[0], aerospike.NewBin(fields.BlockHeights.String(), blockHeights))
	batches[0] = append(batches[0], aerospike.NewBin(fields.SubtreeIdxs.String(), subtreeIdxs))
	batches[0] = append(batches[0], aerospike.NewBin(fields.TotalUtxos.String(), len(utxos)))

	isUnmined := len(blockIDs) == 0 && len(blockHeights) == 0 && len(subtreeIdxs) == 0

	// Set UnminedSince for unmined transactions (when no blockIDs/blockHeights). A creating
	// record gets it too, even with block IDs: it is the selector the stale-creating sweep
	// queries by, and finalize removes it again for a record that has block IDs.
	if isUnmined || isCreating {
		batches[0] = append(batches[0], aerospike.NewBin(fields.UnminedSince.String(), aerospike.NewIntegerValue(int(blockHeight))))
	}

	if !isUnmined && !isConflicting {
		// A transaction with no spendable outputs (e.g. one that only carries
		// OP_RETURN / data outputs) can never be spent, so it never transitions
		// to "all spent" via the spend path. When it is created already-mined
		// during block validation it also bypasses setMined - the other place
		// that assigns a deleteAtHeight. Without one, the record would never be
		// eligible for pruning and would be retained in the UTXO store forever.
		// Give such a mined transaction the same retention window as a
		// fully-spent transaction so the pruner can expire it; we only want
		// truly spendable outputs retained indefinitely. (Conflicting txs get
		// their deleteAtHeight set separately by the caller.)
		spendableUtxos := 0
		for _, u := range utxos {
			if u != nil {
				spendableUtxos++
			}
		}

		if spendableUtxos == 0 {
			if dah, ok := s.deleteAtHeightFor(blockHeight); ok {
				batches[0] = append(batches[0], aerospike.NewBin(fields.DeleteAtHeight.String(), aerospike.NewIntegerValue(int(dah))))
			}
		}
	}

	// add the created at bin in milliseconds to the first record, after the parents' latest one so a
	// child sorts after its parents on the unmined reload whatever the clock that stamped them
	createdAt := utxo.CreatedAtAfter(time.Now().UnixMilli(), createdAfter)

	batches[0] = append(batches[0], aerospike.NewBin(fields.CreatedAt.String(), aerospike.NewIntegerValue(int(createdAt))))

	// The lane position goes on the master record here. A page record gets it later, in the write
	// that clears its creating bin (clearCreatingFlag, clearStuckRecord), and always the master's,
	// so a page never holds another position. lane.None writes no bin,
	// so a record created without one is identical to what it was before lane positions existed.
	if lanePosition != lane.None {
		batches[0] = append(batches[0], aerospike.NewBin(fields.LanePosition.String(), aerospike.NewIntegerValue(int(lane.ToSigned(lanePosition)))))
	}

	if len(batches) > 1 {
		// if we have more than one batch, we opt to store the transaction externally
		external = true
	}

	if skipExtended && len(tx.Inputs) > 0 && (external || !skipBody) {
		batches[0] = append(batches[0], aerospike.NewBin(binNoParentOutputs, true))
	}

	switch {
	case external:
		batches[0] = append(batches[0], aerospike.NewBin(fields.External.String(), true))
	case skipBody:
		// No inputs bin, and only the outputs a spend can read, at their indexes: this record's
		// outputs bin is the only copy of a parent output's value and script, and a spend above the
		// checkpoint still reads them. bodyNotRetained recognises the shape.
		batches[0] = append(batches[0], aerospike.NewBin(fields.Outputs.String(), keptOutputs(outputs, utxos)))
		batches[0] = append(batches[0], aerospike.NewBin(binBodySkipped, true))
	default:
		batches[0] = append(batches[0], aerospike.NewBin(fields.Inputs.String(), inputs))
		batches[0] = append(batches[0], aerospike.NewBin(fields.Outputs.String(), outputs))
	}

	return batches, nil
}

// StoreTransactionExternally handles storage of large transactions in external blob storage.
// This is used when transactions exceed the Aerospike record size limit.
//
// The process:
//  1. Acquires lock record
//  2. Stores transaction data in blob storage
//  3. Creates all Aerospike records in batch with creating=true
//  4. Clears creating flag for all records
//  5. Releases lock
func (s *Store) StoreTransactionExternally(ctx context.Context, bItem *BatchStoreItem, binsToStore [][]*aerospike.Bin) {
	blob, fileType := s.externalTxBlob(bItem)
	if fileType == fileformat.FileTypeOutputs {
		binsToStore[0] = append(binsToStore[0], s.trimmedRecordBin(bItem.tx.Inputs))
	}

	s.storeExternallyWithLock(
		ctx,
		bItem,
		binsToStore,
		blob,
		fileType,
		externalFileOverwrite(fileType),
		"StoreTransactionExternally",
	)
}

// StorePartialTransactionExternally handles storage of partial transactions
// (typically just outputs) in external storage.
//
// Used for:
//   - Transaction outputs received before inputs
//   - Very large output sets
//   - Special transaction types
func (s *Store) StorePartialTransactionExternally(ctx context.Context, bItem *BatchStoreItem, binsToStore [][]*aerospike.Bin) {
	// Prepare output wrapper for blob storage
	nonNilOutputs := utxopersister.UnpadSlice(bItem.tx.Outputs)
	wrapper := utxopersister.UTXOWrapper{
		TxID:     *bItem.txHash,
		Height:   bItem.blockHeight,
		Coinbase: bItem.isCoinbase,
		UTXOs:    make([]*utxopersister.UTXO, 0, len(nonNilOutputs)),
	}

	for i, output := range bItem.tx.Outputs {
		if output == nil {
			continue
		}

		iUint32, err := safeconversion.IntToUint32(i)
		if err != nil {
			s.logger.Errorf("Could not convert i (%d) to uint32", i)
		}

		wrapper.UTXOs = append(wrapper.UTXOs, &utxopersister.UTXO{
			Index:  iUint32,
			Value:  output.Satoshis,
			Script: *output.LockingScript,
		})
	}

	// Delegate to shared implementation
	s.storeExternallyWithLock(
		ctx,
		bItem,
		binsToStore,
		wrapper.Bytes(),
		fileformat.FileTypeOutputs,
		nil,
		"StorePartialTransactionExternally",
	)
}

// isKeyExists reports whether err is Aerospike's "this key already exists" result, which on
// a CREATE_ONLY write means another attempt got there first.
func isKeyExists(err error) bool {
	var aErr aerospike.Error
	return errors.As(err, &aErr) && aErr.Matches(types.KEY_EXISTS_ERROR)
}

// isFilteredOut reports whether err is Aerospike's "the policy's filter expression did not
// match" result, which on a write means the server declined to apply it.
func isFilteredOut(err error) bool {
	var aErr aerospike.Error
	return errors.As(err, &aErr) && aErr.Matches(types.FILTERED_OUT)
}

// attemptTokenLength is the length in bytes of a create-first attempt token.
const attemptTokenLength = 16

// afterParentLanePartsWritten and afterParentLaneMasterWritten, when set, run after a create that
// stores its parent list in parts has written them, and after it has written the master record. An
// error stops the create there. Nil outside tests.
var afterParentLanePartsWritten, afterParentLaneMasterWritten func() error

// afterChildAdoptionFailure, when set, runs after adoptSurvivingChildren fails and before the create
// returns. It is nil outside tests, which use it to act as a concurrent roll-forward of the master
// that the failed create has already published.
var afterChildAdoptionFailure func()

// adoptSurvivingChildren gives the pagination children that survived an earlier attempt the
// token of the attempt that has just created the master. The records are still creating, and a
// finalize filtered on the token of this attempt would otherwise leave them creating for good.
// Any failure is one the caller must not let the create succeed over: a child that keeps the
// token of the earlier attempt is never cleared by this attempt's finalize and its outputs would
// stay unspendable for good.
func (s *Store) adoptSurvivingChildren(bItem *BatchStoreItem, recordKeys []*aerospike.Key, present []int) error {
	keys := make([]*aerospike.Key, 0, len(present))

	for _, idx := range present {
		if idx != 0 {
			keys = append(keys, recordKeys[idx])
		}
	}

	return s.stampChildren(bItem.txHash, keys, bItem.attempt)
}

// alignChildrenWithMaster gives every pagination child of txHash the token of the master record
// that an earlier attempt left creating. A create that finds that master and writes a child the
// earlier attempt did not write stamps the child with its own fresh token, and the finalize of the
// master's attempt, which is the only one that can run, would never clear that child. A master
// that is absent, final or rolling back is left alone: it has no finalize to run, or its rollback
// removes the children.
func (s *Store) alignChildrenWithMaster(txHash *chainhash.Hash, recordKeys []*aerospike.Key) error {
	if len(recordKeys) < 2 {
		return nil
	}

	state, err := s.readCreatingState(recordKeys[0])
	if err != nil {
		return errors.NewStorageError("failed to read the master record of %s to align its child records", txHash, err)
	}

	if state.absent || !state.creating || state.rollingBack {
		return nil
	}

	keys, err := s.childrenUnderAnotherToken(txHash, recordKeys[1:], state.attempt)
	if err != nil || len(keys) == 0 {
		return err
	}

	return s.stampChildren(txHash, keys, state.attempt)
}

// childrenUnderAnotherToken returns the keys of the pagination children that are creating and do
// not carry the given token. It reads them, so that a create which finds every child in line
// sends no write: the clear of the creating bin stays the only update a create sends.
func (s *Store) childrenUnderAnotherToken(txHash *chainhash.Hash, keys []*aerospike.Key, attempt []byte) ([]*aerospike.Key, error) {
	readPolicy := aerospike.NewBatchReadPolicy()
	bins := []string{fields.Creating.String(), fields.Attempt.String()}
	records := make([]aerospike.BatchRecordIfc, 0, len(keys))

	for _, key := range keys {
		records = append(records, aerospike.NewBatchRead(readPolicy, key, bins))
	}

	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), records); err != nil {
		return nil, errors.NewStorageError("failed to read the attempt token of the child records of %s", txHash, err)
	}

	var other []*aerospike.Key

	for i, record := range records {
		br := record.BatchRec()

		if br.Err != nil && !isKeyNotFound(br.Err) {
			return nil, errors.NewStorageError("failed to read the attempt token of a child record of %s", txHash, br.Err)
		}

		if br.Record == nil {
			continue
		}

		if _, creating := br.Record.Bins[fields.Creating.String()]; !creating {
			continue
		}

		token, _ := br.Record.Bins[fields.Attempt.String()].([]byte)
		if !bytes.Equal(token, attempt) {
			other = append(other, keys[i])
		}
	}

	return other, nil
}

// stampChildren writes the attempt token on the given pagination children, and removes the bin
// when the token is empty. The write is filtered on the creating bin. A child that is no longer
// creating is already final: its write is filtered out and that is not a failure. Any other
// per-record error, or an error of the batch, is a failure.
func (s *Store) stampChildren(txHash *chainhash.Hash, keys []*aerospike.Key, attempt []byte) error {
	var token interface{}
	if len(attempt) > 0 {
		token = attempt
	}

	records := make([]aerospike.BatchRecordIfc, 0, len(keys))

	for _, key := range keys {
		writePolicy := util.GetAerospikeBatchWritePolicy(s.settings)
		writePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
		writePolicy.FilterExpression = aerospike.ExpBinExists(fields.Creating.String())

		records = append(records, aerospike.NewBatchWrite(writePolicy, key, aerospike.PutOp(aerospike.NewBin(fields.Attempt.String(), token))))
	}

	if len(records) == 0 {
		return nil
	}

	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), records); err != nil {
		return errors.NewProcessingError("failed to give the child records of %s the attempt token", txHash, err)
	}

	for _, record := range records {
		if recErr := record.BatchRec().Err; recErr != nil && !isFilteredOut(recErr) {
			return errors.NewProcessingError("failed to give a child record of %s the attempt token", txHash, recErr)
		}
	}

	return nil
}

// classifyCreateBatchResults decides, from one CREATE_ONLY batch's per-record results,
// whether THIS writer created the transaction.
//
// masterCreated is true only when record 0 was written by us. Record 0 is the master:
// GetBinsToStore puts BlockIDs/BlockHeights/SubtreeIdxs — or UnminedSince when there are
// none — only on batches[0]. So if record 0 already existed, another writer owns that
// mined-state metadata and ours was never applied, however many child records we filled in.
//
// Answering "did I create this transaction" with "did I write any record" is what let a
// writer report success over someone else's master. That success is one the caller acts on:
// block validation only collects a transaction for its mined-info repair when the store says
// it already exists, so a false success suppressed the repair and left the master carrying
// the earlier writer's UnminedSince with no BlockIDs — a mined transaction recorded as
// unmined, which then feeds the unmined pruner and the re-add-to-block-assembly path.
//
// It needs no concurrency: a partial batch failure deliberately leaves its records in place
// for the next attempt, so a later sequential create from a different caller finds the master
// present, fills in the missing child, and used to report success.
//
// A record 0 that only read the master has no error either, so that caller clears masterCreated.
//
// alreadyPresent and failed list the record indices in each state, so the caller can log
// them without walking the results again. Split out from storeExternallyWithLock so the
// rule can be tested without an Aerospike client — the surrounding function acquires the
// creation lock through the concrete client before it ever reaches this point.
func classifyCreateBatchResults(batchRecords []aerospike.BatchRecordIfc) (masterCreated bool, alreadyPresent, failed []int) {
	for idx, record := range batchRecords {
		switch err := record.BatchRec().Err; {
		case err == nil:
			if idx == 0 {
				masterCreated = true
			}
		case isKeyExists(err):
			alreadyPresent = append(alreadyPresent, idx)
		default:
			failed = append(failed, idx)
		}
	}

	return masterCreated, alreadyPresent, failed
}

// storeExternallyWithLock is the shared implementation for external transaction storage
// Both StoreTransactionExternally and StorePartialTransactionExternally delegate to this
//
// TWO-PHASE COMMIT PROTOCOL FOR MULTI-RECORD TRANSACTIONS:
//
// Phase 1: Create all records with creating=true flag
//   - Acquires lock to prevent duplicate work
//   - Stores transaction data in blob storage
//   - Creates all Aerospike records with creating=true
//   - Notifies block assembly ONCE (only when records are newly created)
//   - Lock is released
//
// Phase 2: Clear creating flags (children first, then master)
//   - Children records cleared first (indices 1, 2, ..., N-1)
//   - Master record cleared last (index 0)
//   - Master's creating flag absence = atomic completion indicator
//
// ERROR HANDLING PHILOSOPHY:
//
// For a create with no mined block info, the function returns success (nil error) as long
// as Phase 1 completes, even if Phase 2 fails. A create carrying mined block info instead
// returns creatingNotClearedError when Phase 2 fails, and a retryable error when the lock
// is held, because these recovery scenarios do not reliably reach it. For the first case
// returning success is intentional because:
//
// 1. TRANSACTION IS PERSISTED: Phase 1 success means all records exist with complete data
// 2. SPEND PROTECTION: creating=true flags prevent premature UTXO spending (per-record Lua checks)
// 3. AUTO-RECOVERY: System self-heals through multiple paths (see RECOVERY SCENARIOS below)
// 4. ATOMICITY: Returning error would break atomicity (Phase 1 done, but system thinks it failed)
// 5. BLOCK ASSEMBLY: Notification is about existence, not spendability
//
// RECOVERY SCENARIOS:
//   - Retry attempts complete Phase 2 via the "master already exists" recovery path below
//   - Auto-recovery triggers when transaction is re-encountered (processTxMetaUsingStore.go:112-122)
//   - The setMined pre-flight and the pruner sweep roll a creating record forward (re-spend, then finalize); the sweep rolls back
//     a record whose spends cannot be completed (utxo.RollBackCreating: mark rolling back, unspend, end the rollback with a hold)
func (s *Store) storeExternallyWithLock(
	ctx context.Context,
	bItem *BatchStoreItem,
	binsToStore [][]*aerospike.Bin,
	blobData []byte,
	fileType fileformat.FileType,
	fileOptions []options.FileOption,
	funcName string,
) {
	// Acquire semaphore to limit concurrent external storage operations
	if s.externalStoreSem != nil {
		s.externalStoreSem <- struct{}{}
		defer func() { <-s.externalStoreSem }()
	}

	longList := bItem.longParentLanes()

	// Acquire lock FIRST to prevent duplicate work. Its life covers the parts beside the records.
	lockRecords := len(binsToStore) + parentLanePartCount(len(longList))
	// Taken before the acquire, so a write bounded by the lock's life ends no later than the lock does.
	locked := time.Now()

	lockKey, lockToken, err := s.acquireLock(bItem.txHash, lockRecords)
	if err != nil {
		// A held lock means another attempt is writing the records, or an earlier
		// attempt's release failed and the lock waits out its TTL. Either way this
		// call has not cleared the creating flag, so a mined create must not answer
		// ErrTxExists, which the seeder and the coinbase store read as done. See
		// creatingNotClearedError. Every mined caller now fails while the lock is
		// held, which lasts until the lock's TTL runs out when a release failed or
		// a create crashed (30 s plus 2 s per record, at most 300 s). For the seeder,
		// the coinbase store and the reorg restore that replaces carrying on with
		// the creating bin set. Quick validation used to stamp an existing
		// transaction mined instead, which clears the bin; now, if the lock is
		// still held when its repeats run out, its validation of the block fails
		// with this storage error. Its repeats stop after the first pass with no
		// progress, which is well inside the lock's 30 s minimum TTL.
		// A master record with no creating bin means the clear finished (the master
		// is cleared last), so a lock left by a failed release still answers
		// ErrTxExists, as it did before.
		// The lock's ErrTxExists is carried as text, not wrapped: errors.Is walks the
		// chain, so a wrapped one would still read as done.
		if len(bItem.blockIDs) > 0 && errors.Is(err, errors.ErrTxExists) {
			cleared, readErr := s.masterCreatingCleared(bItem.txHash)
			if cleared {
				bItem.complete(err)
				return
			}

			lockedErr := errors.NewStorageError("[%s] tx %s is locked by another create attempt, so its creating flag may not be cleared: %s", funcName, bItem.txHash, err.Error())
			if readErr != nil {
				lockedErr = errors.NewStorageError("[%s] tx %s is locked by another create attempt, and reading its master record failed: %s", funcName, bItem.txHash, err.Error(), readErr)
			}

			bItem.complete(createMayHaveCommittedError(lockedErr))
			return
		}

		bItem.complete(err)
		return
	}

	// Always release the lock when done (success or failure)
	// The creating bin in each record prevents UTXO spending until cleared
	// Failed creations leave partial records for the next attempt to "finish off"
	defer func() {
		if releaseErr := s.releaseLock(lockKey, lockToken); releaseErr != nil {
			s.logger.Warnf("[%s] Failed to release lock: %v", funcName, releaseErr)
		}
	}()

	// Bounds the writes of a list in parts. Another create may take the lock once its life is over.
	lockCtx, cancel := lockBoundContext(ctx, locked, lockRecords)
	defer cancel()

	// Pre-create all record keys to fail fast on key creation errors
	recordKeys, err := s.prepareRecordKeys(bItem.txHash, len(binsToStore))
	if err != nil {
		bItem.complete(err)
		return
	}

	// writeParts is whether this call stores the parent list in parts: it is over the limit and there
	// is no master record, which keeps whatever list it was written with.
	var rollingBack, writeParts bool

	if longList == nil {
		rollingBack = s.masterRollingBack(bItem.txHash)
	} else {
		master, readErr := s.recoveryMasterState(bItem.txHash)
		if readErr != nil {
			// The transaction may be stored, so the caller keeps its spends.
			bItem.complete(createMayHaveCommittedError(errors.NewStorageError("[%s] reading the master record of %s", funcName, bItem.txHash.String(), readErr)))
			return
		}

		rollingBack, writeParts = master.rollingBack, master.absent
	}

	// With a long list and a master record the batch only reads the master. A delete takes no
	// creation lock, and a write here could put back a deleted master without the list's marker.
	readMaster := longList != nil && !writeParts

	if rollingBack {
		bItem.complete(errors.NewTxExistsError("transaction already exists: %s", bItem.txHash))
		return
	}

	// Write to external blob storage (now protected by lock - no duplicate work)
	// NOTE: Pass WithDeleteAt(0) to prevent DAH file creation. The pruner service will manage
	// deletion of external files directly when pruning Aerospike records.
	timeStart := time.Now()
	writeOptions := append([]options.FileOption{options.WithDeleteAt(0)}, fileOptions...)
	if err := s.writeExternalFile(ctx, bItem.txHash, fileType, blobData, writeOptions...); err != nil && !errors.Is(err, errors.ErrBlobAlreadyExists) {
		if writeParts && lockCtx.Err() != nil {
			bItem.complete(lockLapsedCreateError(ctx, funcName, bItem.txHash, err))
			return
		}

		bItem.complete(errors.NewStorageError("[%s] error writing to external store [%s]", funcName, bItem.txHash.String(), err))
		return
	}

	prometheusTxMetaAerospikeMapSetExternal.Observe(float64(time.Since(timeStart).Microseconds()) / 1_000_000)

	// The parts go before the master, so a master that holds the marker has every part it names. A
	// stop here leaves parts with no master, which the next create of the transaction replaces.
	// Neither is sent after the lock's life.
	if writeParts {
		if err := s.writeParentLaneParts(lockCtx, bItem.txHash, 0, longList); err != nil {
			if lockCtx.Err() != nil || errors.IsContextError(err) {
				bItem.complete(lockLapsedCreateError(ctx, funcName, bItem.txHash, err))
				return
			}

			bItem.complete(errors.NewStorageError("[%s] writing the parent lane positions of %s", funcName, bItem.txHash.String(), err))
			return
		}

		if afterParentLanePartsWritten != nil {
			if err := afterParentLanePartsWritten(); err != nil {
				bItem.complete(err)
				return
			}
		}

		binsToStore[0] = append(binsToStore[0], parentLaneMarkerBin(len(longList), 0))
	}

	// Create Aerospike records
	batchRecords := make([]aerospike.BatchRecordIfc, len(binsToStore))
	batchWritePolicy := util.GetAerospikeBatchWritePolicy(s.settings)
	batchWritePolicy.RecordExistsAction = aerospike.CREATE_ONLY

	for idx, bins := range binsToStore {
		key := recordKeys[idx]

		if idx == 0 && readMaster {
			batchRecords[idx] = aerospike.NewBatchReadHeader(nil, key)
			continue
		}

		binsWithCreating := s.ensureCreatingBin(bins, true)

		putOps := make([]*aerospike.Operation, len(binsWithCreating))
		for i, bin := range binsWithCreating {
			putOps[i] = aerospike.PutOp(bin)
		}

		if idx == 0 && bItem.conflicting {
			if dah, ok := s.deleteAtHeightFor(bItem.blockHeight); ok {
				putOps = append(putOps, aerospike.PutOp(aerospike.NewBin(fields.DeleteAtHeight.String(), dah)))
			}
		}

		if bItem.attempt != nil {
			putOps = append(putOps, aerospike.PutOp(aerospike.NewBin(fields.Attempt.String(), bItem.attempt)))

			if idx == 0 {
				putOps = append(putOps, s.spendLeaseOp(bItem.attempt))
			}
		}

		batchRecords[idx] = aerospike.NewBatchWrite(batchWritePolicy, key, putOps...)
	}

	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)

	if writeParts {
		_, err = s.batchOperateWithin(lockCtx, batchPolicy, batchRecords)
	} else {
		err = s.batchOperate(batchPolicy, batchRecords)
	}

	if readMaster && isKeyNotFound(batchRecords[0].BatchRec().Err) {
		// The transaction was stored until just now, and may have been finished and pruned, so the
		// caller keeps its spends. A repeat finds no master and writes the whole transaction.
		bItem.complete(createMayHaveCommittedError(errors.NewStorageError("[%s] the record of tx %s was deleted while it was being completed", funcName, bItem.txHash)))
		return
	}

	// A batch of one record answers with that record's own error. For a one-page transaction that is
	// external for its parent list, a master another create wrote since the read above is the recovery
	// path below, not a failed batch.
	if err != nil && !(writeParts && len(batchRecords) == 1 && isKeyExists(batchRecords[0].BatchRec().Err)) {
		if writeParts && (lockCtx.Err() != nil || errors.IsContextError(err)) {
			bItem.complete(lockLapsedCreateError(ctx, funcName, bItem.txHash, err))
			return
		}

		failErr := errors.NewStorageError("[%s] BatchOperate failed for tx %s", funcName, bItem.txHash, err)
		if readMaster || isInDoubt(err) || recordMayExist(batchRecords[0].BatchRec()) {
			bItem.complete(createMayHaveCommittedError(failErr))
			return
		}

		bItem.complete(failErr)
		return
	}

	// Check results - KEY_EXISTS_ERROR means recovery (completing previous attempt)
	masterCreated, alreadyPresent, failed := classifyCreateBatchResults(batchRecords)

	// The read that found the master wrote nothing.
	if readMaster && masterCreated {
		masterCreated, alreadyPresent = false, append([]int{0}, alreadyPresent...)
	}

	if masterCreated && writeParts && afterParentLaneMasterWritten != nil {
		if err := afterParentLaneMasterWritten(); err != nil {
			bItem.complete(createMayHaveCommittedError(err))
			return
		}
	}

	for _, idx := range alreadyPresent {
		s.logger.Debugf("[%s] Record %d already exists for tx %s (completing previous attempt)", funcName, idx, bItem.txHash)
	}

	if masterCreated && bItem.attempt != nil && len(alreadyPresent) > 0 {
		if adoptErr := s.adoptSurvivingChildren(bItem, recordKeys, alreadyPresent); adoptErr != nil {
			s.logger.Errorf("[%s] %v", funcName, adoptErr)

			if afterChildAdoptionFailure != nil {
				afterChildAdoptionFailure()
			}

			bItem.complete(utxo.MarkRollBackAttempt(errors.NewProcessingError("[%s] the surviving child records of %s could not be adopted; the master record is left creating for the caller to roll back", funcName, bItem.txHash, adoptErr), bItem.attempt))

			return
		}
	}

	if len(failed) > 0 {
		for _, idx := range failed {
			s.logger.Errorf("[%s] Failed to create record %d for tx %s: %v", funcName, idx, bItem.txHash, batchRecords[idx].BatchRec().Err)
		}

		// Do NOT clean up partial records - leave them for the next attempt to complete
		// The creating bin in each record prevents UTXO spending until all records exist
		// The defer will release the lock, allowing another process to finish the creation
		failErr := errors.NewStorageError("failed to create all records for tx %s - partial records remain for next attempt to complete", bItem.txHash)
		if readMaster || recordMayExist(batchRecords[0].BatchRec()) || (writeParts && lockCtx.Err() != nil) {
			// The master record makes the transaction exist, creating, so its spends must stay for
			// the next attempt to complete it. Once the lock's life is over, another create may
			// have written it.
			bItem.complete(createMayHaveCommittedError(failErr))
			return
		}

		bItem.complete(failErr)
		return
	}

	// If we did not create the master record, this transaction was created by someone else -
	// their mined-state metadata stands, and ours must be reconciled by the caller.
	if !masterCreated {
		// RECOVERY PATH: the master record already exists from a previous attempt
		//
		// We don't notify block assembly (transaction already processed) but we still attempt
		// Phase 2 cleanup to handle the case where a previous attempt completed Phase 1 but
		// failed during Phase 2 (creating flag cleanup).
		//
		// This is a key part of the self-healing architecture:
		// - First attempt: Creates records → Tries to clear flags → Fails → Returns success → Validator notifies BlockAssembly
		// - Retry attempt: Finds all records exist → Returns ErrTxExists → Skips BlockAssembly → Completes flag cleanup
		//
		// Without this cleanup attempt, creating flags would remain set indefinitely, requiring
		// manual intervention. This ensures eventual consistency through automatic recovery.
		// Create-first: leave the creating flag of a tentative record set whoever the duplicate
		// is. This request's own option says nothing about another attempt's tentative record,
		// so only FinalizeTransaction and the roll-forward healers clear it, once the inputs are
		// spent. A tentative record is one that carries an attempt token. A creating record with
		// no token was written by a create that did not defer the spend of its inputs, a coinbase
		// or a seeded transaction for example, and its clear failed: it is cleared here whatever
		// the setting says, because no healer of create-first reaches it.
		//
		// A child this call wrote, or one an attempt before the master's left, carries a token the
		// master does not. It is given the master's token here, so that the finalize of the master's
		// attempt clears it. A failure is logged and the next create of the txid repeats the step.
		if alignErr := s.alignChildrenWithMaster(bItem.txHash, recordKeys); alignErr != nil {
			s.logger.Warnf("[%s] Transaction %s exists but its child records could not be given the token of its master: %v", funcName, bItem.txHash, alignErr)
		}

		// This call did not write the master, so the pages it clears take the position the master
		// holds, from the same read as its token.
		master, readErr := s.recoveryMasterState(bItem.txHash)
		if len(master.attempt) == 0 {
			var clearErr error

			if readErr != nil && s.laneShadow() && len(binsToStore) > 1 {
				// A page cleared without a position gets none later, so nothing is cleared.
				clearErr = errors.NewStorageError("[%s] the lane position of the master of %s could not be read", funcName, bItem.txHash, readErr)
			} else {
				clearErr = unlessAlreadyFinal(s.clearCreatingFlag(context.Background(), bItem.txHash, len(binsToStore), master.lanePosition, master.attempt, nil))
			}

			if clearErr != nil {
				// A mined create's caller may read ErrTxExists as done: the seeder and
				// block assembly's coinbase store do. See creatingNotClearedError.
				if len(bItem.blockIDs) > 0 {
					bItem.complete(creatingNotClearedError(funcName, bItem.txHash, clearErr))
					return
				}

				s.logger.Warnf("[%s] Transaction %s exists but creating flag cleanup failed: %v", funcName, bItem.txHash, clearErr)
			}
		}
		bItem.complete(errors.NewTxExistsError("transaction already exists: %s", bItem.txHash))
		return
	}

	// Create-first: skip phase-2 flag clearing. A WithCreating(true) tx must keep the
	// creating flag until the validator finalizes it (after spending the inputs);
	// otherwise the multi-record path would make its outputs spendable before the
	// spend step, exactly the ordering create-first exists to prevent.
	if bItem.creating {
		bItem.complete(nil)
		return
	}

	clearErr := unlessAlreadyFinal(s.clearCreatingFlag(context.Background(), bItem.txHash, len(binsToStore), bItem.lanePosition(), bItem.attempt, nil))
	if clearErr != nil && len(bItem.blockIDs) > 0 {
		// A create that carries mined block info is not reliably reached by the
		// recovery paths listed below. See creatingNotClearedError.
		bItem.complete(creatingNotClearedError(funcName, bItem.txHash, clearErr))
		return
	}

	if clearErr != nil {
		// PARTIAL SUCCESS: Transaction records created successfully, but creating flag cleanup failed
		//
		// This applies only to a create with no mined block info; a mined create returned
		// creatingNotClearedError above, because the recovery paths below do not reliably reach it.
		//
		// WHY WE RETURN SUCCESS DESPITE INCOMPLETE PHASE 2:
		//
		// 1. TRANSACTION IS PERSISTED: All records exist in Aerospike with complete data.
		//    Returning error would falsely indicate the transaction doesn't exist.
		//
		// 2. SPENDING IS SAFELY PROTECTED: Each UTXO spend operation checks the creating flag
		//    per-record via Lua script (teranode.lua:288). UTXOs remain unspendable until flags
		//    are cleared, preventing premature spending.
		//
		// 3. AUTO-RECOVERY IS SELF-HEALING: The system automatically recovers via multiple paths:
		//    a) When transaction is re-encountered (propagation/subtree), subtreevalidation checks
		//       the Creating flag (processTxMetaUsingStore.go:112-122) and triggers re-processing
		//    b) When setMined is called, its pre-flight rolls a creating record forward (re-spend,
		//       then finalize), and the pruner sweep does the same, or rolls back a record whose
		//       spends cannot be completed; both run regardless of UseCreateFirstOrder
		//    c) Retry attempts from other sources will complete Phase 2 via "All exist" path (line 890)
		//
		// 4. RETURNING ERROR CREATES WORSE PROBLEMS:
		//    - Caller would assume transaction failed and retry creation
		//    - Retry would hit KEY_EXISTS_ERROR, creating confusion
		//    - Block assembly wouldn't be notified of the transaction's existence
		//    - Loss of atomicity: Phase 1 complete but system thinks it failed
		//
		// 5. BLOCK ASSEMBLY NOTIFICATION IS CORRECT: Block assembly needs to track transaction
		//    existence for fee calculation and block template building. The creating flag doesn't
		//    affect this - it only affects individual UTXO spendability.
		//
		// RECOVERY GUARANTEES:
		// - Next transaction encounter triggers auto-recovery and cleanup
		// - Manual retry completes Phase 2 via "All exist" path
		// - The setMined pre-flight and the pruner sweep roll the record forward and finalize it
		// - No manual intervention required
		s.logger.Errorf("[%s] Transaction %s created but creating flag not cleared: %v", funcName, bItem.txHash, clearErr)
		s.logger.Errorf("[%s] Records remain with creating=true, preventing UTXO spending until auto-recovery completes", funcName)
	}

	bItem.complete(nil)
}

// calculateLockKey generates the key for a lock record using the special LockRecordIndex
func calculateLockKey(txHash *chainhash.Hash) []byte {
	return uaerospike.CalculateKeySourceInternal(txHash, LockRecordIndex)
}

// calculateLockTTL dynamically calculates the lock TTL based on the number of records
func calculateLockTTL(numRecords int) uint32 {
	ttl := LockRecordBaseTTL + (LockRecordPerRecordTTL * uint32(numRecords))
	if ttl > LockRecordMaxTTL {
		return LockRecordMaxTTL
	}
	return ttl
}

// acquireLock creates and acquires the lock record for transaction creation
// Returns the lock key and the token identifying this acquisition on success, or error
// if lock acquisition fails
func (s *Store) acquireLock(txHash *chainhash.Hash, numRecords int) (*aerospike.Key, string, error) {
	lockKey, err := aerospike.NewKey(s.namespace, s.setName, calculateLockKey(txHash))
	if err != nil {
		return nil, "", errors.NewProcessingError("failed to create lock key", err)
	}

	lockTTL := calculateLockTTL(numRecords)

	lockPolicy := util.GetAerospikeWritePolicy(s.settings, 0, util.WithExpiration(lockTTL))
	lockPolicy.RecordExistsAction = aerospike.CREATE_ONLY

	hostname, _ := os.Hostname()

	// token uniquely identifies this acquisition, so that releaseLock can prove it is
	// deleting the lock it was handed rather than a different writer's lock created
	// after this one's TTL expired. rand.Text is at least 128 bits and cannot fail.
	token := rand.Text()

	lockBins := []*aerospike.Bin{
		aerospike.NewBin("created_at", time.Now().Unix()),
		aerospike.NewBin("lock_type", "tx_creation"),
		aerospike.NewBin("process_id", os.Getpid()),
		aerospike.NewBin("hostname", hostname),
		aerospike.NewBin("expected_recs", numRecords),
		aerospike.NewBin("lock_token", token),
	}

	if s.lockPutFn != nil {
		err = s.lockPutFn(lockPolicy, lockKey, lockBins...)
	} else {
		err = s.client.PutBins(lockPolicy, lockKey, lockBins...)
	}

	if err != nil {
		if isKeyExists(err) {
			return nil, "", errors.NewTxExistsError("transaction creation in progress or already exists: %s", txHash)
		}
		if isInDoubt(err) {
			// The lock may have been written before the timeout. The token fence
			// removes only this attempt's lock, so a retry can usually create the
			// records. A write the server applies after this delete leaves the lock
			// until its TTL, as a failed release does.
			if releaseErr := s.releaseLock(lockKey, token); releaseErr != nil {
				s.logger.Warnf("[acquireLock] Failed to release uncertain lock: %v", releaseErr)
			}
		}

		// Any other failure is this node's store not answering (a permit wait, a
		// timeout, an overloaded server), never a judgement on the transaction. A
		// StorageError is retried by quick validation and keeps a legacy block parked.
		return nil, "", errors.NewStorageError("failed to acquire lock", err)
	}

	return lockKey, token, nil
}

// releaseLock deletes the lock record, but only if it still carries the token this
// caller was given when it acquired the lock.
//
// What this fences against: a writer that stalls past the lock's TTL loses the lock
// silently - Aerospike expires the record regardless of whether the stalled writer is
// still "holding" it in its own head. A second writer can then CREATE_ONLY a fresh lock
// record for the same key. Without the token check, the first writer's deferred release
// would delete that second writer's live lock by key alone, letting a third writer in
// while the second still believes it holds the lock. The FilterExpression makes the
// delete conditional on lock_token still matching what THIS acquisition wrote, so a
// stale release becomes a no-op (FILTERED_OUT) instead of evicting someone else's lock.
//
// Why a token and not the record's generation: the acquire is always a CREATE_ONLY first
// write, so its generation is always 1 - and a lock re-created after expiry is also 1.
// Generation cannot tell "my live lock" from "someone else's, created after mine expired",
// which is exactly the case being fenced.
//
// What this does NOT fence against: the token check only protects the lock record
// itself from cross-writer deletion. It does nothing to stop two writers from both
// believing they hold the lock and racing to create the same transaction's records at
// the same time - that race is bounded separately, by the per-record CREATE_ONLY writes
// (which Aerospike settles server-side, so only one writer's put can win each record)
// and by the master-record rule in this package.
func (s *Store) releaseLock(lockKey *aerospike.Key, token string) error {
	policy := util.GetAerospikeWritePolicy(s.settings, 0)
	policy.FilterExpression = aerospike.ExpEq(aerospike.ExpStringBin("lock_token"), aerospike.ExpStringVal(token))

	var (
		existed bool
		err     aerospike.Error
	)

	if s.lockDeleteFn != nil {
		existed, err = s.lockDeleteFn(policy, lockKey)
	} else {
		existed, err = s.client.Delete(policy, lockKey)
	}

	if err != nil {
		if isFilteredOut(err) {
			s.logger.Debugf("[releaseLock] Lock record for key %v is now held by a different token; not ours to delete", lockKey)
			return nil
		}

		return err
	}

	// A missing lock record is not an error on the delete path - the client maps the
	// server's KEY_NOT_FOUND to existed=false with a nil error, so there is no separate
	// not-found branch to take here - but it is worth distinguishing in the logs from a
	// delete that actually removed our lock.
	if !existed {
		s.logger.Debugf("[releaseLock] Lock record for key %v already gone (expired or already released)", lockKey)
	}

	return nil
}

// prepareRecordKeys pre-creates all record keys for transaction storage.
// This is done BEFORE writing anything to the database to fail fast if key creation fails.
func (s *Store) prepareRecordKeys(txHash *chainhash.Hash, numRecords int) ([]*aerospike.Key, error) {
	recordKeys := make([]*aerospike.Key, numRecords)
	for idx := range numRecords {
		keySource := uaerospike.CalculateKeySourceInternal(txHash, uint32(idx))
		key, err := aerospike.NewKey(s.namespace, s.setName, keySource)
		if err != nil {
			return nil, errors.NewProcessingError("failed to create record key %d", idx, err)
		}
		recordKeys[idx] = key
	}

	return recordKeys, nil
}

// masterCreatingCleared reports whether the master record of a paginated transaction
// exists without the creating bin. clearCreatingFlag clears the master last, so a
// master with no creating bin means every record was cleared. A missing master, a
// master that still has the bin, and a failed read all return false; only a failed
// read returns an error.
func (s *Store) masterCreatingCleared(txHash *chainhash.Hash) (bool, error) {
	key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySourceInternal(txHash, 0))
	if err != nil {
		return false, err
	}

	record, getErr := s.client.Get(util.GetAerospikeReadPolicy(s.settings), key, fields.Creating.String())
	if getErr != nil {
		if getErr.Matches(types.KEY_NOT_FOUND_ERROR) {
			return false, nil
		}

		return false, getErr
	}

	_, creating := record.Bins[fields.Creating.String()]

	return !creating, nil
}

// ensureCreatingBin ensures the creating bin is set to the specified value
// The creating bin is used for multi-record 2-phase commit to prevent UTXO spending during creation
func (s *Store) ensureCreatingBin(bins []*aerospike.Bin, creating bool) []*aerospike.Bin {
	for i, bin := range bins {
		if bin.Name == fields.Creating.String() {
			newBins := make([]*aerospike.Bin, len(bins))
			copy(newBins, bins)
			newBins[i] = aerospike.NewBin(fields.Creating.String(), creating)
			return newBins
		}
	}

	newBins := make([]*aerospike.Bin, len(bins)+1)
	copy(newBins, bins)
	newBins[len(bins)] = aerospike.NewBin(fields.Creating.String(), creating)
	return newBins
}

// clearCreatingFlag removes the creating flag from all records for a transaction
// This is called after all records have been successfully created to allow UTXO spending
// Uses expression filtering to only clear the bin on records that have it set, carry the token
// of the attempt and are not rolling back.
//
// The master is read first: a rolling-back master, or one that another attempt owns, returns
// ErrTxNotFound without touching the children, so a refused finalize leaves them as they were.
// The child writes carry the token filter, so a finalize left over from an earlier attempt cannot
// clear the creating bin of a later attempt's children even when it passes that read. The master
// write then carries the same filter, and a filtered-out master write is read back
// (finalizeFilteredOutResult).
//
// The children are cleared before the master, and the spend gate of an output is the creating bin
// of the record that holds it, so a cleared child has spendable outputs while its master is still
// creating. For the record of a create-first attempt, the one kind a rollback can claim, the
// master therefore gets the finalizing bin before the first child is cleared (markFinalizing).
// That write is refused once a rollback has begun, and a rollback is refused once it has landed,
// so no rollback can delete a page that a child phase cleared, whatever happens to the rest of the
// call: a child write that fails, a master write that is refused or whose answer is lost, or a
// caller that runs out of time. The record stays creating and finalizing, every recovery path
// still selects it by its creating bin, and a repeat of the finalize completes it. The master
// write removes the finalizing bin with the creating bin. A record with no attempt token was not
// written by a create-first attempt, no rollback claims it, and it gets no mark.
//
// The mark takes the rollback away, so it must not be written for a finalize that cannot end. The
// children are read first (refuseChildrenOutOfReach): one that is absent, or is creating under the
// token of another attempt, fails the call before the mark and before any child is cleared, and
// the attempt can still be rolled back. Once the mark is on the master no other attempt can write
// the txid, because that takes a rollback of this one, so a child that was in reach stays in reach
// and the clear can only fail for a reason that a repeat gets past.
//
// No write of the child or the master phase starts after the deadline of ctx (batchOperateWithin),
// and the master write is the one that must not be late: it clears the creating bin and stamps the
// lease, so a master that lands after its caller returned leaves a final record that no caller owns
// and no recovery path selects. A child write that did not start leaves its bin set, which the
// roll-forward and the sweep select, and a repeat of the finalize clears it. A ctx with no deadline
// is the unbounded write the create path uses.
//
// A child write that is filtered out is read back (childFilteredOutResult). The child counts as
// cleared only when it is no longer creating. One that is still creating, under another attempt's
// token or this one, fails the call before the master is written, so the master stays creating
// while any child is.
//
// A pageLanePosition other than lane.None is written onto each page record in the same write, so
// a page holds the master's position before it can be spent. A create that wrote the master passes
// its own position; the recovery of a duplicate create and a finalize read it from the master.
func (s *Store) clearCreatingFlag(ctx context.Context, txHash *chainhash.Hash, numRecords int, pageLanePosition uint64, attempt, lease []byte) error {
	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)

	// Expression filter: only update records where creating bin exists, the token matches and the record is not rolling back
	filterExp := finalizeFilter(attempt)

	if err := s.refuseForeignMaster(txHash, attempt); err != nil {
		return err
	}

	// Separate master record (index 0) from children (indices 1+)
	// Children will be cleared first, then master last
	// This makes master's creating flag an atomic completion indicator
	var masterWrite aerospike.BatchRecordIfc
	childWrites := make([]aerospike.BatchRecordIfc, 0, numRecords-1)
	childKeys := make([]*aerospike.Key, 0, numRecords-1)

	for i := range numRecords {
		keySource := uaerospike.CalculateKeySourceInternal(txHash, uint32(i))
		key, err := aerospike.NewKey(s.namespace, s.setName, keySource)
		if err != nil {
			return err
		}

		writePolicy := util.GetAerospikeBatchWritePolicy(s.settings)
		writePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
		writePolicy.FilterExpression = filterExp // Only update if creating bin exists

		// Delete the creating bin entirely by setting to nil
		// This saves storage space and makes absence of bin = not creating
		ops := []*aerospike.Operation{aerospike.PutOp(aerospike.NewBin(fields.Creating.String(), nil))}
		if i == 0 {
			ops = append(finalizeMasterOps(attempt, lease), aerospike.PutOp(aerospike.NewBin(fields.Finalizing.String(), nil)))
		}

		if i > 0 && pageLanePosition != lane.None {
			ops = append(ops, aerospike.PutOp(aerospike.NewBin(fields.LanePosition.String(), aerospike.NewIntegerValue(int(lane.ToSigned(pageLanePosition))))))
		}

		writeOp := aerospike.NewBatchWrite(writePolicy, key, ops...)

		if i == 0 {
			masterWrite = writeOp
		} else {
			childWrites = append(childWrites, writeOp)
			childKeys = append(childKeys, key)
		}
	}

	// Phase 0: a create-first attempt with children is marked finalizing before any child is
	// cleared, so that no rollback can claim it from here on. The mark closes the way back, so it
	// is written only when the way forward is open: every child is one this finalize can clear.
	if len(childWrites) > 0 && len(attempt) > 0 {
		if err := s.refuseChildrenOutOfReach(ctx, txHash, childKeys, attempt); err != nil {
			return err
		}

		done, err := s.markFinalizing(ctx, txHash, attempt, lease)
		if err != nil {
			return err
		}

		if done {
			return nil
		}
	}

	// Phase 1: Clear child records first (indices 1, 2, ..., N-1)
	if len(childWrites) > 0 {
		_, err := s.batchOperateWithin(ctx, batchPolicy, childWrites)
		if err != nil {
			return errors.NewProcessingError("failed to unlock child records", err)
		}

		// Check results. FILTERED_OUT means the child was not cleared by this write: it is
		// success only when the child is no longer creating, which is read back.
		failedCount := 0
		for idx, record := range childWrites {
			if record.BatchRec().Err != nil {
				aErr, ok := record.BatchRec().Err.(*aerospike.AerospikeError)
				if ok && aErr.ResultCode == types.FILTERED_OUT {
					if filteredErr := s.childFilteredOutResult(txHash, idx+1, attempt); filteredErr != nil {
						failedCount++

						s.logger.Errorf("[clearCreatingFlag] child record %d of tx %s was not cleared: %v", idx+1, txHash, filteredErr)
					}

					continue
				}
				failedCount++
				s.logger.Errorf("[clearCreatingFlag] Failed to clear creating flag for child record %d for tx %s: %v", idx+1, txHash, record.BatchRec().Err)
			}
		}

		if failedCount > 0 {
			return errors.NewProcessingError("failed to unlock %d of %d child records for tx %s", failedCount, len(childWrites), txHash)
		}
	}

	// Phase 2: Clear master record last (index 0)
	// Only executed if children succeeded - master's creating flag becomes atomic completion indicator
	if masterWrite != nil {
		return s.clearMasterCreatingFlag(ctx, batchPolicy, txHash, masterWrite, attempt, lease)
	}

	return nil
}

// clearMasterCreatingFlag sends the master write of clearCreatingFlag and turns its answer into the
// error of the call.
func (s *Store) clearMasterCreatingFlag(ctx context.Context, batchPolicy *aerospike.BatchPolicy, txHash *chainhash.Hash, masterWrite aerospike.BatchRecordIfc, attempt, lease []byte) error {
	_, err := s.batchOperateWithin(ctx, batchPolicy, []aerospike.BatchRecordIfc{masterWrite})
	if err != nil {
		return errors.NewProcessingError("failed to unlock master record", err)
	}

	if masterWrite.BatchRec().Err != nil {
		aErr, ok := masterWrite.BatchRec().Err.(*aerospike.AerospikeError)
		// FILTERED_OUT is success when the bin didn't exist, nothing to clear; a rolling
		// back master is refused
		if ok && aErr.ResultCode == types.FILTERED_OUT {
			return s.finalizeFilteredOutResult(txHash, attempt, lease)
		}

		s.logger.Errorf("[clearCreatingFlag] Failed to clear creating flag for master record for tx %s: %v", txHash, masterWrite.BatchRec().Err)

		return errors.NewProcessingError("failed to unlock master record for tx %s", txHash)
	}

	return nil
}

// unlessAlreadyFinal turns the already-final answer of clearCreatingFlag into nil. The creating bin
// is clear, because another caller finalized the record, and a create has no hand-off to own.
func unlessAlreadyFinal(err error) error {
	if utxo.IsAlreadyFinal(err) {
		return nil
	}

	return err
}

// creatingNotClearedError is the error a create carrying mined block info
// returns when its records are written but clearCreatingFlag failed. Such a
// create comes from quick validation, the seeder, seedimport, or block
// assembly's coinbase store and reorg restore, and the recovery paths a
// validator create relies on do not reliably reach it: the transaction is not
// seen again in a subtree, and only quick validation runs setMined for a
// transaction it created already mined. Returning success would leave the
// records with the creating bin, and the seeder and the coinbase store would
// carry on with every output on them refused with CREATING.
//
// The error is a storage error, which IsRetryableError accepts. Quick
// validation repeats the create, and the repeat finds the master record and
// retries the clear; the other callers fail their operation instead of carrying
// on. It is also marked outcome-unknown, because the records are stored:
// utxo.SequentialSpendAndCreate must keep the spends rather than unspend the
// inputs of a stored transaction.
func creatingNotClearedError(funcName string, txHash *chainhash.Hash, clearErr error) error {
	return createMayHaveCommittedError(errors.NewStorageError("[%s] tx %s is stored but its creating flag was not cleared", funcName, txHash, clearErr))
}

// lockLapsedCreateError is the error of a create whose parts or records failed to write once the
// creation lock's life, which bounds them, was over. Another create may have stored the transaction
// by then, so it is marked outcome-unknown. While ctx has not ended, a context error in cause is
// the lock's and not the caller's. The retry predicate refuses one, in the message text too, so
// cause is then left out.
func lockLapsedCreateError(ctx context.Context, funcName string, txHash *chainhash.Hash, cause error) error {
	const message = "[%s] the create of tx %s was stopped before its records were written"

	switch {
	case ctx.Err() != nil:
		return createMayHaveCommittedError(errors.NewStorageError(message, funcName, txHash, cause))
	case errors.IsContextError(cause):
		return createMayHaveCommittedError(errors.NewStorageError(message, funcName, txHash))
	default:
		return createMayHaveCommittedError(errors.NewStorageError(message+": %v", funcName, txHash, cause.Error()))
	}
}

// createMayHaveCommittedError marks err, from a create write that may have
// committed on the server, as leaving the create's outcome unknown.
// utxo.SequentialSpendAndCreate unspends the inputs of a create that failed for
// certain, and doing that for a write that did commit leaves a stored
// transaction with live inputs, which a repeat never heals because a repeat
// drops a transaction whose record exists. Marked outcome-unknown, the spends
// stay, as for a context error, until a repeat finds the record or writes it.
func createMayHaveCommittedError(err error) error {
	var tErr *errors.Error
	if !errors.As(err, &tErr) {
		tErr = errors.NewStorageError("aerospike create write may have committed", err)
	}

	return utxo.MarkCreateOutcomeUnknown(tErr)
}

// isInDoubt reports whether err, from a write, says the write may have been
// applied. BatchOperate runs one command per node and chains their errors, so
// the head names only the last node to fail, and a node's in-doubt flag can be
// lost: the client judges a node's batch a read when its last record is one.
// isInDoubt therefore walks the whole chain and answers true for any error
// marked in doubt, any TIMEOUT, and any client-side code (zero or below:
// network and connection failures), the codes the client's own in-doubt rule
// uses. One timeout is told apart: uaerospike.PermitTimeoutError, the wrapper's
// wait for a connection permit running out, comes back before anything is sent,
// so it is not in doubt. The rule still over-marks other writes that never went
// out: client codes such as MAX_ERROR_RATE and
// NO_AVAILABLE_CONNECTIONS_TO_NODE, where the client sent nothing on its last
// attempt. Such a create keeps its spends with no record until a repeat of the
// create, the safe direction. Those codes stay marked because the client can
// return one after an earlier attempt of the same command did send.
func isInDoubt(err error) bool {
	for err != nil {
		// Nothing was sent: the permit wait ran out before the client was
		// called, and the permit is taken once for the whole call.
		if _, ok := err.(*uaerospike.PermitTimeoutError); ok {
			return false
		}

		// As reads this one link of the chain, the client's constant errors
		// included; errors.As would stop at the first link.
		if link, ok := err.(interface{ As(any) bool }); ok {
			aeErr := &aerospike.AerospikeError{}
			if link.As(aeErr) && (aeErr.InDoubt || aeErr.ResultCode == types.TIMEOUT || aeErr.ResultCode <= 0) {
				return true
			}
		}

		unwrapper, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}

		err = unwrapper.Unwrap()
	}

	return false
}

// writeMayHaveApplied reports whether a batch write's record may have been
// written: the server applied it (OK), or the client sent it and lost the
// answer (in doubt). A record the call never sent keeps NO_RESPONSE. The
// record's error is read with isInDoubt as well, because the client flags a
// batch record in doubt only after a retry: a write the server answered with
// TIMEOUT on the first send, which may have applied on the master, comes back
// unflagged.
func writeMayHaveApplied(rec *aerospike.BatchRecord) bool {
	return rec.InDoubt || isInDoubt(rec.Err) || (rec.Err == nil && rec.ResultCode == types.OK)
}

// recordMayExist reports whether a create's record may exist after its batch
// write: written now, in doubt, or left by an earlier attempt (KEY_EXISTS).
func recordMayExist(rec *aerospike.BatchRecord) bool {
	return writeMayHaveApplied(rec) || isKeyExists(rec.Err)
}

// refuseChildrenOutOfReach reads the pagination children of a create-first attempt before its
// master is marked finalizing, and returns an error when the finalize could not clear every one of
// them: a child that is absent, or one that is creating under the token of another attempt. A
// child that is no longer creating is already clear. The read carries no more time than ctx has
// left.
func (s *Store) refuseChildrenOutOfReach(ctx context.Context, txHash *chainhash.Hash, keys []*aerospike.Key, attempt []byte) error {
	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)
	if err := boundConflictBatchPolicy(ctx, batchPolicy); err != nil {
		return err
	}

	readPolicy := aerospike.NewBatchReadPolicy()
	bins := []string{fields.Creating.String(), fields.Attempt.String()}
	records := make([]aerospike.BatchRecordIfc, 0, len(keys))

	for _, key := range keys {
		records = append(records, aerospike.NewBatchRead(readPolicy, key, bins))
	}

	if err := s.batchOperate(batchPolicy, records); err != nil {
		return errors.NewStorageError("failed to read the child records of tx %s before its finalize", txHash.String(), err)
	}

	for i, record := range records {
		br := record.BatchRec()

		if br.Err != nil && !isKeyNotFound(br.Err) {
			return errors.NewStorageError("failed to read child record %d of tx %s before its finalize", i+1, txHash.String(), br.Err)
		}

		if br.Record == nil {
			return errors.NewProcessingError("child record %d of tx %s is absent", i+1, txHash.String())
		}

		if _, creating := br.Record.Bins[fields.Creating.String()]; !creating {
			continue
		}

		if token, _ := br.Record.Bins[fields.Attempt.String()].([]byte); !bytes.Equal(token, attempt) {
			return errors.NewProcessingError("child %d of tx %s is creating under another attempt", i+1, txHash.String())
		}
	}

	return nil
}

// childFilteredOutResult reads a pagination child after its creating bin was not cleared because
// the write was filtered out, and returns nil only when the child is no longer creating. A child
// that is still creating, under another attempt's token or under this one, or that has vanished,
// is an error: its outputs would stay unspendable, so the master must not be cleared.
func (s *Store) childFilteredOutResult(txHash *chainhash.Hash, index int, attempt []byte) error {
	keySource := uaerospike.CalculateKeySourceInternal(txHash, uint32(index))

	key, err := aerospike.NewKey(s.namespace, s.setName, keySource)
	if err != nil {
		return err
	}

	state, getErr := s.readCreatingState(key)
	if getErr != nil {
		return errors.NewStorageError("error reading child record %d of tx %s after its creating flag was filtered out", index, txHash.String(), getErr)
	}

	switch {
	case state.absent:
		return errors.NewProcessingError("child record %d of tx %s is absent", index, txHash.String())
	case !state.creating:
		return nil
	case !bytes.Equal(state.attempt, attempt):
		return errors.NewProcessingError("child %d of tx %s is creating under another attempt", index, txHash.String())
	}

	return errors.NewProcessingError("child %d of tx %s is still creating under this attempt although its clear was filtered out", index, txHash.String())
}

// masterRollingBack reports whether the master record of txHash is rolling back, which a hold
// is too. An absent or unreadable master is not. A multi-record create refuses such a master before
// it writes any record, because a create that wrote the pagination children around it would leave
// children behind that the rollback has already passed.
func (s *Store) masterRollingBack(txHash *chainhash.Hash) bool {
	key, err := aerospike.NewKey(s.namespace, s.setName, txHash[:])
	if err != nil {
		return false
	}

	state, getErr := s.readCreatingState(key)

	return getErr == nil && state.rollingBack
}

// recoveryMasterState reads the master record of txHash for the recovery of a duplicate create,
// which completes whatever attempt wrote the records it finds: it clears under that attempt's
// token, nil when the record is absent or carries none. The state is zero when the read fails.
func (s *Store) recoveryMasterState(txHash *chainhash.Hash) (creatingState, error) {
	key, err := aerospike.NewKey(s.namespace, s.setName, txHash[:])
	if err != nil {
		return creatingState{}, err
	}

	get := s.client.Get
	if s.masterReadFn != nil {
		get = s.masterReadFn
	}

	return s.readCreatingStateWith(get, key)
}

// refuseForeignMaster returns ErrTxNotFound when the master record of txHash is rolling back or
// is creating under another attempt than the token names, before any child is touched. Any other
// state, including an unreadable master, passes: the writes that follow carry their own filter.
func (s *Store) refuseForeignMaster(txHash *chainhash.Hash, attempt []byte) error {
	key, err := aerospike.NewKey(s.namespace, s.setName, txHash[:])
	if err != nil {
		return err
	}

	state, getErr := s.readCreatingState(key)
	if getErr != nil {
		return nil
	}

	if state.rollingBack {
		return errors.NewTxNotFoundError("[clearCreatingFlag] tx %s is rolling back", txHash.String())
	}

	if state.creating && !bytes.Equal(state.attempt, attempt) {
		return errors.NewTxNotFoundError("[clearCreatingFlag] tx %s is creating under another attempt", txHash.String())
	}

	return nil
}
