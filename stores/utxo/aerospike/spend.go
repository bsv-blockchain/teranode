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
//   - totalUtxos: Total number of UTXOs in the transaction
//   - recordUtxos: Total number of UTXO in this record
//   - spentUtxos: Number of spent UTXOs in this record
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
	"context"
	"fmt"
	"runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/aerospike-client-go/v8/types"
	"github.com/bsv-blockchain/go-batcher/v2/completion"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/ordishs/gocore"
)

// maxAggregatedSpendErrs caps how many per-spend errors are wrapped into the
// aggregate error returned by Spend. The failure count scales with the tx's
// input count, and an uncapped chain makes error construction and every
// errors.Is on it quadratic. See errors.JoinCapped.
const maxAggregatedSpendErrs = 10

// Spend operations in the Aerospike UTXO store handle spending UTXOs through
// batched Lua operations with automatic DAH management and error handling.
//
// # Architecture
//
// The spend process uses a multi-layered approach:
//   1. Batch collection of spend requests
//   2. Grouping of spends by transaction
//   3. Atomic Lua scripts for spending
//   4. DAH management for cleanup
//   5. External storage synchronization
//
// # Main Types

// batchSpend represents a single UTXO spend request in a batch
type batchSpend struct {
	spend       *utxo.Spend // UTXO to spend
	blockHeight uint32      // Current block height
	group       *completion.Group
	completed   atomic.Bool // guards exactly-once completion (Done + slot write)
	// published is stored (release) AFTER spend.Err is written, so a caller
	// acquire-loading it on the abort path synchronizes-with that write and can
	// then safely read the slot (see resolveSpendCompletions). completed alone
	// cannot serve this role: it is set by the CAS, i.e. BEFORE the slot write.
	published         atomic.Bool
	ignoreConflicting bool
	ignoreLocked      bool
	// requireParentOutput is set for utxo.IgnoreFlags.RequireParentOutputs. It
	// turns off the "already blessed" fallback, switches the rollback to its
	// error-class rule (see rollbackPartialSpends), and keeps a failed call's
	// idempotent matches, which are the record's own spends
	// (spendCompletionResult.rollbackSet).
	requireParentOutput bool
	// deadline is the deadline of the caller's context, zero when it has none. The store does
	// not send the write of this item after it; see splitSpendsByDeadline.
	deadline time.Time
	// idempotent is set from the Lua response when the utxo already recorded
	// exactly this spend, so nothing was written. Whether the match is history
	// is decided from recordedHeight by the age rule (utxo.IsHistoricalSpend): a
	// historical match is never reversed by a rollback, and when the call's own
	// transaction has no record it is refused as a pruned replay. A failed call
	// reverses a match that is not historical only when utxo.RollbackSet allows
	// it: no input of the call got the pruned-replay answer, none was left
	// unanswered, and the call is not a RequireParentOutputs one.
	idempotent bool
	// recordedHeight is the block height the matched spend was recorded at,
	// from the Lua response's idempotentHeights. hasRecordedHeight is false when
	// the match carried none, a spend written before heights were stored, which
	// does not count as historical.
	recordedHeight    uint32
	hasRecordedHeight bool
	// breakerSlot is the half-open probe slot Admit gave the item, if any. Spend
	// sets it before the enqueue. After that only the batcher goroutine reads it,
	// and takeSlot hands it to exactly one outcome or release.
	breakerSlot breakerSlot

	// lanePos is the spending transaction's lane position (util/lane), which the spend records in
	// the parent's slot. Zero, always with lane positions off, sends the spend exactly as before.
	lanePos uint64
}

// complete writes err into the item's result slot (spend.Err) and marks the
// shared group's completion counter. Idempotent: only the first call wins the
// CAS, so dispatch paths that sweep an entire batch on panic (which may include
// items an earlier stage already completed) never double-signal or clobber a
// second value into spend.Err.
//
// Ordering: the winner writes spend.Err, then stores published, then calls
// group.Done(). Readers that got a nil group.Wait (the normal path) are safe
// because Done()'s close(done) synchronizes-with the wait. The abort path
// (group.Wait timed out / ctx cancelled) cannot rely on Done, so it instead
// acquire-loads published: observing published==true synchronizes-with the
// store, and since the slot write is sequenced before that store, the slot is
// then safe to read. Gating the abort read on completed (set by the CAS, BEFORE
// the slot write) would NOT establish that happens-before edge.
func (b *batchSpend) complete(err error) {
	if b.completed.CompareAndSwap(false, true) {
		b.spend.Err = err
		b.published.Store(true)
		b.group.Done()
	}
}

// IncrementSpentRecordsMulti performs a single BatchOperate to increment spent-extra-records for many txids.
// This avoids enqueueing each increment through the batcher and waiting per-item.
// A DAHSET or DAHUNSET signal in a response is propagated to the record's child pages.
func (s *Store) IncrementSpentRecordsMulti(ctx context.Context, txids []*chainhash.Hash, increment int, blockHeight uint32) error {
	if len(txids) == 0 {
		return nil
	}

	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)
	batchUDFPolicy := aerospike.NewBatchUDFPolicy()

	batchRecordsPtr := getBatchRecordsSlice(len(txids))
	batchRecords := (*batchRecordsPtr)[:0]

	for _, txid := range txids {
		key, err := aerospike.NewKey(s.namespace, s.setName, txid[:])
		if err != nil {
			*batchRecordsPtr = batchRecords
			putBatchRecordsSlice(batchRecordsPtr)
			return errors.NewProcessingError("failed to init new aerospike key for txMeta", err)
		}

		batchRecords = append(batchRecords, s.teranodeBatchRecord(batchUDFPolicy, LuaPackage, key, subOpIncrementSpentExtraRec, "incrementSpentExtraRecs",
			s.withLanesDAH(
				increment,
				int(s.effectiveBlockHeight(blockHeight)),
				s.settings.GetUtxoStoreSpentDeleteRetention(),
			)...,
		))
	}

	if err := s.batchOperate(batchPolicy, batchRecords); err != nil {
		*batchRecordsPtr = batchRecords
		putBatchRecordsSlice(batchRecordsPtr)
		return errors.NewStorageError("[IncrementSpentRecordsMulti] error in aerospike batch", err)
	}

	// Inspect per-record errors. The first error is assigned, not joined: errors.Join(nil, err)
	// would drop the error's code.
	var aggErr error

	addErr := func(err error) {
		if aggErr == nil {
			aggErr = err
		} else {
			aggErr = errors.Join(aggErr, err)
		}
	}

	for i := range batchRecords {
		if recErr := batchRecords[i].BatchRec().Err; recErr != nil {
			s.demoteNativeOnUnsupported(recErr)
			addErr(errors.NewStorageError("[IncrementSpentRecordsMulti][%s] record error", describeChainHash(txids[i]), recErr))
		}

		// Parse the SUCCESS bin via ParseLuaMapResponse rather than a bare
		// map[interface{}]interface{} assertion: subOpIncrementSpentExtraRec is
		// not fenced, so with native ops enabled the response is decoded through
		// msgpack and can be a map[string]interface{} (or a reflection fallback),
		// which a concrete-type assertion would panic on. ParseLuaMapResponse
		// tolerates every map shape both transports produce (see teranode.go).
		response := batchRecords[i].BatchRec().Record
		if response == nil || response.Bins == nil || response.Bins[LuaSuccess.String()] == nil {
			continue
		}

		rawResponse := response.Bins[LuaSuccess.String()]

		parsed, perr := s.ParseLuaMapResponse(rawResponse)
		if perr != nil {
			addErr(errors.NewProcessingError("[IncrementSpentRecordsMulti][%s] failed to parse response bin %q (value %s): %s", describeChainHash(txids[i]), LuaSuccess.String(), describeAerospikeValue(rawResponse), perr.Error(), perr))
			continue
		}

		if parsed.Status != LuaStatusOK {
			addErr(errors.NewProcessingError("[IncrementSpentRecordsMulti][%s] incrementSpentExtraRecs returned %s: %s", describeChainHash(txids[i]), parsed.Status, parsed.Message))
			continue
		}

		switch parsed.Signal {
		case LuaSignalDAHSet:
			if sigErr := s.handleDAHSetSignal(ctx, txids[i], parsed, blockHeight); sigErr != nil {
				addErr(sigErr)
			}

		case LuaSignalDAHUnset:
			if sigErr := s.setDAHForChildRecordsAt(txids[i], parsed.ChildCount, 0, reportedDAHVersion(parsed)); sigErr != nil {
				addErr(sigErr)
			}
		}
	}

	*batchRecordsPtr = batchRecords
	putBatchRecordsSlice(batchRecordsPtr)

	return aggErr
}

var (
	missingPagesSkipped atomic.Int64
	lastMissingPageWarn atomic.Int64
)

// SetDAHForChildRecordsMulti expands childCount per tx and performs a single BatchOperate
// to set/unset DeleteAtHeight across all child pagination records.
// The writes are unconditional; the store's own follow-ups use setDAHForChildRecordsMultiAt.
func (s *Store) SetDAHForChildRecordsMulti(items []struct {
	TxID           *chainhash.Hash
	ChildCount     int
	DeleteAtHeight uint32
}) error {
	versioned := make([]childDAHItem, len(items))
	for i, it := range items {
		versioned[i] = childDAHItem{TxID: it.TxID, ChildCount: it.ChildCount, DeleteAtHeight: it.DeleteAtHeight}
	}

	return s.setDAHForChildRecordsMultiAt(versioned)
}

// setDAHForChildRecordsMultiAt is SetDAHForChildRecordsMulti with a master version per item. A known
// version orders each page write the way setDAHForChildRecordsAt does.
func (s *Store) setDAHForChildRecordsMultiAt(items []childDAHItem) error {
	// Expand into individual child records
	total := 0
	for _, it := range items {
		if it.ChildCount > 0 {
			total += it.ChildCount
		}
	}
	if total == 0 {
		return nil
	}

	batchRecords := make([]aerospike.BatchRecordIfc, 0, total)
	recordTxIDs := make([]*chainhash.Hash, 0, total) // recordTxIDs[i] owns batchRecords[i]
	batchWritePolicy := util.GetAerospikeBatchWritePolicy(s.settings)
	// a page that does not exist must not be created as an empty record holding only a DAH
	batchWritePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
	dahBinName := fields.DeleteAtHeight.String()
	versionBinName := fields.DAHVersion.String()
	// Pre-create the "unset" operation since it's identical for all unset cases
	unsetOp := aerospike.PutOp(aerospike.NewBin(dahBinName, nil))

	var versioned []bool // versioned[i] is true when batchRecords[i] carries a master version

	for _, it := range items {
		pagePolicy := batchWritePolicy
		if it.Version.known {
			pagePolicy = versionedPagePolicy(batchWritePolicy, it.Version.value)
		}

		for i := uint32(1); i <= uint32(it.ChildCount); i++ { // nolint: gosec
			keySource := uaerospike.CalculateKeySourceInternal(it.TxID, i) // children start at 1
			key, err := aerospike.NewKey(s.namespace, s.setName, keySource)
			if err != nil {
				return errors.NewProcessingError("[SetDAHForChildRecordsMulti][%s] failed to create key for pagination record %d: %v", it.TxID.String(), i, err)
			}

			dahOp := unsetOp
			if it.DeleteAtHeight > 0 {
				dahOp = aerospike.PutOp(aerospike.NewBin(dahBinName, it.DeleteAtHeight))
			}

			if it.Version.known {
				batchRecords = append(batchRecords, aerospike.NewBatchWrite(pagePolicy, key, dahOp, aerospike.PutOp(aerospike.NewBin(versionBinName, it.Version.value))))
			} else {
				batchRecords = append(batchRecords, aerospike.NewBatchWrite(pagePolicy, key, dahOp))
			}

			versioned = append(versioned, it.Version.known)
			recordTxIDs = append(recordTxIDs, it.TxID)
		}
	}

	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), batchRecords); err != nil {
		return errors.NewStorageError("[SetDAHForChildRecordsMulti] failed to set DAH", err)
	}

	var aggErr error

	var skipped missingPages

	for i, br := range batchRecords {
		if recErr := br.BatchRec().Err; recErr != nil {
			if errors.Is(recErr, aerospike.ErrKeyNotFound) {
				skipped.add(recordTxIDs[i]) // a page that is gone needs no DAH

				continue
			}

			if versioned[i] && isFilteredOut(recErr) {
				// the page already carries this master version or a later one
				continue
			}

			// The raw Aerospike error has no code of its own.
			storageErr := errors.NewStorageError("[SetDAHForChildRecordsMulti][%s] record error", recordTxIDs[i].String(), recErr)

			if aggErr == nil {
				aggErr = storageErr
			} else {
				aggErr = errors.Join(aggErr, storageErr)
			}
		}
	}

	s.warnMissingPages("SetDAHForChildRecordsMulti", skipped)

	return aggErr
}

// missingPages counts the pagination records a DAH write found missing and names their masters, up
// to maxLoggedChildDAHTxIDs, each once when its pages come together.
type missingPages struct {
	count   int
	masters []string
}

// addCarried counts a missing extra record of a lock-clear item that carries a DAH, and skips the rest.
func (p *missingPages) addCarried(item lockClearItem) {
	if item.dah.carry {
		p.add(item.txID)
	}
}

func (p *missingPages) add(txID *chainhash.Hash) {
	p.count++

	if id := txID.String(); len(p.masters) < maxLoggedChildDAHTxIDs && (len(p.masters) == 0 || p.masters[len(p.masters)-1] != id) {
		p.masters = append(p.masters, id)
	}
}

// warnMissingPages counts the pagination records a DAH write skipped because they no longer exist.
// A master that claims more pages than exist is lost data: pages are pruned with their master, so a
// page missing under a live master was deleted early. The writes are UPDATE_ONLY, so such a page is
// skipped, not recreated. At most one Warn per minute, naming up to maxLoggedChildDAHTxIDs masters;
// the rest are counted into the next line.
func (s *Store) warnMissingPages(caller string, skipped missingPages) {
	if skipped.count == 0 {
		return
	}

	total := missingPagesSkipped.Add(int64(skipped.count))
	now := time.Now().UnixNano()

	if last := lastMissingPageWarn.Load(); now-last > int64(time.Minute) && lastMissingPageWarn.CompareAndSwap(last, now) {
		s.logger.Warnf("[%s] skipped pagination records that no longer exist: %d in this call, %d in total since start, masters (first %d): %s", caller, skipped.count, total, len(skipped.masters), strings.Join(skipped.masters, ","))
	}
}

// batchIncrement handles record count updates for paginated transactions
type batchIncrement struct {
	txID        *chainhash.Hash   // Transaction hash
	increment   int               // Count adjustment
	blockHeight uint32            // Height of the operation, for DAH = blockHeight + retention
	group       *completion.Group // shared group the producer waits on
	completed   atomic.Bool       // guards exactly-once completion (see complete)
	res         interface{}       // result slot: raw Lua response; written by the CAS winner, after the CAS and before group.Done()
	err         error             // result slot: written by the CAS winner, after the CAS and before group.Done()
}

// complete writes the result (res, err) into the item's slots and marks the
// shared group's completion counter. Idempotent: only the first call has any
// effect (CAS-guarded), so a dispatch path that sweeps the whole batch on
// panic — which may include an item an earlier stage already completed — never
// double-signals or races a second write into the slots.
//
// The slot writes happen inside the CAS-winner branch, after the CAS succeeds
// and before group.Done(); group.Done()'s close(done) synchronizes-with a nil
// group.Wait(), making the slots safe to read only after group.Wait returns
// nil. completed is the exactly-once guard (CAS), not a publication flag by
// itself. group may be nil (defensive; the sole producer IncrementSpentRecords
// always supplies one) in which case Done is skipped.
func (b *batchIncrement) complete(res interface{}, err error) {
	if b.completed.CompareAndSwap(false, true) {
		b.res = res
		b.err = err
		if b.group != nil {
			b.group.Done()
		}
	}
}

// dahVersion is a master's delete-at-height version as a response reported it. The zero value means
// the response carried none.
type dahVersion struct {
	value int64
	known bool
}

// childDAHBeforeWrite, when set, runs before SetDAHForChildRecords enqueues its page writes. It is nil
// outside tests, which use it to hold a page write back while the master changes.
var childDAHBeforeWrite func()

// batchDAH represents a single DeleteAtHeight write on one (child) record.
type batchDAH struct {
	txID           *chainhash.Hash   // Transaction hash
	childIdx       uint32            // Child record index
	deleteAtHeight uint32            // DeleteAtHeight (0 = no delete)
	version        dahVersion        // master version for a page write; the master write (childIdx 0) ignores it
	group          *completion.Group // nil for fire-and-forget submitters (see complete)
	completed      atomic.Bool       // guards exactly-once completion (see complete)
	result         error             // written by the CAS winner, after the CAS and before group.Done()
}

// complete writes err into the item's result slot and marks the shared group's
// completion counter. Idempotent (CAS-guarded), so a panic-recovery sweep over
// an item an earlier stage already completed never double-signals or races a
// second write into result.
//
// group may be nil for a fire-and-forget submitter — one that enqueues the DAH
// write but does not wait for it: the write still executes via the dispatcher,
// so Done is simply skipped. This is a defensive capability; every production
// submitter (SetDAHForChildRecords and the counter-drift master-DAH clear in
// handleExtraRecords) wires a real group and waits synchronously.
func (b *batchDAH) complete(err error) {
	if b.completed.CompareAndSwap(false, true) {
		b.result = err
		if b.group != nil {
			b.group.Done()
		}
	}
}

// handleSpendPanic processes a recovered value from Spend's deferred recover
// and propagates it as an error. Without this, a panic during Spend would be
// logged but the caller would observe (nil, nil) — a silent failure that can
// mask UTXO state corruption.
//
// Uses ERR_UNKNOWN rather than ERR_PROCESSING so the block-validation retry
// classifier (services/blockvalidation/BlockValidation.go) does not treat a
// recovered panic as a transient infrastructure error and retry indefinitely
// against a broken path.
func handleSpendPanic(recovered any, err *error, logger ulogger.Logger) {
	if recovered == nil {
		return
	}

	prometheusUtxoMapErrors.WithLabelValues("Spend", "Failed Spend Cleaning").Inc()
	logger.Errorf("ERROR panic in aerospike Spend: %v\n%s", recovered, debug.Stack())

	if *err == nil {
		*err = errors.NewUnknownError("panic in Spend: %v", recovered)
	}
}

// Spend marks UTXOs as spent in a batch operation.
// The function:
//  1. Validates inputs
//  2. Batches spend requests
//  3. Handles responses
//  4. Manages rollback on failure
//
// Parameters:
//   - ctx: Context for cancellation
//   - tx: tx to spend
//
// Error handling:
//   - Rolls back successful spends on partial failure
//   - Handles panic recovery
//   - Reports metrics for failures
//
// Example return value:
//
//	spends := []*utxo.Spend{
//	    {
//	        TxID: txHash,
//	        Vout: 0,
//	        UTXOHash: utxoHash,
//	        SpendingTxID: spendingTxHash,
//	    },
//	}
//
//	doubleSpendConflicts := []*chainhash.Hash{
//	    &spendingTxHash,
//	}
//
//	err := store.Spend(ctx, tx)
func (s *Store) Spend(ctx context.Context, tx *bt.Tx, blockHeight uint32, ignoreFlags ...utxo.IgnoreFlags) (spends []*utxo.Spend, err error) {
	return s.spend(ctx, tx, blockHeight, lane.None, ignoreFlags...)
}

// SpendWithLanePosition implements utxo.LaneSpender: Spend, with each parent's slot also recording
// position, the spending transaction's lane position, in the same record write. A server that does
// not know the lanePos key ignores it; see laneSlotWrites.
func (s *Store) SpendWithLanePosition(ctx context.Context, tx *bt.Tx, blockHeight uint32, position uint64,
	ignoreFlags utxo.IgnoreFlags) ([]*utxo.Spend, error) {
	return s.spend(ctx, tx, blockHeight, position, ignoreFlags)
}

var _ utxo.LaneSpender = (*Store)(nil)

// spend is Spend with the spender's lane position, lane.None for none. With lane positions on, a
// spend that returns nil counts its outputs, a plain Spend included: as carried when lanePos is set
// and the start-up probe found the route recording it, as not carried otherwise. A spend that
// returns an error is not counted, including one whose rollback was skipped and whose slot write
// remains, so the count can only fall short of the writes. RestoreConflictSpends counts its own
// successful batches, as not carried.
func (s *Store) spend(ctx context.Context, tx *bt.Tx, blockHeight uint32, lanePos uint64, ignoreFlags ...utxo.IgnoreFlags) ([]*utxo.Spend, error) {
	spends, err := s.spendItems(ctx, tx, blockHeight, lanePos, ignoreFlags...)
	if err == nil {
		s.countSpendLanes(spends, lanePos)
	}

	return spends, err
}

// countSpendLanes counts a successful spend's outputs with lane positions on; see spend.
func (s *Store) countSpendLanes(spends []*utxo.Spend, lanePos uint64) {
	if !s.laneShadow() {
		return
	}

	// A checkpoint-marker spender has no record, so it stores no copy of its parents' positions.
	if lanePos == lane.CheckpointSpender {
		s.countLaneCheckpointSpends(len(spends))
		return
	}

	s.countLaneSpends(len(spends), lanePos != lane.None)
	s.countLaneParentPositions(spends, lanePos != lane.None)
}

func (s *Store) spendItems(ctx context.Context, tx *bt.Tx, blockHeight uint32, lanePos uint64, ignoreFlags ...utxo.IgnoreFlags) (spends []*utxo.Spend, err error) {
	defer func() {
		handleSpendPanic(recover(), &err, s.logger)
	}()

	call, err := s.prepareSpendCall(ctx, tx, blockHeight, lanePos, ignoreFlags...)
	if err != nil {
		return nil, err
	}

	s.enqueueSpendItems(ctx, call.toEnqueue)

	return s.finishSpendCall(ctx, call)
}

// spendCall is one transaction's spends on their way through the spend batcher: the items, the
// group they complete, and the items the circuit breaker admitted, which go to the batcher.
type spendCall struct {
	tx        *bt.Tx
	spends    []*utxo.Spend
	items     []*batchSpend
	group     *completion.Group
	toEnqueue []*batchSpend
	// waitUntil, when set, ends the wait instead of the spend wait timeout from the wait's start.
	waitUntil time.Time
}

// spendWaitTimeout is utxostore_spendWaitTimeout, or 30 s when it is not set.
func (s *Store) spendWaitTimeout() time.Duration {
	return s.settings.UtxoStore.EffectiveSpendWaitTimeout()
}

// prepareSpendCall builds tx's spend items, one group for all of them, and admits each through the
// circuit breaker. An item the breaker refuses is completed here and left out of toEnqueue.
func (s *Store) prepareSpendCall(ctx context.Context, tx *bt.Tx, blockHeight uint32, lanePos uint64, ignoreFlags ...utxo.IgnoreFlags) (*spendCall, error) {
	return s.prepareSpendCallInputs(ctx, tx, blockHeight, lanePos, nil, ignoreFlags...)
}

// prepareSpendCallInputs is prepareSpendCall for the inputs of tx that inputs marks, or every input
// when inputs is nil.
func (s *Store) prepareSpendCallInputs(ctx context.Context, tx *bt.Tx, blockHeight uint32, lanePos uint64, inputs []bool, ignoreFlags ...utxo.IgnoreFlags) (*spendCall, error) {
	if blockHeight == 0 {
		return nil, errors.NewProcessingError("blockHeight must be greater than zero")
	}

	useIgnoreConflicting := len(ignoreFlags) > 0 && ignoreFlags[0].IgnoreConflicting
	useIgnoreLocked := len(ignoreFlags) > 0 && ignoreFlags[0].IgnoreLocked
	// RequireParentOutputs turns the bless off and decides the rollback by error
	// class. The record may be a live transaction's, so a failed call reverses
	// what it wrote and leaves its idempotent matches.
	useRequireParentOutputs := len(ignoreFlags) > 0 && ignoreFlags[0].RequireParentOutputs

	// SkipUTXOHashCheck is the below-checkpoint outpoint-only path: the inputs carry no parent
	// output to hash, so each spend names its output by outpoint alone (Spend.OutpointOnly) and the
	// store skips the hash comparison for it.
	var (
		spends []*utxo.Spend
		err    error
	)

	if len(ignoreFlags) > 0 && ignoreFlags[0].SkipUTXOHashCheck {
		spends, err = utxo.GetSpendsOutpointOnly(tx)
	} else {
		spends, err = utxo.GetSpends(tx)
	}

	if err != nil {
		return nil, err
	}

	if inputs != nil {
		if len(inputs) != len(spends) {
			return nil, errors.NewProcessingError("[SPEND] %d input marks for %d inputs", len(inputs), len(spends))
		}

		marked := make([]*utxo.Spend, 0, len(spends))

		for k, sp := range spends {
			if inputs[k] {
				marked = append(marked, sp)
			}
		}

		spends = marked
	}

	items := make([]*batchSpend, len(spends))
	group := completion.NewGroup(int32(len(spends)))

	// Zero unless the caller holds a spend lease that this deadline bounds, so only a create-first
	// spender is held to it. The store keeps it for the queued items.
	var deadline time.Time
	if utxo.IsLeaseBound(ctx) {
		deadline, _ = ctx.Deadline()
	}

	// Enqueue all inputs of this tx as one ordered group via a single
	// PutBatchCtx, instead of one PutCtx per input — cutting the per-item
	// channel-send and collector-select overhead to a single operation for the
	// whole tx. Circuit-breaker fast-failed items complete inline (decrementing
	// the group) and are excluded from the enqueued set.
	//
	// toEnqueue aliases items on the common path (no breaker, or breaker closed):
	// PutBatchCtx snapshots the slice itself, so a second copy costs one N-pointer
	// allocation per tx and buys nothing. It splits into its own filtered slice
	// only once the breaker fast-fails an input.
	toEnqueue := items
	filtered := false

	for idx, spend := range spends {
		if spend == nil {
			return nil, errors.NewProcessingError("spend should not be nil")
		}

		item := &batchSpend{
			spend:               spend,
			blockHeight:         blockHeight,
			group:               group,
			ignoreConflicting:   useIgnoreConflicting,
			ignoreLocked:        useIgnoreLocked,
			requireParentOutput: useRequireParentOutputs,
			deadline:            deadline,
			lanePos:             lanePos,
		}
		items[idx] = item

		// Fast-fail check: if circuit breaker is already open, reject immediately.
		admitted, slot := s.spendCircuitBreaker.Admit()
		if !admitted {
			// First rejection: every earlier item was accepted, so items[:idx] is
			// exactly the accepted prefix. Tracked with a bool rather than a nil
			// test on toEnqueue, because make([]T, 0, n) is non-nil and a nil test
			// would misbehave when the FIRST input is rejected.
			if !filtered {
				filtered = true
				toEnqueue = append(make([]*batchSpend, 0, len(spends)), items[:idx]...)
			}

			item.complete(errors.NewServiceUnavailableError("[SPEND] circuit breaker open, rejecting request"))

			continue
		}

		item.breakerSlot = slot

		if filtered {
			toEnqueue = append(toEnqueue, item)
		}
	}

	return &spendCall{tx: tx, spends: spends, items: items, group: group, toEnqueue: toEnqueue}, nil
}

// enqueueSpendItems puts items into the spend batcher with one send. A send the batcher refuses
// completes every item with its error.
func (s *Store) enqueueSpendItems(ctx context.Context, items []*batchSpend) {
	// PutBatchCtx is a no-op on an empty slice (e.g. every input fast-failed).
	// Guard the enqueue: Store.Close may close the spend batcher while an
	// external caller is still spending. One send carries every item, so a
	// rejected send rejects every item — complete all of them and let
	// finishSpendCall report it, instead of parking on
	// group.Wait for the full spendTimeout and reporting a bogus timeout.
	if enqueueErr := safeBatcherPutBatchCtx(s.spendBatcher, ctx, items, "spend"); enqueueErr != nil {
		for _, item := range items {
			// The batcher never saw the item, so its probe slot comes back here.
			s.spendCircuitBreaker.Release(takeSlot(item))
			item.complete(enqueueErr)
		}
	}
}

// finishSpendCall waits for every item of call, then resolves the answers and rolls back a failed
// call's other spends.
func (s *Store) finishSpendCall(ctx context.Context, call *spendCall) ([]*utxo.Spend, error) {
	tx, items, spends, group := call.tx, call.items, call.spends, call.group

	// One shared wait for the whole batch, instead of one goroutine + timer
	// per input. spendTimeout mirrors the previous per-item fallback.
	spendTimeout := s.spendWaitTimeout()
	if !call.waitUntil.IsZero() {
		// A call sent with others shares their deadline, which started when they went in.
		spendTimeout = max(time.Until(call.waitUntil), time.Millisecond)
	}

	if waitErr := group.Wait(ctx, spendTimeout); waitErr != nil {
		// The group did not complete within budget (context canceled, or the
		// dispatcher took longer than spendTimeout). Some items may already
		// have finished before the abort — resolveSpendCompletions(onlyCompleted=true)
		// safely identifies exactly those via each item's own CAS-guarded
		// completed flag and leaves any still-in-flight item's slot
		// untouched, since the dispatcher may still be writing to it.
		result := s.resolveSpendCompletions(ctx, tx, items, true)

		// Roll back the spends we know completed. This is the WEAKEST case for
		// the atomicity contract, not the strictest: onlyCompleted=true above
		// excludes every item whose published flag is not yet set, but the
		// dispatcher runs on s.ctx (not this now-dead caller ctx) and keeps
		// writing to those items after we return here, so a straggler that later
		// succeeds is never rolled back by this call. prometheusUtxoSpendAbortInFlight
		// counts those skipped items so this residual window is measurable
		// rather than invisible; closing it needs attempt identity or
		// create-before-spend ordering, tracked in #1291.
		//
		// A historical idempotent match is never reversed, and one input of a
		// call that is still in flight counts as a possible replay refusal
		// (result.unresolved): its slot cannot be read without racing the
		// dispatcher, and an unanswered refusal read as "no refusal" reversed a
		// confirmed spend.
		s.rollbackPartialSpends(tx, result, "batched mode, after wait error")

		// Do NOT return the live spends slice on the abort path: items still
		// in-flight are owned by the dispatcher goroutine, which will keep
		// writing spend.Err after we return here (it runs on s.ctx, not the
		// caller ctx that was just cancelled). Handing that slice back would let
		// a caller read a slot the dispatcher is concurrently writing — a data
		// race, and an in-flight item still reads Err==nil (misclassified as a
		// successful spend). A Wait error means the whole operation failed;
		// callers must treat it as such and not inspect per-item slots.
		if errors.Is(waitErr, context.Canceled) || errors.Is(waitErr, context.DeadlineExceeded) {
			return nil, errors.NewContextCanceledError("[SPEND] context canceled while waiting for batch response: %s", waitErr)
		}

		if prometheusUtxoMapErrors != nil {
			prometheusUtxoMapErrors.WithLabelValues("Spend", "BatchTimeout").Inc()
		}

		return nil, errors.NewServiceUnavailableError("[SPEND] batch operation timed out after %s: %s", spendTimeout, waitErr)
	}

	// group.Wait returned nil: every item has completed, so every slot is
	// safe to read regardless of the CAS flag (onlyCompleted=false).
	result := s.resolveSpendCompletions(ctx, tx, items, false)

	if result.succeeded != len(spends) { // there must have been failures
		s.rollbackPartialSpends(tx, result, "batched mode")

		// Aggregate with a hard cap. The failure count scales with the tx's
		// input count (a mass DEVICE_OVERLOAD on a 50k-input consolidation tx
		// fails every spend); an uncapped chain is O(N²) to build via pairwise
		// Join and makes every subsequent errors.Is on it walk the full chain.
		// The per-spend errors stay available to the caller via spends[i].Err.
		failedSpends := make([]error, 0, len(spends))

		for _, spend := range spends {
			if spend.Err != nil {
				failedSpends = append(failedSpends, spend.Err)
			}
		}

		// return the errors found
		return spends, errors.NewUtxoError("error in aerospike spend (batched mode) - errors", errors.JoinCapped(maxAggregatedSpendErrs, utxo.ReplayRejectionsFirst(failedSpends)...))
	}

	prometheusUtxoMapSpend.Add(float64(len(spends)))

	return spends, nil
}

// spendCompletionResult is the outcome of resolveSpendCompletions: which
// spends succeeded, plus a memo of the "does the spending tx already have a
// record?" lookup used only by resolveSpendCompletions' own loop, so a
// determinate answer within one batch is not looked up twice.
// rollbackPartialSpends does NOT read this memo — it always issues its own
// fresh probe (see rollbackPartialSpends for why).
type spendCompletionResult struct {
	spentSpends      []*utxo.Spend // written by this call
	idempotentSpends []*utxo.Spend // already recorded, and not historical; this call wrote nothing
	succeeded        int           // every input that did not fail, idempotent matches included
	rollbackNeeded   bool
	// prunedRejection is true when a resolved input was refused as a pruned
	// replay; see utxo.RollbackSet.
	prunedRejection bool
	// unresolved counts inputs whose answer is unknown: inputs still in flight on
	// the abort path, and historical matches whose spender existence read failed
	// (refuseHistoricalReplays).
	unresolved int
	// requireParentOutput mirrors the batchSpend field for the call; see
	// rollbackPartialSpends and rollbackSet.
	requireParentOutput bool
	// leaseBound is true for a call that holds a create-first spend lease
	// (batchSpend.deadline); see rollbackPartialSpends.
	leaseBound bool

	spenderChecked bool
	spenderExists  bool

	// sawTransientLock records that at least one completed spend failed with
	// ErrTxLocked, which suppresses the rollback (see rollbackPartialSpends) —
	// UNLESS sawUnwinnable is also set.
	sawTransientLock bool

	// sawTransientCreating records that at least one completed spend failed
	// with ErrTxCreating — the OTHER two-phase-commit window the store exposes
	// on a parent record (set in create phase 1, cleared in phase 2 by
	// ensureCreatingBin; see create.go). Tracked as a separate signal from
	// sawTransientLock, not folded into it, because the two windows have
	// different owners/fixes (see rollbackPartialSpends and
	// RollbackOutcomeTransientCreating). Suppresses the rollback under the same
	// rule as sawTransientLock — UNLESS sawUnwinnable is also set.
	sawTransientCreating bool

	// sawUnwinnable records that at least one completed spend failed with an
	// error class meaning this txid can never win (ErrSpent, ErrTxConflicting,
	// ErrFrozen, ErrUtxoHashMismatch, or a pruned replay). When set, it overrides sawTransientLock's
	// suppression: a concurrent attempt at the SAME txid sees the same
	// outpoints and hits the same unwinnable failure, so it can never reach
	// Create either, meaning nobody can be a legitimate owner of the partial
	// spends and the rollback is both safe and required (#1214).
	sawUnwinnable bool
}

// rollbackSet is the set a failed call reverses (see utxo.RollbackSet). A
// historical match is never in idempotentSpends. A match that is not historical
// is held back when a resolved input was refused as a pruned replay, when any
// input is still unanswered, since that input may be the refused one, or on a
// RequireParentOutputs call, whose record exists so its matches are its own
// spends. On the normal path unresolved is nonzero only when
// refuseHistoricalReplays could not read whether the spender exists.
func (r *spendCompletionResult) rollbackSet() []*utxo.Spend {
	return utxo.RollbackSet(r.spentSpends, r.idempotentSpends, r.prunedRejection || r.unresolved > 0 || r.requireParentOutput)
}

// rollbackDecision is what the spender-existence probe implies for the spends
// that succeeded in a failed batch.
type rollbackDecision int

const (
	// rollbackFire: the spender has no record, so the successful spends are
	// dangling refs and must be reverted.
	rollbackFire rollbackDecision = iota
	// rollbackSkipSpenderExists: the spender has a record, so the refs are not
	// dangling and the slots belong to a live tx — leave them alone.
	rollbackSkipSpenderExists
	// rollbackSkipIndeterminate: the probe itself failed, so we do not know.
	// Skip: wrongly clearing a live spender's slot is unrecoverable, while a
	// surviving dangling ref is at least counted here.
	rollbackSkipIndeterminate
	// rollbackSkipTransientLock: at least one spend failed with ErrTxLocked and
	// nothing else in the batch proved the tx unwinnable, so a concurrent
	// attempt at this same txid may be succeeding right now and may
	// legitimately own the slots we would clear. See rollbackPartialSpends'
	// gate (spendCompletionResult.sawTransientLock / sawUnwinnable).
	rollbackSkipTransientLock
	// rollbackSkipTransientCreating: same suppression as
	// rollbackSkipTransientLock, but caused by ErrTxCreating — the store's other
	// two-phase-commit window on a parent record — rather than ErrTxLocked. Kept
	// as a separate decision (and a separate outcome label) so an operator can
	// tell the two windows apart; when a batch shows both, rollbackPartialSpends
	// reports rollbackSkipTransientLock (see its gate).
	rollbackSkipTransientCreating
)

// String doubles as the "outcome" label value on
// prometheusUtxoPartialSpendRollbacks. Returns the utxo package's shared
// RollbackOutcome* constants so this store and the SQL store cannot drift.
func (d rollbackDecision) String() string {
	switch d {
	case rollbackSkipSpenderExists:
		return utxo.RollbackOutcomeSpenderExists
	case rollbackSkipIndeterminate:
		return utxo.RollbackOutcomeIndeterminate
	case rollbackSkipTransientLock:
		return utxo.RollbackOutcomeTransientLock
	case rollbackSkipTransientCreating:
		return utxo.RollbackOutcomeTransientCreating
	default:
		return utxo.RollbackOutcomeFired
	}
}

// decideRollback maps the existence probe's error to a rollback decision. Only
// a definitive "not found" authorises reverting the spends: any other error
// means the answer is unknown, and an unknown answer must not clear a slot that
// a live spender may own. Kept separate from rollbackPartialSpends so the three
// branches are unit-testable without faulting a live store's Get.
func decideRollback(getErr error) rollbackDecision {
	switch {
	case getErr == nil:
		return rollbackSkipSpenderExists
	case errors.Is(getErr, errors.ErrTxNotFound):
		return rollbackFire
	default:
		return rollbackSkipIndeterminate
	}
}

// rollbackPartialSpends undoes the spends that succeeded in a batch that failed
// as a whole, so that no parent is left naming a spender that has no record.
//
// It is deliberately NOT gated on the error class. The old policy only rolled
// back for "genuinely invalid tx" errors (spent/conflicting/frozen/
// hash-mismatch) and kept partial spends for anything that looked retriable, on
// the grounds that a retry would re-apply them idempotently. That assumption
// does not hold: Validate spends the parents BEFORE creating the spending tx's
// own record, and the callers that see ErrTxLocked / ErrTxNotFound park the tx
// without guaranteeing a retry (legacy netsync's orphan pool is an expiring
// map). The surviving spend then names a tx whose record is never created — a
// dangling ref that makes GetCounterConflictingTxHashes fail with TX_NOT_FOUND
// and permanently wedges block validation on any later block that spends the
// same output (#1214).
//
// It IS gated on the spending tx having no record, or only the record of a
// create-first rollback, which is handled under its hold (see below). With a
// record present the ref
// is not dangling and rolling back would be the harmful move: it would clear a
// slot a live (possibly mined) tx legitimately owns. That case is reachable
// because the record-level locked/conflicting checks run before the per-UTXO
// same-spender idempotency check, so re-validating an existing tx can fail on
// one parent while succeeding on another.
//
// An indeterminate lookup (any error other than "not found") skips the
// rollback: wrongly clearing a live spender's slot is unrecoverable, whereas a
// surviving dangling ref is at least detectable afterwards via the
// "indeterminate" outcome on prometheusUtxoPartialSpendRollbacks below — no
// automated detector for it exists yet.
func (s *Store) rollbackPartialSpends(tx *bt.Tx, result *spendCompletionResult, phase string) {
	rollback := result.rollbackSet()
	if len(rollback) == 0 {
		return
	}

	// RequireParentOutputs, on DefaultSpendAndCreateMulti's second wave, spends
	// a record its first wave wrote or found, so the existence probe below would
	// always find it and never fire. That caller decides by error class instead
	// (utxo.IsSpendRollbackError, recorded as rollbackNeeded): a validation
	// failure, either pruned-replay answer included, reverses what the call
	// wrote, while an infrastructure error leaves it for the retry to match
	// idempotently.
	//
	// A call that holds a create-first spend lease is not that caller. Its
	// record is the tentative one, and its owner reverses the spends only after
	// it has marked the record rolling back (utxo.RollBackCreating), so that no
	// roll-forward can finalize the record beside the reversal. It takes the
	// probe below, which finds that record and leaves the spends.
	if result.requireParentOutput && !result.leaseBound {
		if !result.rollbackNeeded {
			return
		}

		rbCtx, cancel := s.spendRollbackContext()
		defer cancel()

		if prometheusUtxoPartialSpendRollbacks != nil {
			prometheusUtxoPartialSpendRollbacks.WithLabelValues(rollbackFire.String()).Inc()
		}

		s.unspendRollback(rbCtx, tx, rollback, phase)

		return
	}

	// A transient window means a concurrent attempt at this same txid may be
	// the legitimate owner of these slots, and nothing in the stored spending
	// data lets a rollback tell the two apart — so do not touch them. "Transient
	// window" is the store's set of two-phase-commit windows on a parent
	// record, not a single error: ErrTxLocked (set/cleared around the record's
	// own locked bin) and ErrTxCreating (set in create phase 1, cleared in
	// phase 2 by ensureCreatingBin; see create.go, teranode.lua:297) are both
	// windows a legitimate concurrent creator passes through, and once
	// create-first (#1355) is enabled a parent's window becomes a creating
	// window rather than a locked one — so both must gate the rollback the same
	// way.
	//
	// That exclusion only holds while nothing else in the batch proves the tx
	// unwinnable. If the batch ALSO contains ErrSpent, ErrTxConflicting,
	// ErrFrozen, ErrUtxoHashMismatch or a pruned replay
	// (ErrUtxoSpendingTxPruned) (sawUnwinnable), this txid can never
	// reach Create no matter who is racing it: a concurrent attempt sees the
	// same outpoints and hits the same unwinnable failure, so nobody can be a
	// legitimate owner of the partial spends and the rollback is both safe and
	// required — leaving them in place here would be the exact #1214 shape
	// (a parent naming a record-less spender).
	//
	// So the transient-only case is a deliberately uncovered flavour of #1214:
	// create-first ordering (#1355) covers it by making the record exist
	// before any spend, and attempt identity in the stored spending data (#1291)
	// would cover it by letting the ownership check tell two attempts apart.
	// Neither belongs in an error-path rollback. Mirrors the sql store's
	// hasTransientLockFailure/hasUnwinnableFailure doc comments — keep in step.
	if (result.sawTransientLock || result.sawTransientCreating) && !result.sawUnwinnable {
		// When both transient signals fire in the same batch, report
		// transient_lock: it is the flavour with an existing dashboard history
		// and the more commonly hit window today (creating only shows up on
		// wide parents beyond utxoBatchSize); both boil down to the same
		// suppression rule above.
		decision := rollbackSkipTransientLock
		if result.sawTransientCreating && !result.sawTransientLock {
			decision = rollbackSkipTransientCreating
		}

		if prometheusUtxoPartialSpendRollbacks != nil {
			prometheusUtxoPartialSpendRollbacks.WithLabelValues(decision.String()).Inc()
		}

		return
	}

	// Always probe fresh here rather than reusing resolveSpendCompletions'
	// memo: that memo answers a different question (the ErrTxNotFound
	// "already blessed" fallback), taken under a different ctx, potentially
	// many round trips earlier. A stale "absent" answer reused here is
	// exactly what would let this rollback clear a live spender's slot.
	//
	// The rollback context is deliberately detached from BOTH the caller's ctx
	// (already canceled/dead on the abort path this is called from) and s.ctx,
	// but bounded so a wedged store cannot pin this goroutine forever.
	//
	// Not s.ctx: it is canceled when the store shuts down, which would make the
	// probe below fail as "indeterminate" and skip the rollback altogether —
	// leaving the dangling refs this function exists to prevent, exactly when a
	// shutdown races in-flight spends. Cleanup of writes we already made has to
	// outlive the store's own context; the timeout is what keeps that bounded.
	//
	// Deliberately SpendRollbackTimeout, not SpendWaitTimeout: SpendWaitTimeout
	// is the end-to-end budget for ONE batched spend, but this rollback is
	// len(spentSpends) sequential single-record Unspend calls plus the probe
	// above — on a wide transaction it needs a multiple of that budget, not the
	// same one. On overrun the loop aborts and every spend past that point
	// stays applied (a bounded truncation, not a full revert), counted by
	// utxo_spend_rollback_failed.
	if s.rollbackBeforeProbe != nil {
		s.rollbackBeforeProbe()
	}

	rbTimeout := s.settings.UtxoStore.SpendRollbackTimeout
	if rbTimeout <= 0 {
		rbTimeout = 120 * time.Second
	}

	decision, reversed, releaseHold, getErr := s.partialSpendRollbackDecision(tx, rollback, rbTimeout)
	defer releaseHold()

	rbCtx, cancel := s.spendRollbackContext()
	defer cancel()

	if prometheusUtxoPartialSpendRollbacks != nil {
		prometheusUtxoPartialSpendRollbacks.WithLabelValues(decision.String()).Inc()
	}

	switch decision {
	case rollbackSkipSpenderExists:
		return
	case rollbackSkipIndeterminate:
		s.logger.Errorf("[SPEND][%s] cannot determine whether spender exists, skipping rollback of %d partial spend(s) (%s): %v",
			tx.TxID(), len(rollback), phase, getErr)

		return
	case rollbackFire:
	}

	if reversed {
		s.logger.Warnf("[SPEND][%s] rolled back %d partial spend(s) under the claim of the shed transaction (%s)", tx.TxID(), len(rollback), phase)

		return
	}

	// Unspend is ownership-checked (teranode.lua only clears spending_data it
	// still owns), which stops this from wiping a *different* tx's spend. It
	// does not answer the question that matters here: SpendingData is just
	// {TxID, Vin} (stores/utxo/spend/spending_data.go), with no attempt
	// identity, so the check cannot distinguish two concurrent attempts that
	// both spend as the SAME txid. A check-then-act window therefore remains
	// between the probe above and this call. Closing it needs attempt
	// identity, or creating the spending tx's record before spending its
	// parents — tracked in #1291; the outcome metrics here make the residual
	// window measurable in the meantime.
	s.unspendRollback(rbCtx, tx, rollback, phase)
}

// spendRollbackContext is the context a rollback runs under; see
// rollbackPartialSpends for why it is detached from both the caller's ctx and
// s.ctx, and bounded by SpendRollbackTimeout rather than SpendWaitTimeout.
func (s *Store) spendRollbackContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), s.settings.UtxoStore.EffectiveSpendRollbackTimeout())
}

// unspendRollback reverses rollback and reports the outcome.
func (s *Store) unspendRollback(rbCtx context.Context, tx *bt.Tx, rollback []*utxo.Spend, phase string) {
	// Call the counting form, not Unspend: the counter must be a ref count so it
	// means the same thing as the sql store's counter of the same name. Aggregating
	// calls on one backend and dangling refs on the other would be exactly the
	// per-backend drift the shared outcome labels exist to prevent.
	unspendFailed, unspendErr := s.unspend(rbCtx, rollback)
	if unspendErr != nil {
		if prometheusUtxoSpendRollbackFailed != nil {
			prometheusUtxoSpendRollbackFailed.Add(float64(unspendFailed))
		}

		s.logger.Errorf("[SPEND][%s] rolled back %d of %d partial spend(s), %d left dangling (%s): %v",
			tx.TxID(), len(rollback)-unspendFailed, len(rollback), unspendFailed, phase, unspendErr)

		return
	}

	s.logger.Warnf("[SPEND][%s] rolled back %d partial spend(s) (%s)", tx.TxID(), len(rollback), phase)
}

// partialSpendRollbackDecision probes for the record of the spending transaction and decides
// whether its partial spends are reverted. A record that is final or creating is a spender, and
// the spends stay. No record means that they name nothing, and they are reverted.
//
// A record that is rolling back, a hold included, is not a spender: its rollback reverses the
// inputs of the txid once, and the hold it leaves carries no transaction and expires. A spend
// this call made beside it would then name a txid with no record, so it is reverted, but only
// while this call holds the hold of the attempt. Under the hold no create can adopt the record
// and no other actor reverses, so the revert cannot clear the spends of a replacement. The
// returned release gives the hold back, and the caller runs it after the revert.
//
// A take that is refused is not the end. The hold is taken by the owner of the rollback, by its
// cleanup or by another holder, and each of those ends within the rollback timeout. The call then
// probes again, for up to twice that timeout, after which a holder that crashed counts as gone.
// The record is then a hold that is free, or a record that is not rolling back, or no record, and
// each of those has an answer above. Giving up at the first refusal would leave the spend in
// place beside a hold that expires, with nothing left to reverse it.
//
// The record of a shed transaction is claimed and acted on by FinishShedRollback instead (see
// reverseBesideShed). reversed reports that rollback was reverted under a claim of the record, so the
// caller has nothing left to revert.
func (s *Store) partialSpendRollbackDecision(tx *bt.Tx, rollback []*utxo.Spend, rbTimeout time.Duration) (decision rollbackDecision, reversed bool, release func(), err error) {
	noHold := func() {}
	hash := tx.TxIDChainHash()

	// Detached from the caller and from the store, as the revert is: see rollbackPartialSpends.
	waitCtx, cancel := context.WithTimeout(context.Background(), 2*rbTimeout)
	defer cancel()

	wait := partialSpendHoldPollMin

	for {
		spender, getErr := s.Get(waitCtx, hash, fields.Fee, fields.Creating, fields.RollingBack, fields.Attempt, fields.Reversed)
		if getErr != nil || spender == nil || !spender.RollingBack {
			return decideRollback(getErr), false, noHold, getErr
		}

		if utxo.IsShedAttempt(spender.Attempt) {
			done, finishErr := s.reverseBesideShed(waitCtx, tx, rollback, spender)
			if finishErr != nil {
				return rollbackSkipIndeterminate, false, noHold, finishErr
			}

			if done {
				return rollbackFire, true, noHold, nil
			}
		} else {
			took, takeErr := s.TakeRollbackHold(waitCtx, hash, spender.Attempt)
			if takeErr != nil {
				return rollbackSkipIndeterminate, false, noHold, takeErr
			}

			if took {
				attempt := spender.Attempt

				return rollbackFire, false, func() {
					relCtx, relCancel := context.WithTimeout(context.Background(), rbTimeout)
					defer relCancel()

					if relErr := s.ReleaseRollbackHold(relCtx, hash, attempt); relErr != nil {
						s.logger.Errorf("[SPEND][%s] releasing the hold of the rolling back spender record failed, it expires on its own: %v", hash.String(), relErr)
					}
				}, nil
			}
		}

		timer := time.NewTimer(wait)

		select {
		case <-waitCtx.Done():
			timer.Stop()

			return rollbackSkipIndeterminate, false, noHold, errors.NewProcessingError("the spender record is rolling back and its hold was not free within %s", 2*rbTimeout)
		case <-timer.C:
		}

		wait = min(wait*2, partialSpendHoldPollMax)
	}
}

// reverseBesideShed acts on the record of a shed transaction that the partial spends of tx name. It
// reports done when rollback has been reversed under a claim of the record: an open or reversed
// rollback is finished with every input of the transaction, rollback among them, and a hold has
// rollback reversed. It reports false while another holder is at work.
func (s *Store) reverseBesideShed(ctx context.Context, tx *bt.Tx, rollback []*utxo.Spend, spender *meta.Data) (bool, error) {
	if !spender.Hold {
		// The partial spends have to be freed, so a reversed rollback is opened again.
		return utxo.FinishRollBackCreating(ctx, s.logger, s, tx, spender.Attempt, false)
	}

	step, err := s.FinishShedRollback(ctx, tx.TxIDChainHash(), spender.Attempt, rollback)

	return step == utxo.ShedRollbackFreed, err
}

// partialSpendHoldPollMin and partialSpendHoldPollMax bound the wait between two probes of a
// spender record whose hold is taken.
const (
	partialSpendHoldPollMin = 10 * time.Millisecond
	partialSpendHoldPollMax = 2 * time.Second
)

// resolveSpendCompletions applies the ErrTxNotFound "already blessed"
// fallback and conflict-data extraction to each item exactly once, and
// reports which spends succeeded, plus whether any completed spend carries a
// rollback-triggering error (see utxo.IsSpendRollbackError) and the transient
// and unwinnable signals rollbackPartialSpends gates on.
//
// When onlyCompleted is true (the group.Wait abort path), an item whose
// published flag is still false is skipped without touching its slot: the
// dispatcher may still be writing it (or have won the CAS but not yet stored
// published), and reading spend.Err before observing published==true would
// race. Observing published==true synchronizes-with that item's complete()
// store, which is sequenced after the slot write, so the slot is safely
// readable for exactly the items this loop processes. The flag is read once per
// item, and the age rule and the rollback lists use that one set. When
// onlyCompleted is false (the normal, non-abort path), group.Wait having
// returned nil already guarantees every item completed, so the flag is not read.
//
// An idempotent match that is historical (utxo.IsHistoricalSpend: its recorded
// spend is at least utxo.HistoricalSpendAge blocks older than this call's) is
// kept out of the rollback. When the call's own transaction has no record, such
// a match is a replay of a transaction the pruner removed, and it fails with
// ErrUtxoSpendingTxPruned; see refuseHistoricalReplays.
//
// An unpublished item is skipped in its entirety on the abort path: it is
// invisible not just to spentSpends but also to sawTransientLock,
// sawTransientCreating and sawUnwinnable, for the same race reason (reading
// spend.Err before observing published would race). That means a transient
// window (locked or creating) sitting on an unpublished item does NOT
// suppress rollbackPartialSpends here — the rollback can fire and clear a
// slot a concurrent attempt at this same txid legitimately owns. This is an
// accepted residual of the abort path specifically (prometheusUtxoSpendAbortInFlight
// counts it below); closing it needs attempt identity (#1291) or
// create-before-spend ordering (#1355), same as the transient-window gate
// itself.
func (s *Store) resolveSpendCompletions(ctx context.Context, tx *bt.Tx, items []*batchSpend, onlyCompleted bool) *spendCompletionResult {
	result := &spendCompletionResult{spentSpends: make([]*utxo.Spend, 0, len(items))}

	// On the abort path the dispatcher may publish an item at any moment, so which items are
	// complete is read once and both passes below use that one set. Read per pass, an item
	// published between them would be skipped by the age rule and then taken as a young match
	// by the second pass, so a rollback could reverse a historical match: a confirmed spend.
	completed := items
	if onlyCompleted {
		completed = make([]*batchSpend, 0, len(items))
	}

	for _, item := range items {
		// Set when the call was built, never written by the dispatcher, so it
		// is safe to read on an unpublished item too.
		if item.requireParentOutput {
			result.requireParentOutput = true
		}

		if !item.deadline.IsZero() {
			result.leaseBound = true
		}

		if !onlyCompleted {
			continue
		}

		if item.published.Load() {
			completed = append(completed, item)
		} else {
			result.unresolved++

			// This item is invisible to sawTransientLock, sawTransientCreating and
			// sawUnwinnable as well as to spentSpends, because reading spend.Err
			// before observing published would race with the dispatcher. Two
			// consequences on the abort path, both accepted rather than fixed:
			// a transient 2PC window among unpublished items does NOT suppress the
			// rollback, so the rollback can clear a slot a concurrent attempt at
			// this same txid legitimately owns; and an unwinnable failure among
			// them cannot re-enable a rollback that a published transient window
			// suppressed. The sql store's guard scans the whole spends slice, so
			// the two backends genuinely take different inputs here. Closing this
			// needs attempt identity (#1291) or create-before-spend ordering
			// (#1355); prometheusUtxoSpendAbortInFlight counts how often the
			// window is entered at all.
			if prometheusUtxoSpendAbortInFlight != nil {
				prometheusUtxoSpendAbortInFlight.Inc()
			}
		}
	}

	historical := s.refuseHistoricalReplays(ctx, tx, completed, onlyCompleted, result)

	if afterAgeRuleHook != nil {
		afterAgeRuleHook()
	}

	for _, item := range completed {
		spend := item.spend

		// A blessed input wrote nothing: its parent record is gone. It counts as
		// succeeded but goes into neither rollback list, because there is no
		// output left to reverse: an unspend of it would only fail and be counted
		// in utxo_spend_rollback_failed as a dangling ref.
		blessed := false

		if spend.Err != nil && errors.Is(spend.Err, errors.ErrTxNotFound) && !item.requireParentOutput {
			// the parent transaction was not found, this can happen when the parent tx has been DAH'd and removed from
			// the utxo store. We can check whether the tx already exists, which means it has been validated and
			// blessed. In this case we can just clear the error. Never with RequireParentOutputs, the second
			// wave of DefaultSpendAndCreateMulti: its first wave may have written the record, so its presence
			// is not prior validation.
			//
			// The outcome is memoized on result (both ways) so a determinate
			// answer (found, or definitively not-found) is looked up at most once
			// per batch. A hard lookup failure (indeterminate: neither of those) is
			// NOT memoized — result.spenderChecked stays false — so it is retried
			// on the next ErrTxNotFound item in this batch. rollbackPartialSpends
			// does not read this memo at all; it always probes fresh.
			//
			// A parent is pruned only once every output is spent, so a final spender record
			// whose parent is gone has had that input taken, by this tx or by a rival. A
			// rival's take is the same exposure spend-first has, and it is bounded by the
			// conflict path. A record that is still creating or rolling back is not that
			// evidence: it is the tentative record of a create-first attempt whose spends
			// are not yet proven, so ErrTxNotFound stays. The sweep rolls such a record back,
			// unless its transaction is in a block.
			//
			// A creating record that carries the markOwed stamp is evidence of another kind:
			// the pre-flight of a write that marks the transaction as mined on the longest
			// chain set it, so a block of that chain holds the transaction. No rollback can
			// claim the record, and without this it could never be completed once its parent
			// is pruned, which would stop the setMined of a valid block. The exposure is the
			// one a final record has: a stamp that outlived its block (README, Longest-chain
			// stamp) completes a record whose input a rival took.
			if !result.spenderChecked {
				if md, getErr := s.Get(ctx, tx.TxIDChainHash(), fields.Fee, fields.Creating, fields.RollingBack, fields.MarkOwed); getErr == nil {
					result.spenderChecked = true

					if md != nil && (md.RollingBack || (md.Creating && !md.MarkOwed)) {
						s.logger.Debugf("[Validate][%s] parent tx not found and the tx record is still creating or rolling back, which is no evidence of this tx's spend", tx.TxID())
					} else {
						s.logger.Warnf("[Validate][%s] parent tx not found, but tx already exists in store, assuming already blessed", tx.TxID())

						result.spenderExists = true
					}
				} else if errors.Is(getErr, errors.ErrTxNotFound) {
					result.spenderChecked = true
				}
			}

			if result.spenderExists {
				spend.Err = nil
				blessed = true
			}
		}

		if spend.Err != nil {
			if errors.Is(spend.Err, errors.ErrTxLocked) {
				result.sawTransientLock = true
			}

			// ErrTxCreating is the store's OTHER two-phase-commit window on a
			// parent: creating is set in create phase 1 and cleared in phase 2
			// (ensureCreatingBin, create.go), so this is transient for the same
			// reason ErrTxLocked is — see rollbackPartialSpends' gate.
			if errors.Is(spend.Err, errors.ErrTxCreating) {
				result.sawTransientCreating = true
			}

			// This txid can never win: every concurrent attempt at it sees the
			// same outpoints and hits the same unwinnable failure, so nobody
			// can reach Create either. See rollbackPartialSpends' gate.
			if errors.Is(spend.Err, errors.ErrSpent) || errors.Is(spend.Err, errors.ErrTxConflicting) ||
				errors.Is(spend.Err, errors.ErrFrozen) || errors.Is(spend.Err, errors.ErrUtxoHashMismatch) ||
				errors.Is(spend.Err, errors.ErrUtxoSpendingTxPruned) {
				result.sawUnwinnable = true
			}

			s.logger.Debugf("[SPEND][%s:%d] error in aerospike spend: %+v", spend.TxID.String(), spend.Vout, spend.Err)

			var errSpent *errors.UtxoSpentErrData
			if errors.AsData(spend.Err, &errSpent) {
				spend.ConflictingTxID = errSpent.SpendingData.TxID
			}

			if utxo.IsSpendRollbackError(spend.Err, item.requireParentOutput) {
				result.rollbackNeeded = true
			}

			if utxo.IsReplayAnswer(spend.Err) {
				result.prunedRejection = true
			}

			// don't stop processing the rest of the batch, we want to see all errors
			continue
		}

		result.succeeded++

		// An idempotent match wrote nothing: the output already recorded this
		// exact spend. Kept apart from the fresh spends because whether it may be
		// reversed depends on why the call failed; see utxo.RollbackSet. A
		// blessed input wrote nothing and has no record to reverse.
		switch {
		case blessed:
		case item.idempotent:
			// A historical match is a confirmed spend made by this transaction in
			// the past, never this call's to reverse.
			if _, isHistorical := historical[item]; !isHistorical {
				result.idempotentSpends = append(result.idempotentSpends, spend)
			}
		default:
			spend.Written = true
			result.spentSpends = append(result.spentSpends, spend)
		}
	}

	return result
}

// afterAgeRuleHook runs in resolveSpendCompletions between the age rule and the pass that builds
// the rollback lists. Tests only: it lets a test publish an item at exactly that point.
var afterAgeRuleHook func()

// refuseHistoricalReplays applies the age rule to the call's idempotent matches and returns the
// items whose match is historical.
//
// A match is historical when its recorded spend is at least utxo.HistoricalSpendAge blocks
// older than the incoming one. A match with no recorded height is never historical. The call's spender is the transaction being
// spent for, so one read of its record answers for every historical match of the call. The record
// is evidence for a match only when it owns the spend (spenderOwnsSpend):
//   - absent, a hold, or rolling back: nothing owns it. Each historical match is a replay of a
//     transaction the pruner removed and fails with ErrUtxoSpendingTxPruned, which writes nothing;
//   - final: an ordinary match (a stored transaction resubmitted after waiting unmined, or a block
//     re-applying one);
//   - tentative (create-first, still creating): the record owns only the spends recorded at or
//     after the height it was created at. A spend recorded before it was made by another record
//     of the txid, a confirmed one that was pruned, so it is a replay and fails the same way.
//
// The read is made only when a historical match turns up, so a spend that meets none costs nothing
// extra.
//
// A read that cannot answer fails the historical inputs with a storage error and counts them as
// unanswered (result.unresolved), so the rest of the call's matches are held back, not reversed.
// On the abort path (onlyCompleted) the caller's context is dead and the dispatcher may still be
// writing the unpublished slots, so nothing is read or refused: the historical matches are only
// kept out of the rollback.
func (s *Store) refuseHistoricalReplays(ctx context.Context, tx *bt.Tx, items []*batchSpend, onlyCompleted bool, result *spendCompletionResult) map[*batchSpend]struct{} {
	var (
		historical map[*batchSpend]struct{}
		retention  uint32
		haveRetain bool
	)

	// items holds only completed items: on the abort path the caller passes the set it read once,
	// so this pass and the caller's agree on which items count.
	for _, item := range items {
		if !item.idempotent || item.spend.Err != nil {
			continue
		}

		// read on the first match only: a call with no idempotent match never needs it
		if !haveRetain {
			retention, haveRetain = s.settings.GetUtxoStoreBlockHeightRetention(), true
		}

		if !utxo.IsHistoricalSpend(item.recordedHeight, item.hasRecordedHeight, item.blockHeight, retention) {
			continue
		}

		if historical == nil {
			historical = make(map[*batchSpend]struct{})
		}

		historical[item] = struct{}{}
	}

	if len(historical) == 0 || onlyCompleted {
		return historical
	}

	state, err := s.spenderRecordState(ctx, tx.TxIDChainHash())

	for item := range historical {
		switch {
		case err != nil:
			result.unresolved++

			item.spend.Err = errors.NewStorageError("[SPEND][%s] cannot tell whether the spending transaction exists, so cannot tell whether vout %d of %s is a replay of a pruned transaction: %v",
				tx.TxID(), item.spend.Vout, item.spend.TxID.String(), err)
		case !spenderOwnsSpend(state, item):
			// A pruned replay, or an earlier attempt that left the spend behind and never
			// created its transaction. Name both heights, so an operator can find and free the
			// output if it is the second.
			s.logger.Warnf("[SPEND][%s] refusing vout %d of %s as a replay of a pruned transaction: spend recorded at %d, incoming at %d, %s",
				tx.TxID(), item.spend.Vout, item.spend.TxID.String(), item.recordedHeight, item.blockHeight, state.describe())

			item.spend.Err = errors.NewUtxoSpendingTxPrunedError("[SPEND][%s] invalid spend for vout %d of %s: spending transaction was pruned",
				tx.TxID(), item.spend.Vout, item.spend.TxID.String())
		}
	}

	return historical
}

// spenderOwnsSpend reports whether the record of the spender stands behind the historical match of
// item. A tentative record owns the spends recorded at or after its own height: it was created
// after every spend of an earlier record of the txid, and a spend of the attempt that wrote it is
// recorded after that. A tentative record that carries no height owns none, because nothing then
// separates its spends from a pruned record's. A tentative record that carries the markOwed stamp
// owns every spend, whatever its age: a block of the longest chain holds its transaction, so the
// spend is not a replay of a pruned record.
//
// The claimed record of a conflict loser (loserSince) whose inputs are not yet free owns a spend
// whose output's slot holds its lane position, the spend of an input whose slot move it lists as
// owed, and one recorded at or after loserSince. loserSince is the height of the claim: the slot and
// the owed list tell the loser's own spends, and a spend recorded at or after loserSince was made
// while the claim was open, by a block that brought the transaction back. The create that follows
// finds the record and finishes its removal. Any other rolling-back record owns none.
func spenderOwnsSpend(state creatingState, item *batchSpend) bool {
	switch {
	case state.absent, state.hold:
		return false
	case state.rollingBack && state.hasLoserSince && !state.reversed:
		ownSlot := item.spend.SlotLaneHeld && lane.Valid(state.lanePosition) && item.spend.SlotLanePosition == state.lanePosition

		owed := item.spend.SpendingData != nil && slices.Contains(state.slotMovesOwed, uint32(item.spend.SpendingData.Vin)) //nolint:gosec // an input index

		return ownSlot || owed || (state.loserSince >= 0 && item.hasRecordedHeight && uint64(item.recordedHeight) >= uint64(state.loserSince))
	case state.rollingBack:
		return false
	case !state.creating:
		return true
	case state.markOwed:
		return true
	default:
		return state.hasUnminedSince && state.unminedSince >= 0 && item.hasRecordedHeight && uint64(item.recordedHeight) >= uint64(state.unminedSince)
	}
}

// describe says in a log line what the state of a spender record is.
func (c creatingState) describe() string {
	switch {
	case c.absent:
		return "spender has no record"
	case c.hold:
		return "spender record is a hold"
	case c.rollingBack:
		return "spender record is rolling back"
	default:
		return fmt.Sprintf("spender record is tentative, created at %d", c.unminedSince)
	}
}

// spenderRecordState reads the creating state of the spender's master record, the key every
// transaction's own record lives under: one read, whose answer for an absent record is not an
// error.
func (s *Store) spenderRecordState(ctx context.Context, txHash *chainhash.Hash) (creatingState, error) {
	if err := ctx.Err(); err != nil {
		return creatingState{}, err
	}

	key, err := aerospike.NewKey(s.namespace, s.setName, uaerospike.CalculateKeySource(txHash, 0, s.utxoBatchSize))
	if err != nil {
		return creatingState{}, err
	}

	return s.readCreatingState(key)
}

type keyIgnoreLocked struct {
	key *aerospike.Key
	// hash is the parent txid by value: every spend carries its own pointer to it, so a pointer
	// here gave each spend a record operation of its own, even two spends of one record.
	hash              chainhash.Hash
	blockHeight       uint32
	ignoreConflicting bool
	ignoreLocked      bool
	// outpointOnly keeps outpoint-only spends (utxo.Spend.OutpointOnly) in records of their own, so
	// one record's spends take one route: createBatchRecords may send these through the UDF.
	outpointOnly bool
}

// useExpressionSpend returns true when the expression-based spend path is safe for
// the configured store. It is only implemented and validated for single-UTXO records
// (utxoBatchSize == 1); multi-UTXO records (utxoBatchSize > 1) continue to use Lua.
// The expression filter does byte-compare the element at the offset against the
// expected UTXO hash (see buildSpendFilterExpression), so the single-UTXO path
// cannot mutate the wrong slot; extending this to multi-UTXO records is unimplemented,
// not impossible.
func (s *Store) useExpressionSpend() bool {
	return s.settings.Aerospike.EnableSpendFilterExpressions && s.utxoBatchSize == 1
}

// sendSpendBatchLua processes a batch of spend requests via Lua scripts or expressions.
// The function:
//  1. Groups spends by transaction
//  2. Creates batch UDF operations or expression-based operations
//  3. Executes Lua scripts or expressions
//  4. Handles responses and errors
//  5. Manages DAH settings
//  6. Updates external storage
func (s *Store) sendSpendBatchLua(batch []*batchSpend) {
	// go-batcher recovers panics in this fn; re-complete every item on panic
	// (e.g. the unchecked .(int) in processSpendBatchResults) so a crash
	// cannot orphan waiting spenders. complete is a no-op for items already
	// completed (CAS-guarded), so this never double-delivers or races.
	defer func() {
		signalBatchPanic(recover(), batch, "sendSpendBatchLua", s.logger, func(it *batchSpend, err error) {
			if it != nil {
				it.complete(err)
			}
		})
	}()

	defer s.releaseUnsettledSlots(batch)

	for _, part := range splitSpendsByDeadline(batch, time.Now()) {
		// Use expression-based implementation only when each Aerospike record holds a single
		// UTXO (utxoBatchSize == 1). With multiple UTXOs per record, the expression cannot
		// byte-compare the specific UTXO hash at a list offset, so we fall back to Lua which
		// performs the strict precondition check inside the UDF.
		if s.useExpressionSpend() {
			// The expression's first-seen filter compares the element with the output's hash, which an
			// outpoint-only spend does not carry, so those spends go to the Lua UDF directly.
			expressionBatch, luaBatch := splitOutpointOnlySpends(part)
			if len(luaBatch) > 0 {
				s.executeLuaSpendBatch(luaBatch)
			}

			if len(expressionBatch) > 0 {
				s.SpendMultiWithExpressions(s.ctx, expressionBatch)
			}

			continue
		}

		s.executeLuaSpendBatch(part)
	}
}

// splitSpendsByDeadline is the end-to-end bound on a queued spend. A create-first spender tells
// every other actor, with its spend lease, that it spends no later than the deadline of its
// context (utxo.WithLeaseBound). The caller stops waiting at it, but its batch is queued on the
// context of the store, so the store must keep the promise itself:
//   - an item whose deadline has passed is completed with an error and is not sent;
//   - the items with a deadline are sent apart from the others, grouped by the second their
//     deadline falls in, and each group under the earliest of its deadlines (spendWriteContext), so
//     no send of theirs starts after it and each send carries only the time that is left. A group
//     spans at most a second, so no item is limited by a deadline more than a second shorter than
//     its own, and a caller that is nearly out of time cannot shorten the budget of an unrelated
//     one. The items with no deadline keep the timeouts of the policy, and spends that no lease
//     bounds are not touched.
//
// A lease is live for a further utxostore_spendRollbackTimeout after the deadline it names, which
// covers a write that started just before it.
func splitSpendsByDeadline(batch []*batchSpend, now time.Time) [][]*batchSpend {
	var unbounded []*batchSpend

	byBucket := make(map[time.Time][]*batchSpend)

	var buckets []time.Time

	for _, item := range batch {
		switch {
		case item == nil:
			continue
		case item.deadline.IsZero():
			unbounded = append(unbounded, item)
		case !item.deadline.After(now):
			item.complete(errors.NewServiceUnavailableError("[SPEND] the spend of %s was not sent: the deadline of its caller passed while it was queued", item.spend.TxID.String()))
		default:
			bucket := item.deadline.Truncate(time.Second)

			if _, seen := byBucket[bucket]; !seen {
				buckets = append(buckets, bucket)
			}

			byBucket[bucket] = append(byBucket[bucket], item)
		}
	}

	parts := make([][]*batchSpend, 0, 1+len(buckets))

	if len(unbounded) > 0 {
		parts = append(parts, unbounded)
	}

	sort.Slice(buckets, func(i, j int) bool { return buckets[i].Before(buckets[j]) })

	for _, bucket := range buckets {
		parts = append(parts, byBucket[bucket])
	}

	return parts
}

// spendWriteContext returns ctx bounded by the earliest deadline of the items, for the batch write
// only. The work that follows a write that was applied keeps the context it had.
func spendWriteContext(ctx context.Context, batch []*batchSpend) (context.Context, context.CancelFunc) {
	var earliest time.Time

	for _, item := range batch {
		if item != nil && !item.deadline.IsZero() && (earliest.IsZero() || item.deadline.Before(earliest)) {
			earliest = item.deadline
		}
	}

	if earliest.IsZero() {
		return ctx, func() {}
	}

	return context.WithDeadline(ctx, earliest)
}

// splitOutpointOnlySpends returns the batch's spends that carry a utxo hash and those that do not
// (utxo.Spend.OutpointOnly). A batch with no outpoint-only spend comes back as it is.
func splitOutpointOnlySpends(batch []*batchSpend) (hashed, outpointOnly []*batchSpend) {
	first := slices.IndexFunc(batch, func(item *batchSpend) bool { return item.spend.OutpointOnly })
	if first < 0 {
		return batch, nil
	}

	hashed = append(make([]*batchSpend, 0, len(batch)), batch[:first]...)

	for _, item := range batch[first:] {
		if item.spend.OutpointOnly {
			outpointOnly = append(outpointOnly, item)
		} else {
			hashed = append(hashed, item)
		}
	}

	return hashed, outpointOnly
}

// executeLuaSpendBatch runs the Lua UDF spend pipeline for the provided batch. It is the
// shared backend used by sendSpendBatchLua's Lua route and by the expression path's
// retry-through-Lua handler. It assumes every item still expects exactly one response
// on its errCh. Competing claims on one output are decided by the store, not here.
func (s *Store) executeLuaSpendBatch(batch []*batchSpend) {
	s.executeLuaSpendBatchContext(s.ctx, batch)
}

// executeLuaSpendBatchContext keeps recovery writes synchronous and bounds the network request
// by the compensation deadline. Recovery always uses the conditional Lua writer.
func (s *Store) executeLuaSpendBatchContext(parentCtx context.Context, batch []*batchSpend) {
	// Recovery dispatches directly, outside go-batcher. Preserve completion on a client
	// or response-parser panic just as the normal spend dispatch does.
	defer func() {
		signalBatchPanic(recover(), batch, "executeLuaSpendBatchContext", s.logger, func(it *batchSpend, err error) {
			if it != nil {
				it.complete(err)
			}
		})
	}()

	defer s.releaseUnsettledSlots(batch)
	if len(batch) == 0 {
		return
	}

	start := time.Now()
	stat := gocore.NewStat("sendSpendBatchLua")

	ctx, _, deferFn := tracing.Tracer("aerospike").Start(parentCtx, "sendSpendBatchLua",
		tracing.WithParentStat(stat),
		tracing.WithHistogram(prometheusUtxoSpendBatch),
	)

	defer func() {
		prometheusUtxoSpendBatchSize.Observe(float64(len(batch)))
		deferFn()
	}()

	batchID := s.batchID.Add(1)
	s.logSpendBatchStart(batchID, len(batch))

	batchesByKey, err := s.prepareSpendBatches(batch, batchID)
	if err != nil {
		return
	}

	batchRecords, batchRecordKeys := s.createBatchRecords(batchesByKey)

	writeCtx, cancelWrite := spendWriteContext(ctx, batch)
	err = s.executeSpendBatchContext(writeCtx, batchRecords, batch, batchID)

	cancelWrite()

	if err != nil {
		return
	}

	s.processSpendBatchResults(ctx, batchRecords, batchRecordKeys, batchesByKey, batch, batchID)
	stat.NewStat("postBatchOperate").AddTime(start)
}

// logSpendBatchStart logs the start of a spend batch if verbose debug is enabled
func (s *Store) logSpendBatchStart(batchID uint64, batchSize int) {
	if s.settings.UtxoStore.VerboseDebug {
		s.logger.Debugf("[SPEND_BATCH_LUA] sending lua batch %d of %d spends", batchID, batchSize)
	}
}

// prepareSpendBatches groups spends by key and validates them
func (s *Store) prepareSpendBatches(batch []*batchSpend, batchID uint64) (map[keyIgnoreLocked][]aerospike.MapValue, error) {
	aeroKeyMap := make(map[string]*aerospike.Key)
	batchesByKey := make(map[keyIgnoreLocked][]aerospike.MapValue, len(batch))

	for idx, bItem := range batch {
		key, err := s.getOrCreateAerospikeKey(bItem, s.utxoBatchSize, aeroKeyMap)
		if err != nil {
			bItem.complete(err)
			continue
		}

		if err := s.validateSpendItem(bItem); err != nil {
			bItem.complete(err)
			continue
		}

		mapValue := s.createSpendMapValue(idx, bItem)
		useKey := keyIgnoreLocked{
			key:               key,
			hash:              *bItem.spend.TxID,
			blockHeight:       bItem.blockHeight,
			ignoreConflicting: bItem.ignoreConflicting,
			ignoreLocked:      bItem.ignoreLocked,
			outpointOnly:      bItem.spend.OutpointOnly,
		}

		batchesByKey[useKey] = append(batchesByKey[useKey], mapValue)
	}

	return batchesByKey, nil
}

// getOrCreateAerospikeKey gets or creates an Aerospike key for the spend
func (s *Store) getOrCreateAerospikeKey(bItem *batchSpend, utxoBatchSize int, keyMap map[string]*aerospike.Key) (*aerospike.Key, error) {
	keySource := uaerospike.CalculateKeySource(bItem.spend.TxID, bItem.spend.Vout, utxoBatchSize)
	keySourceStr := string(keySource)

	if key, ok := keyMap[keySourceStr]; ok {
		return key, nil
	}

	key, err := aerospike.NewKey(s.namespace, s.setName, keySource)
	if err != nil {
		return nil, errors.NewProcessingError("[SPEND_BATCH_LUA][%s] failed to init new aerospike key for spend", bItem.spend.TxID.String(), err)
	}

	keyMap[keySourceStr] = key
	return key, nil
}

// validateSpendItem validates that the spend item has all required data
func (s *Store) validateSpendItem(bItem *batchSpend) error {
	if bItem.spend.SpendingData == nil {
		return errors.NewProcessingError("[SPEND_BATCH_LUA][%s] spending data is nil", bItem.spend.TxID.String())
	}

	// A spend must name the transaction asking to spend: the Lua replay check
	// reads it, and a spend without it is malformed on both paths.
	if bItem.spend.SpendingData.TxID == nil {
		return errors.NewProcessingError("[SPEND_BATCH_LUA][%s] spending data has no spending txid", bItem.spend.TxID.String())
	}

	return nil
}

// createSpendMapValue creates the map value for a spend item
func (s *Store) createSpendMapValue(idx int, bItem *batchSpend) aerospike.MapValue {
	m := map[any]any{
		"idx":          idx,
		"offset":       s.calculateOffsetForOutput(bItem.spend.Vout),
		"vOut":         bItem.spend.Vout,
		"utxoHash":     bItem.spend.UTXOHash[:],
		"spendingData": bItem.spend.SpendingData.Bytes(),
	}

	// Only with lane positions on does a spend carry its lane position, which teranode.lua and the
	// C module record in the slot on a fresh spend. Without the key both behave exactly as before,
	// and a server that predates it ignores the key.
	if bItem.lanePos != lane.None {
		m[spendItemLanePos] = lane.ToSigned(bItem.lanePos)
	}

	// An outpoint-only spend carries the zero hash, which teranode.lua and the C module compare
	// unless the item asks them to skip the comparison. A server that predates the key compares
	// it and refuses the spend with UTXO_HASH_MISMATCH, so an old server fails closed.
	if bItem.spend.OutpointOnly {
		m[spendItemSkipUtxoHash] = true
	}

	return aerospike.NewMapValue(m)
}

// spendItemLanePos is the spend item key that carries the spender's lane position.
const spendItemLanePos = "lanePos"

// spendItemSkipUtxoHash is the spend item key that marks an outpoint-only spend (utxo.Spend.OutpointOnly).
const spendItemSkipUtxoHash = "skipUtxoHash"

// createBatchRecords creates the batch records for Aerospike operations
func (s *Store) createBatchRecords(batchesByKey map[keyIgnoreLocked][]aerospike.MapValue) ([]aerospike.BatchRecordIfc, []keyIgnoreLocked) {
	batchRecords := make([]aerospike.BatchRecordIfc, 0, len(batchesByKey))
	batchRecordKeys := make([]keyIgnoreLocked, 0, len(batchesByKey))
	batchUDFPolicy := aerospike.NewBatchUDFPolicy()

	for batchKey, batchItems := range batchesByKey {
		useLuaPackage := LuaPackage
		if s.settings.Aerospike.SeparateSpendUDFModuleCount > 0 {
			// determine which lua package to use for spends, based on the first byte of the tx id, there will be N packages (0 to N-1)
			useLuaPackage = s.spendLuaPackages[batchKey.hash[0]%uint8(s.settings.Aerospike.SeparateSpendUDFModuleCount)]
		}

		args := []any{
			batchItems,
			batchKey.ignoreConflicting,
			batchKey.ignoreLocked,
			batchKey.blockHeight,
			s.settings.GetUtxoStoreSpentDeleteRetention(),
		}

		if s.lanesDAH() {
			args = append(args, true)
		}

		// Outpoint-only spends go native only once the dispatcher proved it skips the hash
		// comparison for them; otherwise teranode.lua, which always does, takes them.
		if batchKey.outpointOnly && !s.nativeOutpointOnly.Load() {
			batchRecords = append(batchRecords, s.teranodeBatchUDFRecord(batchUDFPolicy, useLuaPackage, batchKey.key, "spendMulti", args))
		} else {
			batchRecords = append(batchRecords, s.teranodeBatchRecord(batchUDFPolicy, useLuaPackage, batchKey.key, subOpSpendMulti, "spendMulti", args...))
		}

		batchRecordKeys = append(batchRecordKeys, batchKey)
	}

	return batchRecords, batchRecordKeys
}

// executeSpendBatch executes the batch operation
func (s *Store) executeSpendBatch(batchRecords []aerospike.BatchRecordIfc, batch []*batchSpend, batchID uint64) error {
	return s.executeSpendBatchContext(s.ctx, batchRecords, batch, batchID)
}

func (s *Store) executeSpendBatchContext(ctx context.Context, batchRecords []aerospike.BatchRecordIfc, batch []*batchSpend, batchID uint64) error {
	answered, err := s.batchOperateWithin(ctx, util.GetAerospikeBatchPolicy(s.settings), batchRecords)
	if err != nil {
		// complete is CAS-guarded: items already completed in prepareSpendBatches
		// (key-creation/validation failures) are simply no-ops here, so this
		// safely covers every remaining item without double-signalling.
		for idx, bItem := range batch {
			var sendErr error = errors.NewStorageError("[SPEND_BATCH_LUA][%s] failed to batch spend aerospike map utxo in batchId %d idx %d", bItem.spend.TxID.String(), batchID, idx, err)
			bItem.complete(sendErr)
		}

		if answered {
			s.recordSpendOutcome(err, takeSlots(batch))
		} else {
			s.releaseSlots(takeSlots(batch))
		}

		return err
	}
	return nil
}

// processSpendBatchResults processes the results of the batch operation
func (s *Store) processSpendBatchResults(ctx context.Context, batchRecords []aerospike.BatchRecordIfc, batchRecordKeys []keyIgnoreLocked, batchesByKey map[keyIgnoreLocked][]aerospike.MapValue, batch []*batchSpend, batchID uint64) {
	for batchIdx, batchRecord := range batchRecords {
		key := batchRecordKeys[batchIdx]
		batchByKey, ok := batchesByKey[key]
		if !ok {
			s.logger.Errorf("[SPEND_BATCH_LUA] could not find batch key for batchIdx %d", batchIdx)
			continue
		}

		txID := batch[batchByKey[0]["idx"].(int)].spend.TxID
		s.processSingleBatchResult(ctx, batchRecord, batchByKey, batch, txID, key.blockHeight, batchID)
	}

	if s.settings.UtxoStore.VerboseDebug {
		s.logger.Debugf("[SPEND_BATCH_LUA] sending lua batch %d of %d spends DONE", batchID, len(batch))
	}
}

// processSingleBatchResult processes a single batch record result
func (s *Store) processSingleBatchResult(ctx context.Context, batchRecord aerospike.BatchRecordIfc, batchByKey []aerospike.MapValue, batch []*batchSpend, txID *chainhash.Hash, thisBlockHeight uint32, batchID uint64) {
	slots := takeRecordSlots(batchByKey, batch)

	batchErr := batchRecord.BatchRec().Err
	if batchErr != nil {
		s.handleBatchError(batchByKey, batch, thisBlockHeight, batchID, batchErr)
		s.recordSpendOutcome(batchErr, slots)

		return
	}

	response := batchRecord.BatchRec().Record
	if response == nil || response.Bins == nil || response.Bins[LuaSuccess.String()] == nil {
		s.handleMissingResponse(batchByKey, batch, txID)
		s.releaseSlots(slots)

		return
	}

	res, parseErr := s.ParseLuaMapResponse(response.Bins[LuaSuccess.String()])
	if parseErr != nil {
		s.handleParseError(batchByKey, batch, txID, parseErr)
		s.releaseSlots(slots)

		return
	}

	// Handle signals
	// Flag idempotent matches before any item is completed: the rollback
	// decision reads the flag once the item is published.
	markIdempotentSpends(res.Idempotent, res.IdempotentHeights, batchByKey, batch)
	s.setSlotLanePositions(res, batchByKey, batch)
	setParentLanePositions(res, batchByKey, batch, s.onMasterRecord)

	if res.Signal != "" {
		s.handleSpendSignal(ctx, res, txID, thisBlockHeight)
	}

	// Process based on status
	switch res.Status {
	case LuaStatusOK:
		s.handleSuccessfulSpends(batchByKey, batch)
		s.recordSpendSuccess(slots)
	case LuaStatusError:
		// The server evaluated the request and answered with data state, so a
		// probe among the items reports a success.
		s.handleErrorSpends(res, batchByKey, batch, txID, thisBlockHeight, batchID)
		s.recordServerAnswer(slots)
	default:
		// Answer the items, so their callers do not wait until the timeout.
		for _, batchItem := range batchByKey {
			idx := batchItem["idx"].(int)
			batch[idx].complete(errors.NewProcessingError("[SPEND_BATCH_LUA][%s] unknown response status %q", txID.String(), res.Status))
		}

		s.releaseSlots(slots)
	}
}

// setParentLanePositions gives each spend of one record that carried the spender's lane position
// the record's own lane position, when the reply carries one (LuaMapResponse.LanePosition). A spend
// in the same batch that carried none asked for none and gets none. When the server that answered
// says the record holds none (LuaMapResponse.NoLanePosition), a spend of a master record learns it
// (ParentHasNoLanePosition); a page record may hold none while its master holds one, so it cannot
// say. A server
// that does not report positions sends neither. It runs before any of the items is completed, so the
// spender reads it once its spend is answered.
func setParentLanePositions(res *LuaMapResponse, batchByKey []aerospike.MapValue, batch []*batchSpend,
	onMaster func(vout uint32) bool) {
	for _, item := range batchByKey {
		b := batch[item["idx"].(int)]
		if b.lanePos == lane.None {
			continue
		}

		switch {
		case res.HasLanePosition:
			b.spend.ParentLanePosition = res.LanePosition
		case res.NoLanePosition && onMaster(b.spend.Vout):
			b.spend.ParentHasNoLanePosition = true
		}
	}
}

// setSlotLanePositions gives each idempotent spend of one record that carried the spender's lane
// position what the reply says its slot holds (utxo.Spend.SlotLaneHeld). It runs after
// markIdempotentSpends and before any item is completed. A repeat the reply says nothing about,
// from a server that does not report slots, is counted, and its caller keeps the position it
// proposed, as before this reply existed.
func (s *Store) setSlotLanePositions(res *LuaMapResponse, batchByKey []aerospike.MapValue, batch []*batchSpend) {
	if len(res.Idempotent) == 0 {
		return
	}

	for _, item := range batchByKey {
		b := batch[item["idx"].(int)]
		if !b.idempotent || b.lanePos == lane.None {
			continue
		}

		position, ok := res.IdempotentLanePositions[item["idx"].(int)]
		if !ok {
			utxo.CountLaneSlotRepeats(laneStoreName, utxo.LaneSlotRepeatUnreported)

			continue
		}

		b.spend.SlotLanePosition = position
		b.spend.SlotLaneHeld = true

		if position == b.lanePos {
			utxo.CountLaneSlotRepeats(laneStoreName, utxo.LaneSlotRepeatSame)
		} else {
			utxo.CountLaneSlotRepeats(laneStoreName, utxo.LaneSlotRepeatOther)
		}
	}
}

// takeSlot hands over the breaker slot of item, so exactly one outcome or
// release accounts for it. Only the batcher goroutine calls it once the item is
// enqueued.
func takeSlot(item *batchSpend) breakerSlot {
	if item == nil {
		return breakerSlot{}
	}

	slot := item.breakerSlot
	item.breakerSlot = breakerSlot{}

	return slot
}

// takeSlots hands over the breaker slots of every item in batch.
func takeSlots(batch []*batchSpend) []breakerSlot {
	slots := make([]breakerSlot, 0, len(batch))

	for _, item := range batch {
		slots = append(slots, takeSlot(item))
	}

	return slots
}

// takeRecordSlots hands over the breaker slots of the items in one batch record.
func takeRecordSlots(batchByKey []aerospike.MapValue, batch []*batchSpend) []breakerSlot {
	slots := make([]breakerSlot, 0, len(batchByKey))

	for _, batchItem := range batchByKey {
		slots = append(slots, takeSlot(batch[batchItem["idx"].(int)]))
	}

	return slots
}

// releaseUnsettledSlots gives back every probe slot in batch that no outcome
// has taken: items completed before they reached the backend, or items whose
// record was not reached before a panic. A record whose slots were already
// taken when the panic hit keeps them until the half-open backstop.
func (s *Store) releaseUnsettledSlots(batch []*batchSpend) {
	for _, item := range batch {
		s.spendCircuitBreaker.Release(takeSlot(item))
	}
}

// releaseSlots gives back slots whose requests produced no usable answer.
func (s *Store) releaseSlots(slots []breakerSlot) {
	for _, slot := range slots {
		s.spendCircuitBreaker.Release(slot)
	}
}

// recordSpendSuccess reports a successful round trip. In the closed state it
// resets the failure count once, when at least one item was admitted while
// closed. In the half-open state each probe slot of the
// current epoch counts toward closing.
func (s *Store) recordSpendSuccess(slots []breakerSlot) {
	probed := false

	for _, slot := range slots {
		if slot.taken {
			probed = true

			s.spendCircuitBreaker.RecordSuccess(slot)
		}
	}

	if !probed {
		s.spendCircuitBreaker.RecordSuccess(breakerSlot{})
	}
}

// recordServerAnswer reports a request the server answered with data state,
// such as spent, frozen or not found. It proves the server is healthy, so a
// probe slot among slots counts as a success. In the closed state it changes
// nothing, as before.
func (s *Store) recordServerAnswer(slots []breakerSlot) {
	for _, slot := range slots {
		if slot.taken {
			s.spendCircuitBreaker.RecordSuccess(slot)
		}
	}
}

// recordSpendOutcome accounts for slots whose requests failed with err. An
// infrastructure failure counts once toward tripping, and trips a half-open
// breaker if any slot is a current probe (issue #953 keeps data-state errors
// out of this). A data-state answer from the server counts as a probe success.
// Any other error, such as DEVICE_OVERLOAD or a client-side error, is weak
// evidence either way, so its slots are released.
func (s *Store) recordSpendOutcome(err error, slots []breakerSlot) {
	switch {
	case isInfrastructureFailure(err):
		s.spendCircuitBreaker.RecordBatchFailure(slots)
	case isServerAnswer(err):
		s.recordServerAnswer(slots)
	default:
		s.releaseSlots(slots)
	}
}

// handleBatchError handles errors from batch operations
func (s *Store) handleBatchError(batchByKey []aerospike.MapValue, batch []*batchSpend, thisBlockHeight uint32, batchID uint64, err error) {
	s.demoteNativeOnUnsupported(err)

	// UPDATE_ONLY on the native path surfaces a missing parent record as a
	// per-record KEY_NOT_FOUND instead of the Lua TX_NOT_FOUND status. Map it
	// to the same TxNotFound error the UDF path produces via createGeneralError
	// so callers (catch-up sync, orphan handling) keep their error branching.
	var aErr *aerospike.AerospikeError
	if errors.As(err, &aErr) && aErr != nil && aErr.ResultCode == types.KEY_NOT_FOUND_ERROR {
		for _, batchItem := range batchByKey {
			idx := batchItem["idx"].(int)
			batch[idx].complete(errors.NewTxNotFoundError("[SPEND_BATCH_LUA][%s] transaction not found, blockHeight %d: %d", batch[idx].spend.TxID.String(), thisBlockHeight, batchID, err))
		}
		return
	}

	for _, batchItem := range batchByKey {
		idx := batchItem["idx"].(int)
		batch[idx].complete(errors.NewStorageError("[SPEND_BATCH_LUA][%s] error in aerospike spend batch record, blockHeight %d: %d", batch[idx].spend.TxID.String(), thisBlockHeight, batchID, err))
	}
}

// handleMissingResponse handles missing response from batch operation
func (s *Store) handleMissingResponse(batchByKey []aerospike.MapValue, batch []*batchSpend, txID *chainhash.Hash) {
	for _, batchItem := range batchByKey {
		idx := batchItem["idx"].(int)
		batch[idx].complete(errors.NewProcessingError("[SPEND_BATCH_LUA][%s] could not parse response", txID.String()))
	}
}

// handleParseError handles parse errors from response
func (s *Store) handleParseError(batchByKey []aerospike.MapValue, batch []*batchSpend, txID *chainhash.Hash, err error) {
	for _, batchItem := range batchByKey {
		idx := batchItem["idx"].(int)
		batch[idx].complete(errors.NewProcessingError("[SPEND_BATCH_LUA][%s] could not parse response", txID.String(), err))
	}
}

// handleSpendSignal handles signals from spend operations
func (s *Store) handleSpendSignal(ctx context.Context, res *LuaMapResponse, txID *chainhash.Hash, thisBlockHeight uint32) {
	childCount := res.ChildCount

	switch res.Signal {
	case LuaSignalAllSpent:
		if err := s.handleExtraRecords(ctx, txID, 1, thisBlockHeight); err != nil {
			s.logger.Errorf("Failed to handle extra records: %v", err)
		}

	case LuaSignalDAHSet:
		// Only set DAH if BlockHeightRetention is configured (> 0)
		// When retention is 0, it means "don't use automatic retention"
		if dahHeight, ok := s.childDeleteAtHeightFor(res, thisBlockHeight); ok {
			if err := s.setDAHForChildRecordsAt(txID, childCount, dahHeight, reportedDAHVersion(res)); err != nil {
				s.logger.Errorf("Failed to set DAH for child records: %v", err)
			}
			// External store DAH is disabled - lifecycle managed by pruner service
		}

	case LuaSignalDAHUnset:
		// 0 clears the child DAH bin. This used to pass aerospike.TTLDontExpire (MaxUint32), which
		// the DAH batcher wrote as a literal deleteAtHeight of 4294967295 instead of clearing it.
		if err := s.setDAHForChildRecordsAt(txID, childCount, 0, reportedDAHVersion(res)); err != nil {
			s.logger.Errorf("Failed to unset DAH for child records: %v", err)
		}
		// External store DAH is disabled - lifecycle managed by pruner service
	}
}

// markIdempotentSpends flags the batch items the Lua reported as idempotent
// matches. Must run before the items are completed, since resolveSpendCompletions
// reads the flag once the item is published.
//
// Only indices this record was asked about (batchByKey) are accepted. The answer
// may come from the native dispatcher, which lives outside this repo, and an
// index that belongs to another record's spends names an item that may already
// have been completed and published in an earlier iteration: writing its flag
// then is an unsynchronised write, and it changes the rollback set of an
// unrelated transaction. Bounding against the whole batch did not catch that.
//
// heights holds, by index, the block height each matched spend was recorded at; an index with no
// entry matched a spend written without one.
func markIdempotentSpends(idempotent []int, heights map[int]uint32, batchByKey []aerospike.MapValue, batch []*batchSpend) {
	if len(idempotent) == 0 {
		return
	}

	asked := make(map[int]struct{}, len(batchByKey))

	for _, batchItem := range batchByKey {
		if idx, ok := batchItem["idx"].(int); ok {
			asked[idx] = struct{}{}
		}
	}

	for _, idx := range idempotent {
		if _, ok := asked[idx]; !ok {
			continue
		}

		if idx >= 0 && idx < len(batch) && batch[idx] != nil {
			batch[idx].idempotent = true

			if height, ok := heights[idx]; ok {
				batch[idx].recordedHeight = height
				batch[idx].hasRecordedHeight = true
			}
		}
	}
}

// handleSuccessfulSpends handles successful spend operations
func (s *Store) handleSuccessfulSpends(batchByKey []aerospike.MapValue, batch []*batchSpend) {
	for _, batchItem := range batchByKey {
		idx := batchItem["idx"].(int)
		batch[idx].complete(nil)
	}
}

// handleErrorSpends handles error responses from spend operations
func (s *Store) handleErrorSpends(res *LuaMapResponse, batchByKey []aerospike.MapValue, batch []*batchSpend, txID *chainhash.Hash, thisBlockHeight uint32, batchID uint64) {
	if res.Message != "" {
		// General error for all spends
		generalErr := s.createGeneralError(res.ErrorCode, txID, thisBlockHeight, batchID, res.Message)
		for _, batchItem := range batchByKey {
			idx := batchItem["idx"].(int)
			batch[idx].complete(generalErr)
		}
	} else if res.Errors != nil {
		// Individual errors for specific spends
		s.handleIndividualErrors(res.Errors, batchByKey, batch, txID)
	} else {
		// ERROR status but no message or errors
		for _, batchItem := range batchByKey {
			idx := batchItem["idx"].(int)
			batch[idx].complete(errors.NewStorageError("[SPEND_BATCH_LUA][%s] error in LUA spend batch record, blockHeight %d: %d - %v", txID.String(), thisBlockHeight, batchID, res))
		}
	}
}

// createGeneralError creates a general error based on error code.
//
// The four verdict codes below (FROZEN, CONFLICTING, LOCKED, CREATING) are on
// errors.publicCauseCodes, so DeepestPublicCause surfaces their message verbatim
// to external HTTP/gRPC clients. They must therefore carry only data the
// submitter already knows — txid, block height and the fixed Lua message — and
// not batchID, which is this Store's process-lifetime spend-batch counter and
// would leak node uptime and throughput to anyone who submits two transactions.
// batchID is still carried on the arms below that produce non-allowlisted codes,
// where the public boundary collapses the message anyway.
func (s *Store) createGeneralError(errorCode LuaErrorCode, txID *chainhash.Hash, thisBlockHeight uint32, batchID uint64, message string) error {
	switch errorCode {
	case LuaErrorCodeFrozen:
		return errors.NewUtxoFrozenError("[SPEND_BATCH_LUA][%s] transaction is frozen, blockHeight %d - %s", txID.String(), thisBlockHeight, message)
	case LuaErrorCodeConflicting:
		return errors.NewTxConflictingError("[SPEND_BATCH_LUA][%s] transaction is conflicting, blockHeight %d - %s", txID.String(), thisBlockHeight, message)
	case LuaErrorCodeLocked:
		return errors.NewTxLockedError("[SPEND_BATCH_LUA][%s] transaction is locked, blockHeight %d - %s", txID.String(), thisBlockHeight, message)
	case LuaErrorCodeCreating:
		return errors.NewTxCreatingError("[SPEND_BATCH_LUA][%s] transaction is creating, blockHeight %d - %s", txID.String(), thisBlockHeight, message)
	case LuaErrorCodeCoinbaseImmature:
		return errors.NewTxCoinbaseImmatureError("[SPEND_BATCH_LUA][%s] coinbase is locked, blockHeight %d: %d - %s", txID.String(), thisBlockHeight, batchID, message)
	case LuaErrorCodeTxNotFound:
		return errors.NewTxNotFoundError("[SPEND_BATCH_LUA][%s] transaction not found, blockHeight %d: %d - %s", txID.String(), thisBlockHeight, batchID, message)
	default:
		return errors.NewStorageError("[SPEND_BATCH_LUA][%s] error in LUA spend batch record, blockHeight %d: %d - %s", txID.String(), thisBlockHeight, batchID, message)
	}
}

// handleIndividualErrors handles individual errors for specific spends
func (s *Store) handleIndividualErrors(errors map[int]LuaErrorInfo, batchByKey []aerospike.MapValue, batch []*batchSpend, txID *chainhash.Hash) {
	for _, batchItem := range batchByKey {
		idx := batchItem["idx"].(int)

		if errMsg, hasError := errors[idx]; hasError {
			batch[idx].complete(s.createSpendError(errMsg, batch[idx], txID))
		} else {
			batch[idx].complete(nil)
		}
	}
}

// createSpendError creates an error for a specific spend
func (s *Store) createSpendError(errMsg LuaErrorInfo, batchItem *batchSpend, txID *chainhash.Hash) error {
	// Guard against a nil batch item / spend before the branches below
	// dereference batchItem.spend (and txID). Return an error rather than
	// panicking; see TestCreateSpendErrorHandlesNilBatchItem.
	if batchItem == nil || batchItem.spend == nil {
		return errors.NewStorageError("[SPEND_BATCH_LUA] cannot create spend error for nil batch item: %s", errMsg.Message)
	}

	switch errMsg.ErrorCode {
	case LuaErrorCodeSpent:
		if errMsg.SpendingData != "" {
			spendingData, parseErr := spendpkg.NewSpendingDataFromString(errMsg.SpendingData)
			if parseErr != nil {
				return errors.NewStorageError("[SPEND_BATCH_LUA][%s] invalid spending data in error: %s", txID.String(), errMsg.SpendingData)
			}

			return errors.NewUtxoSpentError(*batchItem.spend.TxID, batchItem.spend.Vout, *batchItem.spend.UTXOHash, spendingData)
		}

		return errors.NewStorageError("[SPEND_BATCH_LUA][%s] UTXO already spent but no spending data provided", txID.String())

	case LuaErrorCodeInvalidSpend:
		// INVALID_SPEND has exactly one producer: the deletedChildren check in
		// teranode.lua's spend, which rejects a replay of a child the pruner has
		// already removed. It gets the dedicated pruned-spend code so
		// utxo.IsSpendRollbackError can roll the transaction's sibling spends back
		// instead of leaving them recorded against a transaction that will
		// never exist.
		return errors.NewUtxoSpendingTxPrunedError("[SPEND_BATCH_LUA][%s] invalid spend for vout %d: spending transaction was pruned: %s", txID.String(), batchItem.spend.Vout, errMsg.Message)

	// The three record-level answers. teranode.lua returns them for the whole
	// record, but a native dispatcher may answer them per index, so they keep
	// the typed errors createGeneralError gives them: the validator matches
	// ErrTxConflicting, the legacy block path swallows it, and ErrTxLocked is
	// what the validator retries on.
	case LuaErrorCodeConflicting:
		return errors.NewTxConflictingError("[SPEND_BATCH_LUA][%s] transaction is conflicting, vout %d - %s", txID.String(), batchItem.spend.Vout, errMsg.Message)

	case LuaErrorCodeLocked:
		return errors.NewTxLockedError("[SPEND_BATCH_LUA][%s] transaction is locked, vout %d - %s", txID.String(), batchItem.spend.Vout, errMsg.Message)

	case LuaErrorCodeCoinbaseImmature:
		return errors.NewTxCoinbaseImmatureError("[SPEND_BATCH_LUA][%s] coinbase is locked, vout %d - %s", txID.String(), batchItem.spend.Vout, errMsg.Message)

	case LuaErrorCodeFrozen:
		return errors.NewUtxoFrozenError("[SPEND_BATCH_LUA][%s] UTXO is frozen, vout %d: %s", txID.String(), batchItem.spend.Vout, errMsg.Message)

	case LuaErrorCodeFrozenUntil:
		return errors.NewUtxoFrozenError("[SPEND_BATCH_LUA][%s] UTXO frozen until block, vout %d: %s", txID.String(), batchItem.spend.Vout, errMsg.Message)

	case LuaErrorCodeUtxoNotFound:
		return errors.NewTxNotFoundError("[SPEND_BATCH_LUA][%s] UTXO not found for vout %d: %s", txID.String(), batchItem.spend.Vout, errMsg.Message)

	case LuaErrorCodeUtxoHashMismatch:
		return errors.NewUtxoHashMismatchError("[SPEND_BATCH_LUA][%s] UTXO hash mismatch for vout %d: %s", txID.String(), batchItem.spend.Vout, errMsg.Message)

	case LuaErrorCodeUtxoInvalidSize:
		return errors.NewUtxoInvalidSize("[SPEND_BATCH_LUA][%s] UTXO invalid size for vout %d: %s", txID.String(), batchItem.spend.Vout, errMsg.Message)

	default:
		return errors.NewStorageError("[SPEND_BATCH_LUA][%s] error for vout %d (code: %s): %s", txID.String(), batchItem.spend.Vout, errMsg.ErrorCode, errMsg.Message)
	}
}

// SetDAHForChildRecords sets DAH for all child records of a transaction. Every
// child is enqueued into the setDAH batcher under one shared completion group,
// and a single group.Wait replaces the previous per-child goroutine + timer +
// channel receive.
func (s *Store) SetDAHForChildRecords(txID *chainhash.Hash, childCount int, dah uint32) error {
	return s.setDAHForChildRecordsAt(txID, childCount, dah, dahVersion{})
}

// setDAHForChildRecordsAt is SetDAHForChildRecords with the master's delete-at-height version.
// A known version makes each page write conditional on the page not already carrying a version at
// or above it, and stamps the version on the page, so an earlier master state cannot overwrite a
// later one. An unknown version writes unconditionally.
func (s *Store) setDAHForChildRecordsAt(txID *chainhash.Hash, childCount int, dah uint32, version dahVersion) error {
	if childCount == 0 {
		return nil
	}

	if childDAHBeforeWrite != nil {
		childDAHBeforeWrite()
	}

	items := make([]*batchDAH, childCount)
	group := completion.NewGroup(int32(childCount))

	for i := uint32(0); i < uint32(childCount); i++ { // nolint: gosec
		item := &batchDAH{
			txID:           txID,
			childIdx:       i + 1, // We want to set DAH for child record i+1
			deleteAtHeight: dah,
			version:        version,
			group:          group,
		}
		items[i] = item

		// Per-item send, so only this child is rejected on a shutdown race.
		if enqueueErr := safeBatcherPut(s.setDAHBatcher, item, "setDAH"); enqueueErr != nil {
			item.complete(enqueueErr)
		}
	}

	// s.batcherWait <= 0 means unbounded (ctx-only) — Group.Wait treats a
	// non-positive timeout the same way, mirroring the previous per-child
	// fallback (which waited unbounded on errCh when batcherWait <= 0), while a
	// positive value still bounds the wait so a wedged batcher cannot pin the
	// caller forever.
	if waitErr := group.Wait(s.ctx, s.batcherWait); waitErr != nil {
		// Wait returned a context error, so classify as cancellation regardless of
		// elapsed time. Reporting a store-context cancel as an elapsed timeout is
		// false on both counts and puts a ServiceUnavailable — what retry layers
		// key on — in front of an orderly shutdown.
		if isContextWaitErr(waitErr) {
			return errors.NewContextCanceledError("[setDAHForChildRecords][%s] store context cancelled while waiting for child records", txID.String(), waitErr)
		}

		return errors.NewServiceUnavailableError("[setDAHForChildRecords][%s] set DAH for child records did not complete within %s: %s", txID.String(), s.batcherWait, waitErr)
	}

	// group.Wait returned nil: every child has completed, so every result slot
	// is safe to read. Report an aggregate failure if any child errored,
	// matching the previous behaviour.
	var errorsFound bool

	for _, item := range items {
		if item.result != nil {
			errorsFound = true

			s.logger.Errorf("[setDAHForChildRecords][%s] failed to set DAH for child record %d: %v", txID.String(), item.childIdx, item.result)
		}
	}

	if errorsFound {
		return errors.NewStorageError("[setDAHForChildRecords][%s] failed to set DAH for one or more child records", txID.String())
	}

	return nil
}

// handleExtraRecords manages the record count for paginated transactions when UTXOs are spent.
// This function is called when spending operations affect transactions with multiple records
// to maintain accurate pagination counts for cleanup operations.
//
// Parameters:
//   - ctx: Context for cancellation
//   - txID: Transaction ID whose record count needs updating
//   - increment: Amount to increment (can be negative for decrement)
//
// Returns:
//   - error: Any error encountered during the record count update
func (s *Store) handleExtraRecords(ctx context.Context, txID *chainhash.Hash, increment int, blockHeight uint32) error {
	res, err := s.IncrementSpentRecords(txID, increment, blockHeight) // This is a batch operation
	if err != nil {
		return err
	}

	// Parse the map response
	ret, err := s.ParseLuaMapResponse(res)
	if err != nil {
		s.logger.Errorf("[SPEND_BATCH_LUA][%s] failed to parse LUA return value: %v", txID.String(), err)
		return err
	}

	if ret.Status == LuaStatusOK {
		if ret.Signal != "" {
			switch ret.Signal {
			case LuaSignalDAHSet:
				if err := s.handleDAHSetSignal(ctx, txID, ret, blockHeight); err != nil {
					return err
				}

			case LuaSignalDAHUnset:
				if err := s.setDAHForChildRecordsAt(txID, ret.ChildCount, 0, reportedDAHVersion(ret)); err != nil {
					return err
				}
				// External store DAH is disabled - lifecycle managed by pruner service
			}
		}
	} else if ret.Status == LuaStatusError {
		return errors.NewStorageError("[SPEND_BATCH_LUA][%s] failed to handleExtraRecords: %v", txID.String(), ret.Message)
	}

	return nil
}

// handleDAHSetSignal applies a DAH_SET signal from incrementSpentExtraRecs:
// verify the children really are all spent (the spentExtraRecs counter can
// drift after interrupted rollbacks), clear the drifted master DAH when they
// are not, and otherwise propagate the DAH to the child records. A conflicting
// master is prunable whatever its spent state, so a signal reported as
// conflicting skips the verification and only stamps the children.
func (s *Store) handleDAHSetSignal(ctx context.Context, txID *chainhash.Hash, res *LuaMapResponse, blockHeight uint32) error {
	childCount := res.ChildCount

	// Only set DAH if BlockHeightRetention is configured (> 0)
	// When retention is 0, it means "don't use automatic retention"
	dah, ok := s.childDeleteAtHeightFor(res, blockHeight)
	if !ok {
		return nil
	}

	// Sanity check: verify all children are actually spent before
	// setting DAH. The spentExtraRecs counter can drift due to
	// interrupted rollbacks, so we don't trust it blindly.
	if childCount > 0 && !res.Conflicting {
		allSpent, verifyErr := s.verifyAllChildrenSpent(ctx, txID, childCount)
		if verifyErr != nil {
			s.logger.Errorf("[handleExtraRecords][%s] failed to verify children: %v", txID.String(), verifyErr)
			return verifyErr
		}

		if !allSpent {
			s.logger.Warnf("[handleExtraRecords][%s] spentExtraRecs triggered DAH but not all children are spent — counter drift detected, clearing master DAH", txID.String())
			// Lua already set DAH on the master record inline.
			// Clear it since children aren't actually all-spent, and
			// WAIT for the clear to be applied before returning — the
			// caller (and its tests) rely on the drifted DAH being
			// gone once handleExtraRecords returns. The error is
			// logged but not propagated (best-effort cleanup), which
			// matches the pre-conversion behaviour that waited on a
			// per-item errCh and logged without returning it.
			group := completion.NewGroup(1)
			item := &batchDAH{
				txID:           txID,
				childIdx:       0, // master record
				deleteAtHeight: 0, // clear DAH
				group:          group,
			}
			if enqueueErr := safeBatcherPutCtx(s.setDAHBatcher, ctx, item, "setDAH"); enqueueErr != nil {
				item.complete(enqueueErr)
			}

			if werr := group.Wait(ctx, s.batcherWait); werr != nil {
				s.logger.Errorf("[handleExtraRecords][%s] failed to clear drifted master DAH: %v", txID.String(), werr)
			} else if item.result != nil {
				s.logger.Errorf("[handleExtraRecords][%s] failed to clear drifted master DAH: %v", txID.String(), item.result)
			}

			return nil
		}
	}

	// External store DAH is disabled - lifecycle managed by pruner service
	return s.setDAHForChildRecordsAt(txID, childCount, dah, reportedDAHVersion(res))
}

// verifyAllChildrenSpent batch-reads all child records and checks if every
// child has spentUtxos == recordUtxos. Used as a sanity check before setting
// DAH — the spentExtraRecs counter can drift during interrupted rollbacks,
// so we verify the actual child state before trusting it.
func (s *Store) verifyAllChildrenSpent(ctx context.Context, txID *chainhash.Hash, childCount int) (bool, error) {
	if childCount == 0 {
		return true, nil
	}

	if err := ctx.Err(); err != nil {
		return false, err
	}

	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)
	readPolicy := aerospike.NewBatchReadPolicy()

	batchRecords := make([]aerospike.BatchRecordIfc, 0, childCount)

	for i := uint32(1); i <= uint32(childCount); i++ { // nolint: gosec
		keySource := uaerospike.CalculateKeySourceInternal(txID, i)
		key, err := aerospike.NewKey(s.namespace, s.setName, keySource)
		if err != nil {
			return false, errors.NewProcessingError("[verifyAllChildrenSpent][%s] failed to create key for child %d", txID.String(), i, err)
		}

		batchRecords = append(batchRecords, aerospike.NewBatchRead(
			readPolicy,
			key,
			[]string{fields.SpentUtxos.String(), fields.RecordUtxos.String()},
		))
	}

	if err := s.batchOperate(batchPolicy, batchRecords); err != nil {
		return false, errors.NewStorageError("[verifyAllChildrenSpent][%s] batch read failed", txID.String(), err)
	}

	for i, br := range batchRecords {
		rec := br.BatchRec()
		if rec.Err != nil {
			return false, errors.NewStorageError("[verifyAllChildrenSpent][%s] child %d read failed", txID.String(), i+1, rec.Err)
		}
		if rec.Record == nil || rec.Record.Bins == nil {
			return false, nil
		}

		spentUtxos, ok := rec.Record.Bins[fields.SpentUtxos.String()].(int)
		if !ok {
			return false, errors.NewStorageError("[verifyAllChildrenSpent][%s] invalid type for spentUtxos in child %d", txID.String(), i+1)
		}
		recordUtxos, ok := rec.Record.Bins[fields.RecordUtxos.String()].(int)
		if !ok {
			return false, errors.NewStorageError("[verifyAllChildrenSpent][%s] invalid type for recordUtxos in child %d", txID.String(), i+1)
		}

		if spentUtxos != recordUtxos {
			return false, nil
		}
	}

	return true, nil
}

// IncrementSpentRecords updates the record count for paginated transactions.
// Used for cleanup management of large transactions.
func (s *Store) IncrementSpentRecords(txid *chainhash.Hash, increment int, blockHeight uint32) (interface{}, error) {
	group := completion.NewGroup(1)
	item := &batchIncrement{
		txID:        txid,
		increment:   increment,
		blockHeight: blockHeight,
		group:       group,
	}

	// Enqueue inline: Put is a non-blocking channel send, so the previous
	// goroutine wrapper (needed only to avoid blocking on a per-item channel)
	// is unnecessary under the group model.
	if enqueueErr := safeBatcherPut(s.incrementBatcher, item, "increment"); enqueueErr != nil {
		item.complete(nil, enqueueErr)
	}

	spendTimeout := s.spendWaitTimeout()

	// Bounded by spendTimeout (the previous timer budget) and additionally
	// cancellable by store shutdown via s.ctx — the only context available to
	// this ctx-less producer, matching SetDAHForChildRecords. The enqueued item
	// is still drained on Close (setDAH/increment drain after spend), so an early
	// s.ctx cancel does not drop the write.
	if waitErr := group.Wait(s.ctx, spendTimeout); waitErr != nil {
		// Wait returned a context error, so classify as cancellation regardless of
		// elapsed time, and do not bump BatchTimeout. The verdict is never
		// re-derived from s.ctx.Err() after the fact: both arms of Wait's select
		// can be ready at once, and a post-return recheck would relabel a real
		// timeout as a cancellation whenever a shutdown happens to overlap.
		if isContextWaitErr(waitErr) {
			return nil, errors.NewContextCanceledError("[IncrementSpentRecords][%s] store context cancelled while waiting for batch response", txid.String(), waitErr)
		}

		if prometheusUtxoMapErrors != nil {
			prometheusUtxoMapErrors.WithLabelValues("IncrementSpentRecords", "BatchTimeout").Inc()
		}

		return nil, errors.NewServiceUnavailableError("[IncrementSpentRecords][%s] batch operation timed out after %s: %s", txid.String(), spendTimeout, waitErr)
	}

	// group.Wait returned nil: the single item has completed, so its result
	// slots are safe to read.
	return item.res, item.err
}

func (s *Store) sendIncrementBatch(batch []*batchIncrement) {
	// go-batcher recovers panics in this fn; re-complete every item on panic so a
	// crash cannot orphan the waiting submitters. complete is CAS-guarded, so this
	// never double-signals an item some earlier stage already completed.
	defer func() {
		signalBatchPanic(recover(), batch, "sendIncrementBatch", s.logger, func(it *batchIncrement, err error) {
			it.complete(nil, err)
		})
	}()

	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)
	batchUDFPolicy := aerospike.NewBatchUDFPolicy()

	// Keep batchRecords index-aligned 1:1 with batch. A key-creation failure used
	// to skip the append, after which the result loop indexed batch[idx] with the
	// wrong position — signalling the wrong item and orphaning the tail. Use a
	// NOOP placeholder + handled[] guard instead so alignment is preserved.
	batchRecords := make([]aerospike.BatchRecordIfc, len(batch))
	handled := make([]bool, len(batch))

	for i, item := range batch {
		aeroKey, err := aerospike.NewKey(s.namespace, s.setName, item.txID[:])
		if err != nil {
			item.complete(nil, errors.NewProcessingError("failed to init new aerospike key for txMeta", err))

			handled[i] = true
			batchRecords[i] = aerospike.NewBatchRead(nil, placeholderKey, nil)

			continue
		}

		batchRecords[i] = s.teranodeBatchRecord(batchUDFPolicy, LuaPackage, aeroKey, subOpIncrementSpentExtraRec, "incrementSpentExtraRecs",
			s.withLanesDAH(
				item.increment,
				int(s.effectiveBlockHeight(item.blockHeight)),
				s.settings.GetUtxoStoreSpentDeleteRetention(),
			)...,
		)
	}

	// send the batch to aerospike
	if err := s.batchOperate(batchPolicy, batchRecords); err != nil {
		// complete is CAS-guarded: items already completed above (key-creation
		// failures, tracked via handled[]) are simply skipped, so this covers
		// every remaining item without double-signalling.
		for i, item := range batch {
			if handled[i] {
				continue
			}

			item.complete(nil, errors.NewStorageError("error in aerospike increment batch records", err))
		}

		return
	}

	// Process the batch records
	for idx, batchRecordIfc := range batchRecords {
		if handled[idx] {
			continue
		}

		batchRecord := batchRecordIfc.BatchRec()
		if batchRecord.Err != nil {
			s.demoteNativeOnUnsupported(batchRecord.Err)
			batch[idx].complete(nil, errors.NewStorageError("error in aerospike increment batch record", batchRecord.Err))
			continue
		}

		if batchRecord.Record == nil {
			batch[idx].complete(nil, errors.NewProcessingError("no record returned from Lua"))
			continue
		}

		// Get the raw response from Lua
		rawResponse := batchRecord.Record.Bins[LuaSuccess.String()]
		if rawResponse == nil {
			batch[idx].complete(nil, errors.NewProcessingError("no response from Lua"))
			continue
		}

		// Pass through the raw response - let the caller handle parsing
		batch[idx].complete(rawResponse, nil)
	}
}

// versionedPagePolicy copies base and adds a filter that lets a page write through only when the page
// has no master version yet or an older one than version.
func versionedPagePolicy(base *aerospike.BatchWritePolicy, version int64) *aerospike.BatchWritePolicy {
	policy := *base
	versionBin := fields.DAHVersion.String()

	policy.FilterExpression = aerospike.ExpCond(
		aerospike.ExpBinExists(versionBin), aerospike.ExpLess(aerospike.ExpIntBin(versionBin), aerospike.ExpIntVal(version)),
		aerospike.ExpBoolVal(true),
	)

	return &policy
}

func (s *Store) sendSetDAHBatch(batch []*batchDAH) {
	// go-batcher recovers panics in this fn; re-complete every item on panic so a
	// crash cannot orphan a waiting submitter. complete is CAS-guarded and
	// nil-group tolerant, so this never double-signals and safely no-ops for
	// fire-and-forget (nil-group) items.
	defer func() {
		signalBatchPanic(recover(), batch, "sendSetDAHBatch", s.logger, func(it *batchDAH, err error) {
			it.complete(err)
		})
	}()

	// Create batch records with individual TTLs
	batchRecords := make([]aerospike.BatchRecordIfc, len(batch))
	handled := make([]bool, len(batch))
	batchWritePolicy := util.GetAerospikeBatchWritePolicy(s.settings)
	// a page that does not exist must not be created as an empty record holding only a DAH
	batchWritePolicy.RecordExistsAction = aerospike.UPDATE_ONLY
	dahBinName := fields.DeleteAtHeight.String()
	versionBinName := fields.DAHVersion.String()
	unsetOp := aerospike.PutOp(aerospike.NewBin(dahBinName, nil))

	for i, b := range batch {
		keySource := uaerospike.CalculateKeySourceInternal(b.txID, b.childIdx)

		key, err := aerospike.NewKey(s.namespace, s.setName, keySource)
		if err != nil {
			// Previously this only logged and continued, leaving batchRecords[i]
			// nil (→ nil-deref panic in the result loop) AND never completing the
			// item (→ the submitter blocked forever). Complete it and keep the
			// slot index-aligned with a NOOP placeholder.
			s.logger.Errorf("[SetDAHBatch][%s] failed to create key for pagination record %d: %v", b.txID.String(), b.childIdx, err)

			b.complete(errors.NewProcessingError("[SetDAHBatch] failed to create key", err))

			handled[i] = true
			batchRecords[i] = aerospike.NewBatchRead(nil, placeholderKey, nil)

			continue
		}

		dahOp := unsetOp
		if b.deleteAtHeight > 0 {
			dahOp = aerospike.PutOp(aerospike.NewBin(dahBinName, b.deleteAtHeight))
		}

		switch {
		case b.childIdx == 0:
			batchRecords[i] = aerospike.NewBatchWrite(batchWritePolicy, key, dahOp, aerospike.AddOp(aerospike.NewBin(versionBinName, 1)))
		case b.version.known:
			batchRecords[i] = aerospike.NewBatchWrite(versionedPagePolicy(batchWritePolicy, b.version.value), key, dahOp, aerospike.PutOp(aerospike.NewBin(versionBinName, b.version.value)))
		default:
			batchRecords[i] = aerospike.NewBatchWrite(batchWritePolicy, key, dahOp)
		}
	}

	// Execute batch operation
	if err := s.batchOperate(util.GetAerospikeBatchPolicy(s.settings), batchRecords); err != nil {
		// complete is CAS-guarded: items already completed above (key-creation
		// failures, tracked via handled[]) are skipped, so this covers every
		// remaining item without double-signalling.
		for i, bItem := range batch {
			if handled[i] {
				continue
			}

			bItem.complete(errors.NewStorageError("[SetDAHBatch][%s] failed to set DAH", bItem.txID.String(), err))
		}

		return
	}

	// batchOperate may have no errors, but some of the records may have failed
	for batchIdx, batchRecord := range batchRecords {
		if handled[batchIdx] {
			continue
		}

		if recErr := batchRecord.BatchRec().Err; recErr != nil {
			if errors.Is(recErr, aerospike.ErrKeyNotFound) {
				// a page that is gone needs no DAH
				s.logger.Debugf("[SetDAHBatch][%s] pagination record %d no longer exists, skipped", batch[batchIdx].txID.String(), batch[batchIdx].childIdx)
				batch[batchIdx].complete(nil)

				continue
			}

			if batch[batchIdx].version.known && isFilteredOut(recErr) {
				// the page already carries this master version or a later one
				batch[batchIdx].complete(nil)

				continue
			}

			batch[batchIdx].complete(recErr)
			continue
		}

		batch[batchIdx].complete(nil)
	}
}

// boundConflictBatchPolicy applies the remaining compensation budget to the actual client call.
// Do not race the call against a timer: the caller must wait for every write to complete.
func boundConflictBatchPolicy(ctx context.Context, policy *aerospike.BatchPolicy) error {
	return boundPolicyByContext(ctx, &policy.BasePolicy)
}

// boundPolicyByContext gives a client call no more time than ctx has left. It returns the error of
// a ctx that has ended, and context.DeadlineExceeded for one with less than a millisecond left, so
// that such a call is not sent. A ctx with no deadline leaves the policy as it is.
func boundPolicyByContext(ctx context.Context, policy *aerospike.BasePolicy) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok {
		remaining := time.Until(deadline)
		if remaining < time.Millisecond {
			return context.DeadlineExceeded
		}
		if policy.TotalTimeout == 0 || policy.TotalTimeout > remaining {
			policy.TotalTimeout = remaining
		}
		if policy.SocketTimeout == 0 || policy.SocketTimeout > remaining {
			policy.SocketTimeout = remaining
		}
	}
	return nil
}
