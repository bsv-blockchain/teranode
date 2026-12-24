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
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"slices"
	"sync/atomic"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-batcher/v2/completion"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/bscript"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/utxopersister"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	spendpkg "github.com/bsv-blockchain/teranode/stores/utxo/spend"
	"github.com/bsv-blockchain/teranode/stores/utxo/txparse"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
	"github.com/ordishs/gocore"
	"golang.org/x/sync/errgroup"
)

var (
	gocoreStat                  = gocore.NewStat("Aerospike")
	previousOutputsDecorateStat = gocoreStat.NewStat("PreviousOutputsDecorate").AddRanges(0, 1, 100, 1_000, 10_000, 100_000)
)

const errCouldNotReadInput = "could not read input"
const errCouldNotReadOutput = "could not read output"

// classifyRecordError picks the error class for a failure to assemble a
// transaction's metadata out of its Aerospike bins.
//
// The bins were written from our own validated bytes, so failing to read them
// back means this node's stored copy is wrong. That is a storage fault, not
// evidence that the transaction is consensus-invalid — the same reasoning that
// applies to the external blob in getExternalTransaction (issue 1439).
//
// Every processor reached through this helper already codes its store-attributable
// failures — a missing or wrong-typed bin, an input that will not parse back — as
// either a StorageError or a ProcessingError. (fields.Utxos, whose paginated
// extra-record read is a live Aerospike client.Get and so fails on any transient
// store problem, has its own classifier: classifyUTXOReadError.) The callers used
// to re-wrap all of them in TxInvalid regardless. Because errors.Is walks the whole chain and
// every downstream switch tests ErrTxInvalid first, that wrap presented a
// transient store read as a proven consensus violation: the block persisted
// invalid, its descendants poisoned through the parent-invalid cascade, and the
// serving peer flagged malicious. Preserving the inner class keeps TxInvalid for
// the case it is meant for — bins that were read successfully but do not make a
// valid transaction.
//
// Context errors and local service faults are treated the same way for the same
// reason: neither is evidence about the block. ErrProcessing is included because
// every producer of it on these paths is unambiguously ours rather than the
// block's: processInputsToTxInpoints failing to read back an input it wrote, and
// getAllExtraUTXOs failing to build an Aerospike key.
func classifyRecordError(message string, err error) error {
	if errors.IsTransientLocalError(err) || errors.IsContextError(err) || errors.Is(err, errors.ErrProcessing) {
		return errors.NewStorageError(message, err)
	}

	return errors.NewTxInvalidError(message, err)
}

const (
	// minSerializedOutputSize is the smallest an output can be on the wire: eight
	// bytes of satoshis plus a one-byte varint length for an empty locking script.
	minSerializedOutputSize = 9

	// defaultExcessiveBlockSize mirrors the documented default of the
	// excessiveblocksize policy setting (4 GB). Used only when the setting is
	// unset or explicitly 0, which for block acceptance means "no limit" but here
	// would mean "no bound on an allocation sized from local storage".
	// Typed uint64 rather than left untyped, so it cannot silently overflow the
	// int it would otherwise be inferred as on a 32-bit build.
	defaultExcessiveBlockSize uint64 = 4 * 1024 * 1024 * 1024

	// maxExternalOutputSlots is the absolute ceiling on the reconstructed output
	// slice: ~16.7M entries, 128 MB of pointers.
	//
	// The policy-derived count below is a correctness ceiling — it never rejects
	// a parent the node could have accepted — but it is not a resource ceiling.
	// At the shipped excessiveblocksize of 10 GB it permits ~1.19e9 slots, 8.9 GB
	// of pointers, so a single flipped bit still OOMs a 32 GB node instead of
	// producing the storage fault this function exists to produce. Bounding the
	// allocation is worth the theoretical rejection: a parent above this needs
	// >144 MB of standard serialization just for its outputs.
	maxExternalOutputSlots uint64 = 1 << 24
)

// maxExternalOutputCount bounds the number of outputs this node will reconstruct
// from an externally stored outputs-only blob.
//
// Two ceilings apply and the lower wins.
//
// The derived one: a transaction cannot be larger than the largest block this
// node would accept, and each of its outputs costs at least
// minSerializedOutputSize bytes, so no acceptable transaction can carry an
// output index at or above excessiveBlockSize/minSerializedOutputSize. That is a
// correctness ceiling — it never rejects a parent that could legitimately exist.
//
// The absolute one, maxExternalOutputSlots: a resource ceiling, because the
// derived value is not one. It is what actually bounds the allocation.
//
// The derived value is floored at defaultExcessiveBlockSize so the bound is
// monotonic in the setting. Without that floor, lowering excessiveblocksize
// would retroactively reject an outputs blob written under a higher value, and
// since both writers swallow ErrBlobAlreadyExists nothing would ever rewrite it:
// a config edit would become a permanent read failure presenting as a rotted
// blob. Historic BSV values such as 128 MB are low enough to reach that band.
// With the floor in place the absolute ceiling binds for every documented policy
// value, and the derivation only matters if that ceiling is ever raised.
func maxExternalOutputCount(tSettings *settings.Settings) uint64 {
	excessiveBlockSize := defaultExcessiveBlockSize

	if tSettings != nil && tSettings.Policy != nil && tSettings.Policy.ExcessiveBlockSize > 0 {
		excessiveBlockSize = uint64(tSettings.Policy.ExcessiveBlockSize) //nolint:gosec // guarded > 0 on the line above
	}

	if excessiveBlockSize < defaultExcessiveBlockSize {
		excessiveBlockSize = defaultExcessiveBlockSize
	}

	count := excessiveBlockSize / minSerializedOutputSize

	if count > maxExternalOutputSlots {
		count = maxExternalOutputSlots
	}

	return count
}

// batchGetItemData holds the result of a batch get operation
type batchGetItemData struct {
	Data *meta.Data // Retrieved data
	Err  error      // Any error encountered
}

// batchGetItem represents a single item in a batch get operation
type batchGetItem struct {
	hash      chainhash.Hash     // Transaction hash
	fields    []fields.FieldName // Fields to retrieve
	group     *completion.Group  // Shared completion group for the submitting get() call
	completed atomic.Bool        // guards exactly-once completion
	result    *batchGetItemData  // caller-allocated result slot; written by the CAS winner, after the CAS and before group.Done() (see complete)
}

// complete writes data into the item's caller-allocated result slot and marks
// the shared group's completion counter. Idempotent: only the first call has
// any effect, so a panic-recovery sweep over an already-completed item never
// double-signals or races a second write into the slot.
//
// The slot write happens inside the CAS-winner branch, after the CAS succeeds
// and before group.Done(); group.Done()'s close(done) synchronizes-with a nil
// group.Wait(), making the slot safe to read only after group.Wait returns
// nil. completed is the exactly-once guard (CAS), not a publication flag by
// itself.
func (it *batchGetItem) complete(data batchGetItemData) {
	if it.completed.CompareAndSwap(false, true) {
		if it.result != nil {
			*it.result = data
		}
		if it.group != nil {
			it.group.Done()
		}
	}
}

// batchOutpoint represents a single outpoint in a batch previous output operation.
// It is used to efficiently retrieve previous output data for transaction inputs
// by batching multiple requests together to optimize database access.
//
// An item is one of two kinds. A decorate item (PreviousOutputsDecorate) sets
// outpoints, the inputs of one transaction that spend one parent, and the batch
// writes the parent's values and scripts into those inputs. A parent-output item
// (ParentOutputsForValidation) sets parent instead, and the batch writes its
// answer into answer, touching nothing the caller holds.
type batchOutpoint struct {
	outpoints []*bt.Input       // decorate item: one transaction's inputs that spend this parent, at least one
	parent    *utxo.Outpoint    // parent-output item: the outpoint to answer
	ctx       context.Context   // parent-output item's caller; nil for legacy decorate items
	answer    utxo.ParentOutput // parent-output item: written before complete, read after the group wait
	group     *completion.Group // Shared completion group for the submitting decorate call
	completed atomic.Bool       // guards exactly-once completion
	result    error             // written by the CAS winner, after the CAS and before group.Done(); see complete
}

// parentTxID returns the txid of the parent this item reads.
func (it *batchOutpoint) parentTxID() chainhash.Hash {
	if it.parent != nil {
		return it.parent.TxID
	}

	return *it.outpoints[0].PreviousTxIDChainHash()
}

// complete writes err into the item's result slot and marks the shared group's
// completion counter. Idempotent: only the first call has any effect, so a
// panic-recovery sweep over an already-completed item never double-signals or
// races a second write into result.
func (it *batchOutpoint) complete(err error) {
	if it.completed.CompareAndSwap(false, true) {
		it.result = err
		if it.group != nil {
			it.group.Done()
		}
	}
}

// GetSpend checks if a UTXO has been spent and returns its current status.
// This method performs efficient UTXO status verification by querying the Aerospike
// database for the specified transaction output.
//
// Parameters:
//   - ctx: Context for cancellation (currently unused but kept for interface consistency)
//   - spend: The UTXO spend information containing transaction ID and output index
//
// Returns:
//   - *utxo.SpendResponse: Response containing UTXO status and spending details, or nil if error
//   - error: Any error encountered during the operation
//
// The response includes:
//   - Current UTXO status (OK, SPENT, FROZEN, etc)
//   - Spending transaction ID if spent
//   - Spending transaction Vin (input index) if spent
//   - Lock time if applicable
//
// This operation verifies:
//   - UTXO exists in the database
//   - UTXO hash matches the expected value
//   - Frozen status for compliance operations
//   - Current spend state and spending transaction details
func (s *Store) GetSpend(_ context.Context, spend *utxo.Spend) (*utxo.SpendResponse, error) {
	prometheusUtxoMapGet.Inc()

	keySource := uaerospike.CalculateKeySource(spend.TxID, spend.Vout, s.utxoBatchSize)

	key, aErr := aerospike.NewKey(s.namespace, s.setName, keySource)
	if aErr != nil {
		if e, ok := aErr.(*aerospike.AerospikeError); ok {
			prometheusUtxoMapErrors.WithLabelValues("GetSpend", e.ResultCode.String()).Inc()
		} else {
			prometheusUtxoMapErrors.WithLabelValues("GetSpend", "unknown").Inc()
		}
		s.logger.Errorf("Failed to init new aerospike key: %v\n", aErr)

		return nil, aErr
	}

	policy := util.GetAerospikeReadPolicy(s.settings)
	// we only want to read from the master for tx metadata, due to blockIDs being updated
	// however we still want to read from the replica for the utxos in case of aerospike failures
	policy.ReplicaPolicy = aerospike.SEQUENCE

	value, aErr := s.client.Get(policy, key, fields.FieldNamesToStrings(binNames)...)
	if aErr != nil {
		if e, ok := aErr.(*aerospike.AerospikeError); ok {
			prometheusUtxoMapErrors.WithLabelValues("GetSpend", e.ResultCode.String()).Inc()
		} else {
			prometheusUtxoMapErrors.WithLabelValues("GetSpend", "unknown").Inc()
		}

		if errors.Is(aErr, aerospike.ErrKeyNotFound) {
			return &utxo.SpendResponse{
				Status: int(utxo.Status_NOT_FOUND),
			}, nil
		}

		s.logger.Errorf("Failed to get aerospike key: %v\n", aErr)

		return nil, aErr
	}

	var (
		spendingData *spendpkg.SpendingData
		spendableIn  int
		conflicting  bool
		locked       bool
	)

	if value != nil {
		utxos, ok := value.Bins[fields.Utxos.String()].([]interface{})
		if ok {
			// The Utxos bin holds only the actual outputs for this batch, not a
			// fixed-size slot table padded to utxoBatchSize. A caller passing a
			// vout greater than the tx's output count (possible via the HTTP
			// /api/v1/utxo and /api/v1/utxos endpoints, which no longer
			// pre-validate vout against the output count) would index past the
			// slice and panic with index-out-of-range — crashing the asset
			// process when the panic surfaces in an errgroup goroutine outside
			// echo's recover middleware. Treat it as NOT_FOUND, mirroring
			// ErrKeyNotFound above.
			idx := spend.Vout % uint32(s.utxoBatchSize)
			if int(idx) >= len(utxos) {
				return &utxo.SpendResponse{
					Status: int(utxo.Status_NOT_FOUND),
				}, nil
			}

			b, ok := utxos[idx].([]byte)
			if ok {
				if len(b) < 32 {
					return nil, errors.NewProcessingError("invalid utxo hash length", nil)
				}

				// Verify the caller-supplied hash matches the stored one. When the
				// caller passes nil (e.g. the bulk /api/v1/utxos endpoint, which
				// intentionally avoids fetching the full transaction to recompute
				// it) we trust the stored hash — the record was located by primary
				// key (txid, vout) and the stored hash is canonical.
				if spend.UTXOHash != nil {
					utxoHash := chainhash.Hash(b[:32])
					if !utxoHash.IsEqual(spend.UTXOHash) {
						return nil, errors.NewProcessingError("utxo hash mismatch", nil)
					}
				}

				if len(b) == 68 {
					txID, err := chainhash.NewHash(b[32:64])
					if err != nil {
						return nil, errors.NewProcessingError("chain hash error", err)
					}

					vin := binary.LittleEndian.Uint32(b[64:])

					spendingData = spendpkg.NewSpendingData(txID, int(vin))
				}
			}
		}

		utxoSpendableInBin, found := value.Bins[fields.UtxoSpendableIn.String()]
		if found {
			utxoSpendableIn, ok := utxoSpendableInBin.(map[interface{}]interface{})
			if !ok {
				return nil, errors.NewProcessingError("invalid utxoSpendableIn", nil)
			}

			spendableInIfc := utxoSpendableIn[int(spend.Vout)]
			if spendableInIfc != nil {
				spendableIn, ok = spendableInIfc.(int)
				if !ok {
					return nil, errors.NewProcessingError("invalid utxoSpendableIn", nil)
				}
			}
		}

		conflictingBin, found := value.Bins[fields.Conflicting.String()]
		if found {
			conflicting, ok = conflictingBin.(bool)
			if !ok {
				return nil, errors.NewProcessingError("invalid conflicting", nil)
			}
		}

		lockedBin, found := value.Bins[fields.Locked.String()]
		if found {
			locked, ok = lockedBin.(bool)
			if !ok {
				return nil, errors.NewProcessingError("invalid locked", nil)
			}
		}
	}

	utxoStatus := utxo.CalculateUtxoStatus2(spendingData)

	// check utxo is spendable
	if spendableIn != 0 && spendableIn > int(s.GetBlockHeight()) {
		utxoStatus = utxo.Status_IMMATURE
	}

	// check if frozen
	if spendingData != nil && bytes.Equal(spendingData.Bytes(), frozenUTXOBytes) {
		utxoStatus = utxo.Status_FROZEN
		// this is needed in for instance conflict resolution where we check the spending data
		spendingData = spendpkg.NewSpendingData(&subtree.FrozenBytesTxHash, int(spend.Vout))
	}

	if conflicting {
		utxoStatus = utxo.Status_CONFLICTING
	}

	if locked {
		utxoStatus = utxo.Status_LOCKED
	}

	return &utxo.SpendResponse{
		Status:       int(utxoStatus),
		SpendingData: spendingData,
	}, nil
}

// Get retrieves transaction data with optional field selection.
// This method provides flexible access to transaction data stored in Aerospike,
// allowing callers to specify which fields to retrieve for optimal performance.
//
// Parameters:
//   - ctx: Context for cancellation and timeout control
//   - hash: Transaction hash to retrieve data for
//   - fields: Optional variadic list of specific fields to retrieve. If empty, defaults to all metadata fields with transaction data
//
// Returns:
//   - *meta.Data: Complete transaction metadata including specified fields, or nil if transaction not found
//   - error: Any error encountered during retrieval operation
//
// Field Selection:
// When no fields are specified, retrieves all metadata fields plus transaction data.
// When specific fields are provided, only those fields are retrieved from the database,
// which can significantly improve performance for large transactions.
func (s *Store) Get(ctx context.Context, hash *chainhash.Hash, fields ...fields.FieldName) (*meta.Data, error) {
	bins := utxo.MetaFieldsWithTx
	if len(fields) > 0 {
		bins = fields
	}

	return s.get(ctx, hash, bins)
}

// GetMeta retrieves only transaction metadata without the full transaction data.
// This is an optimized version of Get that excludes transaction body data to improve
// performance when only metadata fields are needed.
//
// Parameters:
//   - ctx: Context for cancellation and timeout control
//   - hash: Transaction hash to retrieve metadata for
//   - data: Pre-allocated meta.Data struct to populate with the retrieved metadata
//
// Returns:
//   - error: Any error encountered during retrieval
//
// This method is more efficient than Get() when you only need metadata fields such as:
//   - UTXO information and spend status
//   - Block height and block ID references
//   - Transaction flags (coinbase, frozen status)
//   - Subtree indices and validation data
func (s *Store) GetMeta(ctx context.Context, hash *chainhash.Hash, data *meta.Data) error {
	result, err := s.get(ctx, hash, utxo.MetaFields)
	if err != nil {
		return err
	}

	if result != nil {
		*data = *result
	}

	return nil
}

// get is an internal method that retrieves transaction data using batch processing.
// It queues the request for batch processing to optimize database access by reducing
// the number of individual database queries and improving overall throughput.
//
// This method uses a channel-based batching system where multiple get requests are
// collected and processed together in a single database operation.
//
// Parameters:
//   - ctx: Context for cancellation (currently unused but kept for interface consistency)
//   - hash: Transaction hash to retrieve data for
//   - bins: Field names to retrieve from the database (specific Aerospike bins)
//
// Returns:
//   - *meta.Data: Transaction metadata containing the requested fields, or nil if transaction not found
//   - error: Any error encountered during retrieval, including database connection errors or data parsing failures
//
// Implementation Details:
// The method creates a batchGetItem with the request parameters and sends it to the
// getBatcher for processing. It then waits on a shared completion.Group and reads
// the result from the item's result slot once the wait returns.
func (s *Store) get(ctx context.Context, hash *chainhash.Hash, bins []fields.FieldName) (*meta.Data, error) {
	// Abort early on a cancelled context (e.g. graceful shutdown) before touching
	// the batcher. Store.Close may have already closed the get batcher's input
	// channel, and enqueuing into it then panics "send on closed channel". The
	// putGetBatch guard below converts that panic into a returned error for the
	// residual race where the store closes while this caller's context is live.
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var res batchGetItemData

	group := completion.NewGroup(1)
	item := &batchGetItem{hash: *hash, fields: bins, group: group, result: &res}

	if s.getBatcher != nil {
		if err := s.putGetBatch(ctx, item); err != nil {
			return nil, err
		}
	} else {
		// if the batcher is disabled, we still want to process the request in a go routine
		go func() {
			s.sendGetBatch([]*batchGetItem{item})
		}()
	}

	// One shared wait for the item, bounded so a wedged batcher (e.g. a stuck v8
	// batch op, or a dispatch fn that failed to signal) cannot pin this goroutine
	// for the life of the process. The legacy/validation callers thread a
	// deadline-less context down here, so ctx.Done() alone is not enough. A
	// non-positive batcherWait (e.g. a Store built without New) disables the
	// timeout arm — Group.Wait then waits on ctx/completion only — preserving the
	// original behaviour.
	if waitErr := group.Wait(ctx, s.batcherWait); waitErr != nil {
		// Do not read res on the error path: the dispatcher may still be writing
		// to the slot after we have given up waiting on it.
		if ctxErr := ctx.Err(); ctxErr != nil {
			prometheusTxMetaAerospikeMapErrors.WithLabelValues("Get", "ContextCanceled").Inc()
			return nil, ctxErr
		}

		prometheusTxMetaAerospikeMapErrors.WithLabelValues("Get", "BatchTimeout").Inc()
		return nil, errors.NewServiceUnavailableError("aerospike get batch did not complete within %s", s.batcherWait)
	}

	// group.Wait returned nil: the item has completed, so the slot is safe to read.
	if res.Err != nil {
		if e, ok := res.Err.(*errors.Error); ok {
			prometheusTxMetaAerospikeMapErrors.WithLabelValues("Get", e.Code().Enum().String()).Inc()
		} else {
			prometheusTxMetaAerospikeMapErrors.WithLabelValues("Get", "unknown").Inc()
		}
	} else {
		prometheusTxMetaAerospikeMapGet.Inc()
	}

	return res.Data, res.Err
}

// putGetBatch enqueues item into the get batcher, converting the
// "send on closed channel" panic — which go-batcher v2.0.6 raises when Put is
// called after Close — into a returned error. Store.Close closes the get batcher
// during shutdown while external callers (e.g. an in-flight block-validation
// goroutine in checkParentsExistOnChain) may still be calling Get. That race
// must abort the read, not crash the process.
func (s *Store) putGetBatch(ctx context.Context, item *batchGetItem) error {
	return safeBatcherPutCtx(s.getBatcher, ctx, item, "get")
}

// getTxFromBins reconstructs a Bitcoin transaction from Aerospike bin data.
// This internal method parses the binary transaction data stored in Aerospike
// bins and converts it back into a structured Bitcoin transaction object.
//
// The function handles:
//   - Version and locktime field extraction and validation
//   - Transaction data deserialization from binary format
//   - Error handling for malformed or missing data
//
// Parameters:
//   - bins: Aerospike BinMap containing transaction data fields
//
// Returns:
//   - *bt.Tx: Reconstructed Bitcoin transaction, or nil if error
//   - error: Any error encountered during reconstruction, including:
//   - Type conversion errors for version/locktime fields
//   - Missing required transaction data
//   - Malformed binary transaction data
func (s *Store) getTxFromBins(bins aerospike.BinMap) (tx *bt.Tx, err error) {
	versionUint32, err := safeconversion.IntToUint32(bins[fields.Version.String()].(int))
	if err != nil {
		return nil, errors.NewStorageError("invalid version", err)
	}

	locktimeUint32, err := safeconversion.IntToUint32(bins[fields.LockTime.String()].(int))
	if err != nil {
		return nil, errors.NewStorageError("invalid locktime", err)
	}

	tx = &bt.Tx{
		Version:  versionUint32,
		LockTime: locktimeUint32,
	}

	inputInterfaces, ok := bins[fields.Inputs.String()].([]interface{})
	if ok {
		tx.Inputs = make([]*bt.Input, len(inputInterfaces))

		for i, inputInterface := range inputInterfaces {
			input := inputInterface.([]byte)
			tx.Inputs[i] = &bt.Input{}

			_, err = tx.Inputs[i].ReadFromExtended(bytes.NewReader(input))
			if err != nil {
				return nil, errors.NewStorageError(errCouldNotReadInput, err)
			}
		}
	}

	outputInterfaces, ok := bins[fields.Outputs.String()].([]interface{})
	if ok {
		tx.Outputs = make([]*bt.Output, len(outputInterfaces))

		for i, outputInterface := range outputInterfaces {
			if outputInterface == nil {
				continue
			}

			tx.Outputs[i] = &bt.Output{}

			_, err = tx.Outputs[i].ReadFrom(bytes.NewReader(outputInterface.([]byte)))
			if err != nil {
				return nil, errors.NewStorageError(errCouldNotReadOutput, err)
			}
		}
	}

	return tx, nil
}

// asksBody reports whether bins asks for the transaction, its inputs or its outputs.
// fields.TxInpoints asks for none of them, although its expansion adds fields.Inputs, so an item
// whose Fields already hold that expansion still answers false.
func asksBody(bins []fields.FieldName) bool {
	return slices.Contains(bins, fields.Tx) || slices.Contains(bins, fields.Outputs) ||
		(slices.Contains(bins, fields.Inputs) && !slices.Contains(bins, fields.TxInpoints))
}

// addAbstractedBins expands the list of field names to include dependent fields.
// This internal method ensures that when certain abstracted fields are requested,
// all necessary underlying fields are also retrieved from the database.
//
// The function handles field dependencies such as:
//   - TxInpoints requires Inputs and External fields
//   - BlockIDs requires BlockHeights field
//   - Tx, Inputs and Outputs require Hold, so that the placeholder a removed or rolled back
//     transaction leaves is answered as not found rather than decoded as a transaction
//   - Creating and RollingBack require Hold, so that the record a rolled back create-first attempt
//     leaves, which carries no transaction data, is read as its markers alone: Creating,
//     RollingBack, Hold and the attempt token, whatever other fields were requested
//   - Creating and RollingBack require Reversed, so that a rollback whose spends are reversed
//     can be told apart without reading the transaction
//   - Other abstracted field mappings
//
// This abstraction layer allows callers to request high-level fields without
// needing to know the underlying storage implementation details.
//
// Parameters:
//   - bins: Original list of field names to retrieve
//
// Returns:
//   - []fields.FieldName: Expanded list including all dependent fields
func (s *Store) addAbstractedBins(bins []fields.FieldName) []fields.FieldName {
	// copy the bins slice to avoid modifying the original
	newBins := append([]fields.FieldName{}, bins...)

	// add missing bins
	if slices.Contains(newBins, fields.TxInpoints) {
		if !slices.Contains(newBins, fields.Inputs) {
			newBins = append(newBins, fields.Inputs)
			newBins = append(newBins, fields.External)
		}
	}

	if slices.Contains(newBins, fields.Tx) {
		if !slices.Contains(newBins, fields.Inputs) {
			newBins = append(newBins, fields.Inputs)
		}

		if !slices.Contains(newBins, fields.Outputs) {
			newBins = append(newBins, fields.Outputs)
		}

		if !slices.Contains(newBins, fields.Version) {
			newBins = append(newBins, fields.Version)
		}

		if !slices.Contains(newBins, fields.LockTime) {
			newBins = append(newBins, fields.LockTime)
		}

		if !slices.Contains(newBins, fields.External) {
			newBins = append(newBins, fields.External)
		}
	}

	if slices.Contains(newBins, fields.Outputs) {
		if !slices.Contains(newBins, fields.External) {
			newBins = append(newBins, fields.External)
		}
	}

	// A placeholder holds none of the body, so a read of the body needs the hold bin to say so.
	if asksBody(bins) && !slices.Contains(newBins, fields.Hold) {
		newBins = append(newBins, fields.Hold)
	}

	if slices.Contains(newBins, fields.Creating) || slices.Contains(newBins, fields.RollingBack) {
		if !slices.Contains(newBins, fields.Hold) {
			newBins = append(newBins, fields.Hold)
		}

		if !slices.Contains(newBins, fields.Reversed) {
			newBins = append(newBins, fields.Reversed)
		}

		if !slices.Contains(newBins, fields.Finalizing) {
			newBins = append(newBins, fields.Finalizing)
		}

		if !slices.Contains(newBins, fields.MarkOwed) {
			newBins = append(newBins, fields.MarkOwed)
		}
	}

	if slices.Contains(newBins, fields.BlockIDs) {
		if !slices.Contains(newBins, fields.BlockHeights) {
			newBins = append(newBins, fields.BlockHeights)
		}

		if !slices.Contains(newBins, fields.SubtreeIdxs) {
			newBins = append(newBins, fields.SubtreeIdxs)
		}
	}

	if slices.Contains(newBins, fields.Utxos) {
		if !slices.Contains(newBins, fields.TotalExtraRecs) {
			newBins = append(newBins, fields.TotalExtraRecs)
		}

		if !slices.Contains(newBins, fields.TotalUtxos) {
			newBins = append(newBins, fields.TotalUtxos)
		}
	}

	return newBins
}

// buildBatchRecords constructs the per-item aerospike BatchRead records for a
// BatchDecorate call: one aerospike.Key per item (digest of the tx hash) plus
// the expanded field-name set to read. It also records the expanded field set
// back onto each item (item.Fields) so the result-parsing pass knows which bins
// were requested. This is pure construction — no network I/O — which makes it
// the unit the allocation benchmark targets.
func (s *Store) buildBatchRecords(items []*utxo.UnresolvedMetaData, policy *aerospike.BatchReadPolicy, optionalFields []fields.FieldName) ([]aerospike.BatchRecordIfc, error) {
	batchRecords := make([]aerospike.BatchRecordIfc, len(items))

	// Most BatchDecorate calls request a uniform field set for every item:
	// callers either pass optionalFields or rely on the default and leave
	// item.Fields nil. Expand that shared set and convert it to wire names ONCE
	// and reuse the (read-only) results across every such item, instead of
	// re-expanding and re-allocating per item. Items that carry their own
	// item.Fields (the rare per-item path) are expanded individually below.
	//
	// The shared slices are only read downstream: the result-parsing pass ranges
	// over item.Fields, and the aerospike client only reads BatchRead BinNames
	// (it never sorts or mutates them in place), so sharing one backing array
	// across records is safe.
	sharedBins := optionalFields
	if len(sharedBins) == 0 {
		sharedBins = defaultDecorateBins
	}

	sharedExpanded := s.addAbstractedBins(sharedBins)
	sharedNames := withBodySkippedBin(fields.FieldNamesToStrings(sharedExpanded))

	for idx, item := range items {
		key, err := aerospike.NewKey(s.namespace, s.setName, item.Hash[:])
		if err != nil {
			return nil, errors.NewProcessingError("failed to init new aerospike key for txMeta", err)
		}

		expanded := sharedExpanded
		names := sharedNames

		if len(item.Fields) > 0 {
			// Item-specific field set: expand and convert it on its own.
			expanded = s.addAbstractedBins(item.Fields)
			names = withBodySkippedBin(fields.FieldNamesToStrings(expanded))
		}

		item.Fields = expanded

		// Add to batch
		batchRecords[idx] = aerospike.NewBatchRead(policy, key, names)
	}

	return batchRecords, nil
}

// defaultDecorateBins is the field set BatchDecorate reads when the caller
// requests none — optimized for common use cases without scripts. Services that
// need the full transaction (persister, API) explicitly request fields.Tx. Kept
// package-level so the common path does not re-allocate it per item.
var defaultDecorateBins = []fields.FieldName{fields.Fee, fields.SizeInBytes, fields.TxInpoints, fields.BlockIDs, fields.IsCoinbase, fields.Locked}

// BatchDecorate efficiently fetches metadata for multiple transactions.
// It optimizes database access by:
//   - Batching multiple queries
//   - Deduplicating requests
//   - Managing external storage access
//   - Handling partial responses
//
// Parameters:
//   - ctx: Context for cancellation
//   - items: Transactions to fetch
//   - fields: Optional fields to retrieve
func (s *Store) BatchDecorate(ctx context.Context, items []*utxo.UnresolvedMetaData, optionalFields ...fields.FieldName) error {
	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)
	// we only want to read from the master for tx metadata, due to blockIDs being updated
	// however we still want to read from the replica for the utxos in case of aerospike failures
	batchPolicy.ReplicaPolicy = aerospike.SEQUENCE

	policy := util.GetAerospikeBatchReadPolicy(s.settings)

	batchRecords, err := s.buildBatchRecords(items, policy, optionalFields)
	if err != nil {
		return err
	}

	if len(batchRecords) == 0 {
		return nil
	}

	err = s.batchOperate(batchPolicy, batchRecords)
	if err != nil {
		return errors.NewStorageError("error in aerospike map store batch records", err)
	}

	// Track external transaction fetches for debugging memory usage
	externalTxFetched := 0
	externalTxSkipped := 0

NEXT_BATCH_RECORD:
	for idx, batchRecord := range batchRecords {
		if err := batchRecord.BatchRec().Err; err != nil {
			items[idx].Data = nil

			if !subtree.CoinbasePlaceholderHashValue.Equal(items[idx].Hash) {
				if errors.Is(err, aerospike.ErrKeyNotFound) {
					items[idx].Err = errors.NewTxNotFoundError("%v not found", items[idx].Hash)
				} else {
					items[idx].Err = err
				}
			}

			continue // because there was an error for this batch item.
		}

		bins := batchRecord.BatchRec().Record.Bins

		items[idx].Data = &meta.Data{}

		if hold, _ := bins[fields.Hold.String()].(bool); hold {
			// A placeholder is answered as its markers. A caller that asked for the body and for
			// no marker expects a transaction, and there is none.
			if asksBody(items[idx].Fields) && !slices.Contains(items[idx].Fields, fields.Creating) &&
				!slices.Contains(items[idx].Fields, fields.RollingBack) {
				items[idx].Data = nil
				items[idx].Err = errors.NewTxNotFoundError("%s is the placeholder of a removed or rolled back transaction and carries no transaction", items[idx].Hash)

				continue
			}

			items[idx].Data.Creating = true
			items[idx].Data.RollingBack = true
			items[idx].Data.Hold = true
			items[idx].Data.Attempt, _ = bins[fields.Attempt.String()].([]byte)

			continue NEXT_BATCH_RECORD
		}

		// If the tx is external, we need to fetch it from the external store...
		var externalTx *bt.Tx

		// Check if we need the full external transaction (with all scripts)
		// TxInpoints can be computed without scripts using optimized parser
		needsFullExternalTx := false
		for _, field := range items[idx].Fields {
			if field == fields.Tx || field == fields.Inputs || field == fields.Outputs {
				needsFullExternalTx = true
				break
			}
		}

		external, ok := bins[fields.External.String()].(bool)

		// A record created below the checkpoint with utxostore_skipTxBodyBelowCheckpoint on holds no
		// inputs and carries the marker. It answers like a utxoset record without a body: Tx nil and
		// no inpoints, no error. An external record trimmed with more inputs than it keeps references
		// for carries the marker too: no inpoints, and fields.Tx answers the outputs-only transaction.
		// A missing inputs bin without the marker reads as before: an inpoints read fails, and
		// fields.Tx answers a transaction with no inputs.
		bodyless := bodyNotRetained(bins)

		if ok && external {
			if needsFullExternalTx {
				externalTxFetched++
				if externalTx, err = s.readExternalForFields(ctx, items[idx].Hash, items[idx].Fields, bins); err != nil {
					items[idx].Err = err

					continue // because there was an error reading the transaction from the external store.
				}
			} else {
				externalTxSkipped++
			}
		}

		for _, key := range items[idx].Fields {
			switch key {
			case fields.Tx:
				// If the tx is external, we already have it, otherwise we need to build it from the bins.
				if external {
					items[idx].Data.Tx = withoutParentOutputs(bins, externalTx)
				} else if !bodyless {
					tx, txErr := s.getTxFromBins(bins)
					if txErr != nil {
						items[idx].Err = classifyRecordError("invalid tx", txErr)

						continue NEXT_BATCH_RECORD // because there was an error building the transaction from the store.
					}

					items[idx].Data.Tx = withoutParentOutputs(bins, tx)
				}

			case fields.Inputs:
				// check that we are not also getting the tx, as this will be handled above
				if slices.Contains(items[idx].Fields, fields.Tx) {
					continue
				}

				// If the tx is external, we already have it, otherwise we need to build it from the bins.
				if external {
					items[idx].Data.Tx = withoutParentOutputs(bins, externalTx)
				} else if !bodyless {
					// Merge into whatever a sibling case already built, for the same
					// reason the fields.Outputs case below does: each case assigns
					// Data.Tx, so a caller asking for both without fields.Tx would
					// otherwise keep only whichever ran last.
					tx := items[idx].Data.Tx
					if tx == nil {
						tx = &bt.Tx{}
					}

					if inputInterfaces, ok := bins[fields.Inputs.String()].([]interface{}); ok {
						tx.Inputs = make([]*bt.Input, len(inputInterfaces))

						for i, inputInterface := range inputInterfaces {
							input := inputInterface.([]byte)
							tx.Inputs[i] = &bt.Input{}

							_, err = tx.Inputs[i].ReadFromExtended(bytes.NewReader(input))
							if err != nil {
								return errors.NewStorageError(errCouldNotReadInput, err)
							}
						}
					}

					items[idx].Data.Tx = withoutParentOutputs(bins, tx)
				}

			case fields.Outputs:
				// check that we are not also getting the tx, as this will be handled above
				if slices.Contains(items[idx].Fields, fields.Tx) {
					continue
				}

				// If the tx is external, we already have it, otherwise we need to build it from the bins.
				if external {
					items[idx].Data.Tx = withoutParentOutputs(bins, externalTx)
				} else {
					// Merge into whatever a sibling case already built rather than
					// replacing it. A caller asking for both fields.Inputs and
					// fields.Outputs without fields.Tx would otherwise get only
					// whichever case ran last, since each assigns Data.Tx. The
					// fields.Inputs case above merges for the same reason, so
					// neither order loses the other's work. No caller asks for both
					// today; this keeps it from being a trap.
					tx := items[idx].Data.Tx
					if tx == nil {
						tx = &bt.Tx{}
					}

					if outputInterfaces, ok := bins[fields.Outputs.String()].([]interface{}); ok {
						tx.Outputs = make([]*bt.Output, len(outputInterfaces))

						for i, outputInterface := range outputInterfaces {
							if outputInterface == nil {
								continue
							}

							// Record the failure against this item and move on, rather
							// than returning a function-level error. sendGetBatch fails
							// every waiter on a function-level error, so one corrupt
							// outputs bin would reject every unrelated parent in the
							// batch. This projection is read once per parent per input
							// of every transaction, so that blast radius is live.
							//
							// The fields.Inputs case above still aborts the batch. Left
							// alone deliberately: widening the blast-radius fix to a
							// pre-existing path is not this change's business, but it is
							// the same shape and worth a follow-up.
							outputBytes, isBytes := outputInterface.([]byte)
							if !isBytes {
								items[idx].Err = classifyRecordError(errCouldNotReadOutput,
									errors.NewProcessingError("output %d has type %T, want []byte", i, outputInterface))

								continue NEXT_BATCH_RECORD // because the stored outputs bin is malformed.
							}

							tx.Outputs[i] = &bt.Output{}

							if _, err = tx.Outputs[i].ReadFrom(bytes.NewReader(outputBytes)); err != nil {
								// A decode failure concerns our stored bytes, not consensus.
								// Preserve that class before classifyRecordError sees it.
								items[idx].Err = classifyRecordError(errCouldNotReadOutput,
									errors.NewStorageError(errCouldNotReadOutput, err))

								continue NEXT_BATCH_RECORD // because there was an error reading an output from the store.
							}
						}
					}

					// Version and LockTime are deliberately not set: this store's
					// fields.Outputs projection returns outputs only, where SQL's
					// also carries them. Nothing reads either off a prefetched
					// parent, and requesting the extra bins would defeat the point
					// of the narrow projection.
					items[idx].Data.Tx = tx
				}

			case fields.Fee:
				fee, ok := bins[key.String()].(int)
				if !ok {
					items[idx].Err = errors.NewStorageError("missing fee")

					continue NEXT_BATCH_RECORD // because there was an error reading the fee from the store.
				}

				items[idx].Data.Fee = uint64(fee) // nolint: gosec

			case fields.SizeInBytes:
				sizeInBytes, ok := bins[key.String()].(int)
				if !ok {
					items[idx].Err = errors.NewStorageError("missing size in bytes")

					continue NEXT_BATCH_RECORD // because there was an error reading the size in bytes from the store.
				}

				items[idx].Data.SizeInBytes = uint64(sizeInBytes) // nolint:gosec

			case fields.TxInpoints:
				if external {
					if bins[fields.Inputs.String()] != nil {
						items[idx].Data.TxInpoints, err = trimmedTxInpoints(bins)
						if err != nil {
							items[idx].Err = err
							continue NEXT_BATCH_RECORD
						}
						continue
					}
					// If we already fetched the full external tx (for fields.Tx or fields.Inputs), reuse it
					// Otherwise use optimized function that skips scripts (90%+ memory savings)
					if externalTx != nil {
						items[idx].Data.TxInpoints, err = subtree.NewTxInpointsFromTx(externalTx)
					} else {
						items[idx].Data.TxInpoints, err = s.GetTxInpointsFromExternalStore(ctx, items[idx].Hash)
					}
					if err != nil {
						// Preserve a storage fault instead of laundering it into a
						// consensus violation. errors.Is walks the whole wrap chain and
						// every downstream switch tests ErrTxInvalid first, so wrapping a
						// local blob-store failure in TxInvalid presents this node's own
						// bad disk as a proven invalid transaction — the misclassification
						// getExternalTransaction was fixed for. Only a genuine failure to
						// build inpoints from well-formed data is a transaction fault.
						items[idx].Err = classifyRecordError("could not process tx inpoints", err)

						continue NEXT_BATCH_RECORD // because there was an error processing the tx inpoints.
					}
				} else if !bodyless {
					txInpoints, err := processInputsToTxInpoints(bins)
					if err != nil {
						items[idx].Err = classifyRecordError("could not process input interfaces", err)

						continue NEXT_BATCH_RECORD // because there was an error reading the tx inpoints from the store.
					}

					items[idx].Data.TxInpoints = txInpoints
				}

			case fields.BlockIDs:
				res, err := processBlockIDs(bins)
				if err != nil {
					items[idx].Err = classifyRecordError("could not process block IDs", err)

					continue NEXT_BATCH_RECORD // because there was an error processing the block IDs.
				}

				items[idx].Data.BlockIDs = res

			case fields.BlockHeights:
				res, err := processBlockHeights(bins)
				if err != nil {
					items[idx].Err = classifyRecordError("could not process block heights", err)

					continue NEXT_BATCH_RECORD // because there was an error processing the block heights.
				}

				items[idx].Data.BlockHeights = res

			case fields.SubtreeIdxs:
				res, err := processSubtreeIdxs(bins)
				if err != nil {
					items[idx].Err = classifyRecordError("could not process subtree idxs", err)

					continue NEXT_BATCH_RECORD // because there was an error processing the subtree idxs.
				}

				items[idx].Data.SubtreeIdxs = res

			case fields.IsCoinbase:
				coinbaseBool, ok := bins[key.String()].(bool)
				if !ok {
					items[idx].Err = errors.NewStorageError("missing is coinbase")

					continue NEXT_BATCH_RECORD // because there was an error reading the is coinbase from the store.
				}

				items[idx].Data.IsCoinbase = coinbaseBool

			case fields.Utxos:
				res, err := s.processUTXOs(ctx, &items[idx].Hash, bins)
				if err != nil {
					items[idx].Err = classifyUTXOReadError(err)

					continue NEXT_BATCH_RECORD // because there was an error processing the utxos.
				}

				items[idx].Data.SpendingDatas = res

			case fields.Locked:
				// NOTE: not all records will have the locked field, so we need to check if it exists
				// for instance seeded nodes will not have the locked field for all records.
				lockedBool, ok := bins[key.String()].(bool)
				if ok {
					items[idx].Data.Locked = lockedBool
				} else {
					// if the locked field is not present, we assume it is not locked
					items[idx].Data.Locked = false
				}

			case fields.Conflicting:
				conflictingBool, ok := bins[key.String()].(bool)
				if ok {
					items[idx].Data.Conflicting = conflictingBool
				}

			case fields.Creating:
				creatingBool, ok := bins[key.String()].(bool)
				if ok {
					items[idx].Data.Creating = creatingBool
				}

			case fields.RollingBack:
				rollingBackBool, ok := bins[key.String()].(bool)
				if ok {
					items[idx].Data.RollingBack = rollingBackBool
				}

			case fields.Attempt:
				if attempt, ok := bins[key.String()].([]byte); ok {
					items[idx].Data.Attempt = attempt
				}

			case fields.Reversed:
				if reversed, ok := bins[key.String()].(bool); ok {
					items[idx].Data.Reversed = reversed
				}

			case fields.Finalizing:
				if finalizing, ok := bins[key.String()].(bool); ok {
					items[idx].Data.Finalizing = finalizing
				}

			case fields.MarkOwed:
				if markOwed, ok := bins[key.String()].(bool); ok {
					items[idx].Data.MarkOwed = markOwed
				}

			case fields.BlockSeen:
				if blockSeen, ok := bins[key.String()].(bool); ok {
					items[idx].Data.BlockSeen = blockSeen
				}

			case fields.ConflictingChildren:
				res, err := processConflictingChildren(bins)
				if err != nil {
					items[idx].Err = classifyRecordError("could not process conflicting children", err)

					continue NEXT_BATCH_RECORD // because there was an error processing the conflicting children.
				}

				items[idx].Data.ConflictingChildren = res

			case fields.UnminedSince:
				unminedSince, ok := bins[key.String()].(int)
				if ok {
					unminedSinceUint32, err := safeconversion.IntToUint32(unminedSince)
					if err != nil {
						items[idx].Err = errors.NewStorageError("invalid unmined since", err)

						continue NEXT_BATCH_RECORD // because there was an error processing the unmined since.
					}

					items[idx].Data.UnminedSince = unminedSinceUint32
				}

			case fields.CreatedAt:
				if v := bins[key.String()]; v != nil {
					switch t := v.(type) {
					case int:
						items[idx].Data.CreatedAt = int64(t)
					case int64:
						items[idx].Data.CreatedAt = t
					}
				}

			case fields.LanePosition:
				// Only written when a lane position was supplied, so an absent bin is
				// normal and leaves 0 (lane.None). The bin is a signed integer holding
				// the position bit for bit. An unexpected type is ignored rather than
				// failing the read.
				if v := bins[key.String()]; v != nil {
					switch t := v.(type) {
					case int:
						items[idx].Data.LanePosition = lane.FromSigned(int64(t))
					case int64:
						items[idx].Data.LanePosition = lane.FromSigned(t)
					default:
						s.logger.Warnf("[BatchDecorate][%s] ignoring lane position bin of unexpected type %T", items[idx].Hash, v)
					}
				}
			}
		}
	}

	prometheusTxMetaAerospikeMapGetMulti.Inc()
	prometheusTxMetaAerospikeMapGetMultiN.Add(float64(len(batchRecords)))

	// Log external transaction fetch statistics for memory usage debugging
	if externalTxFetched > 0 || externalTxSkipped > 0 {
		s.logger.Infof("[BatchDecorate] Processed %d items - External txs: %d fetched, %d skipped (fields didn't require fetch)", len(items), externalTxFetched, externalTxSkipped)
	}

	return nil
}

// processInputsToTxInpoints converts stored input data into transaction input points.
// This function processes the raw input data from Aerospike bins and reconstructs
// the transaction input references (previous transaction outputs being spent).
//
// The function:
//   - Extracts input data from the bins
//   - Reconstructs transaction inputs with previous output references
//   - Converts to TxInpoints format for metadata processing
//   - Handles malformed or missing input data
//
// Parameters:
//   - bins: Aerospike BinMap containing transaction input data
//
// Returns:
//   - meta.TxInpoints: Processed transaction input points
//   - error: Any error encountered during processing, including:
//   - Missing or malformed input data
//   - Invalid transaction input structure
//   - Data conversion errors
func processInputsToTxInpoints(bins aerospike.BinMap) (txInpoints subtree.TxInpoints, err error) {
	inputInterfaces, ok := bins[fields.Inputs.String()].([]interface{})
	if !ok {
		return txInpoints, errors.NewProcessingError("failed to get inputs")
	}

	tx := &bt.Tx{}
	tx.Inputs = make([]*bt.Input, len(inputInterfaces))

	for i, inputInterface := range inputInterfaces {
		input := inputInterface.([]byte)
		tx.Inputs[i] = &bt.Input{}

		_, err = tx.Inputs[i].ReadFromExtended(bytes.NewReader(input))
		if err != nil {
			return txInpoints, errors.NewProcessingError(errCouldNotReadInput, err)
		}
	}

	if txInpoints, err = subtree.NewTxInpointsFromInputs(tx.Inputs); err != nil {
		return txInpoints, errors.NewProcessingError("could not create tx inpoints from tx", err)
	}

	return txInpoints, nil
}

// processBlockIDs extracts and validates block ID data from Aerospike bins.
// This function processes the stored block ID information and converts it
// from the raw interface{} format to a properly typed uint32 slice.
//
// Block IDs represent the blocks that contain this transaction, supporting
// scenarios where a transaction may appear in multiple blocks during
// blockchain reorganizations.
//
// Parameters:
//   - bins: Aerospike BinMap containing block ID data
//
// Returns:
//   - []uint32: Array of block IDs containing this transaction
//   - error: Any error encountered during processing, including:
//   - Missing block ID data
//   - Invalid data format or type conversion errors
//   - Empty block ID arrays (when not expected)
func processBlockIDs(bins aerospike.BinMap) ([]uint32, error) {
	blockIDs, ok := bins[fields.BlockIDs.String()].([]interface{})
	if !ok {
		return []uint32{}, nil
	}

	if len(blockIDs) == 0 {
		return []uint32{}, nil
	}

	res := make([]uint32, len(blockIDs))

	for i, blockID := range blockIDs {
		blockIDInt, ok := blockID.(int)
		if !ok {
			return nil, errors.NewStorageError("failed to get block ID")
		}

		blockIDUint32, err := safeconversion.IntToUint32(blockIDInt)
		if err != nil {
			return nil, errors.NewStorageError("invalid block ID")
		}

		res[i] = blockIDUint32
	}

	return res, nil
}

// processBlockHeights extracts and validates block height data from Aerospike bins.
// This function processes the stored block height information and converts it
// from the raw interface{} format to a properly typed uint32 slice.
//
// Block heights represent the heights of the blocks that contain this transaction,
// supporting scenarios where a transaction may appear in multiple blocks during
// blockchain reorganizations.
//
// Parameters:
//   - bins: Aerospike BinMap containing block height data
//
// Returns:
//   - []uint32: Array of block heights containing this transaction
//   - error: Any error encountered during processing, including:
//   - Missing block height data
//   - Invalid data format or type conversion errors
//   - Empty block height arrays (when not expected)
func processBlockHeights(bins aerospike.BinMap) ([]uint32, error) {
	blockHeights, ok := bins[fields.BlockHeights.String()].([]interface{})
	if !ok {
		return nil, errors.NewStorageError("missing block heights")
	}

	if len(blockHeights) == 0 {
		return nil, nil
	}

	res := make([]uint32, len(blockHeights))

	for i, blockHeight := range blockHeights {
		blockHeightInt, ok := blockHeight.(int)
		if !ok {
			return nil, errors.NewStorageError("failed to get block height")
		}

		blockHeightUint32, err := safeconversion.IntToUint32(blockHeightInt)
		if err != nil {
			return nil, errors.NewStorageError("invalid block height")
		}

		res[i] = blockHeightUint32
	}

	return res, nil
}

// processSubtreeIdxs extracts and validates subtree index data from Aerospike bins.
// This function processes the stored subtree index information and converts it
// from the raw interface{} format to a properly typed int slice.
//
// Subtree indices represent the indices of the subtrees that contain this transaction,
// supporting scenarios where a transaction may appear in multiple subtrees during
// blockchain reorganizations.
//
// Parameters:
//   - bins: Aerospike BinMap containing subtree index data
//
// Returns:
//   - []int: Array of subtree indices containing this transaction
//   - error: Any error encountered during processing, including:
//   - Missing subtree index data
//   - Invalid data format or type conversion errors
//   - Empty subtree index arrays (when not expected)
func processSubtreeIdxs(bins aerospike.BinMap) ([]int, error) {
	subtreeIdxs, ok := bins[fields.SubtreeIdxs.String()].([]interface{})
	if !ok {
		return nil, errors.NewStorageError("missing subtree idxs")
	}

	if len(subtreeIdxs) == 0 {
		return nil, nil
	}

	res := make([]int, len(subtreeIdxs))

	for i, subtreeIdx := range subtreeIdxs {
		subtreeIdxInt, ok := subtreeIdx.(int)
		if !ok {
			return nil, errors.NewStorageError("failed to get subtree idx")
		}

		res[i] = subtreeIdxInt
	}

	return res, nil
}

// classifyUTXOReadError decides what class of error a failed UTXO read carries.
//
// ErrTxInvalid is a consensus verdict: isUnvalidatablePeerError treats it as a
// genuine consensus failure, so ValidateBlock persists the block as permanently
// invalid and flags the peer that served it. Nothing processUTXOs can discover
// justifies that. It only decodes a record this node wrote itself, so every way
// it can fail — a torn record, a failed fetch, a cancelled context, a key that
// would not build — means our own read went wrong, never that the transaction
// or the peer is at fault.
//
// So the rule is to preserve whatever class the error already carries, and hand
// out a consensus verdict only for an error that already is one. That keeps
// routine runtime events, above all context cancellation at shutdown, from
// permanently condemning a valid block.
func classifyUTXOReadError(err error) error {
	if errors.Is(err, errors.ErrTxInvalid) {
		return errors.NewTxInvalidError("could not process utxos", err)
	}

	return err
}

// processUTXOs extracts and processes UTXO data from Aerospike bins.
// This function handles the reconstruction of UTXO spending data from stored
// binary format, including handling of paginated records for large transactions.
//
// The function:
//   - Extracts total UTXO count and UTXO array data
//   - Converts binary UTXO data to SpendingData structures
//   - Handles extra UTXOs from child records (pagination)
//   - Manages nil entries for spent or invalid UTXOs
//
// Parameters:
//   - ctx: Context for cancellation and timeout control
//   - txid: Transaction ID for retrieving additional records
//   - bins: Aerospike BinMap containing UTXO data
//
// Returns:
//   - []*spendpkg.SpendingData: Array of UTXO spending data (may contain nil entries)
//   - error: Any error encountered during processing
func (s *Store) processUTXOs(ctx context.Context, txid *chainhash.Hash, bins aerospike.BinMap) ([]*spendpkg.SpendingData, error) {
	totalUtxos, ok := bins[fields.TotalUtxos.String()].(int)
	if !ok {
		return nil, errors.NewStorageError("failed to get totalUtxos")
	}

	utxos, ok := bins[fields.Utxos.String()].([]interface{})
	if !ok {
		// Every record this store writes carries a utxos bin, so a missing or
		// wrong-typed one is our own record being malformed — storage damage, not
		// evidence about the transaction. The extra-record reader classifies the
		// identical condition the same way.
		return nil, errors.NewStorageError("[processUTXOs] missing or malformed utxos bin (%T) on %s — torn or partially-applied record", bins[fields.Utxos.String()], txid.String())
	}

	spendingDatas := make([]*spendpkg.SpendingData, totalUtxos)

	for i, ui := range utxos {
		if i >= len(spendingDatas) {
			// The totalUtxos bin disagrees with the stored list, so this record is
			// torn or mis-keyed. Error rather than index past the end and panic.
			return nil, errors.NewStorageError("[processUTXOs][%s] record holds more outputs than totalUtxos says (%d of %d) — torn record", txid.String(), i, len(spendingDatas))
		}

		u, ok := ui.([]uint8)
		if ok && len(u) == 68 {
			spendingData, err := spendpkg.NewSpendingDataFromBytes(u[32:])
			if err != nil {
				return nil, errors.NewStorageError("failed to get spending data", err)
			}

			spendingDatas[i] = spendingData
		} else {
			spendingDatas[i] = nil
		}
	}

	// Add any extra UTXOs from child records...
	totalExtraRecs, ok := bins[fields.TotalExtraRecs.String()].(int)
	if ok {
		if err := s.getAllExtraUTXOs(ctx, txid, totalExtraRecs, spendingDatas); err != nil {
			return nil, err
		}
	}

	return spendingDatas, nil
}

// processConflictingChildren extracts and processes conflicting children data from Aerospike bins.
// This function handles the reconstruction of conflicting transaction child references
// from the stored binary format, supporting double-spend detection and conflict resolution.
//
// Conflicting children represent transactions that attempt to spend the same UTXOs,
// which is essential for managing blockchain reorganizations and double-spend scenarios.
//
// Parameters:
//   - bins: Aerospike BinMap containing conflicting children data
//
// Returns:
//   - []chainhash.Hash: Array of conflicting child transaction hashes
//   - error: Any error encountered during processing, including:
//   - Invalid hash format or length
//   - Data conversion errors
//   - Malformed conflicting children data
func processConflictingChildren(bins aerospike.BinMap) (conflictingChildren []chainhash.Hash, err error) {
	conflictingChildrenIfc, ok := bins[fields.ConflictingChildren.String()].([]interface{})
	if ok {
		conflictingChildren = make([]chainhash.Hash, len(conflictingChildrenIfc))

		for i, child := range conflictingChildrenIfc {
			childHash, ok := child.([]uint8)
			if !ok {
				return nil, errors.NewStorageError("failed to get conflicting child")
			}

			conflictingChildren[i] = chainhash.Hash(childHash)
		}
	}

	return conflictingChildren, nil
}

// getAllExtraUTXOs retrieves all UTXOs from the transaction's extra (paginated) child records
func (s *Store) getAllExtraUTXOs(ctx context.Context, txID *chainhash.Hash, totalExtraRecs int, spendingDatas []*spendpkg.SpendingData) error {
	if totalExtraRecs <= 0 {
		return nil
	}

	// Fetch each extra record
	for recordNum := 1; recordNum <= totalExtraRecs; recordNum++ {
		// Check context before each iteration
		select {
		case <-ctx.Done():
			return ctx.Err()
		default: // Empty default to prevent blocking
		}

		keySource := uaerospike.CalculateKeySourceInternal(txID, uint32(recordNum)) // nolint: gosec

		extraKey, err := aerospike.NewKey(s.namespace, s.setName, keySource)
		if err != nil {
			return errors.NewProcessingError("failed to create key for extra record", err)
		}

		policy := util.GetAerospikeReadPolicy(s.settings)

		extraRecord, err := s.client.Get(policy, extraKey, fields.Utxos.String())
		if err != nil {
			return errors.NewStorageError("failed to get extra record", err)
		}

		// Calculate the base offset for this pagination record
		baseOffset := recordNum * s.utxoBatchSize

		// How many outputs this record must hold. splitIntoBatches gives every
		// record a full batch except the last, which takes the remainder, so
		// the transaction's output count fixes the expected length exactly.
		remaining := len(spendingDatas) - baseOffset
		if remaining <= 0 {
			return errors.NewStorageError("[getAllExtraUTXOs][%s] extra record %d starts at offset %d, past the transaction's %d outputs — torn or mis-keyed record", txID.String(), recordNum, baseOffset, len(spendingDatas))
		}

		expected := min(remaining, s.utxoBatchSize)

		if applyErr := applyExtraRecordBins(txID, recordNum, extraRecord, baseOffset, spendingDatas, expected); applyErr != nil {
			return applyErr
		}
	}

	return nil
}

// applyExtraRecordBins interprets one fetched extra (paginated) record and
// writes the spend state it holds into the caller's slice.
//
// It is split from the fetch so the interpretation can be tested without an
// Aerospike container.
//
// The nil-record guard is defence in depth rather than the primary handling of
// a missing extra record. This client version reports an absent key as
// ErrKeyNotFound, which getAllExtraUTXOs already turns into a storage error
// before calling here, and it never hands back a nil BinMap (a record whose
// utxos bin is absent arrives with an empty map, and falls through to the
// malformed-bin branch below). The guard exists so that a client or wrapper
// that ever did return a nil record with no error would error here rather than
// panic on the deref.
func applyExtraRecordBins(txID *chainhash.Hash, recordNum int, extraRecord *aerospike.Record, baseOffset int, spendingDatas []*spendpkg.SpendingData, expectedCount int) error {
	if extraRecord == nil || extraRecord.Bins == nil {
		return errors.NewStorageError("[getAllExtraUTXOs][%s] extra record %d is missing — torn or partially-applied write", txID.String(), recordNum)
	}

	extraUtxos, ok := extraRecord.Bins[fields.Utxos.String()].([]interface{})
	if !ok {
		return errors.NewStorageError("[getAllExtraUTXOs][%s] extra record has a missing or malformed utxos bin (%T) at record %d — torn or partially-applied record", txID.String(), extraRecord.Bins[fields.Utxos.String()], recordNum)
	}

	return applyExtraRecordUTXOs(txID, recordNum, extraUtxos, baseOffset, spendingDatas, expectedCount)
}

// applyExtraRecordUTXOs writes the spend state held in one extra (paginated)
// record into the caller's slice.
//
// Whether an output is spent is consensus state, and here "no data" reads as
// UNSPENT. So anything unexpected in the record fails the read rather than
// being skipped: silently leaving a slot nil turns a spent output back into a
// spendable one, and a double-spend of it is then accepted with no error
// anywhere (issue 1440).
//
// Three element shapes are legitimate and must all keep working:
//
//   - nil — the output was never entered into the UTXO set because it is
//     provably unspendable (see utxo.ShouldStoreOutputAsUTXO: OP_FALSE
//     OP_RETURN in every era, plus bare OP_RETURN and oversized locking
//     scripts pre-Genesis). GetBinsToStore leaves those slots nil and the
//     Aerospike client round-trips them as a nil list element, so a large
//     transaction carrying a data output has nils in its extra records.
//   - 32 bytes — an unspent output: the utxo hash alone, no spending data.
//   - 68 bytes — a spent (or frozen) output: 32-byte utxo hash + 36-byte
//     spending data.
//
// All three correctly leave, or set, the caller's slot. Any other length, or a
// non-nil non-byte element, is a torn or partially-applied record.
//
// The element count is checked first, because a short list is the same hazard
// arriving from the other direction: the loop would simply never visit the
// missing offsets, leaving those slots nil, and nil reads as UNSPENT. Trailing
// nils survive the round trip (pinned by TestTrailingNilSlotsSurviveRoundTrip),
// so a healthy record ending in unspendable outputs still comes back at its
// full length and exact equality cannot misfire on it.
func applyExtraRecordUTXOs(txID *chainhash.Hash, recordNum int, extraUtxos []interface{}, baseOffset int, spendingDatas []*spendpkg.SpendingData, expectedCount int) error {
	if len(extraUtxos) != expectedCount {
		return errors.NewStorageError("[getAllExtraUTXOs][%s] extra record %d holds %d outputs, expected %d — truncated or over-long record", txID.String(), recordNum, len(extraUtxos), expectedCount)
	}

	for i, ui := range extraUtxos {
		offset := baseOffset + i
		if offset >= len(spendingDatas) {
			return errors.NewStorageError("[getAllExtraUTXOs][%s] extra record %d holds more outputs than the transaction has (offset %d of %d) — torn or mis-keyed record", txID.String(), recordNum, offset, len(spendingDatas))
		}

		if ui == nil {
			// Provably unspendable output, never stored as a UTXO. Slot stays nil.
			continue
		}

		u, ok := ui.([]uint8)
		if !ok {
			return errors.NewStorageError("[getAllExtraUTXOs][%s] extra record %d output is %T, not bytes, at offset %d — torn or partially-applied record", txID.String(), recordNum, ui, offset)
		}

		switch len(u) {
		case 32:
			// Unspent: hash only, no spending data. Slot stays nil.
		case 68:
			spendingData, err := spendpkg.NewSpendingDataFromBytes(u[32:])
			if err != nil {
				return errors.NewStorageError("failed to parse spending data from extra record", err)
			}

			spendingDatas[offset] = spendingData
		default:
			return errors.NewStorageError("[getAllExtraUTXOs][%s] extra record %d output %d is %d bytes, expected 32 (unspent) or 68 (spent) — torn or short record", txID.String(), recordNum, i, len(u))
		}
	}

	return nil
}

// PreviousOutputsDecorate fetches output data for transaction inputs.
// Uses batching to optimize retrieval of previous output data:
//   - Deduplicates requests for the same transaction
//   - Handles both internal and external storage
//   - Returns locking scripts and amounts
func (s *Store) PreviousOutputsDecorate(_ context.Context, tx *bt.Tx) error {
	items, err := decorateItems(tx)
	if err != nil {
		return err
	}

	group := completion.NewGroup(int32(len(items)))

	for _, item := range items {
		item.group = group
		// Guard the enqueue: Store.Close may have closed the outpoint batcher while
		// this caller is still decorating during shutdown. safeBatcherPut converts a
		// send-on-closed-channel panic into an error instead of crashing the process;
		// complete the item so the shared group wait below does not hang on it.
		if err := safeBatcherPut(s.outpointBatcher, item, "outpoint"); err != nil {
			item.complete(err)
		}
	}

	// One shared wait for the whole group, bounded so a wedged outpoint batcher
	// cannot pin this goroutine for the life of the process. This site never had
	// a ctx.Done() arm (the ctx param is unused), so wait on completion/timeout
	// only. A non-positive batcherWait disables the timeout arm, mirroring the
	// previous nil-timeoutCh (unbounded) behaviour.
	if waitErr := group.Wait(context.Background(), s.batcherWait); waitErr != nil {
		// Do not read item slots on the error path: the dispatcher may still be
		// writing to them after we have given up waiting.
		return errors.NewServiceUnavailableError("aerospike outpoint batch did not complete within %s", s.batcherWait)
	}

	// group.Wait returned nil: every item has completed, so every slot is safe to
	// read. Report the first failure found, matching the previous first-error
	// return behaviour.
	for _, item := range items {
		if item.result != nil {
			return item.result
		}
	}

	return nil
}

// decorateItems returns one item per parent that tx's undecorated inputs spend, each holding
// every such input. A batch reads a parent once per item it holds, and a consolidating
// transaction spends thousands of one parent's outputs: as one item per input, its inputs were
// spread over hundreds of batches, each reading the whole parent again.
func decorateItems(tx *bt.Tx) ([]*batchOutpoint, error) {
	items := make([]*batchOutpoint, 0, 1)

	// Built only once a second parent appears; most transactions spend one or two parents.
	var byParent map[chainhash.Hash]*batchOutpoint

	for i, input := range tx.Inputs {
		if input.PreviousTxScript != nil {
			// skip if the input already has a previous output script
			continue
		}

		parentHash := input.PreviousTxIDChainHash()
		if parentHash == nil {
			return nil, errors.NewTxInvalidError("[PreviousOutputsDecorate][%s] input %d has no previous txid", tx.TxIDChainHash().String(), i)
		}

		parent := *parentHash

		if n := len(items); n > 0 && items[n-1].parentTxID() == parent {
			items[n-1].outpoints = append(items[n-1].outpoints, input)
			continue
		}

		if item, ok := byParent[parent]; ok {
			item.outpoints = append(item.outpoints, input)
			continue
		}

		item := &batchOutpoint{outpoints: []*bt.Input{input}}
		items = append(items, item)

		if byParent == nil && len(items) == 2 {
			byParent = map[chainhash.Hash]*batchOutpoint{items[0].parentTxID(): items[0]}
		}

		if byParent != nil {
			byParent[parent] = item
		}
	}

	return items, nil
}

// BatchPreviousOutputsDecorate fetches previous output information for inputs across
// multiple transactions, fanning the per-tx decorations out across goroutines so the
// shared outpoint batcher fills by size from concurrent pushes instead of idling at
// its per-tx duration timer.
//
// A serial per-tx loop was correct but pathologically slow during legacy sync: a
// typical tx contributes ~2 inputs - far below OutpointBatcherSize - so each call
// waited the full OutpointBatcherDurationMillis before the batch fired, making wall
// time scale as O(N_tx * duration) - e.g. 2856 tx x 5 ms ~= 14 s observed in
// production.
//
// Fan-out is bounded by UtxoStore.OutpointBatcherSize to keep memory predictable
// on large blocks and to mirror the Phase 1 errgroup bound in the legacy caller
// (services/legacy/netsync/handle_block.go). Throughput is not affected by the
// bound: the actual ceiling is BatcherMaxConcurrent aerospike batches in flight,
// not the goroutine count, since producers are mostly parked on the shared completion group's Wait.
func (s *Store) BatchPreviousOutputsDecorate(ctx context.Context, txs []*bt.Tx) error {
	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(s.logger, g, s.settings.UtxoStore.OutpointBatcherSize)

	for _, tx := range txs {
		tx := tx
		g.Go(func() error {
			return s.PreviousOutputsDecorate(gCtx, tx)
		})
	}

	return g.Wait()
}

// externalOutpointReadContext stops a shared parent read once every caller
// waiting for that parent has cancelled. Legacy decorate items have no caller
// context, so their reads continue until the store closes.
func (s *Store) externalOutpointReadContext(items []*batchOutpoint) (context.Context, func()) {
	for _, item := range items {
		if item.ctx == nil {
			return s.ctx, func() {}
		}
	}

	ctx, cancel := context.WithCancel(s.ctx)
	var remaining atomic.Int64
	remaining.Store(int64(len(items)))
	stops := make([]func() bool, 0, len(items))
	for _, item := range items {
		stops = append(stops, context.AfterFunc(item.ctx, func() {
			if remaining.Add(-1) == 0 {
				cancel()
			}
		}))
	}

	return ctx, func() {
		for _, stop := range stops {
			stop()
		}
		cancel()
	}
}

func (s *Store) sendOutpointBatch(batch []*batchOutpoint) {
	// go-batcher recovers panics in this fn; complete every item on panic so a
	// crash mid-decoration cannot orphan the waiting submitters.
	defer func() {
		signalBatchPanic(recover(), batch, "sendOutpointBatch", s.logger, func(it *batchOutpoint, err error) {
			it.complete(err)
		})
	}()

	start := gocore.CurrentTime()
	defer func() {
		previousOutputsDecorateStat.AddTimeForRange(start, len(batch))
	}()

	laneShadow := s.laneShadow()

	var err error

	batchPolicy := util.GetAerospikeBatchPolicy(s.settings)
	// we only want to read from the master for tx metadata, due to blockIDs being updated
	// however we still want to read from the replica for the utxos in case of aerospike failures
	batchPolicy.ReplicaPolicy = aerospike.SEQUENCE

	policy := util.GetAerospikeBatchReadPolicy(s.settings)

	// Create a batch of records to read, with a max size of the batch
	batchRecords := make([]aerospike.BatchRecordIfc, 0, len(batch))
	batchRecordHashes := make([]chainhash.Hash, 0, len(batch))

	// One read per distinct parent, however many items spend it.
	itemsByParent := make(map[chainhash.Hash][]*batchOutpoint)
	// createdAt is read, and answered, only when a parent-output item is in the batch.
	var wantCreatedAt bool

	for _, item := range batch {
		wantCreatedAt = wantCreatedAt || item.parent != nil
		parentTxID := item.parentTxID()
		itemsByParent[parentTxID] = append(itemsByParent[parentTxID], item)
	}

	binNames := fields.FieldNamesToStrings(outpointReadBins(laneShadow, wantCreatedAt))

	// Create a batch of records to read from the txHashes
	for txHash := range itemsByParent {
		key, err := aerospike.NewKey(s.namespace, s.setName, txHash[:])
		if err != nil {
			for _, item := range batch {
				item.complete(errors.NewProcessingError("failed to init new aerospike key for txMeta", err))
			}

			return
		}

		// The outputs are what the caller uses. BlockHeights is read so external parents
		// can be reconstructed with the era-aware unspendable rule keyed to their
		// creation height, and so parent-output items can report it. The parent's
		// inputs, version and locktime are not read: nothing on this path uses them.
		// Hold is read so the data-less record that a rolled-back create-first attempt leaves for
		// its txid answers as a missing parent, not as a record with no outputs bin.
		// Hold is read so the data-less record that a rolled-back create-first attempt leaves for
		// its txid answers as a missing parent, not as a record with no outputs bin.
		record := aerospike.NewBatchRead(policy, key, binNames)

		// Add to batch records
		batchRecords = append(batchRecords, record)
		batchRecordHashes = append(batchRecordHashes, txHash)
	}

	// send the batch to aerospike
	err = s.batchOperate(batchPolicy, batchRecords)
	if err != nil {
		for _, item := range batch {
			item.complete(errors.NewStorageError("error in aerospike send outpoint batch records", err))
		}

		return
	}

	txs := make(map[chainhash.Hash]*bt.Tx, len(batchRecords))
	txErrors := make(map[chainhash.Hash]error)
	// Per parent: whether its output list came from an external blob, and the
	// block heights recorded for it (nil when the bin could not be parsed; see
	// heightErrors).
	txExternal := make(map[chainhash.Hash]bool, len(batchRecords))
	txHeights := make(map[chainhash.Hash][]uint32, len(batchRecords))
	heightErrors := make(map[chainhash.Hash]error)
	// Per parent: its createdAt, which the validator gives the child's create (utxo.WithCreatedAfter).
	var txCreatedAt map[chainhash.Hash]int64
	// Per parent, with lane positions on: its own lane position, for the validator to copy onto the
	// child. A parent with none, or a bin that does not parse, is left out and answers zero. And
	// the coinbases, for the lanes shadow; a bin that does not parse answers false.
	var (
		txLanes     map[chainhash.Hash]uint64
		txCoinbases map[chainhash.Hash]bool
		// the parents that still carry the unmined marker, read with lane positions on only
		txUnmined map[chainhash.Hash]bool
	)

	// External parents whose 2.0 files were read by position, answered after the loop.
	var indexed []*indexedParent

	// Process the batch records
	for idx, batchRecordIfc := range batchRecords {
		previousTxHash := batchRecordHashes[idx]

		batchRecord := batchRecordIfc.BatchRec()
		if batchRecord.Err != nil {
			if errors.Is(batchRecord.Err, aerospike.ErrKeyNotFound) {
				txErrors[previousTxHash] = errors.NewTxNotFoundError("could not find transaction %s in aerospike", previousTxHash.String(), batchRecord.Err)
			} else {
				txErrors[previousTxHash] = errors.NewProcessingError("error in aerospike get outpoint batch record", batchRecord.Err)
			}

			continue
		}

		bins := batchRecord.Record.Bins

		// A hold carries no transaction. A child that spends its txid has no parent to read, which
		// is what a missing record means to the caller, a definite not found that it can defer or
		// park, and not a fault of this node's storage.
		if hold, _ := bins[fields.Hold.String()].(bool); hold {
			txErrors[previousTxHash] = errors.NewTxNotFoundError("transaction %s is held by a rolled back create-first attempt and carries no outputs", previousTxHash.String())

			continue
		}

		var previousTx *bt.Tx

		blockHeights, heightsErr := processBlockHeights(bins)
		if heightsErr != nil {
			heightErrors[previousTxHash] = heightsErr
		} else {
			txHeights[previousTxHash] = blockHeights
		}

		if createdAt, ok := bins[fields.CreatedAt.String()].(int); ok && wantCreatedAt {
			if txCreatedAt == nil {
				txCreatedAt = make(map[chainhash.Hash]int64, len(batchRecords))
			}

			txCreatedAt[previousTxHash] = int64(createdAt)
		}

		if position, ok := lanePositionFromBins(bins); laneShadow && ok {
			if txLanes == nil {
				txLanes = make(map[chainhash.Hash]uint64, len(batchRecords))
			}

			txLanes[previousTxHash] = position
		}

		// Only outpointLaneBins asks for the flag, so it is read with lane positions on and no other time.
		if coinbase, _ := bins[fields.IsCoinbase.String()].(bool); coinbase {
			if txCoinbases == nil {
				txCoinbases = make(map[chainhash.Hash]bool)
			}

			txCoinbases[previousTxHash] = true
		}

		if bins[fields.UnminedSince.String()] != nil {
			if txUnmined == nil {
				txUnmined = make(map[chainhash.Hash]bool)
			}

			txUnmined[previousTxHash] = true
		}

		external, ok := bins[fields.External.String()].(bool)
		if ok && external {
			txExternal[previousTxHash] = true

			// Resolve the parent's creation-height era so the reconstruction
			// applies the same unspendable rule create used. A missing/empty
			// BlockHeights (unmined parent) yields the Genesis activation height
			// (post-Genesis), which only ever over-retains — never over-excludes.
			creationHeight := creationHeightFromBlockHeights(blockHeights, s.settings.ChainCfgParams.GenesisActivationHeight)

			// A 2.0 file is read by position, only the outputs these items ask for. Its items are
			// answered after the loop, once the utxo hashes of every such parent in the batch are
			// read in one go to check those outputs against.
			// Both reads open the file under one context, cancelled once every caller waiting for this
			// parent has cancelled.
			var (
				indexedOutputs      indexedOutputs
				handled             bool
				indexedErr, readErr error
				outputs             *externalOutputs
			)

			func() {
				readCtx, stopRead := s.externalOutpointReadContext(itemsByParent[previousTxHash])
				defer stopRead()

				var opened *openedExternal

				indexedOutputs, handled, opened, indexedErr = s.indexedParentOutputs(readCtx, previousTxHash, creationHeight, itemsByParent[previousTxHash])
				if handled && indexedErr != nil && readCtx.Err() == nil {
					// A fault in the 2.0 file's index or in reading by position: the whole read does
					// not use the index.
					s.logger.Warnf("[sendOutpointBatch][%s] the 2.0 file could not be read by position, so the parent is read whole: %v", previousTxHash.String(), indexedErr)
					countExternalOutputRead("indexed_fault_whole")

					handled, indexedErr = false, nil
				}

				if !handled {
					outputs, readErr = s.externalParentOutputsFrom(readCtx, previousTxHash, creationHeight, opened)
				}
			}()

			if handled {
				indexed = append(indexed, &indexedParent{
					txid: previousTxHash, items: itemsByParent[previousTxHash], outputs: indexedOutputs, readErr: indexedErr,
					creationHeight: creationHeight, heights: blockHeights, heightsErr: heightsErr,
					lane: txLanes[previousTxHash], coinbase: txCoinbases[previousTxHash], unmined: txUnmined[previousTxHash],
					createdAt: txCreatedAt[previousTxHash],
				})

				continue
			}

			// The parent's kept outputs go into a table and one script slab rather than
			// a decoded transaction: a fan-out parent of 180,000 outputs was about half a
			// million objects per decode, which on a block spending from many of them
			// kept the garbage collector running back to back.

			// Its items are answered now and the parent dropped, so a batch holds at most one
			// parent the cache does not, beyond the scripts its answers hand to the inputs (a
			// script of 64 KiB or more is shared with the parent's allocation, so it lives as
			// long as the input holding it). Held until the batch ended, every parent the cache had
			// evicted stayed live once per batch that read it: about 12,000 copies of 250 KB
			// parents on mainnet-aero at block 823,236.
			completeExternalItems(itemsByParent[previousTxHash], previousTxHash, wholeParent(outputs), readErr,
				blockHeights, heightsErr, txLanes[previousTxHash], txCoinbases[previousTxHash], txUnmined[previousTxHash], txCreatedAt[previousTxHash])

			continue
		} else {
			previousTx, err = outputsFromBins(bins)
			if err != nil {
				txErrors[previousTxHash] = classifyRecordError("invalid tx", err)

				continue
			}
		}

		txs[previousTxHash] = previousTx
	}

	s.completeIndexedParents(batchPolicy, indexed)

	// Now we have all the txs, we can decorate the outpoints. An external parent's items were
	// answered when it was read.
	for _, batchItem := range batch {
		parentTxID := batchItem.parentTxID()

		if txExternal[parentTxID] {
			continue
		}

		if batchItem.parent != nil {
			batchItem.answer = parentOutputAnswer(batchItem.parent.Vout, txs[parentTxID], txErrors[parentTxID],
				false, txHeights[parentTxID], heightErrors[parentTxID])
			if batchItem.answer.Err == nil {
				batchItem.answer.LanePosition = txLanes[parentTxID]
				batchItem.answer.IsCoinbase = txCoinbases[parentTxID]
				batchItem.answer.Unmined = txUnmined[parentTxID]
				batchItem.answer.CreatedAt = txCreatedAt[parentTxID]
			}

			batchItem.complete(nil)

			continue
		}

		previousTx := txs[parentTxID]
		if previousTx == nil {
			if err, ok := txErrors[parentTxID]; ok {
				batchItem.complete(err)
			} else {
				batchItem.complete(errors.NewTxNotFoundError("previous tx not found: %v", parentTxID))
			}

			continue
		}

		// Guard the output index: a corrupt/short Outputs slice (or a nil-padded
		// entry from OP_RETURN removal) would otherwise panic here and, because
		// go-batcher recovers the panic, orphan every remaining item in the batch.
		//
		// This is deliberately the one TxInvalid left on this read path, and the
		// only one that can be. Every other failure above is this node failing to
		// read back its own stored bytes, which says nothing about the block; this
		// one compares the child's claim against the parent and so can genuinely
		// establish that the child is invalid. Reclassifying it would leave the
		// store unable to report a real consensus violation at all, and a
		// genuinely invalid spend would stall catchup indefinitely instead of
		// being rejected.
		//
		// The caveat is that it is only as trustworthy as the parent read beneath
		// it. Here that read is the inline bins, which are not re-hashed, so
		// corruption that yields a short output list still arrives here and is
		// reported as a proven violation.
		batchItem.complete(decorateInputs(batchItem.outpoints, parentTxID, func(vout uint32) *bt.Output {
			if int(vout) >= len(previousTx.Outputs) {
				return nil
			}

			return previousTx.Outputs[vout]
		}))
	}

	prometheusTxMetaAerospikeMapGetMulti.Inc()
	prometheusTxMetaAerospikeMapGetMultiN.Add(float64(len(batchRecords)))
}

// completeExternalItems answers every item of one external parent from its outputs, read once
// for the whole batch. outputs is nil when the read failed with readErr. lane, coinbase and unmined
// are the parent's own lane position, coinbase flag and unmined marker, for parent-output items.
func completeExternalItems(items []*batchOutpoint, parentTxID chainhash.Hash, outputs externalOutputSource, readErr error,
	heights []uint32, heightsErr error, lane uint64, coinbase, unmined bool, createdAt int64) {
	// Across every item, so the inputs of all the batch's transactions that spend one outpoint
	// share one copy of its script (see oncePerIndex for which scripts).
	var outputAt func(vout uint32) *bt.Output
	if outputs != nil {
		outputAt = outputs.oncePerIndex()
	}

	for _, item := range items {
		if item.parent != nil {
			item.answer = externalParentOutputAnswer(item.parent.Vout, outputs, readErr, heights, heightsErr)
			if item.answer.Err == nil {
				item.answer.LanePosition = lane
				item.answer.IsCoinbase = coinbase
				item.answer.Unmined = unmined
				item.answer.CreatedAt = createdAt
			}

			item.complete(nil)

			continue
		}

		switch {
		case readErr != nil:
			item.complete(readErr)
		case outputs == nil:
			item.complete(errors.NewTxNotFoundError("previous tx not found: %v", parentTxID))
		default:
			// The same TxInvalid as an inline parent's bounds and nil checks. A full-transaction
			// blob was re-hashed against its key; an outputs-only blob was checked only for the
			// txid it declares, so a corrupt one that drops an output is still reported here as
			// a missing index.
			item.complete(decorateInputs(item.outpoints, parentTxID, outputAt))
		}
	}
}

// decorateInputs writes each input's previous value and script from outputAt, which returns nil
// for an index the parent has no output at. Every input it can fill is filled, as when each
// input was its own item, and the first missing index is returned as TxInvalid.
func decorateInputs(inputs []*bt.Input, parentTxID chainhash.Hash, outputAt func(vout uint32) *bt.Output) error {
	var firstErr error

	for _, input := range inputs {
		output := outputAt(input.PreviousTxOutIndex)
		if output == nil {
			if firstErr == nil {
				firstErr = errors.NewTxInvalidError("previous tx %s has no output at index %d", parentTxID.String(), input.PreviousTxOutIndex)
			}

			continue
		}

		input.PreviousTxSatoshis = output.Satoshis
		input.PreviousTxScript = output.LockingScript
	}

	return firstErr
}

// outpointsCacheKey keys externalOutputsCache. preGenesis matches the era
// ShouldStoreOutputAsUTXO applies to the creation height.
type outpointsCacheKey struct {
	txid       chainhash.Hash
	preGenesis bool
}

// creationHeightFromBlockHeights returns the era height used to reconstruct an
// externally-stored parent's spendable outputs: the earliest block the tx was
// mined in. An unmined parent (no recorded block heights) falls back to the
// Genesis activation height (post-Genesis). On production networks this is exact
// — a live unmined parent is always post-Genesis. On low-activation networks
// (regtest and stn both activate at 100) the fallback can misclassify a pre-Genesis
// unmined parent as post-Genesis; this only over-retains a provably-unspendable
// output (never over-excludes a spendable one), so it is safe and accepted.
// externalOutputsCache keys each copy by era, so a read for one era never
// receives the copy built for the other.
func creationHeightFromBlockHeights(blockHeights []uint32, genesisActivationHeight uint32) uint32 {
	minHeight := uint32(0)
	found := false

	for _, h := range blockHeights {
		if !found || h < minHeight {
			minHeight, found = h, true
		}
	}

	if !found {
		return genesisActivationHeight
	}

	return minHeight
}

// readExternalForFields reads an external parent for BatchDecorate in the shape the
// requested fields need, as expanded by addAbstractedBins. fields.Outputs without
// fields.Inputs asks for the parent's outputs only. That read goes through
// externalParentOutputs, the outpoint lookups' read and cache: inputs dropped and
// provably unspendable outputs nil, as ParentOutputsForValidation answers them. A
// field set with fields.Inputs takes the full-transaction read,
// GetTxFromExternalStore; fields.Tx and fields.TxInpoints both expand to it.
func (s *Store) readExternalForFields(ctx context.Context, hash chainhash.Hash, requested []fields.FieldName, bins aerospike.BinMap) (*bt.Tx, error) {
	// requested is the expanded set: fields.Tx and fields.TxInpoints both add fields.Inputs.
	if slices.Contains(requested, fields.Inputs) {
		return s.GetTxFromExternalStore(ctx, hash)
	}

	// The era decides which outputs create left out of the UTXO set. With no usable
	// heights the read falls back to post-Genesis, which only ever keeps an output,
	// never drops a spendable one (see creationHeightFromBlockHeights). The cache keys
	// that copy as post-Genesis, so a read for a pre-Genesis parent never receives it.
	blockHeights, _ := processBlockHeights(bins)
	creationHeight := creationHeightFromBlockHeights(blockHeights, s.settings.ChainCfgParams.GenesisActivationHeight)

	outputs, err := s.externalParentOutputs(ctx, hash, creationHeight)
	if err != nil {
		return nil, err
	}

	return outputs.tx(), nil
}

func (s *Store) GetTxFromExternalStore(ctx context.Context, previousTxHash chainhash.Hash) (*bt.Tx, error) {
	ctx, _, _ = tracing.Tracer("aerospike").Start(ctx, "GetTxFromExternalStore",
		tracing.WithHistogram(prometheusTxMetaAerospikeMapGetExternal),
	)

	if s.externalTxCache != nil {
		return s.externalTxCache.GetOrSet(previousTxHash, func() (*bt.Tx, bool, error) {
			tx, err := s.getExternalTransaction(ctx, previousTxHash)
			if err != nil {
				return nil, false, err
			}

			return tx, true, nil
		})
	}

	return s.getExternalTransaction(ctx, previousTxHash)
}

// getExternalTransaction reads the full transaction stored externally under
// previousTxHash, with its scripts in one allocation sized to the blob where the
// store can say how long the blob is. See decodeOwnTxBlob.
func (s *Store) getExternalTransaction(ctx context.Context, previousTxHash chainhash.Hash) (*bt.Tx, error) {
	tx, _, err := s.readExternalTransaction(ctx, previousTxHash, true)

	return tx, err
}

// readExternalTransaction reads the transaction stored externally under
// previousTxHash. sizeToBlob selects decodeOwnTxBlob's exact allocation for a
// FileTypeTx blob; without it each script is read through go-bt's incremental read.
func (s *Store) readExternalTransaction(ctx context.Context, previousTxHash chainhash.Hash, sizeToBlob bool) (*bt.Tx, int, error) {
	fileType := fileformat.FileTypeTx

	// Stream parse from external store rather than reading the whole blob into a
	// byte slice first, so the raw bytes are not held alongside the parsed tx for
	// the duration of the parse. Note that the FileTypeTx branch below transiently
	// re-creates a buffer the size of the standard serialization when it re-hashes
	// the parsed tx (TxIDChainHash goes via tx.Bytes(), which is smaller than the
	// extended form the blob is stored in), so the peak-memory saving does not
	// hold for that branch.
	reader, err := s.externalStore.GetIoReader(ctx, previousTxHash[:], fileType)
	if err != nil {
		// Fall back to the outputs-only blob only when the full transaction is
		// genuinely absent. Falling back on ANY error sent real read failures — a
		// permission or I/O error, a context deadline, an S3 throttle, and the
		// pruner's delete-then-write window that motivates the re-hash below — down
		// the weaker path, where the only key check is a self-declared txid rather
		// than a re-hash. It did so silently: a present-but-unreadable tx blob
		// alongside a valid outputs blob returned a zero-input transaction whose
		// txid is not the key, with no error at all, which BatchDecorate then
		// handed to fields.Tx and fields.Inputs consumers. Absence is the only
		// condition the outputs blob legitimately covers. Every blob backend
		// distinguishes the two: memory, s3 and file all return ErrNotFound for a
		// missing blob and a StorageError for a failed read.
		if !errors.Is(err, errors.ErrNotFound) {
			return nil, 0, errors.NewStorageError("[GetTxFromExternalStore][%s] could not read tx from external store", previousTxHash.String(), err)
		}

		fileType = fileformat.FileTypeOutputs

		reader, err = s.externalStore.GetIoReader(ctx, previousTxHash[:], fileType)
		if err != nil {
			return nil, 0, errors.NewStorageError("[GetTxFromExternalStore][%s] could not get tx from external store", previousTxHash.String(), err)
		}
	}
	defer reader.Close()

	tx := &bt.Tx{}

	// arenaLen stays 0 unless the decode below draws the scripts from one arena.
	arenaLen := 0

	// Measured before the buffered reader below consumes anything.
	blobLen, blobLenKnown := 0, false
	if sizeToBlob && fileType == fileformat.FileTypeTx {
		if blobLen, blobLenKnown, err = remainingBlobBytes(reader); err != nil {
			return nil, 0, errors.NewStorageError("[GetTxFromExternalStore][%s] could not size tx blob", previousTxHash.String(), err)
		}
	}

	// Use buffered reader for all file types to reduce syscalls
	bufferedReader := bufio.NewReader(reader)

	if fileType == fileformat.FileTypeTx {
		// Stream parse directly from buffered reader. A parse failure here is a
		// storage fault, not a transaction fault: the blob was written from our
		// own bytes, so bytes that no longer parse mean this node's stored copy is
		// truncated or torn — never evidence about the block or the peer that
		// served it. See the classification note on the re-hash below; a truncated
		// blob is the more likely corruption mode of the two.
		arenaLen = ownBlobArenaLen(blobLen, blobLenKnown)

		if err = decodeOwnTxBlob(tx, bufferedReader, blobLen, blobLenKnown); err != nil {
			return nil, 0, errors.NewStorageError("[GetTxFromExternalStore][%s] could not read tx from stream", previousTxHash.String(), err)
		}

		// Re-hash the reconstructed parent against the key it was fetched under
		// (issue 1439). The parent's outputs are consensus inputs to spend
		// validation: bytes that are the wrong bytes but still parse as a valid
		// transaction — a rotted or torn blob, a stale file from the pruner's
		// delete-then-write race, a mis-keyed return — would have the child's
		// signature checked against the wrong locking script and its value against
		// the wrong satoshis, silently. A body checksum cannot catch a
		// stale-but-intact file; only re-hashing against the requested outpoint
		// can. It must fail here rather than be cached: the caller memoizes by
		// txid, so one bad read would be re-served to every later spend of this
		// parent, and again after a restart because the source is on disk.
		//
		// What the check does NOT cover, stated plainly because the txid is a
		// narrower guarantee than "the blob is verified": the blob is written as
		// tx.ExtendedBytes(), but TxIDChainHash() hashes tx.Bytes(), the standard
		// serialization. Every input's PreviousTxSatoshis and PreviousTxScript
		// therefore sits outside the hash preimage, and no stored digest covers
		// those bytes, so corruption confined to them passes this check. What spend
		// validation reads here — this parent's own outputs — is covered. The
		// uncovered fields are consumed only by legacy netsync's
		// extendPerTxFallback, which reads a transaction back by its own txid and
		// copies them onto the in-block transaction.
		//
		// That used to be exploitable: the transaction was then IsExtended(), and
		// the validator's `extend := !tx.IsExtended()` skipped re-fetching the real
		// parent output, so both the script and fee checks ran against the
		// uncovered bytes. The validator now re-extends every transaction from the
		// store unconditionally, and block validation discards supplied
		// previous-output metadata before extending (GHSA-v76m-6vc7-g7c7), so
		// corruption confined to those fields no longer reaches either check — it
		// is overwritten before use. A digest over the stored form would still be
		// the complete answer, and remains a storage-format change out of scope
		// here. Legacy netsync still uses those fields to stamp subtree fees before
		// validation; that stamp is not a consensus check and may reflect corruption.
		//
		// A storage fault, never a transaction fault. The blob is written from our
		// own bytes under our own computed hash, so a mismatch can only mean this
		// node's stored bytes are wrong. TxInvalid would be read downstream as a
		// proven consensus violation — the block persisted invalid, its
		// descendants poisoned via the parent-invalid cascade, and the serving
		// peer flagged malicious — so a single flipped bit on local disk would
		// fork this node off the honest chain until someone manually revalidated.
		// The sibling failures in this function are classified the same way, for
		// the same reason.
		//
		// Deliberately no fallback to FileTypeOutputs on mismatch, even where that
		// blob exists and carries the same satoshis and locking script: it cannot
		// be re-hashed either, so trusting it here would reintroduce the
		// unverified-parent-outputs hazard in precisely the case where we have
		// positive evidence this node's stored bytes are wrong.
		//
		// Scope, and why each other read path is left alone. None of them can take
		// this check as it stands:
		//
		//   - FileTypeOutputs (below) reconstructs outputs only, with no inputs,
		//     version or locktime, so there is no body to hash. It gets the weaker
		//     self-declared-txid check documented there.
		//   - GetTxInpointsFromExternalStore reads the same FileTypeTx blob, so
		//     unlike the outputs file it does have a full body to hash. It is
		//     excluded on cost, not impossibility: the function exists to stream
		//     past every script and output and keep only the input references
		//     (a ~99% memory saving on a blob that is external precisely because
		//     it is large), and re-hashing means parsing the whole transaction,
		//     which is the thing it is built to avoid. The residual exposure is
		//     real and named here rather than implied: TxMetaFieldsForDecorate
		//     routes through this path, so a stale or mis-keyed blob yields the
		//     wrong parent set for that transaction. What that set drives is
		//     dependency bookkeeping — subtree parent-presence and ordering
		//     checks, and block assembly's ordering (Validator.go's
		//     sendToBlockAssembler) — never a script or value check, so it is a
		//     lower priority than the outputs rather than unreachable.
		//   - getTxFromBins (the inline path, for transactions small enough to live
		//     inside the Aerospike record) re-hashes correctly only for a record
		//     created from a complete transaction. For those the bins do round-trip
		//     faithfully: inputs and outputs are written once at create and never
		//     mutated afterwards, because spending touches the utxos/spentUtxos
		//     bins, not these. But a record seeded from a UTXO-set snapshot
		//     (cmd/seeder, cmd/seedimport) keeps no inputs and a nil hole at every
		//     output index already spent at snapshot time, so it cannot hash back to
		//     its key — and TxIDChainHash() panics on the nil output rather than
		//     returning a mismatch. (cmd/seeder's restoreCoinbaseInput is the one
		//     exception: it keeps a rebuilt coinbase input only when the result does
		//     hash to the key, and only when no output is missing.) See
		//     meta.Data.TxIsSerializable, which documents
		//     that shape and which the existing txid comparisons (e.g.
		//     services/asset/repository) gate on. So extending the re-hash inline is
		//     not a straight cost/benefit trade: it needs that predicate in front of
		//     it, and a benchmark, since inline parents are the common case and
		//     would take a double-SHA256 plus a full re-serialization on essentially
		//     every spend validation, whereas external parents are a size-gated
		//     minority sitting behind a ten-second cache.
		//
		// (The pruner reads FileTypeTx too, in pruner/pruner_service.go, but only to
		// collect input references for deletion bookkeeping — it never feeds
		// consensus. A stale or mis-keyed blob there would mis-target that
		// bookkeeping, which is a separate problem this check does not cover.)
		if actual := tx.TxIDChainHash(); !actual.Equal(previousTxHash) {
			return nil, 0, errors.NewStorageError("[GetTxFromExternalStore][%s] external tx does not hash to the key it was stored under (got %s) — stale, rotted or mis-keyed blob", previousTxHash.String(), actual.String())
		}
	} else {
		// As with the FileTypeTx branch, a parse failure is a storage fault: these
		// bytes were written from our own outputs, so bytes that no longer parse
		// mean this node's stored copy is wrong, not that the block or peer is.
		uw, err := utxopersister.NewUTXOWrapperFromReader(ctx, bufferedReader)
		if err != nil {
			return nil, 0, errors.NewStorageError("[GetTxFromExternalStore][%s] could not read outputs from reader", previousTxHash.String(), err)
		}

		// This blob cannot be re-hashed — it holds outputs only, so there is no
		// body to hash back to a txid — but it does carry a self-declared txid,
		// written from the same hash it is keyed under (see
		// StorePartialTransactionExternally). Comparing it is not cryptographic
		// and a rotted blob could carry a matching txid with corrupt outputs, so
		// this is strictly weaker than the FileTypeTx re-hash above. It does
		// however catch the stale-file and mis-keyed cases — the pruner's
		// delete-then-write race being the motivating one — which would otherwise
		// surface further downstream as "previous tx has no output at index N",
		// i.e. a consensus violation manufactured from a local fault.
		if !uw.TxID.Equal(previousTxHash) {
			return nil, 0, errors.NewStorageError("[GetTxFromExternalStore][%s] external outputs blob declares a different txid (got %s) — stale, rotted or mis-keyed blob", previousTxHash.String(), uw.TxID.String())
		}

		// Size the output slice from the highest index in the blob, bounded.
		//
		// u.Index is a raw uint32 read straight out of local storage with no
		// bound of its own (utxopersister.UTXOWrapper.NewUTXOFromReader), and the
		// slice below is sized to maxIndex+1. A single flipped bit in that field
		// therefore allocates up to 2^32 pointers, ~34 GB, and OOMs the node
		// instead of producing the storage fault this whole function exists to
		// produce. The neighbouring untrusted fields in this format are already
		// capped this way — the UTXO count and each script length both refuse to
		// pre-size from the claim — so the index was the gap.
		//
		// maxExternalOutputCount is the lower of a policy-derived correctness
		// ceiling and a fixed resource ceiling; see its doc comment. The resource
		// ceiling is the one that binds in practice, so unlike the derivation
		// alone this CAN reject a parent the node would otherwise accept: one
		// carrying an output index at or above ~16.7M. Such a parent needs
		// >144 MB of outputs on the wire and none is known to exist, but the
		// rejection is permanent if one ever does, because neither writer rewrites
		// an existing blob. That is the deliberate trade: a diagnosable stall on a
		// parent nobody has seen, against an OOM kill on a single flipped bit,
		// which is not diagnosable because the node is gone before it can report.
		//
		// This replaces a utxopersister.PadUTXOsWithNil call whose padded slice was
		// discarded after its length was read, so it also drops one full-size
		// throwaway allocation per external outputs read.
		var maxIndex uint32
		for _, u := range uw.UTXOs {
			if u.Index > maxIndex {
				maxIndex = u.Index
			}
		}

		if bound := maxExternalOutputCount(s.settings); uint64(maxIndex) >= bound {
			return nil, 0, errors.NewStorageError("[GetTxFromExternalStore][%s] external outputs blob declares output index %d, at or beyond the %d-slot reconstruction bound — rotted blob, or a parent larger than this node will rebuild", previousTxHash.String(), maxIndex, bound)
		}

		// maxIndex+1 unconditionally, including for an empty UTXO list: that is
		// what PadUTXOsWithNil returned for the same input (it starts maxIndex at
		// zero too), so an outputs blob with every output already pruned still
		// yields one nil slot rather than an empty slice. Downstream both read the
		// same — the outpoint decorator bounds-checks and nil-checks before use —
		// but keeping it identical means the bound is the only behaviour this
		// change introduces.
		tx.Outputs = make([]*bt.Output, int(maxIndex)+1)

		for _, u := range uw.UTXOs {
			lockingScript := bscript.NewFromBytes(u.Script)

			tx.Outputs[u.Index] = &bt.Output{
				Satoshis:      u.Value,
				LockingScript: lockingScript,
			}
		}
	}

	// Log transaction size for memory usage debugging
	if tx != nil && s.logger != nil {
		inputCount := len(tx.Inputs)
		outputCount := len(tx.Outputs)
		s.logger.Debugf("[GetTxFromExternalStore] Stream-parsed external tx %s: %d inputs, %d outputs", previousTxHash.String(), inputCount, outputCount)
	}

	return tx, arenaLen, nil
}

// decodeOwnTxBlob decodes a FileTypeTx blob this node wrote under the
// transaction's own txid. When the blob's length is known, every script is
// drawn from one arena of exactly that length, so the decode allocates the blob
// about once (issue 2176).
//
// The plain ReadFrom path grows each script buffer in 64KiB steps against the
// bytes that actually arrive (go-bt v2.7.3, bsv-blockchain/go-bt#187). That
// guards against a peer that declares a huge script and sends nothing, but
// costs a large script about five times its size in reallocation and copying:
// 457MB of allocation for a 91MB data-carrier output. The guard is not needed
// here. The blob is local, its length comes from the store, and the scripts in
// it can never add up to more than that length, so the arena never grows on a
// sound blob. Every other decode in this store keeps the incremental read, and
// so does a blob whose length is unknown or reported above go-bt's
// MaxArenaAlloc (1GiB). That cap bounds the up-front allocation; it is
// not a transaction size limit. The stored form is the extended serialization,
// which adds each input's previous script, so a valid transaction near the
// 1GB consensus limit could exceed it and would then just keep the old cost.
//
// What a corrupt blob costs. The arena itself is the blob's length B, at most
// 1GiB. A corrupt script length L that overruns the remaining bytes makes the
// arena grow once, to max(2B, B + L) with L at most 1GiB (go-bt refuses longer
// lengths before allocating), while the first slab is still referenced; the
// short read then fails as a storage fault. So the transient worst case is
// B + max(2B, B + 1GiB), which for B <= 1GiB is 2B + 1GiB: 3GiB at the cap. The
// incremental read would hold only the bytes that arrive.
//
// The scripts left in the arena share its slab, so any one of them keeps the
// whole blob alive. A child extends its input by pointing at the parent's
// output script (every PreviousTxScript extender does), so a 25-byte P2PKH change output left in the slab
// would let the child pin a 96MB parent for as long as the child lives. A
// parent's own small input scripts would likewise pin it for as long as the
// parent is cached. Every script shorter than half the blob, input and output
// alike, is therefore copied out after the decode. At most one script can be
// that large, and holding it keeps at most about twice its own size alive; a
// blob with no such script is garbage once this returns. The usual shape, one
// data carrier and small scripts, still allocates the blob about once. A blob
// with no large script (a fan-out of many small outputs, or several mid-sized
// ones) allocates the blob plus a copy of its scripts, but only the copies stay
// resident. For a fan-out the per-script read was already exact, so there the
// sized decode allocates more than it did, transiently.
// A caller that drops some scripts and keeps a large one must copy the large one
// out, or it keeps the dropped bytes alive; decodedExternalOutputs copies a kept
// script that sits in the decode's arena and keeps a large one the decode owns.
func decodeOwnTxBlob(tx *bt.Tx, r io.Reader, blobLen int, blobLenKnown bool) error {
	if ownBlobArenaLen(blobLen, blobLenKnown) == 0 {
		_, err := tx.ReadFrom(r)
		return err
	}

	if _, err := tx.ReadFromWithArena(r, bt.NewArena(blobLen)); err != nil {
		return err
	}

	for _, input := range tx.Inputs {
		if input != nil {
			input.UnlockingScript = detachSmallScript(input.UnlockingScript, blobLen)
			input.PreviousTxScript = detachSmallScript(input.PreviousTxScript, blobLen)
		}
	}

	for _, output := range tx.Outputs {
		if output != nil {
			output.LockingScript = detachSmallScript(output.LockingScript, blobLen)
		}
	}

	return nil
}

// detachSmallScript returns a copy of s outside the arena when s is shorter than
// half of the blobLen-byte blob it was decoded from, and s itself otherwise.
func detachSmallScript(s *bscript.Script, blobLen int) *bscript.Script {
	if s == nil || 2*len(*s) >= blobLen {
		return s
	}

	detached := bscript.Script(bytes.Clone(*s))

	return &detached
}

// ownBlobArenaLen is the arena size decodeOwnTxBlob uses for a blob of
// blobLen bytes, or 0 when it keeps go-bt's per-script read instead.
func ownBlobArenaLen(blobLen int, blobLenKnown bool) int {
	if !blobLenKnown || blobLen <= 0 || blobLen > bt.MaxArenaAlloc {
		return 0
	}

	return blobLen
}

// remainingBlobBytes returns how many bytes r has left to read, when r can say.
// The file blob store's reader can seek, so it can; the memory store's, and a
// file store's fallback to a remote long-term store, cannot, and known is then
// false. It leaves r where it found it, or returns an error.
func remainingBlobBytes(r io.Reader) (n int, known bool, err error) {
	seeker, ok := r.(io.Seeker)
	if !ok {
		return 0, false, nil
	}

	cur, err := seeker.Seek(0, io.SeekCurrent)
	if err != nil {
		// Some wrappers implement Seek only to report that they cannot.
		return 0, false, nil
	}

	end, err := seeker.Seek(0, io.SeekEnd)
	if err != nil {
		// Seek may have moved the offset before it failed; put it back.
		if _, rewindErr := seeker.Seek(cur, io.SeekStart); rewindErr != nil {
			return 0, false, rewindErr
		}

		return 0, false, nil
	}

	if _, err = seeker.Seek(cur, io.SeekStart); err != nil {
		return 0, false, err
	}

	if end < cur || end-cur > int64(math.MaxInt) {
		return 0, false, nil
	}

	return int(end - cur), true, nil
}

// GetTxInpointsFromExternalStore efficiently extracts TxInpoints from an external transaction
// by streaming and parsing only the input references (prevTxID + index), skipping all scripts and outputs.
// This provides massive memory savings (99%+) by avoiding loading potentially large output scripts into memory.
func (s *Store) GetTxInpointsFromExternalStore(ctx context.Context, txHash chainhash.Hash) (subtree.TxInpoints, error) {
	ctx, _, _ = tracing.Tracer("aerospike").Start(ctx, "GetTxInpointsFromExternalStore",
		tracing.WithHistogram(prometheusTxMetaAerospikeMapGetExternal),
	)

	// Stream from external store - don't load entire file into memory
	reader, err := s.externalStore.GetIoReader(ctx, txHash[:], fileformat.FileTypeTx)
	if err != nil {
		return subtree.TxInpoints{}, errors.NewStorageError("[GetTxInpointsFromExternalStore][%s] could not get tx from external store", txHash.String(), err)
	}
	defer reader.Close()

	// Parse only input references from stream, skipping all scripts and outputs
	// A storage fault, not a transaction fault, for the same reason as the parse
	// failures in getExternalTransaction above: this blob was written from our own
	// bytes, so bytes that no longer parse mean this node's stored copy is torn or
	// truncated — never evidence about the block or the peer that served it.
	inputs, err := txparse.ParseInputReferencesFromExtendedTx(reader)
	if err != nil {
		return subtree.TxInpoints{}, errors.NewStorageError("[GetTxInpointsFromExternalStore][%s] could not parse input references", txHash.String(), err)
	}

	s.logger.Debugf("[GetTxInpointsFromExternalStore] Streamed and parsed %d input references from external tx %s, skipped all scripts", len(inputs), txHash.String())

	return subtree.NewTxInpointsFromInputs(inputs)
}

// sendGetBatch processes a batch of get requests efficiently
func (s *Store) sendGetBatch(batch []*batchGetItem) {
	// go-batcher recovers panics raised in this fn, so without completing every
	// item (via batchGetItem.complete(), which writes its result slot and marks
	// the shared completion.Group) a panic (e.g. a malformed bin tripping an
	// unchecked type assertion in getTxFromBins) would orphan every waiter in
	// this batch and leak their goroutines permanently.
	defer func() {
		signalBatchPanic(recover(), batch, "sendGetBatch", s.logger, func(it *batchGetItem, err error) {
			it.complete(batchGetItemData{Err: err})
		})
	}()

	items := make([]*utxo.UnresolvedMetaData, 0, len(batch))

	for idx, item := range batch {
		items = append(items, &utxo.UnresolvedMetaData{
			Hash:   item.hash,
			Idx:    idx,
			Fields: item.fields,
		})
	}

	// BatchDecorate already retries internally up to the batch policy MaxRetries
	// within its TotalTimeout. The previous extra 3x retry-with-sleep loop here
	// stacked on top of that (worst case ~3 x TotalTimeout, observed ~15m),
	// turning a transient stall into a multi-minute pin of every waiting
	// submitter. Make a single attempt and surface the error.
	if err := s.BatchDecorate(s.ctx, items); err != nil {
		s.logger.Errorf("failed to get batch of txmeta: %v", err)

		for _, bItem := range batch {
			bItem.complete(batchGetItemData{Err: err})
		}

		return
	}

	for _, item := range items {
		// send the data back to the original caller
		batch[item.Idx].complete(batchGetItemData{
			Data: item.Data,
			Err:  item.Err,
		})
	}
}

// outpointReadBins is the bin list for one outpoint batch.
func outpointReadBins(laneShadow, wantCreatedAt bool) []fields.FieldName {
	bins := outpointBins
	if laneShadow {
		bins = outpointLaneBins
	}

	if wantCreatedAt {
		bins = append(slices.Clone(bins), fields.CreatedAt)
	}

	return bins
}

// The bins the outpoint batch reads from a parent's master record. The outputs are what the caller
// uses. BlockHeights is read so external parents can be reconstructed with the era-aware unspendable rule
// keyed to their creation height, and so parent-output items can report it. With lane positions on
// the parent's own lane position comes in the same read, for the validator to copy onto the child,
// and its coinbase flag, for the lanes shadow (utxo.ParentOutput.IsCoinbase), and its unmined marker
// (utxo.ParentOutput.Unmined). CreatedAt is added by outpointReadBins when a parent-output item is
// in the batch, for the validator to stamp the child after it (utxo.ParentOutput.CreatedAt).
var (
	outpointBins     = []fields.FieldName{fields.Outputs, fields.External, fields.BlockHeights, fields.Hold}
	outpointLaneBins = []fields.FieldName{fields.Outputs, fields.External, fields.BlockHeights, fields.Hold, fields.LanePosition, fields.IsCoinbase, fields.UnminedSince}
)

// lanePositionFromBins is the record's own lane position, and whether it has a readable one. The
// bin is a signed integer holding the position bit for bit.
func lanePositionFromBins(bins aerospike.BinMap) (uint64, bool) {
	switch t := bins[fields.LanePosition.String()].(type) {
	case int:
		return lane.FromSigned(int64(t)), true
	case int64:
		return lane.FromSigned(t), true
	default:
		return lane.None, false
	}
}
