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
	"time"

	"github.com/bsv-blockchain/aerospike-client-go/v8"
	"github.com/bsv-blockchain/go-batcher/v2/completion"
	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/uaerospike"
)

// SpendInputsWithLanePosition spends only tx's inputs at the given indexes, each slot naming
// position, and nothing else: no rollback, no counting. It stages what a validator that died
// partway through its spends leaves, for tests of two validators racing on one transaction.
func (s *Store) SpendInputsWithLanePosition(ctx context.Context, tx *bt.Tx, blockHeight uint32, position uint64, inputs ...int) ([]*utxo.Spend, error) {
	all, err := utxo.GetSpends(tx)
	if err != nil {
		return nil, err
	}

	group := completion.NewGroup(int32(len(inputs))) //nolint:gosec // a test's handful of inputs
	items := make([]*batchSpend, 0, len(inputs))
	spends := make([]*utxo.Spend, 0, len(inputs))

	for _, i := range inputs {
		item := &batchSpend{spend: all[i], blockHeight: blockHeight, group: group, lanePos: position}
		items = append(items, item)
		spends = append(spends, all[i])
	}

	s.enqueueSpendItems(ctx, items)

	if err := group.Wait(ctx, s.spendWaitTimeout()); err != nil {
		return nil, err
	}

	for _, sp := range spends {
		if sp.Err != nil {
			return spends, errors.NewProcessingError("spend of %s:%d", sp.TxID, sp.Vout, sp.Err)
		}
	}

	return spends, nil
}

// SetClient was implemented to facilitate testing
func (s *Store) SetClient(c *uaerospike.Client) {
	s.client = c
}

// SetBatchOperateFn was implemented to facilitate testing of error paths
// that require BatchOperate to fail without disrupting the rest of the client.
func (s *Store) SetBatchOperateFn(fn func(*aerospike.BatchPolicy, []aerospike.BatchRecordIfc) aerospike.Error) {
	s.batchOperateFn = fn
}

// SetShedWriteFn wraps each write of a shed rollback, named by its step: claim, take, free,
// reversed, hold or release. It lets a test lose a write or its answer, or act just before one.
func (s *Store) SetShedWriteFn(fn func(step string, write func() aerospike.Error) aerospike.Error) {
	s.shedWriteFn = fn
}

// SetClearHoldReadHook runs fn in ClearCreateFirstHold between its read of the record and its
// delete, so a test can change the record there.
func (s *Store) SetClearHoldReadHook(fn func()) {
	s.clearHoldReadHook = fn
}

// SetLockPutFn was implemented to facilitate testing of a creation lock write
// that fails for a reason other than the lock already being held.
func (s *Store) SetLockPutFn(fn func(*aerospike.WritePolicy, *aerospike.Key, ...*aerospike.Bin) aerospike.Error) {
	s.lockPutFn = fn
}

// SetLockDeleteFn was implemented to facilitate testing of the creation lock's
// release without a client.
func (s *Store) SetLockDeleteFn(fn func(*aerospike.WritePolicy, *aerospike.Key) (bool, aerospike.Error)) {
	s.lockDeleteFn = fn
}

// GetSettings was implemented to facilitate testing
func (s *Store) GetSettings() *settings.Settings {
	return s.settings
}

// SetSettings was implemented to facilitate testing
func (s *Store) SetSettings(v *settings.Settings) {
	s.settings = v
}

// SetNamespace was implemented to facilitate testing
func (s *Store) SetNamespace(v string) {
	s.namespace = v
}

// GetName was implemented to facilitate testing
func (s *Store) GetName() string {
	return s.setName
}

// SetName was implemented to facilitate testing
func (s *Store) SetName(v string) {
	s.setName = v
}

// GetUtxoBatchSize was implemented to facilitate testing
func (s *Store) GetUtxoBatchSize() int {
	return s.utxoBatchSize
}

// SetUtxoBatchSize was implemented to facilitate testing
func (s *Store) SetUtxoBatchSize(v int) {
	s.utxoBatchSize = v
}

// SetExternalStore was implemented to facilitate testing
func (s *Store) SetExternalStore(bs blob.Store) {
	s.externalStore = bs
}

// GetExternalStore was implemented to facilitate testing
func (s *Store) GetExternalStore() blob.Store {
	return s.externalStore
}

// SetBlockHeightRetention sets the blockHeightRetention for the store
func (s *Store) SetBlockHeightRetention(v uint32) {
	s.settings.GlobalBlockHeightRetention = v
}

// SetUtxoStoreBlockHeightRetentionAdjustment sets the UTXO store adjustment for testing
func (s *Store) SetUtxoStoreBlockHeightRetentionAdjustment(v int32) {
	s.settings.UtxoStore.BlockHeightRetentionAdjustment = v
}

// SetSubtreeValidationBlockHeightRetentionAdjustment sets the subtree validation adjustment for testing
func (s *Store) SetSubtreeValidationBlockHeightRetentionAdjustment(v int32) {
	s.settings.SubtreeValidation.BlockHeightRetentionAdjustment = v
}

// SetStoreBatcher was implemented to facilitate testing
func (s *Store) SetStoreBatcher(b batcherIfc[BatchStoreItem]) {
	s.storeBatcher = b
}

func (s *Store) SetExternalTxCache(c *util.ExpiringConcurrentCache[chainhash.Hash, *bt.Tx]) {
	s.externalTxCache = c
}

// ResetExternalCaches replaces the external-transaction caches with empty ones built from the
// store's settings, as New builds them, so a benchmark can read every parent cold again. No read
// may be in flight while it runs.
func (s *Store) ResetExternalCaches() {
	if !s.settings.UtxoStore.UseExternalTxCache {
		return
	}

	// The old caches are stopped, or each one's cleanup goroutine keeps it and its entries alive.
	if s.externalTxCache != nil {
		s.externalTxCache.Stop()
	}

	if s.externalOutputsCache != nil {
		s.externalOutputsCache.Stop()
	}

	if s.externalIndexCache != nil {
		s.externalIndexCache.Stop()
	}

	maxItems := s.settings.UtxoStore.ExternalTxCacheMaxItems
	s.externalTxCache = util.NewExpiringConcurrentCacheWithMaxSize[chainhash.Hash, *bt.Tx](10*time.Second, maxItems)
	s.externalOutputsCache = util.NewExpiringConcurrentCacheWithMaxWeight[outpointsCacheKey, *externalOutputs](10*time.Second,
		s.settings.UtxoStore.ExternalOutputsCacheMaxBytes, (*externalOutputs).heldBytes)
	s.externalIndexCache = util.NewExpiringConcurrentCacheWithMaxWeight[externalIndexKey, *outputIndex](externalIndexCacheTTL,
		externalIndexCacheMaxBytes, (*outputIndex).heldBytes)
}

// //////////////////////////////////////////////////////////////////////////////////////////////
// //////////////////////////////////////////////////////////////////////////////////////////////

// NewBatchStoreItem was implemented to facilitate testing
func NewBatchStoreItem(
	txHash *chainhash.Hash,
	isCoinbase bool,
	tx *bt.Tx,
	blockHeight uint32,
	blockIDs []uint32,
	lockTime uint32,
	group *completion.Group,
) *BatchStoreItem {
	return &BatchStoreItem{
		txHash:      txHash,
		isCoinbase:  isCoinbase,
		tx:          tx,
		blockHeight: blockHeight,
		blockIDs:    blockIDs,
		lockTime:    lockTime,
		group:       group,
	}
}

// GetTxHash was implemented to facilitate testing
func (i *BatchStoreItem) GetTxHash() *chainhash.Hash {
	return i.txHash
}

// SendDone was implemented to facilitate testing. It completes the item with
// the given error (CAS-guarded, exactly-once).
func (i *BatchStoreItem) SendDone(e error) {
	i.complete(e)
}

// RecvDone was implemented to facilitate testing. It waits for the item's
// completion group and returns the terminal result.
func (i *BatchStoreItem) RecvDone() error {
	if i.group != nil {
		_ = i.group.Wait(context.Background(), 0)
	}
	return i.result
}

// LockWriteFault runs the large-transaction create with its lock write failing with lockErr,
// and returns the error the store hands its caller. It lets a test in another package classify
// the store's real error rather than one built by hand. The store has no client, so an in-doubt
// lock write's release finds no lock to delete.
func LockWriteFault(lockErr aerospike.Error) error {
	tx := bt.NewTx()
	if err := tx.PayToAddress("1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa", 1000); err != nil {
		return err
	}

	tSettings := &settings.Settings{}
	tSettings.Aerospike.UseDefaultPolicies = true

	store := &Store{}
	store.SetSettings(tSettings)
	store.SetNamespace("test")
	store.SetLogger(ulogger.TestLogger{})
	store.SetLockPutFn(func(*aerospike.WritePolicy, *aerospike.Key, ...*aerospike.Bin) aerospike.Error {
		return lockErr
	})
	store.SetLockDeleteFn(func(*aerospike.WritePolicy, *aerospike.Key) (bool, aerospike.Error) {
		return false, nil
	})

	item := NewBatchStoreItem(tx.TxIDChainHash(), false, tx, 1, []uint32{1}, 0, completion.NewGroup(1))
	store.StoreTransactionExternally(context.Background(), item, [][]*aerospike.Bin{{}, {}})

	return item.RecvDone()
}
