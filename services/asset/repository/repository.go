// Package repository provides blockchain data access across multiple storage backends.
package repository

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"runtime"
	"sync"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	"github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/model"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/blockchain"
	"github.com/bsv-blockchain/teranode/services/blockvalidation"
	"github.com/bsv-blockchain/teranode/services/p2p"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/ulogger"
	"github.com/bsv-blockchain/teranode/util/health"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"golang.org/x/sync/semaphore"
)

// Interface defines blockchain data repository operations.
// It abstracts access to blocks, transactions, subtrees, and UTXO data across
// multiple storage backends (UTXO store, transaction store, subtree store, and
// block persister store).
type Interface interface {
	Health(ctx context.Context, checkLiveness bool) (int, string, error)
	GetTxMeta(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error)
	// GetTxBlockRefs returns only the block IDs and block heights recorded for a transaction (no body),
	// for callers that need where it was mined rather than what it is.
	GetTxBlockRefs(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error)
	// GetTxFundingRecord returns the body, coinbase flag, mined blocks, unmined height and the
	// conflicting and locked flags of a transaction, the fields an output-status answer reads.
	GetTxFundingRecord(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error)
	GetTransaction(ctx context.Context, hash *chainhash.Hash) ([]byte, error)
	GetBlockStats(ctx context.Context) (*model.BlockStats, error)
	GetBlockGraphData(ctx context.Context, periodMillis uint64) (*model.BlockDataPoints, error)
	GetTransactionMeta(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error)
	GetBlockByHash(ctx context.Context, hash *chainhash.Hash) (*model.Block, error)
	GetBlockByHeight(ctx context.Context, height uint32) (*model.Block, error)
	GetBlockHeader(ctx context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error)
	GetLastNBlocks(ctx context.Context, n int64, includeOrphans bool, fromHeight uint32) ([]*model.BlockInfo, error)
	GetBlocks(ctx context.Context, hash *chainhash.Hash, n uint32) ([]*model.Block, error)
	GetBlockHeaders(ctx context.Context, hash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)
	GetBlockHeadersToCommonAncestor(ctx context.Context, hashTarget *chainhash.Hash, blockLocatorHashes []*chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)
	GetBlockHeadersFromCommonAncestor(ctx context.Context, hashTarget *chainhash.Hash, blockLocatorHashes []chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)
	GetBlockHeadersFromHeight(ctx context.Context, height, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error)
	GetBlocksByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.Block, error)
	GetSubtreeBytes(ctx context.Context, hash *chainhash.Hash) ([]byte, error)
	GetSubtreeTxIDsReader(ctx context.Context, hash *chainhash.Hash) (io.ReadCloser, error)
	GetSubtreeNodeHashesReader(ctx context.Context, hash *chainhash.Hash) (io.ReadCloser, error)
	GetSubtreeNodesPage(ctx context.Context, hash *chainhash.Hash, offset, limit int) ([]subtree.Node, int, error)
	GetSubtreeDataReaderFromBlockPersister(ctx context.Context, hash *chainhash.Hash) (io.ReadCloser, error)
	GetSubtreeDataReader(ctx context.Context, subtreeHash *chainhash.Hash) (io.ReadCloser, error)
	GetSubtree(ctx context.Context, hash *chainhash.Hash) (*subtree.Subtree, error)
	GetSubtreePage(ctx context.Context, hash *chainhash.Hash, offset, limit int) (*subtree.Subtree, int, int, error)
	GetSubtreeData(ctx context.Context, hash *chainhash.Hash) (*subtree.Data, error)
	GetSubtreeTransactions(ctx context.Context, hash *chainhash.Hash) (map[chainhash.Hash]*bt.Tx, func(), error)
	GetSubtreeExists(ctx context.Context, hash *chainhash.Hash) (bool, error)
	GetSubtreeHead(ctx context.Context, hash *chainhash.Hash) (*subtree.Subtree, int, error)
	FindBlocksContainingSubtree(ctx context.Context, subtreeHash *chainhash.Hash) ([]uint32, []uint32, []int, error)
	GetUtxo(ctx context.Context, spend *utxo.Spend) (*utxo.SpendResponse, error)
	GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error)
	GetLegacyBlockReader(ctx context.Context, hash *chainhash.Hash, wireBlock ...bool) (*io.PipeReader, error)
	GetMiningCandidateLegacyBlockReader(ctx context.Context, header []byte, coinbaseTx []byte, subtreeHashes [][]byte, txCount uint64) (*io.PipeReader, error)
	GetBlockLocator(ctx context.Context, blockHeaderHash *chainhash.Hash, height uint32) ([]*chainhash.Hash, error)
	GetBlockByID(ctx context.Context, id uint64) (*model.Block, error)
	GetBlockchainClient() blockchain.ClientI
	GetBlockvalidationClient() blockvalidation.Interface
	GetP2PClient() p2p.ClientI
	GetPeerRegistryClient() blockchain.PeerRegistryClientI
}

// Repository implements blockchain data access across multiple storage backends.
// It coordinates between UTXO, transaction, subtree, and block stores to provide
// a unified data access layer.
//
// Thread-safe: delegates to thread-safe store implementations.
type Repository struct {
	logger                ulogger.Logger
	settings              *settings.Settings
	UtxoStore             utxo.Store
	TxStore               blob.Store
	SubtreeStore          blob.Store
	BlockPersisterStore   blob.Store
	BlockchainClient      blockchain.ClientI
	BlockvalidationClient blockvalidation.Interface
	P2PClient             p2p.ClientI
	PeerRegistryClient    blockchain.PeerRegistryClientI

	// Per-method concurrency semaphores (nil = unlimited)
	semGetTransaction         *semaphore.Weighted
	semGetTransactionMeta     *semaphore.Weighted
	semGetSubtreeData         *semaphore.Weighted
	semGetSubtreeDataReader   *semaphore.Weighted
	semSubtreeDataCreate      *semaphore.Weighted
	semGetSubtreeTransactions *semaphore.Weighted
	semGetSubtreeExists       *semaphore.Weighted
	semGetSubtreeHead         *semaphore.Weighted
	semGetUtxo                *semaphore.Weighted
	semGetLegacyBlockReader   *semaphore.Weighted
	// semGetLegacyBlockReaderPeer bounds legacy-block streams requested internally by
	// this node's own legacy peer server (services/legacy/peer_server.go's pushBlockMsg,
	// which serves SV peers), separately from semGetLegacyBlockReader's anonymous-HTTP
	// budget. Both consumers reach GetLegacyBlockReader through the same HTTP route
	// (/block_legacy/:hash); pushBlockMsg is the only caller that requests the wire
	// format (?wire=1), so a shared pool cannot let slow anonymous clients starve SV
	// peer block serving.
	semGetLegacyBlockReaderPeer *semaphore.Weighted
	semSubtreeStream            *semaphore.Weighted
}

// NewRepository creates a new Repository instance with the provided dependencies.
// It initializes connections to various data stores and sets up the coinbase provider
// if configured.
//
// Parameters:
//   - logger: Logger instance for repository operations
//   - utxoStore: Store for UTXO data
//   - txStore: Store for transaction data
//   - blockchainClient: Client interface for blockchain operations
//   - subtreeStore: Store for subtree data
//   - blockPersisterStore: Store for block persistence
//
// Returns:
//   - *Repository: Newly created repository instance
//   - error: Any error encountered during creation
func NewRepository(logger ulogger.Logger, tSettings *settings.Settings, utxoStore utxo.Store, txStore blob.Store,
	blockchainClient blockchain.ClientI, blockvalidationClient blockvalidation.Interface, subtreeStore blob.Store,
	blockPersisterStore blob.Store, p2pClient p2p.ClientI,
	peerRegistryClient blockchain.PeerRegistryClientI) (*Repository, error) {

	repo := &Repository{
		logger:                logger,
		settings:              tSettings,
		BlockchainClient:      blockchainClient,
		BlockvalidationClient: blockvalidationClient,
		UtxoStore:             utxoStore,
		TxStore:               txStore,
		SubtreeStore:          subtreeStore,
		BlockPersisterStore:   blockPersisterStore,
		P2PClient:             p2pClient,
		PeerRegistryClient:    peerRegistryClient,
	}

	// Initialize per-method semaphores
	// 0 = unlimited, -1 = runtime.NumCPU(), >0 = exact limit
	initSemaphore := func(c int, name string) *semaphore.Weighted {
		if c == 0 {
			return nil // Unlimited
		}
		if c == -1 {
			c = runtime.NumCPU()
		}
		if c > 0 {
			logger.Infof("[Repository] %s semaphore: %d", name, c)
			return semaphore.NewWeighted(int64(c))
		}
		return nil
	}

	repo.semGetTransaction = initSemaphore(tSettings.Asset.ConcurrencyGetTransaction, "GetTransaction")
	repo.semGetTransactionMeta = initSemaphore(tSettings.Asset.ConcurrencyGetTransactionMeta, "GetTransactionMeta")
	repo.semGetSubtreeData = initSemaphore(tSettings.Asset.ConcurrencyGetSubtreeData, "GetSubtreeData")
	repo.semGetSubtreeDataReader = initSemaphore(tSettings.Asset.ConcurrencyGetSubtreeDataReader, "GetSubtreeDataReader")
	repo.semSubtreeDataCreate = initSemaphore(tSettings.Asset.ConcurrencySubtreeDataCreate, "SubtreeDataCreate")
	repo.semGetSubtreeTransactions = initSemaphore(tSettings.Asset.ConcurrencyGetSubtreeTransactions, "GetSubtreeTransactions")
	repo.semGetSubtreeExists = initSemaphore(tSettings.Asset.ConcurrencyGetSubtreeExists, "GetSubtreeExists")
	repo.semGetSubtreeHead = initSemaphore(tSettings.Asset.ConcurrencyGetSubtreeHead, "GetSubtreeHead")
	repo.semGetUtxo = initSemaphore(tSettings.Asset.ConcurrencyGetUtxo, "GetUtxo")
	repo.semGetLegacyBlockReader = initSemaphore(tSettings.Asset.ConcurrencyGetLegacyBlockReader, "GetLegacyBlockReader")
	repo.semGetLegacyBlockReaderPeer = initSemaphore(tSettings.Asset.ConcurrencyGetLegacyBlockReaderPeer, "GetLegacyBlockReaderPeer")
	repo.semSubtreeStream = initSemaphore(tSettings.Asset.SubtreeStreamConcurrency, "SubtreeStream")

	return repo, nil
}

// acquireSemaphorePermit attempts to acquire a permit from the given semaphore.
// If sem is nil (unlimited concurrency), returns immediately without error.
// Respects the parent context's deadline; adds a 30-second fallback timeout only if no deadline is set.
func acquireSemaphorePermit(ctx context.Context, sem *semaphore.Weighted, methodName string) error {
	if sem == nil {
		return nil // Unlimited concurrency
	}

	// Only add a fallback timeout if the parent context has no deadline
	acquireCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		acquireCtx, cancel = context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
	}

	if err := sem.Acquire(acquireCtx, 1); err != nil {
		if errors.Is(err, context.Canceled) {
			return errors.NewContextCanceledError(
				fmt.Sprintf("[Repository:%s] operation canceled while waiting for semaphore permit", methodName), err)
		} else if errors.Is(err, context.DeadlineExceeded) {
			return errors.NewServiceUnavailableError(
				fmt.Sprintf("[Repository:%s] operation timed out waiting for semaphore permit", methodName))
		}
		return errors.NewProcessingError(
			fmt.Sprintf("[Repository:%s] failed to acquire semaphore permit", methodName), err)
	}
	return nil
}

// releaseSemaphorePermit releases a permit back to the semaphore.
// If sem is nil (unlimited concurrency), does nothing.
func releaseSemaphorePermit(sem *semaphore.Weighted) {
	if sem != nil {
		sem.Release(1)
	}
}

// tryAcquireSemaphorePermit acquires a permit without blocking.
// If sem is nil (unlimited concurrency), returns true.
// Returns false if the semaphore is at capacity — callers should treat this as a
// "service unavailable" condition and surface it to clients (HTTP 503), not retry locally.
func tryAcquireSemaphorePermit(sem *semaphore.Weighted) bool {
	if sem == nil {
		return true
	}
	return sem.TryAcquire(1)
}

// Health performs health checks on the repository and its dependencies.
// This method implements the standard Teranode health check protocol, supporting both
// liveness and readiness probes. Liveness checks verify that the repository service is
// running and responsive, while readiness checks also verify that all dependencies
// are available and operational.
//
// The health check behavior:
// - For liveness checks: Verifies basic repository operation without checking dependent services
// - For readiness checks: Performs comprehensive verification of all connected stores and services
//
// This method follows the Kubernetes health check pattern, returning appropriate HTTP status
// codes and descriptive messages to indicate the current operational state.
//
// Parameters:
//   - ctx: Context for the health check operation, allowing for cancellation and timeouts
//   - checkLiveness: When true, performs liveness check only; when false, performs full readiness check
//
// Returns:
//   - int: HTTP status code indicating health status (200 for healthy, 503 for unhealthy)
//   - string: Human-readable description of the health status with details about any issues
//   - error: Any error encountered during health checking that prevented proper evaluation
func (repo *Repository) Health(ctx context.Context, checkLiveness bool) (int, string, error) {
	if checkLiveness {
		// Add liveness checks here. Don't include dependency checks.
		// If the service is stuck return http.StatusServiceUnavailable
		// to indicate a restart is needed
		return http.StatusOK, "OK", nil
	}

	// Add readiness checks here. Include dependency checks.
	// If any dependency is not ready, return http.StatusServiceUnavailable
	// If all dependencies are ready, return http.StatusOK
	// A failed dependency check does not imply the service needs restarting
	checks := make([]health.Check, 0, 5)

	if repo.BlockchainClient != nil {
		checks = append(checks, health.Check{Name: "BlockchainClient", Check: repo.BlockchainClient.Health})
	}

	if repo.UtxoStore != nil {
		checks = append(checks, health.Check{Name: "UtxoStore", Check: repo.UtxoStore.Health})
	}

	if repo.TxStore != nil {
		checks = append(checks, health.Check{Name: "TxStore", Check: repo.TxStore.Health})
	}

	if repo.SubtreeStore != nil {
		checks = append(checks, health.Check{Name: "SubtreeStore", Check: repo.SubtreeStore.Health})
	}

	if repo.BlockPersisterStore != nil {
		checks = append(checks, health.Check{Name: "BlockPersisterStore", Check: repo.BlockPersisterStore.Health})
	}

	return health.CheckAll(ctx, checkLiveness, checks)
}

// GetTxMeta retrieves transaction metadata by its hash from the UTXO store.
// This method provides access to transaction metadata including block height,
// confirmation status, and other associated information stored in the UTXO store.
//
// The function delegates directly to the UTXO store's Get method, which returns
// comprehensive metadata about the transaction if it exists in the store.
//
// Parameters:
//   - ctx: Context for the operation, allowing for cancellation and timeouts
//   - hash: Hash of the transaction for which to retrieve metadata
//
// Returns:
//   - *meta.Data: Transaction metadata containing block height, confirmation details, and other information
//   - error: Any error encountered during metadata retrieval, including transaction not found errors
func (repo *Repository) GetTxMeta(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error) {
	txMeta, err := repo.UtxoStore.Get(ctx, hash)
	if err != nil {
		return nil, err
	}

	// Drop a transaction that is not the complete requested one, so it cannot
	// reach a JSON marshaller — see withoutUnserializableTx. The metadata itself
	// is still returned.
	return withoutUnserializableTx(txMeta, hash), nil
}

// GetTxBlockRefs reads only the BlockIDs, BlockHeights and UnminedSince fields of a transaction's
// record. On stores that would otherwise load the transaction body with its metadata (Aerospike), this
// avoids reading the body, and possibly an external blob, when only where the transaction is mined is
// needed. UnminedSince is named because Aerospike's default read leaves it out, and without it an
// unmined transaction cannot be told apart from one whose blocks are unknown.
func (repo *Repository) GetTxBlockRefs(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error) {
	return repo.UtxoStore.Get(ctx, hash, fields.BlockIDs, fields.BlockHeights, fields.UnminedSince)
}

// TxFundingRecordFields are the fields GetTxFundingRecord reads.
var TxFundingRecordFields = []fields.FieldName{
	fields.Tx, fields.IsCoinbase, fields.BlockIDs, fields.BlockHeights, fields.UnminedSince,
	fields.Conflicting, fields.Locked,
}

// GetTxFundingRecord reads what an output-status answer needs from the transaction that created the
// output: the body (for the output's value and script), whether it is a coinbase, the blocks it was
// mined in, since when it is unmined, and the transaction-level conflicting and locked flags. The
// fields are named because a store's default read does not include all of them: Aerospike's default
// leaves out UnminedSince.
//
// Unlike GetTxMeta, the transaction is returned as the store holds it. A record seeded from a UTXO
// snapshot holds an outputs-only reconstruction with a nil hole at each output that was already
// spent, and the caller needs those positions: on Aerospike a hole is a nil UTXO slot, which GetSpend
// reads as unspent. The caller must check the transaction (meta.Data.TxIsSerializable and its txid)
// before trusting a value or script from it, and must never marshal it.
//
// The read loads the body, so it shares the GetTransactionMeta permit
// (asset_concurrency_get_transaction_meta): the configured bound then covers these reads process-wide.
func (repo *Repository) GetTxFundingRecord(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error) {
	if err := acquireSemaphorePermit(ctx, repo.semGetTransactionMeta, "GetTransactionMeta"); err != nil {
		return nil, err
	}
	defer releaseSemaphorePermit(repo.semGetTransactionMeta)

	// A store may return from a cancelled read while its batch and external
	// blob work carries on under its own context. The permit is the
	// process-wide bound, so the read is detached from the caller's
	// cancellation: the permit is held until the store's read returns. How long
	// that takes is bounded by the store itself only on Aerospike (its batch
	// timeout and batch-completion guard). The SQL batched Get and the utxoset
	// getBatched wait with no deadline, and pgx sets no statement timeout, so a
	// stalled store or a swallowed batch panic would otherwise pin this permit
	// and the caller's body slot until restart. A ceiling bounds that: on expiry
	// the read is cancelled and the permit released, and the caller gets a store
	// error rather than a wrong status. The ceiling is kept at least as long as
	// Aerospike's own bound (asset_funding_detached_read_timeout, default 10m) so
	// an Aerospike read is never cut short. The wait for the permit above still
	// honours the caller's context.
	readCtx := context.WithoutCancel(ctx)

	if d := repo.settings.Asset.FundingDetachedReadTimeout; d > 0 {
		var cancel context.CancelFunc

		readCtx, cancel = context.WithTimeout(readCtx, d)
		defer cancel()
	}

	return repo.UtxoStore.Get(readCtx, hash, TxFundingRecordFields...)
}

// GetTransaction retrieves transaction data by its hash.
// It first checks the UTXO store, then falls back to the transaction store if needed.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Hash of the transaction to retrieve
//
// Returns:
//   - []byte: Transaction data
//   - error: Any error encountered during retrieval
func (repo *Repository) GetTransaction(ctx context.Context, hash *chainhash.Hash) ([]byte, error) {
	if err := acquireSemaphorePermit(ctx, repo.semGetTransaction, "GetTransaction"); err != nil {
		return nil, err
	}
	defer releaseSemaphorePermit(repo.semGetTransaction)

	repo.logger.Debugf("[Repository] GetTransaction: %s", hash.String())

	txMeta, err := repo.UtxoStore.Get(ctx, hash)
	if err == nil && txMeta != nil && isRequestedTransaction(txMeta, hash) {
		return txMeta.Tx.ExtendedBytes(), nil
	}

	// A UTXO store failure that is not a miss has to survive the fallback below.
	// Otherwise an outage on a transaction held only in the UTXO store - any
	// transaction seen inside a block rather than submitted here - comes back as
	// the tx store's "not found", and callers deny a transaction this node holds.
	var utxoFault error

	if err != nil {
		// The store's own fault class first. A not-found anywhere in the chain is not
		// a miss when the store has called it a storage failure: aerospike reports an
		// external transaction whose blobs are gone as a STORAGE_ERROR wrapping the
		// blob store's not-found.
		if errors.Is(err, errors.ErrStorageError) || (!errors.Is(err, errors.ErrTxNotFound) && !errors.Is(err, errors.ErrNotFound)) {
			utxoFault = err
		}

		repo.logger.Warnf("[Repository] GetTransaction: %s not found in txmeta store: %v", hash.String(), err)
	} else {
		// The record exists but does not carry the transaction we were asked for
		// — a nil Tx, or a reconstruction from a UTXO-set snapshot, which retains
		// no inputs, version or locktime and so cannot reproduce the txid.
		//
		// Debug, not Warn: on a snapshot-seeded node this is permanent and true of
		// every pre-snapshot transaction, and POST /subtree/:hash/txs calls this
		// once per txid in the request body under a 1024-way fan-out. At Warn a
		// single request buries the genuinely exceptional err != nil line above.
		repo.logger.Debugf("[Repository] GetTransaction: %s found in txmeta store but the full transaction is not retained", hash.String())
	}

	tx, err := repo.TxStore.Get(ctx, hash.CloneBytes(), fileformat.FileTypeTx)
	if err != nil {
		if utxoFault != nil && (errors.Is(err, errors.ErrNotFound) || errors.Is(err, errors.ErrBlobNotFound)) {
			// The fault itself is logged above and deliberately not wrapped here:
			// the HTTP layer answers 404 for any error with a not-found in its chain,
			// and the fault can carry one without being a miss - aerospike reports an
			// external transaction whose blobs are gone as a STORAGE_ERROR wrapping
			// the blob store's not-found.
			return nil, errors.NewServiceError("[Repository] GetTransaction: %s: the utxo store failed and the tx store has no copy", hash.String())
		}

		return nil, err
	}

	return tx, nil
}

// isRequestedTransaction reports whether txMeta carries the complete transaction
// identified by hash, and so may be serialized and handed to a caller.
//
// A node bootstrapped from a UTXO-set snapshot (cmd/seeder) stores transactions
// with no inputs and nil outputs at every index that was not a live UTXO at
// snapshot time, and the UTXO store returns that shape for a reader that asked
// for fields.Tx. That is correct for the callers which only read a specific live
// output index to extend a spend — services/validator and the aerospike outpoint
// decoration both rely on it — but it must never leave this boundary: the
// snapshot blob retains no inputs, version or locktime, so the reconstruction
// does not hash to the requested txid even when every output survived.
//
// Both checks are required, in this order:
//
//   - TxIsSerializable is what rejects every *incomplete* snapshot reconstruction,
//     including the one with no nil hole at all — a seeded coinbase whose trailing
//     output was spent, which is simply short. All of them are input-less, and that
//     is the check that catches them. It has to come first regardless, because
//     TxIDChainHash() dereferences the same nil *bt.Output the predicate rejects.
//   - The txid comparison is a key-vs-value guard, not a second snapshot filter. It
//     adds no rejection power over a snapshot shape: exactly one carries inputs, a
//     coinbase restored by cmd/seeder's restoreCoinbaseInput, and the seeder installs
//     that input only after checking the txid itself — so it is the genuine article
//     and this comparison correctly passes it. What the comparison does catch is a
//     complete transaction filed under the wrong key, which nothing else here would.
func isRequestedTransaction(txMeta *meta.Data, hash *chainhash.Hash) bool {
	return txMeta.TxIsSerializable() && txMeta.Tx.TxIDChainHash().IsEqual(hash)
}

// GetBlockStats retrieves statistical information about the blockchain blocks.
// It delegates to the blockchain client to fetch the statistics.
//
// Parameters:
//   - ctx: Context for the operation
//
// Returns:
//   - *model.BlockStats: Block statistics data
//   - error: Any error encountered during retrieval
func (repo *Repository) GetBlockStats(ctx context.Context) (*model.BlockStats, error) {
	return repo.BlockchainClient.GetBlockStats(ctx)
}

// GetBlockGraphData retrieves time-series data points for block metrics.
// The data is aggregated based on the specified time period.
//
// Parameters:
//   - ctx: Context for the operation
//   - periodMillis: Time period in milliseconds for data aggregation
//
// Returns:
//   - *model.BlockDataPoints: Block data points over time
//   - error: Any error encountered during retrieval
func (repo *Repository) GetBlockGraphData(ctx context.Context, periodMillis uint64) (*model.BlockDataPoints, error) {
	return repo.BlockchainClient.GetBlockGraphData(ctx, periodMillis)
}

// GetTransactionMeta retrieves metadata for a transaction by its hash.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Hash of the transaction
//
// Returns:
//   - *meta.Data: Transaction metadata
//   - error: Any error encountered during retrieval
func (repo *Repository) GetTransactionMeta(ctx context.Context, hash *chainhash.Hash) (*meta.Data, error) {
	if err := acquireSemaphorePermit(ctx, repo.semGetTransactionMeta, "GetTransactionMeta"); err != nil {
		return nil, err
	}
	defer releaseSemaphorePermit(repo.semGetTransactionMeta)

	repo.logger.Debugf("[Repository] GetTransaction: %s", hash.String())

	txMeta, err := repo.UtxoStore.Get(ctx, hash)
	if err != nil {
		return nil, err
	}

	return withoutUnserializableTx(txMeta, hash), nil
}

// withoutUnserializableTx clears Tx when it is not the complete requested
// transaction, leaving the rest of the metadata intact.
//
// Unlike GetTransaction, the metadata endpoints have plenty to return when only
// the transaction body is missing — fee, size, block IDs, block heights, subtree
// indexes, the coinbase flag. Failing the whole response would discard all of it
// to avoid a problem in one field. But Tx cannot be passed through either: the
// JSON handlers marshal it, and MarshalJSON reaches the same nil dereference
// that ExtendedBytes does.
func withoutUnserializableTx(txMeta *meta.Data, hash *chainhash.Hash) *meta.Data {
	if txMeta == nil || txMeta.Tx == nil {
		return txMeta
	}

	if isRequestedTransaction(txMeta, hash) {
		return txMeta
	}

	// Copy before clearing: the store may hand out a shared/cached *meta.Data,
	// and the transaction is still valid for the readers that only index live
	// output positions.
	shallow := *txMeta
	shallow.Tx = nil

	return &shallow
}

// GetBlockByHash retrieves a block by its hash.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Hash of the block to retrieve
//
// Returns:
//   - *model.Block: Block data
//   - error: Any error encountered during retrieval
func (repo *Repository) GetBlockByHash(ctx context.Context, hash *chainhash.Hash) (*model.Block, error) {
	repo.logger.Debugf("[Repository] GetBlockByHash: %s", hash.String())

	block, err := repo.BlockchainClient.GetBlock(ctx, hash)
	if err != nil {
		return nil, err
	}

	return block, nil
}

// GetBlockByHeight retrieves a block by its height in the blockchain.
//
// Parameters:
//   - ctx: Context for the operation
//   - height: Block height
//
// Returns:
//   - *model.Block: Block data
//   - error: Any error encountered during retrieval
func (repo *Repository) GetBlockByHeight(ctx context.Context, height uint32) (*model.Block, error) {
	repo.logger.Debugf("[Repository] GetBlockByHeight: %d", height)

	block, err := repo.BlockchainClient.GetBlockByHeight(ctx, height)
	if err != nil {
		return nil, err
	}

	return block, nil
}

// GetBlockByID retrieves a block by its ID.
//
// Parameters:
//   - ctx: Context for the operation
//   - id: The ID of the block to retrieve
//
// Returns:
//   - *model.Block: The retrieved block
//   - error: Any error encountered during retrieval
func (repo *Repository) GetBlockByID(ctx context.Context, id uint64) (*model.Block, error) {
	repo.logger.Debugf("[Repository] GetBlockByID: %d", id)

	block, err := repo.BlockchainClient.GetBlockByID(ctx, id)
	if err != nil {
		return nil, err
	}

	return block, nil
}

// GetBlockHeader retrieves a block header and its metadata by block hash.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Hash of the block
//
// Returns:
//   - *model.BlockHeader: Block header data
//   - *model.BlockHeaderMeta: Block header metadata
//   - error: Any error encountered during retrieval
func (repo *Repository) GetBlockHeader(ctx context.Context, hash *chainhash.Hash) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	repo.logger.Debugf("[Repository] GetBlockHeader: %s", hash.String())

	blockHeader, blockHeaderMeta, err := repo.BlockchainClient.GetBlockHeader(ctx, hash)
	if err != nil {
		return nil, nil, err
	}

	return blockHeader, blockHeaderMeta, nil
}

// GetLastNBlocks retrieves the most recent N blocks from the blockchain.
//
// Parameters:
//   - ctx: Context for the operation
//   - n: Number of blocks to retrieve
//   - includeOrphans: Whether to include orphaned blocks
//   - fromHeight: Starting height for block retrieval
//
// Returns:
//   - []*model.BlockInfo: Array of block information
//   - error: Any error encountered during retrieval
func (repo *Repository) GetLastNBlocks(ctx context.Context, n int64, includeOrphans bool, fromHeight uint32) ([]*model.BlockInfo, error) {
	repo.logger.Debugf("[Repository] GetLastNBlocks: %d", n)

	blockInfo, err := repo.BlockchainClient.GetLastNBlocks(ctx, n, includeOrphans, fromHeight)
	if err != nil {
		return nil, err
	}

	return blockInfo, nil
}

// GetBlocks retrieves a sequence of blocks starting from a specific block hash.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Starting block hash
//   - n: Number of blocks to retrieve
//
// Returns:
//   - []*model.Block: Array of blocks
//   - error: Any error encountered during retrieval
func (repo *Repository) GetBlocks(ctx context.Context, hash *chainhash.Hash, n uint32) ([]*model.Block, error) {
	repo.logger.Debugf("[Repository] GetNBlocks: %d", n)

	blocks, err := repo.BlockchainClient.GetBlocks(ctx, hash, n)
	if err != nil {
		return nil, err
	}

	return blocks, nil
}

// GetBlockHeaders retrieves a sequence of block headers starting from a specific hash.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Starting block hash
//   - numberOfHeaders: Number of headers to retrieve
//
// Returns:
//   - []*model.BlockHeader: Array of block headers
//   - []*model.BlockHeaderMeta: Array of block header metadata
//   - error: Any error encountered during retrieval
func (repo *Repository) GetBlockHeaders(ctx context.Context, hash *chainhash.Hash, numberOfHeaders uint64) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	repo.logger.Debugf("[Repository] GetBlockHeaders: %s", hash.String())

	blockHeaders, blockHeaderMetas, err := repo.BlockchainClient.GetBlockHeaders(ctx, hash, numberOfHeaders)
	if err != nil {
		return nil, nil, err
	}

	return blockHeaders, blockHeaderMetas, nil
}

// GetBlockHeadersToCommonAncestor retrieves block headers from a target hash back to a common ancestor.
// This method is used in blockchain synchronization to find the point where two chains diverge
// and retrieve the headers needed to bring a client up to date with the main chain.
//
// The function uses block locator hashes to efficiently find the common ancestor between
// the target block and the client's current chain state, then returns headers from that
// point forward up to the specified maximum number of headers.
//
// This is a critical operation for peer-to-peer synchronization and chain reorganization
// handling, allowing nodes to efficiently discover and download missing block headers.
//
// Parameters:
//   - ctx: Context for the operation, allowing for cancellation and timeouts
//   - hashTarget: Target block hash to work backwards from
//   - blockLocatorHashes: Array of block hashes representing the client's current chain state
//   - maxHeaders: Maximum number of headers to return to prevent excessive response sizes
//
// Returns:
//   - []*model.BlockHeader: Array of block headers from common ancestor to target
//   - []*model.BlockHeaderMeta: Array of corresponding block header metadata
//   - error: Any error encountered during header retrieval or common ancestor detection
func (repo *Repository) GetBlockHeadersToCommonAncestor(ctx context.Context, hashTarget *chainhash.Hash, blockLocatorHashes []*chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	return repo.BlockchainClient.GetBlockHeadersToCommonAncestor(ctx, hashTarget, blockLocatorHashes, maxHeaders)
}

// GetBlockHeadersFromCommonAncestor retrieves block headers from a common ancestor to a target hash (chain tip).
// This method is used in blockchain synchronization to find the point where two chains diverge
// and retrieve the headers needed to bring a client up to date with the main chain.
//
// The function uses block locator hashes to efficiently find the common ancestor between
// the target block and the client's current chain state, then returns headers from that
// point forward up to the specified maximum number of headers.
//
// This is a critical operation for peer-to-peer synchronization and chain reorganization
// handling, allowing nodes to efficiently discover and download missing block headers.
//
// Parameters:
//   - ctx: Context for the operation, allowing for cancellation and timeouts
//   - hashTarget: Target block hash to work backwards from
//   - blockLocatorHashes: Array of block hashes representing the client's current chain state
//   - maxHeaders: Maximum number of headers to return to prevent excessive response sizes
//
// Returns:
//   - []*model.BlockHeader: Array of block headers from common ancestor to target
//   - []*model.BlockHeaderMeta: Array of corresponding block header metadata
//   - error: Any error encountered during header retrieval or common ancestor detection
func (repo *Repository) GetBlockHeadersFromCommonAncestor(ctx context.Context, chainTipHash *chainhash.Hash, blockLocatorHashes []chainhash.Hash, maxHeaders uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	return repo.BlockchainClient.GetBlockHeadersFromCommonAncestor(ctx, chainTipHash, blockLocatorHashes, maxHeaders)
}

// GetBlockHeadersFromHeight retrieves block headers starting from a specific height.
//
// Parameters:
//   - ctx: Context for the operation
//   - height: Starting block height
//   - limit: Maximum number of headers to retrieve
//
// Returns:
//   - []*model.BlockHeader: Array of block headers
//   - []*model.BlockHeaderMeta: Array of block header metadata
//   - error: Any error encountered during retrieval
func (repo *Repository) GetBlockHeadersFromHeight(ctx context.Context, height, limit uint32) ([]*model.BlockHeader, []*model.BlockHeaderMeta, error) {
	repo.logger.Debugf("[Repository] GetBlockHeadersFromHeight: %d-%d", height, limit)

	blockHeaders, metas, err := repo.BlockchainClient.GetBlockHeadersFromHeight(ctx, height, limit)
	if err != nil {
		return nil, nil, err
	}

	return blockHeaders, metas, nil
}

// GetBlocksByHeight retrieves full blocks within a specified height range.
// This method provides an efficient way to fetch complete blocks including
// headers, subtrees, and transaction metadata for a range of consecutive blocks.
// It's particularly optimized for operations like subtree searching where
// multiple blocks need to be examined for specific subtree hashes.
//
// Parameters:
//   - ctx: Context for the operation
//   - startHeight: Starting block height (inclusive)
//   - endHeight: Ending block height (inclusive)
//
// Returns:
//   - []*model.Block: Array of complete blocks in ascending height order
//   - error: Any error encountered during retrieval
func (repo *Repository) GetBlocksByHeight(ctx context.Context, startHeight, endHeight uint32) ([]*model.Block, error) {
	repo.logger.Debugf("[Repository] GetBlocksByHeight: %d-%d", startHeight, endHeight)

	blocks, err := repo.BlockchainClient.GetBlocksByHeight(ctx, startHeight, endHeight)
	if err != nil {
		return nil, err
	}

	return blocks, nil
}

// openValidatedSubtree opens a subtree file for reading, and only the validated one.
//
// FileTypeSubtreeToCheck is deliberately NOT a fallback here. That file type is the
// pre-validation copy written when this node fetches a subtree from a peer during
// catch-up; Asset is the public HTTP surface, so serving it would publish, under a hash a
// peer chose, bytes this node has not finished checking (bitcoin-sv/teranode#4842). The
// catch-up fetch now verifies that the peer's bytes hash to the requested subtree root
// before it writes them, so the file is no longer arbitrary attacker-supplied content, but
// a route that promises a validated subtree still must not answer with an unvalidated one.
//
// The cost: between fetching a subtree and validating it, this node answers 404 for that
// subtree. That window is not confined to catch-up. A fully synced node receiving a tip
// block writes FileTypeSubtreeToCheck for every subtree of that block it does not already
// hold (services/subtreevalidation/check_block_subtrees.go), and only promotes it to
// FileTypeSubtree once ValidateSubtreeInternal finishes, so for the seconds to minutes a
// large tip block takes to validate, this node 404s on those subtrees. Every path that
// accepts a block writes FileTypeSubtree first -- quick validation in
// services/blockvalidation/quick_validate.go, full validation in
// services/subtreevalidation/SubtreeValidation.go -- so once a block is accepted its
// subtrees are served exactly as before; the 404 only covers blocks this node has fetched
// and not yet accepted.
//
// Every read of a subtree file in this package goes through here, so the rule lives in one
// place rather than being restated at each call site, which is how the fallback came to be
// duplicated five times in the first place.
func (repo *Repository) openValidatedSubtree(ctx context.Context, hash *chainhash.Hash) (io.ReadCloser, error) {
	return repo.SubtreeStore.GetIoReader(ctx, hash.CloneBytes(), fileformat.FileTypeSubtree)
}

// GetSubtreeBytes retrieves the raw bytes of a subtree.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Hash of the subtree
//
// Returns:
//   - []byte: Subtree data
//   - error: Any error encountered during retrieval
func (repo *Repository) GetSubtreeBytes(ctx context.Context, hash *chainhash.Hash) ([]byte, error) {
	subtreeReader, err := repo.openValidatedSubtree(ctx, hash)
	if err != nil {
		return nil, err
	}

	defer func() {
		_ = subtreeReader.Close()
	}()

	var subtreeBytes []byte

	subtreeBytes, err = io.ReadAll(subtreeReader)
	if err != nil {
		return nil, errors.NewServiceError("error reading subtree bytes", err)
	}

	return subtreeBytes, nil
}

// GetSubtreeTxIDsReader provides a reader interface for accessing subtree data.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Hash of the subtree
//
// Returns:
//   - io.ReadCloser: Reader for subtree data
//   - error: Any error encountered during retrieval
func (repo *Repository) GetSubtreeTxIDsReader(ctx context.Context, hash *chainhash.Hash) (io.ReadCloser, error) {
	reader, err := repo.openValidatedSubtree(ctx, hash)
	if err != nil {
		return nil, err
	}

	return reader, nil
}

// GetSubtreeDataReaderFromBlockPersister provides a reader interface for accessing subtree data from block persister.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Hash of the subtree
//
// Returns:
//   - io.ReadCloser: Reader for subtree data
//   - error: Any error encountered during retrieval
func (repo *Repository) GetSubtreeDataReaderFromBlockPersister(ctx context.Context, hash *chainhash.Hash) (io.ReadCloser, error) {
	return repo.BlockPersisterStore.GetIoReader(ctx, hash.CloneBytes(), fileformat.FileTypeSubtreeData)
}

// GetSubtree retrieves and deserializes a complete subtree structure.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Hash of the subtree
//
// Returns:
//   - *util.Subtree: Deserialized subtree structure
//   - error: Any error encountered during retrieval
func (repo *Repository) GetSubtree(ctx context.Context, hash *chainhash.Hash) (*subtree.Subtree, error) {
	ctx, _, _ = tracing.Tracer("repository").Start(ctx, "GetSubtree",
		tracing.WithDebugLogMessage(repo.logger, "[Repository] GetSubtree: %s", hash.String()),
	)

	subtreeReader, err := repo.openValidatedSubtree(ctx, hash)
	if err != nil {
		return nil, errors.NewServiceError("error in GetSubtree Get method", err)
	}

	defer func() {
		_ = subtreeReader.Close()
	}()

	subtree, err := subtree.NewSubtreeFromReader(subtreeReader)
	if err != nil {
		return nil, errors.NewProcessingError("error in NewSubtreeFromBytes", err)
	}

	return subtree, nil
}

// GetSubtreeData retrieves and deserializes a complete subtree data structure.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Hash of the subtree
//
// Returns:
//   - *util.SubtreeData: Deserialized subtree data structure
//   - error: Any error encountered during retrieval
func (repo *Repository) GetSubtreeData(ctx context.Context, hash *chainhash.Hash) (*subtree.Data, error) {
	if err := acquireSemaphorePermit(ctx, repo.semGetSubtreeData, "GetSubtreeData"); err != nil {
		return nil, err
	}
	defer releaseSemaphorePermit(repo.semGetSubtreeData)

	return repo.getSubtreeDataInternal(ctx, hash)
}

// getSubtreeDataInternal contains the core logic for GetSubtreeData without semaphore protection.
// This is used internally to avoid nested semaphore acquisition.
func (repo *Repository) getSubtreeDataInternal(ctx context.Context, hash *chainhash.Hash) (*subtree.Data, error) {
	ctx, _, _ = tracing.Tracer("repository").Start(ctx, "GetSubtreeData",
		tracing.WithDebugLogMessage(repo.logger, "[Repository] GetSubtreeData: %s", hash.String()),
	)

	st, err := repo.GetSubtree(ctx, hash)
	if err != nil {
		return nil, err
	}

	// The GetSubtree call above goes through openValidatedSubtree, so a subtree that has not been
	// validated is refused before its FileTypeSubtreeData is read.
	r, err := repo.SubtreeStore.GetIoReader(ctx, hash.CloneBytes(), fileformat.FileTypeSubtreeData)
	if err != nil {
		return nil, errors.NewServiceError("[GetSubtreeData][%s] error in GetSubtreeData Get method", hash.String(), err)
	}

	defer func() {
		if err = r.Close(); err != nil {
			repo.logger.Errorf("[GetSubtreeData][%s] failed to close subtree data reader: %s", hash.String(), err.Error())
		}
	}()

	// read all transactions from the subtree data file
	subtreeData, err := subtree.NewSubtreeDataFromReader(st, r)
	if err != nil {
		return nil, errors.NewProcessingError("[GetSubtreeData][%s] error in NewSubtreeDataFromReader", hash.String(), err)
	}

	return subtreeData, nil
}

// GetSubtreeTransactions returns every transaction in the subtree, keyed by txid,
// together with a release function the caller MUST call once it is done with the
// map (the returned function is never nil, including on the error paths).
//
// The concurrency permit from asset_concurrency_get_subtree_transactions is held
// until release is called rather than until this function returns. What the
// permit budgets is the map — a subtree can hold millions of transactions and the
// caller keeps it alive for the whole request — not the few milliseconds spent
// building it. Releasing on return let an unbounded number of complete maps
// coexist.
func (repo *Repository) GetSubtreeTransactions(ctx context.Context, hash *chainhash.Hash) (map[chainhash.Hash]*bt.Tx, func(), error) {
	if err := acquireSemaphorePermit(ctx, repo.semGetSubtreeTransactions, "GetSubtreeTransactions"); err != nil {
		return nil, func() {}, err
	}

	var releaseOnce sync.Once

	release := func() {
		releaseOnce.Do(func() {
			releaseSemaphorePermit(repo.semGetSubtreeTransactions)
		})
	}

	ctx, _, _ = tracing.Tracer("repository").Start(ctx, "GetSubtreeTransactions",
		tracing.WithDebugLogMessage(repo.logger, "[Repository] GetSubtreeTransactions: %s", hash.String()),
	)

	// Call internal method to avoid nested semaphore acquisition
	subtreeData, err := repo.getSubtreeDataInternal(ctx, hash)
	if err != nil {
		// always return an empty map if no transactions are found
		release()

		return make(map[chainhash.Hash]*bt.Tx), func() {}, err
	}

	if subtreeData == nil || len(subtreeData.Txs) == 0 {
		// always return an empty map if no transactions are found
		release()

		return make(map[chainhash.Hash]*bt.Tx), func() {}, errors.ErrNotFound
	}

	transactionMap := make(map[chainhash.Hash]*bt.Tx, len(subtreeData.Txs))

	for _, tx := range subtreeData.Txs {
		if tx == nil {
			continue
		}

		transactionMap[*tx.TxIDChainHash()] = tx
	}

	return transactionMap, release, nil
}

// GetSubtreeExists checks whether a subtree exists in the subtree store.
// This method provides a lightweight way to verify subtree existence without
// retrieving the actual subtree data, which is useful for validation and
// conditional processing logic.
//
// The function delegates to the subtree store's Exists method, checking for
// the presence of a subtree file with the specified hash and file type.
//
// Parameters:
//   - ctx: Context for the operation, allowing for cancellation and timeouts
//   - hash: Hash of the subtree to check for existence
//
// Returns:
//   - bool: True if the subtree exists in the store, false otherwise
//   - error: Any error encountered during the existence check
func (repo *Repository) GetSubtreeExists(ctx context.Context, hash *chainhash.Hash) (bool, error) {
	if err := acquireSemaphorePermit(ctx, repo.semGetSubtreeExists, "GetSubtreeExists"); err != nil {
		return false, err
	}
	defer releaseSemaphorePermit(repo.semGetSubtreeExists)

	// Validated subtrees only, for the reason given on openValidatedSubtree: this gates
	// public routes, so a pending peer-fetched subtree must read as absent.
	//
	// The removed fallback here was reached on a store ERROR, not on a miss -- the old code
	// returned (false, nil) straight away when the validated check simply found nothing. So
	// the only behaviour that changes for a caller is that a failing subtree store now
	// surfaces its error instead of being silently re-asked about the pending file type.
	return repo.SubtreeStore.Exists(ctx, hash.CloneBytes(), fileformat.FileTypeSubtree)
}

// GetSubtreeHead retrieves only the head portion of a subtree, containing fees and size information.
//
// Parameters:
//   - ctx: Context for the operation
//   - hash: Hash of the subtree
//
// Returns:
//   - *util.Subtree: Partial subtree containing head information
//   - int: Number of nodes in the subtree
//   - error: Any error encountered during retrieval
func (repo *Repository) GetSubtreeHead(ctx context.Context, hash *chainhash.Hash) (*subtree.Subtree, int, error) {
	if err := acquireSemaphorePermit(ctx, repo.semGetSubtreeHead, "GetSubtreeHead"); err != nil {
		return nil, 0, err
	}
	defer releaseSemaphorePermit(repo.semGetSubtreeHead)

	repo.logger.Debugf("[Repository] GetSubtree: %s", hash.String())

	subtreeReader, err := repo.openValidatedSubtree(ctx, hash)
	if err != nil {
		return nil, 0, errors.NewServiceError("error in GetSubtree GetHead method", err)
	}

	defer func() {
		_ = subtreeReader.Close()
	}()

	var subtreeBytes [56]byte

	n, err := io.ReadFull(subtreeReader, subtreeBytes[:])
	if err != nil {
		return nil, 0, errors.NewServiceError("error reading subtree head bytes", err)
	}

	if n != 56 {
		return nil, 0, errors.ErrNotFound
	}

	subtree := &subtree.Subtree{}
	buf := bytes.NewBuffer(subtreeBytes[:])

	// read root hash
	_, err = chainhash.NewHash(buf.Next(32))
	if err != nil {
		return nil, 0, errors.NewProcessingError("unable to read root hash", err)
	}

	// read fees
	subtree.Fees = binary.LittleEndian.Uint64(buf.Next(8))

	// read sizeInBytes
	subtree.SizeInBytes = binary.LittleEndian.Uint64(buf.Next(8))

	// read number of leaves
	numNodes := binary.LittleEndian.Uint64(buf.Next(8))

	numNodesInt, err := safeconversion.Uint64ToInt(numNodes)
	if err != nil {
		return nil, 0, err
	}

	return subtree, numNodesInt, nil
}

// GetUtxo retrieves detailed spend information for a specific UTXO.
//
// Parameters:
//   - ctx: Context for the operation
//   - spend: UTXO spend information
//
// Returns:
//   - *utxo.SpendResponse: Detailed spend information
//   - error: Any error encountered during retrieval
func (repo *Repository) GetUtxo(ctx context.Context, spend *utxo.Spend) (*utxo.SpendResponse, error) {
	if err := acquireSemaphorePermit(ctx, repo.semGetUtxo, "GetUtxo"); err != nil {
		return nil, err
	}
	defer releaseSemaphorePermit(repo.semGetUtxo)

	// spend.UTXOHash may be nil — callers that locate the record by primary
	// key (txid, vout) intentionally skip recomputing the hash. Log identifiers
	// that are always present instead of dereferencing UTXOHash.
	repo.logger.Debugf("[Repository] GetUtxo: %s:%d", spend.TxID, spend.Vout)

	resp, err := repo.UtxoStore.GetSpend(ctx, spend)
	if err != nil {
		return nil, err
	}

	return resp, nil
}

// GetBestBlockHeader retrieves the header of the current best block in the blockchain.
//
// Parameters:
//   - ctx: Context for the operation
//
// Returns:
//   - *model.BlockHeader: Best block header
//   - *model.BlockHeaderMeta: Best block header metadata
//   - error: Any error encountered during retrieval
func (repo *Repository) GetBestBlockHeader(ctx context.Context) (*model.BlockHeader, *model.BlockHeaderMeta, error) {
	repo.logger.Debugf("[Repository] GetBestBlockHeader")

	header, meta, err := repo.BlockchainClient.GetBestBlockHeader(ctx)
	if err != nil {
		return nil, nil, err
	}

	return header, meta, nil
}

// GetBlockLocator retrieves a sequence of block hashes at exponentially increasing distances
// back from the provided block hash or the best block if no hash is specified.
//
// Parameters:
//   - ctx: Context for the operation
//   - blockHeaderHash: Starting block hash (nil for best block)
//   - height: Block height to start from
//
// Returns:
//   - []*chainhash.Hash: Array of block hashes forming the locator
//   - error: Any error encountered during retrieval
func (repo *Repository) GetBlockLocator(ctx context.Context, blockHeaderHash *chainhash.Hash, height uint32) ([]*chainhash.Hash, error) {
	repo.logger.Debugf("[Repository] GetBlockLocator from hash: %v", blockHeaderHash)

	locator, err := repo.BlockchainClient.GetBlockLocator(ctx, blockHeaderHash, height)
	if err != nil {
		return nil, err
	}

	return locator, nil
}

// GetBlockchainClient returns the blockchain client interface used by the repository.
//
// Returns:
//   - *blockchain.ClientI: Blockchain client interface
func (repo *Repository) GetBlockchainClient() blockchain.ClientI {
	return repo.BlockchainClient
}

// GetBlockvalidationClient returns the block validation client interface used by the repository.
//
// Returns:
//   - blockvalidation.Interface: Block validation client interface
func (repo *Repository) GetBlockvalidationClient() blockvalidation.Interface {
	return repo.BlockvalidationClient
}

// GetP2PClient returns the P2P client interface used by the repository.
//
// Returns:
//   - p2p.ClientI: P2P client interface
func (repo *Repository) GetP2PClient() p2p.ClientI {
	return repo.P2PClient
}

// GetPeerRegistryClient returns the centralized peer registry client used by
// the repository. It may be nil when the registry is unavailable.
func (repo *Repository) GetPeerRegistryClient() blockchain.PeerRegistryClientI {
	return repo.PeerRegistryClient
}
