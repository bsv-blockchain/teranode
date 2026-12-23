// Package subtreevalidation provides functionality for validating subtrees in a blockchain context.
// It handles the validation of transaction subtrees, manages transaction metadata caching,
// and interfaces with blockchain and validation services.
//
// The subtreevalidation service is a core component of the Teranode blockchain node that manages
// the validation of transaction subtrees. Unlike traditional Bitcoin implementations that use a
// mempool, Teranode uses a subtree-based approach for transaction management and validation.
//
// Key Features:
//   - Subtree validation and processing for blockchain transactions
//   - Transaction metadata caching and retrieval
//   - Integration with validator services for transaction validation
//   - Concurrent processing with proper locking mechanisms
//   - Metrics collection and monitoring support
//   - gRPC API for external service integration
//
// Architecture:
// The service operates as both a gRPC server and client, providing validation services to other
// components while consuming blockchain and validator services. It maintains transaction metadata
// in various storage backends and implements sophisticated caching strategies for performance.
//
// Integration:
// This service integrates with:
//   - Blockchain service for block and transaction data
//   - Validator service for transaction validation logic
//   - Blob storage for persistent transaction metadata
//   - P2P service for network communication
//   - Metrics collection systems for monitoring
//
// Concurrency:
// The service is designed for high-concurrency operations with proper synchronization mechanisms
// to handle multiple validation requests simultaneously while maintaining data consistency.
package subtreevalidation

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bsv-blockchain/go-bt/v2"
	"github.com/bsv-blockchain/go-bt/v2/chainhash"
	safeconversion "github.com/bsv-blockchain/go-safe-conversion"
	subtreepkg "github.com/bsv-blockchain/go-subtree"
	"github.com/bsv-blockchain/teranode/errors"
	"github.com/bsv-blockchain/teranode/pkg/fileformat"
	"github.com/bsv-blockchain/teranode/services/validator"
	"github.com/bsv-blockchain/teranode/settings"
	"github.com/bsv-blockchain/teranode/stores/blob/options"
	"github.com/bsv-blockchain/teranode/stores/txmetacache"
	"github.com/bsv-blockchain/teranode/stores/utxo"
	"github.com/bsv-blockchain/teranode/stores/utxo/fields"
	"github.com/bsv-blockchain/teranode/stores/utxo/meta"
	"github.com/bsv-blockchain/teranode/util"
	"github.com/bsv-blockchain/teranode/util/lane"
	"github.com/bsv-blockchain/teranode/util/lanereader"
	"github.com/bsv-blockchain/teranode/util/tracing"
	"github.com/ordishs/gocore"
	"golang.org/x/sync/errgroup"
)

// conflictingConeWarnThreshold is the counter-conflicting set size above which the
// cone is worth a log line. The set is the loser's full descendant closure, which
// keeps growing for as long as the node cannot advance past the block that would
// demote it (#1391), so its size is the leading indicator of that condition.
const conflictingConeWarnThreshold = 1000

// defaultUnlockTimeout bounds the level unlock when validator_twoPhaseCommitTimeout is unset.
// Aliased to the validator's own default rather than restating a literal: the unlock's real
// budget IS validator.DefaultTwoPhaseCommitTimeout (configured as validator_twoPhaseCommitTimeout,
// which the fallback above reads), and subtreevalidation has no setting of its own for this.
// A second literal here would silently disagree with the validator the moment the setting is
// raised above it - which is the documented remedy for these unlock timeouts.
const defaultUnlockTimeout = validator.DefaultTwoPhaseCommitTimeout

// missingTx represents a transaction that needs to be retrieved and its position in the subtree.
//
// This structure pairs a transaction with its index in the original subtree transaction list,
// allowing the validation process to maintain the correct ordering and relationship of transactions
// even after retrieval and processing operations that might otherwise lose this context.
//
// The structure is primarily used during the transaction retrieval and validation phase
// to track which transactions were missing from local storage and needed to be fetched
// from external sources.
type missingTx struct {
	// tx is the actual transaction data that was retrieved
	tx *bt.Tx

	// idx is the original position of this transaction in the subtree's transaction list
	idx int

	// cached is set when the tx came from this node's own caches, not from the peer
	cached bool
}

// SetSubtreeExists marks a subtree as existing in the local storage.
//
// This method is intended to track which subtrees have been processed and stored locally
// to avoid redundant processing. Currently, this is a placeholder implementation that
// always returns success without performing any actual storage operations.
//
// Parameters:
//   - subtreeHash: The hash identifier of the subtree to mark as existing
//
// Returns:
//   - error: Always nil in the current implementation
//
// TODO: Implement actual local storage tracking for subtree existence.
func (u *Server) SetSubtreeExists(_ *chainhash.Hash) error {
	// TODO: implement for local storage
	return nil
}

// GetSubtreeExists checks if a subtree exists in the local storage.
func (u *Server) GetSubtreeExists(ctx context.Context, hash *chainhash.Hash) (bool, error) {
	if u.subtreeStore == nil {
		return false, nil
	}

	return u.subtreeStore.Exists(ctx, hash[:], fileformat.FileTypeSubtree)
}

// txMetaCacheOps defines the interface for transaction metadata cache operations.
//
// This interface abstracts the caching operations to enable mocking during testing
// and to provide a clean separation between the validation logic and the underlying
// storage implementation. It allows the subtree validation service to work with
// different cache implementations while maintaining consistent behavior.
//
// The interface is typically implemented by UTXO stores that support caching
// functionality, enabling efficient storage and retrieval of transaction metadata
// during the validation process.
type txMetaCacheOps interface {
	// Delete removes transaction metadata from the cache for the specified hash.
	// Returns an error if the deletion operation fails.
	Delete(ctx context.Context, hash *chainhash.Hash) error

	// SetCacheFromBytes stores raw transaction metadata bytes in the cache using the provided key.
	// This method allows direct storage of pre-serialized metadata for performance optimization.
	// Returns an error if the cache operation fails.
	SetCacheFromBytes(key, txMetaBytes []byte) error

	// SetCacheMulti stores multiple cache entries in a single call.
	// Implementations are expected to fan out across the cache's bucket-shard locks so that
	// a single Kafka message containing many entries acquires each touched bucket lock once
	// instead of once per entry. Critical for txmetaHandler throughput under heavy load.
	SetCacheMulti(keys [][]byte, values [][]byte) error

	// SetCacheMultiSequential is the partition-aware twin of SetCacheMulti: writes
	// all keys on the caller's goroutine without errgroup fan-out. The txmeta
	// handler uses this because it already has parallelism via per-partition
	// Kafka consumer goroutines, so the inner cache fan-out is pure overhead.
	SetCacheMultiSequential(keys [][]byte, values [][]byte) error

	// SetCacheMultiSequentialWithHashes is SetCacheMultiSequential with caller-
	// supplied xxhash values, so the receiver can pass the on-wire v2 hash
	// straight through without recomputing. hashes[i] MUST equal xxhash.Sum64(keys[i]).
	SetCacheMultiSequentialWithHashes(keys [][]byte, values [][]byte, hashes []uint64) error
}

// SetTxMetaCacheFromBytes stores raw transaction metadata bytes in the cache.
//
// This method provides a direct way to store pre-serialized transaction metadata
// in the cache without requiring deserialization and re-serialization. It's used
// for performance optimization when metadata is already in byte format.
//
// The method checks if the underlying UTXO store supports caching operations
// through the txMetaCacheOps interface. If caching is not supported, the method
// returns successfully without performing any operation.
//
// Parameters:
//   - ctx: Context for cancellation and request-scoped values (currently unused)
//   - key: The cache key for storing the metadata
//   - txMetaBytes: The serialized transaction metadata to store
//
// Returns:
//   - error: Error from the cache operation, or nil if successful or caching not supported
func (u *Server) SetTxMetaCacheFromBytes(_ context.Context, key, txMetaBytes []byte) error {
	if cache, ok := u.utxoStore.(txMetaCacheOps); ok {
		return cache.SetCacheFromBytes(key, txMetaBytes)
	}

	return nil
}

// SetTxMetaCacheMulti stores multiple transaction metadata entries in the cache in a single
// call. The txmeta Kafka handler invokes this once per shard-batch, so the underlying cache
// acquires each touched per-bucket lock once per shard-batch instead of once per entry.
// Returns nil if the underlying store does not implement txMetaCacheOps.
func (u *Server) SetTxMetaCacheMulti(_ context.Context, keys [][]byte, values [][]byte) error {
	if len(keys) == 0 {
		return nil
	}
	if cache, ok := u.utxoStore.(txMetaCacheOps); ok {
		return cache.SetCacheMulti(keys, values)
	}
	return nil
}

// SetTxMetaCacheMultiSequential stores multiple txmeta entries via the cache's
// sequential write path (no errgroup fan-out). Used by the Kafka txmeta
// handler, which is itself running on a per-partition goroutine — pushing
// parallelism inside the cache call would just thrash the scheduler.
func (u *Server) SetTxMetaCacheMultiSequential(_ context.Context, keys [][]byte, values [][]byte) error {
	if len(keys) == 0 {
		return nil
	}
	if cache, ok := u.utxoStore.(txMetaCacheOps); ok {
		return cache.SetCacheMultiSequential(keys, values)
	}
	return nil
}

// SetTxMetaCacheMultiSequentialWithHashes stores entries using caller-supplied
// xxhash values. Used by the v2 txmeta handler to skip re-hashing on receive.
// Returns nil if the underlying store does not implement txMetaCacheOps.
func (u *Server) SetTxMetaCacheMultiSequentialWithHashes(_ context.Context, keys [][]byte, values [][]byte, hashes []uint64) error {
	if len(keys) == 0 {
		return nil
	}
	if cache, ok := u.utxoStore.(txMetaCacheOps); ok {
		return cache.SetCacheMultiSequentialWithHashes(keys, values, hashes)
	}
	return nil
}

// DelTxMetaCache removes transaction metadata from the cache if caching is enabled.
//
// This method removes cached transaction metadata for the specified transaction hash.
// It includes distributed tracing support to monitor cache deletion operations and
// only performs the deletion if the underlying UTXO store supports caching.
//
// The method is typically called during cleanup operations or when transaction
// metadata needs to be invalidated due to blockchain reorganizations or other
// state changes.
//
// Parameters:
//   - ctx: Context for cancellation, tracing, and request-scoped values
//   - hash: The transaction hash whose metadata should be removed from cache
//
// Returns:
//   - error: Error from the cache deletion operation, or nil if successful or caching not supported
func (u *Server) DelTxMetaCache(ctx context.Context, hash *chainhash.Hash) error {
	if cache, ok := u.utxoStore.(txMetaCacheOps); ok {
		ctx, _, deferFn := tracing.Tracer("subtreevalidation").Start(ctx, "SubtreeValidation:DelTxMetaCache")
		defer deferFn()

		return cache.Delete(ctx, hash)
	}

	return nil
}

// demotedDeleter is implemented by txmetacache.TxMetaCache.
type demotedDeleter interface {
	DeleteDemoted(hashes []chainhash.Hash)
}

// DelTxMetaCacheDemoted evicts txs demoted to conflicting and, on a
// txmetacache.TxMetaCache, keeps later writes from caching them again (see
// TxMetaCache.DeleteDemoted). Other caching stores get a plain delete.
func (u *Server) DelTxMetaCacheDemoted(ctx context.Context, hashes []chainhash.Hash) error {
	if cache, ok := u.utxoStore.(demotedDeleter); ok {
		cache.DeleteDemoted(hashes)

		return nil
	}

	for i := range hashes {
		if err := u.DelTxMetaCache(ctx, &hashes[i]); err != nil {
			return err
		}
	}

	return nil
}

// DelTxMetaCacheMulti removes multiple transaction metadata entries from the cache.
func (u *Server) DelTxMetaCacheMulti(ctx context.Context, hash *chainhash.Hash) error {
	if cache, ok := u.utxoStore.(*txmetacache.TxMetaCache); ok {
		ctx, _, deferFn := tracing.Tracer("subtreevalidation").Start(ctx, "SubtreeValidation:DelTxMetaCacheMulti")
		defer deferFn()

		return cache.Delete(ctx, hash)
	}

	return nil
}

// missingTransactionsFetchTimeout resolves the bound on one getMissingTransactionsBatch
// call. A non-positive configured value (unset, or explicitly zero/negative) falls back
// to the default rather than being treated as unbounded, and a nil settings object is
// tolerated the same way.
func missingTransactionsFetchTimeout(tSettings *settings.Settings) time.Duration {
	if tSettings == nil || tSettings.SubtreeValidation.MissingTransactionsFetchTimeout <= 0 {
		return settings.DefaultMissingTransactionsFetchTimeout
	}

	return tSettings.SubtreeValidation.MissingTransactionsFetchTimeout
}

// getMissingTransactionsBatch retrieves a batch of transactions from the network.
// Note: The returned transactions may not be in the same order as the input hashes.
//
// Parameters:
//   - ctx: Context for cancellation and tracing
//   - subtreeHash: Hash of the subtree containing the transactions
//   - txHashes: Slice of transaction hashes to retrieve
//   - baseURL: URL of the network source for transactions
//   - peerID: ID of the peer that owns baseURL, for invalid-subtree attribution (may be empty)
//
// Returns:
//   - []*bt.Tx: Slice of retrieved transactions
//   - error: Any error encountered during retrieval
func (u *Server) getMissingTransactionsBatch(ctx context.Context, subtreeHash chainhash.Hash, txHashes []utxo.UnresolvedMetaData, baseURL, peerID string) ([]*bt.Tx, error) {
	// Build the POST URL from parsed parts. baseURL must be a proper HTTP/HTTPS URL, not a
	// peer ID, and it must not carry a query or fragment: with string concatenation a base
	// ending in "?x=" sent this POST, whose body is peer-chosen hashes, to whatever path the
	// peer named (issue 4843).
	txsURL, err := util.JoinPeerURL(baseURL, "subtree", subtreeHash.String(), "txs")
	if err != nil {
		u.logger.Errorf("[getMissingTransactionsBatch][%s] Invalid baseURL - must be a valid http/https base URL, not peer ID: %v",
			subtreeHash.String(), err)
		return nil, errors.NewExternalError("[getMissingTransactionsBatch][%s] invalid baseURL - not a valid http/https base URL", subtreeHash.String(), err)
	}

	log := false

	utxoStoreURL := u.settings.UtxoStore.UtxoStore
	if strings.Contains(utxoStoreURL.String(), "logging=true") {
		// we are logging every utxostore create/spend/delete so we need to log every tx request here too for easier debugging
		log = true
	}

	txIDBytes := make([]byte, 32*len(txHashes))

	for idx, txHash := range txHashes {
		if log {
			u.logger.Debugf("[getMissingTransactionsBatch][%s][%s] adding tx hash %d to request", subtreeHash.String(), txHash.Hash.String(), idx)
		}

		copy(txIDBytes[idx*32:(idx+1)*32], txHash.Hash[:])
	}

	// do a POST http request to baseUrl + subtree hash + txs endpoint
	u.logger.Debugf("[getMissingTransactionsBatch][%s] getting %d txs from peer %s", subtreeHash.String(), len(txHashes), txsURL)

	// Retrying helper, not the plain one: the peer's asset service rate-limits
	// (429) and sheds load (503), and both are recoverable. Without the ladder a
	// single rejection lands in publishInvalidSubtree below and degrades the
	// reputation of a peer that was behaving correctly. Re-sending the body on each
	// attempt is safe here — the request is a list of txids and the endpoint is a
	// pure read, so every attempt asks for exactly the same transactions.
	//
	// One deadline is set around the whole call rather than left to the caller's ctx:
	// without it, the retry helper's ctx.Done() abort can never fire (this ctx has no
	// deadline of its own), so the retry loop always runs to its attempt limit, and
	// each attempt sees no deadline and installs a fresh HTTP streaming timeout of its
	// own — a peer that stalls and then answers 429/503 can hold a single batch for
	// attempts x streaming-timeout instead of one bounded window.
	fetchCtx, cancel := context.WithTimeout(ctx, missingTransactionsFetchTimeout(u.settings))
	defer cancel()

	// A failure caused by OUR OWN cancellation - a sibling batch failing in the same
	// errgroup, or service shutdown - is not the peer's fault and must not be reported
	// as one. Checked explicitly against the caller's ctx, both before the fetch (an
	// already-cancelled ctx must not even reach the peer) and after a failed one
	// (cancellation mid-flight), and again on a failed body read below. Nothing
	// downstream suppresses the report: blockchain.Client.GetFSMCurrentState returns a
	// cached state without looking at ctx.
	if ctx.Err() != nil {
		return nil, errors.NewContextCanceledError("[getMissingTransactionsBatch][%s] aborted", subtreeHash.String(), ctx.Err())
	}

	body, err := util.DoHTTPRequestBodyReaderWithRetry(fetchCtx, txsURL, txIDBytes)
	if err != nil {
		if ctx.Err() != nil {
			return nil, errors.NewContextCanceledError("[getMissingTransactionsBatch][%s] aborted", subtreeHash.String(), ctx.Err())
		}

		// Peer cannot provide requested transactions - report as invalid subtree
		u.publishInvalidSubtree(ctx, subtreeHash.String(), baseURL, peerID, "peer_cannot_provide_transactions")
		return nil, errors.NewExternalError("[getMissingTransactionsBatch][%s] failed to do http request", subtreeHash.String(), err)
	}

	defer body.Close()

	// read the body into transactions using go-bt
	missingTxs := make([]*bt.Tx, 0, len(txHashes))

	var tx *bt.Tx

	for {
		tx, err = u.readTxFromReader(body)
		if err != nil || tx == nil {
			if errors.Is(err, io.EOF) {
				break
			}

			// Our own cancellation can also surface here, mid-body-read; that is not
			// the peer serving bad data.
			if ctx.Err() != nil {
				return nil, errors.NewContextCanceledError("[getMissingTransactionsBatch][%s] aborted", subtreeHash.String(), ctx.Err())
			}

			// Our own fetch deadline expiring mid-body means the peer was too slow to
			// serve the batch, not that it served bad data.
			if fetchCtx.Err() != nil {
				u.publishInvalidSubtree(ctx, subtreeHash.String(), baseURL, peerID, "peer_cannot_provide_transactions")
				return nil, errors.NewExternalError("[getMissingTransactionsBatch][%s] fetch deadline exceeded reading the response", subtreeHash.String(), err)
			}

			// Malformed transaction data from peer - report as invalid subtree
			u.publishInvalidSubtree(ctx, subtreeHash.String(), baseURL, peerID, "malformed_transaction_data")
			// Not recoverable, returning processing error
			return nil, errors.NewProcessingError("[getMissingTransactionsBatch][%s] failed to read transaction from body", subtreeHash.String(), err)
		}

		missingTxs = append(missingTxs, tx)
	}

	if len(missingTxs) != len(txHashes) {
		// Peer sent wrong number of transactions - report as invalid subtree
		u.publishInvalidSubtree(ctx, subtreeHash.String(), baseURL, peerID, "transaction_count_mismatch")
		return nil, errors.NewProcessingError("[getMissingTransactionsBatch][%s] missing tx count mismatch: missing=%d, txHashes=%d", subtreeHash.String(), len(missingTxs), len(txHashes))
	}

	return missingTxs, nil
}

// readTxFromReader reads and validates a single transaction from an io.ReadCloser.
// It includes panic recovery for handling potential runtime errors from the go-bt library.
//
// Stays on the standard tx.ReadFrom path (no arena). The returned *bt.Tx is
// consumed by the caller after this function returns, so script bytes must be
// heap-owned — an arena allocated here would have to be Put before return, at
// which point the script slices would alias soon-to-be-reused arena memory.
// The arena variant is reserved for the bulk subtree-stream decode where the
// entire batch of txs is consumed before the arena is returned to the pool.
//
// Parameters:
//   - body: ReadCloser containing the transaction data
//
// Returns:
//   - *bt.Tx: The parsed transaction
//   - error: Any error encountered during reading or validation
func (u *Server) readTxFromReader(body io.ReadCloser) (tx *bt.Tx, err error) {
	defer func() {
		// there is a bug in go-bt, that does not check input and throws a runtime error in
		// github.com/bsv-blockchain/go-bt/v2@v2.2.2/input.go:76 +0x16b
		if r := recover(); r != nil {
			switch x := r.(type) {
			case string:
				err = errors.NewUnknownError(x)
			case error:
				err = x
			default:
				err = errors.NewError("unknown panic: %v", r)
			}
		}
	}()

	tx = &bt.Tx{}

	_, err = tx.ReadFrom(body)
	if err != nil {
		return nil, err
	}

	return tx, nil
}

// fillLanePosition reads, at utxostore_laneMigration shadow, the own lane position of a record
// whose metadata came back without one, for the subtree's lane bitmaps. That is metadata read with
// GetMeta, which reads no position: the read-back of a record whose metadata did not come back with
// the validator's answer, the validator's answer for a transaction it found already stored, an
// older remote validator's answer, and the SQL store's create. blessMissingTransactions calls it,
// where the position goes into the subtree; the block path's levels, which drop the metadata, do
// not. blessMissing also calls it at shadow, on both paths, for a record that names a mined block,
// before the already-mined check's lanes shadow. The position is only measured, so a failure to read it leaves it at zero, where the
// transaction is counted as one without a position, and is not an error. Under strict lane input
// it is: this is an authoritative read of a record this node stores, and the record must have one.
//
// At lanes the same read also gives the parents' positions when md lacks them.
func (u *Server) fillLanePosition(ctx context.Context, hash *chainhash.Hash, md *meta.Data) error {
	if !u.laneShadow() {
		return nil
	}

	needParents := u.laneParents() &&
		!(lane.TxPositions{Parents: md.ParentLanePositions}).HasParents(len(md.TxInpoints.ParentTxHashes))

	if lane.Valid(md.LanePosition) && !needParents {
		return nil
	}

	read := []fields.FieldName{fields.LanePosition}
	if u.laneParents() {
		read = append(read, fields.ParentLanePositions)
	}

	withLane, err := u.utxoStore.Get(ctx, hash, read...)
	if err == nil && withLane != nil {
		// Only what md lacks: a value it already holds is not replaced.
		if !lane.Valid(md.LanePosition) {
			md.LanePosition = withLane.LanePosition
		}

		if needParents {
			md.ParentLanePositions = withLane.ParentLanePositions
		}
	} else {
		u.logger.Debugf("[fillLanePosition][%s] lane position not read: %v", hash.String(), err)
	}

	if err != nil && u.laneStrict() {
		return errors.NewProcessingError("[fillLanePosition][%s] lane position not read under strict lane input", hash.String(), err)
	}

	return u.strictStorePosition(hash, md.LanePosition)
}

// laneParents reports whether this node runs at utxostore_laneMigration lanes, where each subtree's
// lane positions file holds its nodes' parents' positions.
func (u *Server) laneParents() bool {
	return u.settings != nil && u.settings.UtxoStore.LaneMigration.StoresReorgFiles()
}

// stopsMinedWrites reports whether this node runs at utxostore_laneMigration lanes, where the mined
// write has stopped and the lane rows answer where a transaction was mined.
func (u *Server) stopsMinedWrites() bool {
	return u.settings != nil && u.settings.UtxoStore.LaneMigration.StopsMinedWrites()
}

// laneMinedIn answers, at lanes, whether a block of laneChain's chain took the stored record's own
// lane position, and which (0 for a settled block below the lane floor, which names none). The judge
// loads that chain once, as block validation's parent check does, and every transaction of the
// validation is placed on that view. It reads the position into md when md lacks it. A position the lane index cannot judge is a
// processing error, so the check is retried, never passed as not mined. With refuseRowless, so is
// "not mined" while a block of the chain holds no rows yet, which that block may hide: the
// counter-conflict check asks it of records that existed before the block. The already-mined check
// does not, since it also asks it of every record the block's validation has just created, which no
// block holds, and refusing those would hold every block until its parent's rows land.
func (u *Server) laneMinedIn(ctx context.Context, hash *chainhash.Hash, md *meta.Data, laneChain *lanereader.ParentJudge, refuseRowless bool) (uint32, bool, error) {
	if laneChain == nil {
		return 0, false, errors.NewProcessingError("[subtreevalidation][%s] no chain was given to judge the transaction's lane position on", hash.String())
	}

	if err := u.fillLanePosition(ctx, hash, md); err != nil {
		return 0, false, err
	}

	p := laneChain.Place(md.LanePosition)
	if refuseRowless && p.Rowless {
		p.Unjudged = lanereader.KindNoRows
	}

	if p.Unjudged != "" {
		return 0, false, errors.NewProcessingError("[subtreevalidation][%s] the lane index cannot say whether the transaction is mined on the chain (%s)", hash.String(), p.Unjudged)
	}

	return p.BlockID, p.Mined, nil
}

// laneChainOptions names laneChain's chain, the candidate block's parent's, to the validator, which
// reads a parent transaction's height from that chain's lane rows at lanes. None leaves the validator
// on the main chain.
func laneChainOptions(laneChain *lanereader.ParentJudge) []validator.Option {
	if laneChain == nil {
		return nil
	}

	return []validator.Option{validator.WithCandidateParent(laneChain.Parent())}
}

// strictStorePosition refuses, under strict lane input, a record the store returned without a
// valid own lane position. It is an authoritative answer for a record this node stores, which must
// carry one; nothing repairs it.
func (u *Server) strictStorePosition(hash *chainhash.Hash, position uint64) error {
	if !u.laneStrict() || lane.Valid(position) {
		return nil
	}

	lane.CountStrictRefusal("subtreevalidation", lane.StrictStoreRead, lane.StrictReasonOwnMissing, 1)

	return errors.NewProcessingError("[subtreevalidation][%s] the store returned no valid lane position (%d) under strict lane input", hash.String(), position)
}

// blessMissingTransaction validates a transaction and retrieves its metadata,
// performing the core consensus validation operations required for blockchain inclusion.
//
// This method applies full validation to a transaction, ensuring it adheres to all
// Bitcoin consensus rules and can be properly included in the blockchain. The validation
// includes:
// - Transaction format and structure validation
// - Input signature verification
// - Input UTXO availability and spending authorization
// - Fee calculation and policy enforcement
// - Script execution and validation
// - Double-spend prevention
//
// Upon successful validation, the transaction's metadata is calculated and stored,
// making it available for future reference and for validation of dependent transactions.
// The metadata includes critical information such as input references, output values,
// and transaction state.
//
// This method employs defensive validation techniques with proper error handling
// and logging to ensure robustness even with malformed or invalid transactions.
//
// Parameters:
//   - ctx: Context for cancellation, tracing, and timeouts
//   - subtreeHash: Hash of the subtree containing the transaction (for logging and reference)
//   - tx: The transaction to validate
//   - blockHeight: Height of the block containing the transaction
//   - blockIds: Map of block IDs to check if transactions in the subtree are already mined
//   - laneChain: the lane judge of the chain blockIds holds, loaded once; at utxostore_laneMigration lanes the already-mined checks place lane positions on it
//   - validationOptions: Additional options controlling validation behavior
//
// Returns:
//   - *meta.Data: Transaction metadata structure if validation succeeds, nil otherwise
//   - error: Detailed error information if validation fails for any reason
func (u *Server) blessMissingTransaction(ctx context.Context, blockHash chainhash.Hash, subtreeHash chainhash.Hash, tx *bt.Tx, blockHeight uint32,
	blockIds map[uint32]bool, laneChain *lanereader.ParentJudge, validationOptions *validator.Options) (*meta.Data, error) {
	txMeta, _, err := u.blessMissing(ctx, blockHash, subtreeHash, tx, blockHeight, blockIds, laneChain, validationOptions)

	return txMeta, err
}

// validatorCreatedConflicting reports whether err is the validator's verdict that it created
// the tx as conflicting: TX_CONFLICTING at the top of the error. A store reports TX_CONFLICTING
// deeper in the chain, for an input spending an output of a conflicting tx, beside the input
// failures that rejected the tx.
func validatorCreatedConflicting(err error) bool {
	var verdict *errors.Error

	return errors.As(err, &verdict) && verdict.Code() == errors.ERR_TX_CONFLICTING
}

// blessMissing implements blessMissingTransaction. unlockFailed is true when the validator accepted
// the transaction but its two-phase-commit unlock failed, so the record is still locked.
func (u *Server) blessMissing(ctx context.Context, blockHash chainhash.Hash, subtreeHash chainhash.Hash, tx *bt.Tx, blockHeight uint32,
	blockIds map[uint32]bool, laneChain *lanereader.ParentJudge, validationOptions *validator.Options) (txMeta *meta.Data, unlockFailed bool, err error) {
	start := time.Now()

	defer func() {
		prometheusSubtreeValidationBlessMissingTransaction.Observe(time.Since(start).Seconds())
	}()

	if tx == nil {
		return nil, false, errors.NewTxInvalidError("[blessMissingTransaction][%s/%s] tx is nil", blockHash.String(), subtreeHash.String())
	}

	if tx.IsCoinbase() {
		return nil, false, errors.NewTxInvalidError("[blessMissingTransaction][%s/%s][%s] transaction is coinbase", blockHash.String(), subtreeHash.String(), tx.TxID())
	}

	// validate the transaction in the validation service
	// this should spend utxos, create the tx meta and create new utxos
	txMeta, err = u.validatorClient.ValidateWithOptions(ctx, tx, blockHeight, validationOptions)
	if err != nil && errors.Is(err, errors.ErrTxUnlockFailed) {
		unlockFailed = true

		prometheusSubtreeValidationBlessUnlockFailed.Inc()
		u.logger.Warnf("[blessMissingTransaction][%s/%s][%s] transaction accepted but unlock failed, it stays locked until mined: %v", blockHash.String(), subtreeHash.String(), tx.TxID(), err)

		if txMeta == nil {
			// the response metadata does not survive a gRPC error, so read the accepted record back
			stored := &meta.Data{}
			if getErr := u.utxoStore.GetMeta(ctx, tx.TxIDChainHash(), stored); getErr != nil {
				// Report the accept anyway. The transaction was spent, created and delivered to
				// block assembly; only the proof metadata could not be read, and the one thing the
				// caller still has to do for it is retry the unlock. Returning unlockFailed=false
				// here discarded that, so a store read of proof data turned an accepted parent into
				// a plain bless failure with no retry, stranding its child as TX_LOCKED until the
				// parent is mined. The metadata itself is still not faked: txMeta stays nil.
				u.logger.Warnf("[blessMissingTransaction][%s/%s][%s] failed to read meta of accepted transaction, it stays queued for unlock: %v",
					blockHash.String(), subtreeHash.String(), tx.TxID(), getErr)

				return nil, true, errors.NewProcessingError("[blessMissingTransaction][%s/%s][%s] failed to read meta of accepted transaction", blockHash.String(), subtreeHash.String(), tx.TxID(), getErr)
			}

			txMeta = stored
		}

		err = nil
	}

	// The validator returns a broken spend rule under a ProcessingError. With SkipPolicyChecks,
	// which only the block paths set, coinbase maturity is checked at the block's height and
	// finality against the block's parent (selectFinalityComparisonTime), so it is a verdict on
	// the block. Without it, maturity is checked at tip+1 and finality against the tip's median
	// time, and a peer one block ahead is not at fault.
	if err != nil && validationOptions.SkipPolicyChecks && errors.IsBlockSpendRuleViolation(err) {
		return nil, false, errors.NewTxInvalidError("[blessMissingTransaction][%s/%s][%s] transaction breaks a consensus spend rule", blockHash.String(), subtreeHash.String(), tx.TxID(), err)
	}

	// Only the validator's created-as-conflicting verdict gets past here: a rejection also
	// carries the stores' per-input TX_CONFLICTING, deeper in the chain.
	if err != nil && !validatorCreatedConflicting(err) {
		return nil, false, errors.NewProcessingError("[blessMissingTransaction][%s/%s][%s] failed to validate transaction", blockHash.String(), subtreeHash.String(), tx.TxID(), err)
	}

	// A remote validator's metadata does not survive a gRPC error, so a block's tx it has just
	// created as conflicting arrives without it; read the record back, as for an unlock failure.
	// A record another candidate block created meanwhile must not stand in for a rejection,
	// which the gate above already turned away. That relies on the verdict's own code being on
	// top: the gRPC client keeps the whole chain, and the HTTP fallback, which reports only the
	// deepest public cause, refuses createConflicting (validator http_options_guard.go).
	if err != nil && txMeta == nil && validationOptions.CreateConflicting {
		stored := &meta.Data{}
		if getErr := u.utxoStore.GetMeta(ctx, tx.TxIDChainHash(), stored); getErr != nil {
			return nil, false, errors.NewProcessingError("[blessMissingTransaction][%s/%s][%s] failed to read meta of transaction created as conflicting", blockHash.String(), subtreeHash.String(), tx.TxID(), getErr)
		}

		if !stored.Conflicting {
			return nil, false, errors.NewProcessingError("[blessMissingTransaction][%s/%s][%s] transaction created as conflicting is not stored as conflicting", blockHash.String(), subtreeHash.String(), tx.TxID(), err)
		}

		txMeta = stored
	}
	if err != nil {
		// a peer subtree's conflicting tx is expected and kept aside; a block's is stored as conflicting
		if validationOptions.CreateConflicting {
			u.logger.Warnf("[blessMissingTransaction][%s/%s][%s] transaction is conflicting", blockHash.String(), subtreeHash.String(), tx.TxID())
		} else {
			u.logger.Debugf("[blessMissingTransaction][%s/%s][%s] transaction is conflicting", blockHash.String(), subtreeHash.String(), tx.TxID())
		}
	}

	// Not recoverable, returning processing error. A conflicting rejection reaches this
	// point with err set; wrap it so callers can still tell it apart.
	if txMeta == nil {
		if err != nil {
			return nil, false, errors.NewProcessingError("[blessMissingTransaction][%s/%s][%s] tx meta is nil", blockHash.String(), subtreeHash.String(), tx.TxID(), err)
		}

		return nil, false, errors.NewProcessingError("[blessMissingTransaction][%s/%s][%s] tx meta is nil", blockHash.String(), subtreeHash.String(), tx.TxID())
	}

	// At utxostore_laneMigration shadow, the lanes shadow of the check below, counted only, judged
	// on the same chain: blockIds, the ancestry the caller validates against, or the main chain
	// when the caller gave none.
	if r := lanereader.Current(); r != nil && !u.stopsMinedWrites() {
		view := r.MainView()
		if len(blockIds) > 0 {
			view = r.ViewOfIDs(blockIds)
		}

		// A record that already existed and names a mined block, the case the check below can
		// reject, comes back without its position; read it now, and keep it on txMeta so the read
		// where the transaction goes into the subtree's metadata is not repeated when the record
		// has one. A record with no mined block needs no position for the check, so nothing is
		// read, and such a record that came back without its position counts no_position even
		// though the store holds one.
		if len(txMeta.BlockIDs) > 0 {
			if err = u.fillLanePosition(ctx, tx.TxIDChainHash(), txMeta); err != nil {
				return nil, unlockFailed, err
			}
		}

		r.CompareBlocks(lanereader.ReaderSubtreeAlreadyMined, view, *tx.TxIDChainHash(), txMeta.LanePosition, txMeta.BlockIDs)
	}

	// check whether this transaction was already mined on our chain by comparing the block ids
	if len(txMeta.BlockIDs) > 0 && len(blockIds) > 0 {
		for _, blockID := range txMeta.BlockIDs {
			if blockIds[blockID] {
				// unlockFailed is carried through, not reset: these checks run after acceptance,
				// so the record is spent, created and delivered even though the bless is rejected
				// here, and the caller still has to retry its unlock.
				// The block id is the store's key, not a public identifier, and this
				// verdict's class is on the shared allowlist, so any boundary that
				// sees it shows its message: the id is logged, not returned.
				u.logger.Warnf("[blessMissingTransaction][%s/%s][%s] transaction is already mined on our chain, in block ID %d", blockHash.String(), subtreeHash.String(), tx.TxID(), blockID)

				return nil, unlockFailed, errors.NewTxInvalidError("[blessMissingTransaction][%s/%s][%s] transaction is already mined on our chain", blockHash.String(), subtreeHash.String(), tx.TxID())
			}
		}
	}

	// At utxostore_laneMigration lanes the mined write has stopped, so the record lists no block it
	// was mined in since the switch: its own lane position on the chain of blockIds answers instead.
	// It comes after the record's list, so a lane error never hides a block the record proves.
	if u.stopsMinedWrites() && len(blockIds) > 0 {
		blockID, mined, err := u.laneMinedIn(ctx, tx.TxIDChainHash(), txMeta, laneChain, false)
		if err != nil {
			return nil, unlockFailed, err
		}

		if mined {
			u.logger.Warnf("[blessMissingTransaction][%s/%s][%s] transaction is already mined on our chain, in block ID %d (0: a settled block below the lane floor)", blockHash.String(), subtreeHash.String(), tx.TxID(), blockID)

			return nil, unlockFailed, errors.NewTxInvalidError("[blessMissingTransaction][%s/%s][%s] transaction is already mined on our chain", blockHash.String(), subtreeHash.String(), tx.TxID())
		}
	}

	// The same check, and the same verdict rule, as a block's conflicting txs get on the cached and
	// fresh paths, asked of one tx. A missing record fails it, as on the fresh path.
	if txMeta.Conflicting {
		if _, err = u.checkCounterConflictingOnCurrentChainBatch(ctx, []chainhash.Hash{*tx.TxIDChainHash()}, blockIds, laneChain, failOnMissingRecords); err != nil {
			return nil, unlockFailed, errors.NewProcessingError("[blessMissingTransaction][%s/%s][%s] failed to check counter conflicting tx on current chain", blockHash.String(), subtreeHash.String(), tx.TxID(), err)
		}
	}

	return txMeta, unlockFailed, nil
}

// ValidateSubtree encapsulates all the necessary information required to validate a transaction subtree.
//
// This structure provides a clean interface for the validation methods, containing the identifying
// information for the subtree, source location for retrieving missing transactions, and configuration
// options for the validation process. It serves as the primary input parameter for subtree validation
// operations throughout the service.
type ValidateSubtree struct {
	// SubtreeHash is the unique identifier hash of the subtree to be validated
	SubtreeHash chainhash.Hash

	// PeerID is the ID of the peer from which we received the subtree
	PeerID string

	// BaseURL is the source URL for retrieving missing transactions if needed
	BaseURL string

	// TxHashes contains the list of transaction hashes in the subtree
	// This may be empty if the subtree transactions need to be fetched from the store
	TxHashes []chainhash.Hash

	// AllowFailFast enables early termination of validation when an error is encountered.
	// When true, validation stops at the first error for quick failure detection.
	// When false, validation attempts to process all transactions to collect comprehensive error information.
	AllowFailFast bool

	// FromBlock marks a subtree validated for a block (CheckBlockSubtrees,
	// CheckSubtreeFromBlock). Its cache probe uses the block probe pool, so a burst
	// of peer-announced subtrees cannot delay it.
	FromBlock bool
}

type metaSliceItem struct {
	fee         uint64
	sizeInBytes uint64
	coinbase    bool
	conflicting bool
	creating    bool
	isSet       bool
	// keptAside marks a tx of a peer subtree that conflicts with a tx this node accepted,
	// or descends from one. It is not validated or stored until a block references it.
	keptAside  bool
	txInpoints subtreepkg.TxInpoints
	// lanePosition is the transaction's own lane position, 0 when none was known: the txmeta
	// cache keeps it at utxostore_laneMigration shadow, a store read asks for it then, and a
	// create returns it. Only the subtree's lane bitmaps read it.
	lanePosition uint64
	// parentPositions is the lane position of each of its parents, in txInpoints parent order, at
	// utxostore_laneMigration lanes: the txmeta cache keeps them then, a store read asks for them,
	// and the validator's answer carries them. Only the subtree's lane positions file reads them.
	// It is nil when unknown, and a pointer to keep the item, held once per transaction, one word
	// here rather than the three of a slice. Read it with parents.
	parentPositions *[]uint64
}

// parents returns the parents' lane positions, or nil when they are unknown.
func (m *metaSliceItem) parents() []uint64 {
	if m.parentPositions == nil {
		return nil
	}

	return *m.parentPositions
}

// newParentPositions returns a metaSliceItem's parentPositions for positions read from a record or
// its metadata, nil when there are none. The slice header is a new one: a pointer to the field the
// positions came from would keep the whole of that metadata alive.
func newParentPositions(positions []uint64) *[]uint64 {
	if len(positions) == 0 {
		return nil
	}

	// copied here, so nothing is allocated on the way out above
	held := positions

	return &held
}

// subtreeAlreadyHandled reports whether the subtree needs no validation: it is stored as
// validated, or, on the peer path, stored with its conflicting txs kept aside, waiting for the
// block that references it. A block validates such a subtree. The kept-aside check runs
// alongside the subtree's own, so a new subtree pays no extra round trip.
func (u *Server) subtreeAlreadyHandled(ctx context.Context, v ValidateSubtree) (bool, error) {
	var (
		subtreeExists, keptAsideExists bool
		subtreeExistsErr, keptAsideErr error
		existsWg                       sync.WaitGroup
	)

	existsWg.Go(func() {
		subtreeExists, subtreeExistsErr = u.GetSubtreeExists(ctx, &v.SubtreeHash)
	})

	if !v.FromBlock && u.subtreeStore != nil {
		existsWg.Go(func() {
			keptAsideExists, keptAsideErr = u.subtreeStore.Exists(ctx, v.SubtreeHash[:], fileformat.FileTypeSubtreeConflicting)
		})
	}

	existsWg.Wait()

	if subtreeExistsErr != nil {
		return false, errors.NewStorageError("[ValidateSubtreeInternal][%s] failed to check if subtree exists in store", v.SubtreeHash.String(), subtreeExistsErr)
	}

	if subtreeExists {
		// If the subtree is already in the store, it means it is already validated.
		return true, nil
	}

	// only consulted once the subtree is known not to be stored
	if keptAsideErr != nil {
		return false, errors.NewStorageError("[ValidateSubtreeInternal][%s] failed to check for kept-aside conflicting txs", v.SubtreeHash.String(), keptAsideErr)
	}

	if !keptAsideExists {
		return false, nil
	}

	// the subtree to check is written second; without it the first pass did not finish
	toCheckExists, err := u.subtreeStore.Exists(ctx, v.SubtreeHash[:], fileformat.FileTypeSubtreeToCheck)
	if err != nil {
		return false, errors.NewStorageError("[ValidateSubtreeInternal][%s] failed to check for the subtree to check", v.SubtreeHash.String(), err)
	}

	return toCheckExists, nil
}

// ValidateSubtreeInternal performs the actual validation of a subtree.
//
// This is the core method of the subtree validation service, responsible for the
// complete validation process of a transaction subtree. It handles the complex task
// of verifying that all transactions in a subtree are valid both individually and
// collectively, ensuring they can be safely added to the blockchain.
//
// The validation process includes several key steps:
// 1. Retrieving the subtree structure and transaction list
// 2. Identifying which transactions need validation (missing metadata)
// 3. Retrieving missing transactions from appropriate sources
// 4. Validating transaction dependencies and ordering
// 5. Applying consensus rules to each transaction
// 6. Managing transaction metadata storage and updates
// 7. Handling any conflicts or validation failures
//
// The method employs several optimization techniques:
// - Batch processing of transaction validations where possible
// - Caching of transaction metadata to avoid redundant validation
// - Parallel processing of independent transaction validations
// - Early termination for invalid subtrees (when AllowFailFast is true)
// - Efficient retrieval of missing transactions in batches
//
// The method includes comprehensive error handling and logging to ensure
// problems can be diagnosed and resolved effectively.
//
// Parameters:
//   - ctx: Context for cancellation, tracing, and request-scoped values
//   - v: ValidateSubtree struct containing the subtree hash, base URL, and configuration
//   - blockHeight: The height of the block containing the subtree
//   - blockIds: Map of block IDs to check if transactions are already mined
//   - laneChain: the lane judge of the chain blockIds holds, loaded once; at utxostore_laneMigration lanes the already-mined checks place lane positions on it
//   - validationOptions: Additional options controlling validation behavior
//
// Returns:
//   - error: Detailed error information if validation fails, nil on success
//
// This method is typically called by higher-level API handlers after performing
// necessary authorization and parameter validation.
//
// In-block-parent height resolution is governed entirely by the validator
// options the caller supplies: block-validation callers (CheckBlockSubtrees,
// the legacy branch of checkSubtreeFromBlock) pass
// WithUnconfirmedParentsAtCandidateHeight(true) so same-block parents resolve
// at the candidate height; peer-announced subtree validation does NOT set it
// and remains fail-closed (unconfirmed parents reject with
// bad-txns-unconfirmed-input-in-block), with the block-validation path as the
// authoritative backstop.
func (u *Server) ValidateSubtreeInternal(ctx context.Context, v ValidateSubtree, blockHeight uint32,
	blockIds map[uint32]bool, laneChain *lanereader.ParentJudge, validationOptions ...validator.Option) (subtree *subtreepkg.Subtree, err error) {
	stat := gocore.NewStat("ValidateSubtreeInternal")
	startTotal := time.Now()

	ctx, _, endSpan := tracing.Tracer("subtreevalidation").Start(ctx, "ValidateSubtreeInternal",
		tracing.WithHistogram(prometheusSubtreeValidationValidateSubtree),
		tracing.WithDebugLogMessage(u.logger, "[ValidateSubtreeInternal][%s] called", v.SubtreeHash.String()),
	)

	defer func() {
		endSpan(err)
	}()

	start := gocore.CurrentTime()

	// Get the subtree hashes if they were passed in
	txHashes := v.TxHashes

	if txHashes == nil {
		var handled bool

		handled, err = u.subtreeAlreadyHandled(ctx, v)

		stat.NewStat("1. subtreeExists").AddTime(start)

		if err != nil || handled {
			return nil, err
		}

		txHashes, err = u.getSubtreeTxHashes(ctx, stat, &v.SubtreeHash, v.BaseURL, v.PeerID)
		if err != nil {
			return nil, errors.NewServiceError("[ValidateSubtreeInternal][%s] failed to get subtree from network", v.SubtreeHash.String(), err)
		}
	}

	// Reject a duplicate tx before validating anything: it would otherwise be validated twice,
	// concurrently, through the same *bt.Tx, and the subtree's txs written to the UTXO store
	// before the subtree is rejected.
	if err = checkSubtreeDuplicates(v.SubtreeHash, txHashes); err != nil {
		return nil, err
	}

	// create the empty subtree
	height := math.Ceil(math.Log2(float64(len(txHashes))))

	subtree, err = subtreepkg.NewTree(int(height))
	if err != nil {
		return nil, errors.NewProcessingError("failed to create new subtree", err)
	}

	subtreeMeta := subtreepkg.NewSubtreeMeta(subtree)

	failFastValidation := u.settings.Block.FailFastValidation
	abandonTxThreshold := u.settings.BlockValidation.SubtreeValidationAbandonThreshold
	maxRetries := u.settings.BlockValidation.ValidationMaxRetries

	retrySleepDuration := u.settings.BlockValidation.RetrySleep

	// TODO document, what does this do?
	subtreeWarmupCount := u.settings.BlockValidation.ValidationWarmupCount

	subtreeWarmupCountInt32, err := safeconversion.IntToInt32(subtreeWarmupCount)
	if err != nil {
		return nil, err
	}

	// TODO document, what is the logic here?
	failFast := v.AllowFailFast && failFastValidation && u.subtreeCount.Add(1) > subtreeWarmupCountInt32

	// txs the validator rejected as conflicting are never in the txmeta cache, so their
	// misses must not make the fail-fast check wait for them to arrive
	var missAllowance uint32
	if failFast {
		missAllowance = uint32(u.conflictingCount(txHashes)) // nolint: gosec // G115: a subtree is far below 2^32 transactions
	}

	// txMetaSlice will be populated with the txMeta data for each txHash
	// in the retry attempts, only the tx hashes that are missing will be retried, not the whole subtree
	txMetaSlice := make([]metaSliceItem, len(txHashes))

	// txs of a peer subtree kept aside because they conflict with txs this node accepted
	var keptAside []missingTx

	for attempt := 1; attempt <= maxRetries+1; attempt++ {
		if attempt > 1 {
			prometheusSubtreeValidationValidateSubtreeRetry.Inc()
		}

		var logMsg string

		switch {
		case u.isPrioritySubtreeCheckActive(v.SubtreeHash.String()):
			failFast = false
			logMsg = fmt.Sprintf("[ValidateSubtreeInternal][%s] [attempt #%d] Priority request (fail fast=%v) - final priority attempt to process subtree, this time with full checks enabled", v.SubtreeHash.String(), attempt, failFast)
		case attempt > maxRetries:
			failFast = false
			logMsg = fmt.Sprintf("[ValidateSubtreeInternal][%s] [attempt #%d] final attempt to process subtree, this time with full checks enabled", v.SubtreeHash.String(), attempt)
		default:
			logMsg = fmt.Sprintf("[ValidateSubtreeInternal][%s] [attempt #%d] (fail fast=%v) process %d txs from subtree", v.SubtreeHash.String(), attempt, failFast, len(txHashes))
		}

		u.logger.Debugf("%s", logMsg)

		// unlike many other lists, this needs to be a pointer list, because a lot of values could be empty = nil

		// 1. First attempt to load the txMeta from the cache...
		probePool := &u.peerProbePool
		if v.FromBlock {
			probePool = &u.blockProbePool
		}

		missed, err := u.probeTxMetaCache(ctx, probePool, txHashes, txMetaSlice, failFast, missAllowance)
		if err != nil {
			if errors.Is(err, errors.ErrThresholdExceeded) {
				u.logger.Warnf("[ValidateSubtreeInternal][%s] [attempt #%d] too many missing txmeta entries in cache (fail fast check only, will retry)", v.SubtreeHash.String(), attempt)
				if waitErr := u.waitForRetryOrPriority(ctx, v.SubtreeHash.String(), retrySleepDuration); waitErr != nil {
					return nil, waitErr
				}

				continue
			}

			// Don't wrap the error again, processTxMetaUsingCache returns the correctly formatted error.
			return nil, err
		}

		if failFast && abandonTxThreshold > 0 && missed > abandonTxThreshold+int(missAllowance) {
			// Not recoverable, returning processing error
			return nil, errors.NewProcessingError("[ValidateSubtreeInternal][%s] [attempt #%d] failed to get tx meta from cache", v.SubtreeHash.String(), attempt, err)
		}

		if missed > 0 {
			batched := u.settings.SubtreeValidation.BatchMissingTransactions

			// 2. ...then attempt to load the txMeta from the store (i.e - aerospike in production)
			missed, err = u.processTxMetaUsingStoreAllowing(ctx, txHashes, txMetaSlice, blockIds, laneChain, batched, failFast, false, int(missAllowance))
			if err != nil {
				// Only fail fast can exceed the threshold, and fail fast is off on the final attempt, so
				// retrying here ends in the network fetch below instead of dropping the subtree.
				if errors.Is(err, errors.ErrThresholdExceeded) {
					u.logger.Warnf("[ValidateSubtreeInternal][%s] [attempt #%d] too many txs missing from the store (fail fast check only, will retry)", v.SubtreeHash.String(), attempt)
					if waitErr := u.waitForRetryOrPriority(ctx, v.SubtreeHash.String(), retrySleepDuration); waitErr != nil {
						return nil, waitErr
					}

					continue
				}

				// Don't wrap the error again, processTxMetaUsingStore returns the correctly formatted error.
				return nil, err
			}
		}

		if v.FromBlock {
			if err = u.checkStoredConflictingAtHeight(ctx, txHashes, txMetaSlice, nil, blockHeight, validator.ProcessOptions(validationOptions...)); err != nil {
				return nil, err
			}
		}

		if missed > 0 {
			// 3. ...then attempt to load the txMeta from the network
			start, stat5, ctx5 := tracing.NewStatFromDefaultContext(ctx, "5. processMissingTransactions")
			// missingTxHashes is a slice if all txHashes in the subtree, but only the missing ones are not nil
			// this is done to make sure the order is preserved when getting them in parallel
			// compact the missingTxHashes to only a list of the missing ones
			missingTxHashesCompacted := make([]utxo.UnresolvedMetaData, 0, missed)

			for idx, txHash := range txHashes {
				if !txMetaSlice[idx].isSet && !txHash.IsEqual(subtreepkg.CoinbasePlaceholderHash) {
					missingTxHashesCompacted = append(missingTxHashesCompacted, utxo.UnresolvedMetaData{
						Hash: txHash,
						Idx:  idx,
					})
				}
			}

			u.logger.Debugf("[ValidateSubtreeInternal][%s] [attempt #%d] processing %d missing tx for subtree instance", v.SubtreeHash.String(), attempt, len(missingTxHashesCompacted))

			keptAside, err = u.processMissingTransactions(
				ctx5,
				v.SubtreeHash,
				subtree,
				missingTxHashesCompacted,
				txHashes,
				v.BaseURL,
				v.PeerID,
				txMetaSlice,
				blockHeight,
				blockIds, laneChain,
				!v.FromBlock,
				validationOptions...,
			)
			if err != nil {
				// u.logger.Errorf("SAO %s", err)
				// Don't wrap the error again, processMissingTransactions returns the correctly formatted error.
				return nil, err
			}

			stat5.AddTime(start)
		}

		break
	}

	start = gocore.CurrentTime()

	u.logger.Debugf("[ValidateSubtreeInternal][%s] adding %d nodes to subtree instance", v.SubtreeHash.String(), len(txHashes))

	// At shadow, the subtree's lane bitmaps: each member's own lane position, by lane, for the
	// block gate to merge into its block's rows. The coinbase placeholder has no position yet.
	var laneBits *lane.BitmapsBuilder
	if u.laneShadow() {
		laneBits = lane.NewBitmapsBuilder()
	}

	// At lanes, the subtree's lane positions file: each node's own position, in node order, and
	// then its parents' positions.
	var lanePositions []uint64
	if u.laneParents() {
		lanePositions = make([]uint64, 0, len(txHashes))
	}

	for idx, txHash := range txHashes {
		// if placeholder just add it and continue
		if idx == 0 && txHash.Equal(*subtreepkg.CoinbasePlaceholderHash) {
			err = subtree.AddCoinbaseNode()
			if err != nil {
				return nil, errors.NewProcessingError("[ValidateSubtreeInternal][%s] failed to add coinbase placeholder node to subtree", v.SubtreeHash.String(), err)
			}

			if lanePositions != nil {
				lanePositions = append(lanePositions, lane.None)
			}

			continue
		}

		// a kept-aside tx is not validated; the subtree is stored with it set aside below
		if txMetaSlice[idx].keptAside {
			continue
		}

		if !txMetaSlice[idx].isSet {
			return nil, errors.NewProcessingError("[ValidateSubtreeInternal][%s] tx meta not found in txMetaSlice at index %d: %s", v.SubtreeHash.String(), idx, txHash.String())
		}

		if txMetaSlice[idx].coinbase {
			// Not recoverable, returning TxInvalid error
			return nil, errors.NewTxInvalidError("[ValidateSubtreeInternal][%s] invalid subtree index for coinbase tx %d: %s", v.SubtreeHash.String(), idx, txHash.String())
		}

		// finally add the transaction hash and fee to the subtree
		if err = subtree.AddNode(txHash, txMetaSlice[idx].fee, txMetaSlice[idx].sizeInBytes); err != nil {
			return nil, errors.NewProcessingError("[ValidateSubtreeInternal][%s] failed to add node to subtree / subtreeMeta", v.SubtreeHash.String(), err)
		}

		// mark the transaction as conflicting if it is
		if txMetaSlice[idx].conflicting {
			if err = subtree.AddConflictingNode(txHash); err != nil {
				return nil, errors.NewProcessingError("[ValidateSubtreeInternal][%s] failed to add conflicting node to subtree", v.SubtreeHash.String(), err)
			}
		}

		if laneBits != nil {
			laneBits.Add(txMetaSlice[idx].lanePosition)
		}

		if lanePositions != nil {
			lanePositions = append(lanePositions, txMetaSlice[idx].lanePosition)
		}

		// add the txMeta data we need for block validation
		subtreeIdx := subtree.Length() - 1

		if err = subtreeMeta.SetTxInpoints(subtreeIdx, txMetaSlice[idx].txInpoints); err != nil {
			return nil, errors.NewProcessingError("[ValidateSubtreeInternal][%s] failed to set parent tx hash in subtreeMeta", v.SubtreeHash.String(), err)
		}
	}

	stat.NewStat("6. addAllTxHashFeeSizesToSubtree").AddTime(start)

	// every node passed the checks above; a subtree with kept-aside txs is never stored as validated
	if len(keptAside) > 0 {
		return nil, u.storeSubtreeWithConflictingTxs(ctx, v.SubtreeHash, txHashes, keptAside)
	}

	var laneBitmaps *lane.SubtreeBitmaps

	if laneBits != nil {
		lane.CountTxsWithoutPosition(laneBitmapsService, laneBits.Unpositioned())

		bitmaps := laneBits.Subtree(v.SubtreeHash)
		laneBitmaps = &bitmaps
	}

	var parentPositions [][]uint64
	if lanePositions != nil {
		if parentPositions, err = subtreeParentPositions(v.SubtreeHash, txHashes, txMetaSlice); err != nil {
			return nil, err
		}
	}

	if err = u.storeSubtreeFiles(ctx, stat, &v.SubtreeHash, subtree, subtreeMeta, laneBitmaps, lanePositions, parentPositions); err != nil {
		return nil, err
	}

	// only set this on no errors
	prometheusSubtreeValidationValidateSubtreeDuration.Observe(float64(time.Since(startTotal).Microseconds()) / 1_000_000)

	// Increase peer's reputation for providing a valid subtree, never a legacy peer's: see
	// reportsValidSubtreeTo.
	if u.p2pClient != nil && reportsValidSubtreeTo(v.PeerID) {
		if err := u.p2pClient.ReportValidSubtree(ctx, v.PeerID, v.SubtreeHash.String()); err != nil {
			u.logger.Warnf("[ValidateSubtreeInternal][%s] failed to report valid subtree to peer %s: %v", v.SubtreeHash.String(), v.PeerID, err)
		}
	}

	return subtree, nil
}

func (u *Server) waitForRetryOrPriority(ctx context.Context, subtreeHash string, retrySleepDuration time.Duration) error {
	if retrySleepDuration <= 0 || u.isPrioritySubtreeCheckActive(subtreeHash) {
		return nil
	}

	timer := time.NewTimer(retrySleepDuration)
	defer timer.Stop()

	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return errors.NewContextCanceledError("[ValidateSubtreeInternal][%s] context canceled while waiting to retry: %v", subtreeHash, ctx.Err())
		case <-timer.C:
			return nil
		case <-ticker.C:
			if u.isPrioritySubtreeCheckActive(subtreeHash) {
				return nil
			}
		}
	}
}

// subtreeParentPositions returns, for each node of a subtree at utxostore_laneMigration lanes, its
// parents' lane positions, from txMetaSlice. A node without one valid position per parent is an
// error: a stored subtree is not validated again, so it must not be stored without them.
func subtreeParentPositions(subtreeHash chainhash.Hash, txHashes []chainhash.Hash, txMetaSlice []metaSliceItem) ([][]uint64, error) {
	parents := make([][]uint64, len(txHashes))

	for idx := range txHashes {
		count := len(txMetaSlice[idx].txInpoints.ParentTxHashes)
		positions := txMetaSlice[idx].parents()

		if !(lane.TxPositions{Parents: positions}).HasParents(count) {
			lane.CountStrictRefusal("subtreevalidation", lane.StrictStoreRead, lane.StrictReasonParentMissing, 1)

			return nil, errors.NewProcessingError("[ValidateSubtreeInternal][%s] %s has no valid lane position for each of its %d parents", subtreeHash.String(), txHashes[idx].String(), count)
		}

		parents[idx] = positions
	}

	return parents, nil
}

// storeSubtreeFiles writes a validated subtree's files, all with one expiry: its meta, and beside it
// its lane bitmaps when laneBitmaps is not nil (utxostore_laneMigration shadow) and its lane
// positions file when lanePositions is not nil (utxostore_laneMigration lanes), holding them and
// parentPositions, each node's parents' positions, then the subtree file once all are written. A
// write the store refuses fails the call, so the subtree is not stored and its next validation
// tries them all again.
func (u *Server) storeSubtreeFiles(ctx context.Context, stat *gocore.Stat, subtreeHash *chainhash.Hash, subtree *subtreepkg.Subtree, subtreeMeta *subtreepkg.Meta, laneBitmaps *lane.SubtreeBitmaps, lanePositions []uint64, parentPositions [][]uint64) error {
	ctx, _, deferFn := tracing.Tracer("subtreevalidation").Start(ctx, "storeSubtreeFiles",
		tracing.WithParentStat(stat),
		tracing.WithDebugLogMessage(u.logger, "[storeSubtreeFiles][%s] called", subtreeHash.String()),
	)
	defer deferFn()

	// does the merkle tree give the correct root?
	merkleRoot := subtree.RootHash()
	if !merkleRoot.IsEqual(subtreeHash) {
		return errors.NewSubtreeInvalidError("subtree root hash does not match")
	}

	dah := u.utxoStore.GetBlockHeight() + u.settings.GetSubtreeValidationBlockHeightRetention()

	// The lane bitmaps file and the lane positions file only have to exist before the subtree
	// file, which is read as "this subtree is done", so they are written beside the meta rather
	// than before it: a subtree waits for no extra write in turn. Every return waits for them, so
	// no write outlives the call.
	waitForBitmaps := func() error { return nil }
	waitForPositions := func() error { return nil }

	if laneBitmaps != nil {
		waitForBitmaps = writeBeside(func() error {
			return u.storeSubtreeLaneBitmaps(ctx, subtreeHash, *laneBitmaps, dah)
		})

		defer func() { _ = waitForBitmaps() }()
	}

	if lanePositions != nil {
		waitForPositions = writeBeside(func() error {
			return u.storeSubtreeLanePositions(ctx, subtreeHash, subtree, lanePositions, parentPositions, dah)
		})

		defer func() { _ = waitForPositions() }()
	}

	// The meta is written before the subtree, not beside it. The .subtree file is what
	// every later check reads as "this subtree is done": the quorum lock's file check on
	// the peer path, subtreeAlreadyHandled on the block path. Written in parallel, a meta
	// write that failed after the subtree write succeeded left a stored subtree with no
	// meta, and nothing on this service ever wrote it again. Written in order, a stored
	// subtree from this path always has its meta, and a failed meta write leaves no
	// subtree, so the next announcement or block validates it again. The cost is the
	// meta write's latency, which no longer overlaps the subtree write.
	u.logger.Debugf("[ValidateSubtreeInternal][%s] serialize subtree meta", subtreeHash.String())

	completeSubtreeMetaBytes, err := subtreeMeta.Serialize()
	if err != nil {
		return errors.NewProcessingError("[ValidateSubtreeInternal][%s] failed to serialize subtree meta", subtreeHash.String(), err)
	}

	u.logger.Debugf("[ValidateSubtreeInternal][%s] store subtree meta", subtreeHash.String())

	if err = u.subtreeStore.Set(ctx,
		merkleRoot[:],
		fileformat.FileTypeSubtreeMeta,
		completeSubtreeMetaBytes,
		options.WithDeleteAt(dah),
	); err != nil {
		if errors.Is(err, errors.ErrBlobAlreadyExists) {
			u.logger.Warnf("[ValidateSubtreeInternal][%s] subtree meta already exists in store", subtreeHash.String())
		} else {
			if lanePositions != nil && ctx.Err() == nil {
				lane.CountReorgFileFailure(lane.ReorgFileMeta, lane.ReorgFileWriteFailed)
			}

			return errors.NewStorageError("[ValidateSubtreeInternal][%s] failed to store subtree meta", subtreeHash.String(), err)
		}
	}

	u.logger.Debugf("[ValidateSubtreeInternal][%s] serialize subtree", subtreeHash.String())

	completeSubtreeBytes, err := subtree.Serialize()
	if err != nil {
		return errors.NewProcessingError("[ValidateSubtreeInternal][%s] failed to serialize subtree", subtreeHash.String(), err)
	}

	if err = waitForBitmaps(); err != nil {
		return err
	}

	if err = waitForPositions(); err != nil {
		return err
	}

	u.logger.Debugf("[ValidateSubtreeInternal][%s] store subtree", subtreeHash.String())

	if err = u.subtreeStore.Set(ctx,
		merkleRoot[:],
		fileformat.FileTypeSubtree,
		completeSubtreeBytes,
		options.WithDeleteAt(dah),
	); err != nil {
		if errors.Is(err, errors.ErrBlobAlreadyExists) {
			u.logger.Warnf("[ValidateSubtreeInternal][%s] subtree already exists in store", subtreeHash.String())
		} else {
			return errors.NewStorageError("[ValidateSubtreeInternal][%s] failed to store subtree", subtreeHash.String(), err)
		}
	}

	_ = u.SetSubtreeExists(subtreeHash)

	return nil
}

// writeBeside runs write on its own goroutine. The function returned waits for it to finish and
// returns its error.
func writeBeside(write func() error) (wait func() error) {
	done := make(chan struct{})

	var writeErr error

	go func() {
		defer close(done)

		writeErr = write()
	}()

	return func() error {
		<-done

		return writeErr
	}
}

// laneBitmapsService labels the transactions this service leaves out of a subtree's lane bitmaps.
const laneBitmapsService = "subtreevalidation"

// storeSubtreeLaneBitmaps writes a subtree's lane bitmaps file, before its subtree file and with
// its expiry, so the block gate finds it beside the subtree. A write the store refuses, such as
// one whose delete-at height the blockchain database could not schedule, returns a storage error
// so the subtree is not stored without the file; the meta and subtree writes need the same
// database. Bitmaps that cannot be encoded are a lane fault, not a store one, and at shadow
// nothing acts on lanes, so they do not stop the subtree: they are logged and counted, and the
// mined step writes the missing file again from the subtree's records. Either failure counts as
// write_failed. A file
// already there, from an earlier validation of the same subtree, is kept.
func (u *Server) storeSubtreeLaneBitmaps(ctx context.Context, subtreeHash *chainhash.Hash, bitmaps lane.SubtreeBitmaps, dah uint32) error {
	data, err := lane.EncodeSubtreeBitmaps(bitmaps)
	if err != nil {
		lane.CountMissingBitmaps(lane.BlockPeer, lane.MissingBitmapsWriteFailed, 1)
		u.logger.Warnf("[ValidateSubtreeInternal][%s] storing the subtree without its lane bitmaps file, which could not be encoded; the mined step writes it again: %v", subtreeHash.String(), err)

		return nil
	}

	err = u.subtreeStore.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtreeLaneBitmaps, data, options.WithDeleteAt(dah))
	if err == nil || errors.Is(err, errors.ErrBlobAlreadyExists) {
		return nil
	}

	lane.CountMissingBitmaps(lane.BlockPeer, lane.MissingBitmapsWriteFailed, 1)

	return errors.NewStorageError("[ValidateSubtreeInternal][%s] failed to store subtree lane bitmaps", subtreeHash.String(), err)
}

// storeSubtreeLanePositions writes a subtree's lane positions file, holding each node's own
// position and its parents', before its subtree file and with its expiry. A write the store refuses
// returns a storage error, and positions that cannot make a file, such as a node without one, a
// processing error: either way the subtree is not stored without the file, and its next validation
// tries again. A file already there is kept.
func (u *Server) storeSubtreeLanePositions(ctx context.Context, subtreeHash *chainhash.Hash, subtree *subtreepkg.Subtree, positions []uint64, parentPositions [][]uint64, dah uint32) error {
	data, err := lane.EncodeSubtreeLanes(subtree, positions, slices.Concat(parentPositions...), func(node int) int {
		if node >= len(parentPositions) {
			return 0
		}

		return len(parentPositions[node])
	})
	if err != nil {
		lane.CountReorgFileFailure(lane.ReorgFilePositions, lane.ReorgFileBuildFailed)

		return errors.NewProcessingError("[ValidateSubtreeInternal][%s] failed to build the subtree lane positions file", subtreeHash.String(), err)
	}

	err = u.subtreeStore.Set(ctx, subtreeHash[:], fileformat.FileTypeSubtreeLanePositions, data, options.WithDeleteAt(dah))
	if err == nil || errors.Is(err, errors.ErrBlobAlreadyExists) {
		return nil
	}

	// a write cut short by a shutdown is not a store failure
	if ctx.Err() == nil {
		lane.CountReorgFileFailure(lane.ReorgFilePositions, lane.ReorgFileWriteFailed)
	}

	return errors.NewStorageError("[ValidateSubtreeInternal][%s] failed to store subtree lane positions", subtreeHash.String(), err)
}

// getSubtreeTxHashes retrieves transaction hashes for a subtree from a remote source.
// peerID identifies the peer that owns baseURL, for invalid-subtree attribution (may be empty).
func (u *Server) getSubtreeTxHashes(spanCtx context.Context, stat *gocore.Stat, subtreeHash *chainhash.Hash, baseURL, peerID string) ([]chainhash.Hash, error) {
	if baseURL == "" {
		return nil, errors.NewInvalidArgumentError("[getSubtreeTxHashes][%s] baseUrl for subtree is empty", subtreeHash.String())
	}

	start := gocore.CurrentTime()

	txHashes := make([]chainhash.Hash, 0, u.settings.BlockAssembly.InitialMerkleItemsPerSubtree)

	// Use the local subtree file (under either FileTypeSubtreeToCheck or
	// FileTypeSubtree) instead of a network request — see findLocalSubtreeFile.
	localFileType, localExists, err := u.findLocalSubtreeFile(spanCtx, *subtreeHash)
	if err != nil {
		return nil, errors.NewStorageError("[getSubtreeTxHashes][%s] failed to check local subtree store", subtreeHash.String(), err)
	}
	if localExists {
		localBytes, getErr := u.subtreeStore.Get(spanCtx, subtreeHash[:], localFileType)
		if getErr != nil {
			return nil, errors.NewStorageError("[getSubtreeTxHashes][%s] failed to read local subtree (%s)", subtreeHash.String(), localFileType.String(), getErr)
		}
		if localBytes == nil {
			return nil, errors.NewStorageError("[getSubtreeTxHashes][%s] local subtree (%s) returned nil bytes despite Exists=true", subtreeHash.String(), localFileType.String())
		}

		u.logger.Debugf("[getSubtreeTxHashes][%s] found local subtree file in store (%s), using it instead of network request", subtreeHash.String(), localFileType.String())

		subtree, err := subtreepkg.NewSubtreeFromBytes(localBytes)
		if err != nil {
			return nil, errors.NewProcessingError("[getSubtreeTxHashes][%s] failed to create subtree from local bytes", subtreeHash.String(), err)
		}

		// return the transaction hashes from the subtree
		for _, node := range subtree.Nodes {
			txHashes = append(txHashes, node.Hash)
		}

		return txHashes, nil
	}

	// do http request to baseUrl + subtreeHash.String()
	url, err := util.JoinPeerURL(baseURL, "subtree", subtreeHash.String())
	if err != nil {
		return nil, errors.NewExternalError("[getSubtreeTxHashes][%s] invalid peer base URL", subtreeHash.String(), err)
	}
	u.logger.Debugf("[getSubtreeTxHashes][%s] getting subtree from %s", subtreeHash.String(), url)

	// Bound the body at the receive-side policy cap (MaxIncomingSubtreeBytes). A peer that
	// streams more than this is malicious — fail fast rather than ReadAll into memory.
	// This must be independent of local BlockAssembly.MaximumMerkleItemsPerSubtree, which
	// only controls what *this node* assembles; peers may legitimately produce larger subtrees.
	maxSubtreeBytes := u.settings.SubtreeValidation.MaxIncomingSubtreeBytes

	// TODO add the metric for how long this takes
	// body, err := util.DoHTTPRequestBodyReader(spanCtx, url)
	// Retry a 429/503: a rate-limited GET here would otherwise drop the subtree, and every
	// descendant subtree would then fail on missing parents. The GET is idempotent.
	subtreeBytes, err := util.DoHTTPRequestBoundedWithRetry(spanCtx, url, maxSubtreeBytes)
	if err != nil {
		// check whether this is a 404 error
		if errors.Is(err, errors.ErrNotFound) {
			// Peer cannot provide subtree data - report as invalid subtree
			u.publishInvalidSubtree(spanCtx, subtreeHash.String(), baseURL, peerID, "peer_cannot_provide_subtree")

			return nil, errors.NewSubtreeNotFoundError("[getSubtreeTxHashes][%s] subtree not found on host %s", subtreeHash.String(), baseURL, err)
		}

		return nil, errors.NewExternalError("[getSubtreeTxHashes][%s] failed to do http request on host %s", subtreeHash.String(), baseURL, err)
	}
	// defer body.Close()

	stat.NewStat("2. http fetch subtree").AddTime(start)

	start = gocore.CurrentTime()
	hashBuffer := make([]byte, chainhash.HashSize)

	// Use pooled bufio.Reader
	// bufferedReader := bufioReaderPool.Get().(*bufio.Reader)
	// bufferedReader.Reset(body)
	// defer func() {
	// 	bufferedReader.Reset(nil)
	// 	bufioReaderPool.Put(bufferedReader)
	// }()
	buf := bytes.NewReader(subtreeBytes)

	u.logger.Debugf("[getSubtreeTxHashes][%s] processing subtree response into tx hashes", subtreeHash.String())

	for {
		n, err := io.ReadFull(buf, hashBuffer)
		if n > 0 {
			txHashes = append(txHashes, chainhash.Hash(hashBuffer))
		}

		if err != nil {
			if err == io.EOF {
				break
			}
			// Not recoverable, returning processing error
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, errors.NewProcessingError("[getSubtreeTxHashes][%s] unexpected EOF: partial hash read", subtreeHash.String())
			}

			return nil, errors.NewProcessingError("[getSubtreeTxHashes][%s] error reading stream", subtreeHash.String(), err)
		}
	}

	stat.NewStat("3. createTxHashes").AddTime(start)

	u.logger.Debugf("[getSubtreeTxHashes][%s] done with subtree response", subtreeHash.String())

	// TODO: Report successful subtree fetch to improve peer reputation
	// Cannot call ReportValidSubtree here because we don't have peer ID, only baseURL (HTTP URL)
	// Need to track peer ID through the call chain if we want to enable this
	// if u.p2pClient != nil {
	// 	if err := u.p2pClient.ReportValidSubtree(spanCtx, peerID, subtreeHash.String()); err != nil {
	// 		u.logger.Warnf("[getSubtreeTxHashes][%s] failed to report valid subtree: %v", subtreeHash.String(), err)
	// 	}
	// }

	return txHashes, nil
}

// processMissingTransactions handles the retrieval and validation of missing transactions
// in a subtree, coordinating both the retrieval process and the validation workflow.
//
// This method is a critical part of the subtree validation process, responsible for:
// 1. Retrieving transactions that are referenced in the subtree but not available locally
// 2. Organizing transactions into dependency levels for ordered processing
// 3. Validating each transaction according to consensus rules
// 4. Managing parallel processing of independent transaction validations
// 5. Tracking validation results and updating transaction metadata
//
// The method supports both file-based and network-based transaction retrieval,
// with fallback mechanisms to ensure maximum resilience. It implements a level-based
// processing approach where transactions are grouped by dependency level and processed
// in order, ensuring that parent transactions are validated before their children.
//
// Performance optimization includes parallel processing of transactions within the same
// dependency level, which significantly improves validation throughput while maintaining
// correctness guarantees.
//
// Parameters:
//   - ctx: Context for cancellation and tracing
//   - subtreeHash: Hash of the subtree being validated
//   - subtree: Parsed subtree structure containing transaction relationships
//   - missingTxHashes: List of transaction hashes that need to be retrieved and validated
//   - allTxs: Complete list of all transaction hashes in the subtree
//   - baseURL: Source URL for retrieving missing transactions
//   - txMetaSlice: Pre-allocated slice to store transaction metadata results
//   - blockHeight: Height of the block containing the subtree
//   - blockIds: Map of block IDs to check if transactions are already mined
//   - laneChain: the lane judge of the chain blockIds holds, loaded once; at utxostore_laneMigration lanes the already-mined checks place lane positions on it
//   - keepAside: Whether conflicting txs are kept aside, which only a peer subtree does
//   - validationOptions: Additional options for transaction validation behavior
//
// Returns:
//   - []missingTx: The txs kept aside, in subtree order
//   - error: Any error encountered during retrieval or validation
//
// processMissingTransactions validates each missing tx in dependency-level
// order. In-block-parent height resolution is governed by the caller's
// validator options: block-validation callers set
// WithUnconfirmedParentsAtCandidateHeight(true) so same-block parents resolve
// at the candidate height; the peer-announced path does not set it and
// unconfirmed parents surface as bad-txns-unconfirmed-input-in-block. That
// path is best-effort by design — the block-validation path in
// CheckBlockSubtrees is the authoritative backstop.
func (u *Server) processMissingTransactions(ctx context.Context, subtreeHash chainhash.Hash, subtree *subtreepkg.Subtree,
	missingTxHashes []utxo.UnresolvedMetaData, allTxs []chainhash.Hash, baseURL, peerID string, txMetaSlice []metaSliceItem, blockHeight uint32,
	blockIds map[uint32]bool, laneChain *lanereader.ParentJudge, keepAside bool, validationOptions ...validator.Option) (keptAside []missingTx, err error) {
	ctx, _, deferFn := tracing.Tracer("subtreevalidation").Start(ctx, "SubtreeValidation:processMissingTransactions",
		tracing.WithDebugLogMessage(u.logger, "[processMissingTransactions][%s] processing %d missing txs", subtreeHash.String(), len(missingTxHashes)),
		tracing.WithNewRoot(), // decouple tracing from the parent context, otherwise it will explode with too many spans
	)

	defer func() {
		deferFn(err)
	}()

	missingTxs, err := u.getSubtreeMissingTxs(ctx, subtreeHash, subtree, missingTxHashes, allTxs, baseURL, peerID, !keepAside)
	if err != nil {
		return nil, err
	}

	if err = u.blessMissingTransactions(ctx, subtreeHash, missingTxs, baseURL, peerID, txMetaSlice, blockHeight, blockIds, laneChain, keepAside, validationOptions...); err != nil {
		return nil, err
	}

	if !keepAside {
		return nil, nil
	}

	for _, mTx := range missingTxs {
		if txMetaSlice[mTx.idx].keptAside {
			keptAside = append(keptAside, mTx)
		}
	}

	// subtree order puts parents before children
	sort.Slice(keptAside, func(i, j int) bool { return keptAside[i].idx < keptAside[j].idx })

	return keptAside, nil
}

// blessMissingTransactions validates the retrieved transactions of a subtree level by level and
// records their metadata in txMetaSlice. Parents are always validated in an earlier level than
// their children. It returns an error when any transaction fails to bless.
//
// keepAside is set for a peer subtree, which has no proof of work behind it: a tx that
// conflicts with one this node accepted must not be written to the UTXO store, so it is
// kept aside, with its descendants, until a block references the subtree.
func (u *Server) blessMissingTransactions(ctx context.Context, subtreeHash chainhash.Hash, missingTxs []missingTx, baseURL, peerID string,
	txMetaSlice []metaSliceItem, blockHeight uint32, blockIds map[uint32]bool, laneChain *lanereader.ParentJudge, keepAside bool, validationOptions ...validator.Option) (err error) {
	u.logger.Debugf("[validateSubtree][%s] blessing %d missing txs", subtreeHash.String(), len(missingTxs))

	// Reject a nil transaction up front, before anything spawns a goroutine. A
	// nil check inside the per-level loop (after earlier iterations have already
	// called g.Go) returns without g.Wait(), leaking the goroutines already
	// started for that level: they keep validating, spending and creating in the
	// UTXO store and writing txMetaSlice/lockedHashes after this function — and
	// ValidateSubtreeInternal — have returned (issue #1974).
	for _, mt := range missingTxs {
		if mt.tx == nil {
			return errors.NewProcessingError("[validateSubtree][%s] missing transaction is nil", subtreeHash.String())
		}
	}

	var (
		mTx          missingTx
		missingCount atomic.Uint32
	)

	missed := make([]*chainhash.Hash, 0, len(txMetaSlice))
	missedMu := sync.Mutex{}

	// process the transactions in parallel, based on the number of parents in the list
	maxLevel, txsPerLevel, err := u.selectPrepareTxsPerLevel(ctx, missingTxs)
	if err != nil {
		return errors.NewProcessingError("[processMissingTransactions][%s] failed to prepare transactions per level: %v", subtreeHash.String(), err)
	}

	u.logger.Debugf("[processMissingTransactions][%s] maxLevel: %d", subtreeHash.String(), maxLevel)

	// pre-process the validation options into a struct
	processedValidatorOptions := validator.ProcessOptions(validationOptions...)

	var (
		errorsFound         = atomic.Uint64{}
		missingParentErrors = atomic.Uint64{}
		failures            txFailureTally
		firstError          error
		firstErrorOnce      sync.Once
	)

	// One summary line per call, however the call ends. A store-side cause
	// (circuit breaker open, context canceled) is this node's problem and still
	// needs to be seen, so it stays at ERROR; a subtree whose only failures are
	// missing parents is the expected ordering case that the block path resolves,
	// so that reads at Info. On the peer path the handler logs the returned error
	// too, so a failed peer subtree logs two lines, not one per transaction.
	logFailureSummary := func() {
		failed := failures.count()
		if failed == 0 {
			return
		}

		if failed == missingParentErrors.Load() {
			u.logger.Infof("[validateSubtree][%s] %d of %d missing txs failed, all missing a parent: %s", subtreeHash.String(), failed, len(missingTxs), failures.String())
			return
		}

		u.logger.Errorf("[validateSubtree][%s] %d of %d missing txs failed: %s", subtreeHash.String(), failed, len(missingTxs), failures.String())
	}

	// txs of a peer subtree kept aside because they conflict with txs this node accepted
	kept := &keptAsideSet{u: u, txMetaSlice: txMetaSlice, blockHeight: blockHeight, hashes: make(map[chainhash.Hash]struct{})}

	// Pre-warm the MTP store once before spawning per-transaction goroutines, so each goroutine
	// reads mtpStore[h] under a read lock without gRPC calls, unless the store does not hold
	// the candidate's base, when the first to see it reloads the store.
	if err = u.validatorClient.EnsureMTPLoaded(ctx, blockHeight); err != nil {
		return errors.NewProcessingError("[processMissingTransactions][%s] failed to pre-load MTP store: %v", subtreeHash.String(), err)
	}

	for level := uint32(0); level <= maxLevel; level++ {
		g, gCtx := errgroup.WithContext(ctx)
		util.SafeSetLimit(u.logger, g, u.settings.SubtreeValidation.SpendBatcherSize*2)

		var (
			lockedHashes []chainhash.Hash
			lockedMu     sync.Mutex
		)

		u.logger.Debugf("[processMissingTransactions][%s] processing level %d/%d with %d transactions", subtreeHash.String(), level+1, maxLevel+1, len(txsPerLevel[level]))

		for _, mTx = range txsPerLevel[level] {
			tx := mTx.tx
			txIdx := mTx.idx

			// A nil tx is rejected up front, before any goroutine starts (see the
			// pre-pass above), so the leak path through a mid-level return is gone.

			// process each transaction in the background, since the transactions are all batched into the utxo store
			g.Go(func() error {
				var (
					txMeta       *meta.Data
					unlockFailed bool
					err          error
				)

				if keepAside && kept.hasParentIn(tx) {
					if err = kept.keepDescendant(tx, txIdx); err == nil {
						return nil
					}
				} else {
					txMeta, unlockFailed, err = u.blessMissing(gCtx, chainhash.Hash{}, subtreeHash, tx, blockHeight, blockIds, laneChain, processedValidatorOptions)
				}

				// Queue an accepted-but-locked parent for this level's unlock retry BEFORE
				// handling err. blessMissing only ever sets unlockFailed on the accepted path,
				// and the checks it runs after acceptance (already mined, counter-conflicting,
				// the accepted-meta read-back) can still reject the bless. The record is spent,
				// created and delivered either way, so a child in the next level still needs it
				// spendable; leaving this in the success arm strands the child as TX_LOCKED while
				// errorsFound counts the same parent as a bless failure.
				if unlockFailed {
					lockedMu.Lock()
					lockedHashes = append(lockedHashes, *tx.TxIDChainHash())
					lockedMu.Unlock()
				}

				if err != nil && keepAside {
					keptAside, blessErr, fatalErr := kept.afterFailedBless(gCtx, tx, txIdx, err)
					if fatalErr != nil {
						return fatalErr
					}

					if keptAside {
						return nil
					}

					err = blessErr
				}

				if err != nil {
					// Log the error at Debug only, and do not return it, since we want to process all
					// transactions in the subtree. The causes are tallied and reported once per subtree
					// below: a subtree of already-mined transactions fails every input the same way, and
					// one ERROR line per transaction was a third of a node's log volume (issue 2108).
					u.logger.Debugf("[validateSubtree][%s] failed to bless missing transaction: %s: %v", subtreeHash.String(), tx.TxIDChainHash().String(), err)
					errorsFound.Add(1)
					failures.add(*tx.TxIDChainHash(), err)

					firstErrorOnce.Do(func() {
						firstError = errors.NewProcessingError("[validateSubtree][%s] failed to bless missing transaction: %s", subtreeHash.String(), tx.TxIDChainHash().String(), err)
					})

					// Check if this is a truly invalid transaction (not just policy error)
					if errors.Is(err, errors.ErrTxMissingParent) {
						// Missing parent in the peer-announced subtree path. The subtree validation
						// still fails (errorsFound was incremented above); the block path is the
						// backstop — when the block arrives, Phase-3 sequential revalidation in
						// CheckBlockSubtrees resolves cross-subtree parents in block order.
						missingParentErrors.Add(1)
						u.logger.Debugf("[validateSubtree][%s] transaction %s is missing parent", subtreeHash.String(), tx.TxIDChainHash().String())
					} else if errors.Is(err, errors.ErrTxInvalid) && !errors.Is(err, errors.ErrTxPolicy) {
						// Report invalid subtree - contains truly invalid transaction
						u.publishInvalidSubtree(gCtx, subtreeHash.String(), baseURL, peerID, "contains_invalid_transaction")

						return err
					}

					return nil
				}

				if txMeta == nil {
					missingCount.Add(1)
					missedMu.Lock()
					missed = append(missed, tx.TxIDChainHash())
					missedMu.Unlock()
					u.logger.Infof("[validateSubtree][%s] tx meta is nil [%s]", subtreeHash.String(), tx.TxIDChainHash().String())
				} else {
					if txMetaSlice[txIdx].isSet {
						u.logger.Debugf("[validateSubtree][%s] tx meta already exists in txMetaSlice at index %d: %s", subtreeHash.String(), txIdx, tx.TxIDChainHash().String())
						errorsFound.Add(1)

						dupErr := errors.NewProcessingError("[validateSubtree][%s] tx meta already exists in txMetaSlice at index %d: %s", subtreeHash.String(), txIdx, tx.TxIDChainHash().String())
						failures.add(*tx.TxIDChainHash(), dupErr)

						firstErrorOnce.Do(func() {
							firstError = dupErr
						})

						return nil
					}

					// The position goes into the subtree's lane bitmaps; fill it if the answer
					// came without one.
					if fillErr := u.fillLanePosition(gCtx, tx.TxIDChainHash(), txMeta); fillErr != nil {
						errorsFound.Add(1)
						failures.add(*tx.TxIDChainHash(), fillErr)

						firstErrorOnce.Do(func() {
							firstError = fillErr
						})

						return nil
					}

					txMetaSlice[txIdx] = metaSliceItem{
						fee:             txMeta.Fee,
						sizeInBytes:     txMeta.SizeInBytes,
						coinbase:        txMeta.IsCoinbase,
						conflicting:     txMeta.Conflicting,
						creating:        txMeta.Creating,
						isSet:           true,
						txInpoints:      txMeta.TxInpoints,
						lanePosition:    txMeta.LanePosition,
						parentPositions: newParentPositions(txMeta.ParentLanePositions),
					}
				}

				return nil
			})
		}

		// wait for each level to process separately
		// Unlock before acting on the wait error. The only arm that returns one is a truly
		// invalid transaction, and a sibling's failure must not skip the retry for parents
		// this level already ACCEPTED: those are spent, created and delivered to block
		// assembly, so skipping the unlock strands their children as TX_LOCKED until the
		// parent is mined - the outcome this retry exists to avoid. ctx, not the errgroup's
		// gCtx (which that failure cancels), is still live here, so the retry gets its window.
		waitErr := g.Wait()
		u.unlockAcceptedTransactions(ctx, subtreeHash, lockedHashes)

		if waitErr != nil {
			// A truly invalid transaction ends the subtree here. The failures tallied
			// before it (a store fault on a sibling, say) had their own ERROR lines
			// before the tally and still need to be seen.
			logFailureSummary()

			return waitErr
		}
	}

	if errorsFound.Load() > 0 {
		logFailureSummary()

		// If there are errors found, we return here, so that the caller can handle it
		return errors.NewProcessingError("[validateSubtree][%s] found %d errors while processing subtree: %s", subtreeHash.String(), errorsFound.Load(), failures.String(), firstError)
	}

	if missingCount.Load() > 0 {
		u.logger.Errorf("[validateSubtree][%s] %d missing entries in txMetaSlice (%d requested)", subtreeHash.String(), missingCount.Load(), len(txMetaSlice))

		for _, m := range missed {
			u.logger.Debugf("\t txid: %s", m)
		}
	}

	return nil
}

// unlockAcceptedTransactions retries the two-phase-commit unlock, in one store call, for transactions the
// validator accepted but could not unlock. Children in the next level spend their outputs, and a locked
// parent answers them TX_LOCKED. The transactions were already delivered to block assembly, so unlocking
// them is the step the validator would have taken. A failure is logged and counted only: the record stays
// locked until it is mined, as it would have before this retry.
func (u *Server) unlockAcceptedTransactions(ctx context.Context, subtreeHash chainhash.Hash, hashes []chainhash.Hash) {
	if len(hashes) == 0 {
		return
	}

	timeout := u.settings.Validator.TwoPhaseCommitTimeout
	if timeout <= 0 {
		timeout = defaultUnlockTimeout
	}

	unlockCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// bless_unlock_failed counts these transactions when they are identified; without these two the
	// retry's own outcome is invisible, so a node whose retry never succeeds looks identical to one
	// where it always does. A failed call is counted once, not per hash: the store's SetLocked
	// returns the first error without per-record results, so a partial failure cannot be split.
	if err := u.utxoStore.SetLocked(unlockCtx, hashes, false); err != nil {
		prometheusSubtreeValidationBlessUnlockRetryFailedBatches.Inc()
		u.logger.Warnf("[validateSubtree][%s] failed to unlock %d accepted transactions, they stay locked until mined: %v", subtreeHash.String(), len(hashes), err)

		return
	}

	prometheusSubtreeValidationBlessUnlockRecovered.Add(float64(len(hashes)))
	u.logger.Debugf("[validateSubtree][%s] unlocked %d accepted transactions", subtreeHash.String(), len(hashes))
}

// getSubtreeMissingTxs retrieves transactions that are referenced in a subtree but not available locally.
//
// This method implements an intelligent retrieval strategy for missing transactions with
// optimizations for different scenarios. It first checks if a complete subtree data file exists
// locally, which would contain all transactions. If not available, it makes a decision based on
// the percentage of missing transactions:
//
//   - If a large percentage of transactions are missing (configurable threshold), it attempts to
//     fetch the entire subtree data file from the peer to optimize network usage.
//   - Otherwise, it retrieves only the specific missing transactions individually.
//
// The method employs fallback mechanisms to ensure maximum resilience, switching between
// file-based and network-based retrieval methods as needed. This approach balances efficiency
// with reliability, optimizing for both common and edge cases.
//
// Parameters:
//   - ctx: Context for cancellation, tracing, and timeout control
//   - subtreeHash: Hash of the subtree containing the transactions
//   - subtree: Parsed subtree structure for reference
//   - missingTxHashes: List of transaction hashes that need to be retrieved
//   - allTxs: Complete list of all transaction hashes in the subtree
//   - baseURL: Base URL for network-based transaction retrieval
//   - peerID: ID of the peer that owns baseURL, for invalid-subtree attribution (may be empty)
//   - readKeptAside: Whether to read the txs kept aside next to the subtree. Only a block
//     reads them; a peer subtree has a kept-aside file only after an interrupted pass.
//
// Returns:
//   - []missingTx: Slice of retrieved transactions paired with their indices
//   - error: Any error encountered during the retrieval process
func (u *Server) getSubtreeMissingTxs(ctx context.Context, subtreeHash chainhash.Hash, subtree *subtreepkg.Subtree,
	missingTxHashes []utxo.UnresolvedMetaData, allTxs []chainhash.Hash, baseURL, peerID string, readKeptAside bool) ([]missingTx, error) {
	// first check whether we have the subtreeData file for this subtree and use that for the missing transactions
	subtreeDataExists, err := u.subtreeStore.Exists(ctx,
		subtreeHash[:],
		fileformat.FileTypeSubtreeData,
	)
	if err != nil {
		return nil, errors.NewProcessingError("[validateSubtree][%s] failed to check if subtreeData exists", subtreeHash.String(), err)
	}

	var missingTxs []missingTx

	// The txs kept aside next to a peer subtree stored with conflicting txs are local, so
	// they are resolved before deciding how much of the subtree to ask the peer for.
	keptAsideToRead := readKeptAside

	if !subtreeDataExists {
		if readKeptAside {
			keptAside, stillMissing, keptAsideErr := u.lookupConflictingTxs(ctx, subtreeHash, missingTxHashes)
			if keptAsideErr != nil {
				return nil, keptAsideErr
			}

			if len(stillMissing) == 0 {
				return keptAside, nil
			}

			keptAsideToRead = false
			missingTxs = keptAside
			missingTxHashes = stillMissing
		}

		subtreeSize := subtree.Size()
		missingTxLength := len(missingTxHashes)
		percentageMissing := 100 * float64(missingTxLength) / float64(subtreeSize)

		if percentageMissing > u.settings.SubtreeValidation.PercentageMissingGetFullData {
			// get the whole subtree from the other peer
			url, subtreeDataErr := util.JoinPeerURL(baseURL, "subtree_data", subtreeHash.String())

			// Retry on 503 — peer's asset service may be admission-rejecting under load
			// (asset_concurrency_subtree_data_create cap). Other errors fail through immediately.
			var body io.ReadCloser
			if subtreeDataErr == nil {
				body, subtreeDataErr = util.DoHTTPRequestBodyReaderWithRetry(ctx, url)
			}
			if subtreeDataErr != nil {
				// Peer cannot provide subtree data - report as invalid subtree
				u.publishInvalidSubtree(ctx, subtreeHash.String(), baseURL, peerID, "peer_cannot_provide_subtree_data")

				if url == "" {
					// The join failed, so there is no target to name. Saying "from " with
					// nothing after it reads like a formatting bug rather than a peer whose
					// announced base URL is unusable. The base is not echoed: it may carry
					// credentials, which is one of the shapes JoinPeerURL refuses.
					u.logger.Errorf("[validateSubtree][%s] invalid peer base URL for subtree data: %v", subtreeHash.String(), subtreeDataErr)
				} else {
					u.logger.Errorf("[validateSubtree][%s] failed to get subtree data from %s: %v", subtreeHash.String(), url, subtreeDataErr)
				}
			} else {
				// Build subtree structure from allTxs for deserialization
				// We cannot use the empty 'subtree' parameter as it has no nodes yet
				subtreeForData, buildErr := incompleteTreeFromNodes(len(allTxs), func(i int) chainhash.Hash { return allTxs[i] })
				if buildErr != nil {
					u.logger.Errorf("[validateSubtree][%s] failed to build subtree for data: %v", subtreeHash.String(), buildErr)
					_ = body.Close()
				} else {
					// load the subtree data, making sure to validate it against the subtree txs
					// this is less efficient than reading straight to disk with SetFromReader, but we need to validate the
					// data before storing it on disk
					// Use pooled buffered reader to reduce syscalls and avoid per-call 1MB buffer allocation.
					// defer the pool return so a panic / future early return still releases the reader,
					// matching the pattern used at check_block_subtrees.go:201 and the second callsite below.
					bufferedReader := bufioReaderPool.Get().(*bufio.Reader)
					bufferedReader.Reset(body)
					defer func() {
						bufferedReader.Reset(nil) // clear reference before returning to pool
						bufioReaderPool.Put(bufferedReader)
					}()
					subtreeData, err := subtreepkg.NewSubtreeDataFromReader(subtreeForData, bufferedReader)
					_ = body.Close()
					if err != nil {
						u.logger.Errorf("[validateSubtree][%s] failed to create subtree data from reader: %v", subtreeHash.String(), err)
						// Can't proceed without valid subtree data, skip to next steps
					} else if subtreeData == nil || len(subtreeData.Txs) == 0 || subtreeData.Txs[len(subtreeData.Txs)-1] == nil {
						u.logger.Errorf("[validateSubtree][%s] subtree data is nil or empty", subtreeHash.String())
						// Invalid subtree data, skip to next steps
					} else if !subtreeForData.Nodes[len(subtreeForData.Nodes)-1].Hash.Equal(*subtreeData.Txs[len(subtreeData.Txs)-1].TxIDChainHash()) {
						return nil, errors.NewProcessingError("[validateSubtree][%s] subtree data does not match subtree", subtreeHash.String())
					} else {
						// Valid subtree data - proceed with serialization and storage
						subtreeDataBytes, err := subtreeData.Serialize()
						if err != nil {
							u.logger.Errorf("[validateSubtree][%s] failed to serialize subtree data: %v", subtreeHash.String(), err)
						} else {
							dah := u.utxoStore.GetBlockHeight() + u.settings.GetSubtreeValidationBlockHeightRetention()

							if subtreeDataErr = u.subtreeStore.Set(ctx,
								subtreeHash[:],
								fileformat.FileTypeSubtreeData,
								subtreeDataBytes,
								options.WithDeleteAt(dah),
							); subtreeDataErr != nil && errors.Is(subtreeDataErr, errors.ErrBlobAlreadyExists) {
								// Between the Exists check above and this Set a whole subtree_data fetch
								// went by, and another writer of this key (processSubtreeDataStream for a
								// sibling block, the block persister, the asset service's on-demand
								// writer) published first, so the store refused this Set. Their file
								// holds this subtree's transactions, so it is read below like a file
								// found at the Exists check; the per-transaction fallback is not taken.
								u.logger.Infof("[validateSubtree][%s] subtree data from %s was published by another writer first; reading theirs", subtreeHash.String(), url)
								subtreeDataExists = true
							} else if subtreeDataErr != nil {
								u.logger.Errorf("[validateSubtree][%s] failed to store subtree data: %v", subtreeHash.String(), subtreeDataErr)
							} else {
								u.logger.Infof("[validateSubtree][%s] stored subtree data from %s", subtreeHash.String(), url)
								subtreeDataExists = true

								// TODO: Report successful subtree data fetch to improve peer reputation
								// Cannot call ReportValidSubtree here because we don't have peer ID, only baseURL (HTTP URL)
								// Need to track peer ID through the call chain if we want to enable this
								// if u.p2pClient != nil {
								// 	if err := u.p2pClient.ReportValidSubtree(ctx, peerID, subtreeHash.String()); err != nil {
								// 		u.logger.Warnf("[validateSubtree][%s] failed to report valid subtree: %v", subtreeHash.String(), err)
								// 	}
								// }
							}
						}
					}
				}
			}
		}
	}

	err = nil

	if subtreeDataExists {
		u.logger.Debugf("[validateSubtree][%s] fetching %d missing txs from subtreeData file", subtreeHash.String(), len(missingTxHashes))

		var fileTxs []missingTx

		fileTxs, err = u.getMissingTransactionsFromFile(ctx, subtreeHash, missingTxHashes, allTxs)
		missingTxs = append(missingTxs, fileTxs...)
	}

	if !subtreeDataExists || err != nil {
		// Check the policy-rejected and kept-aside caches before requesting from peer over
		// HTTP. Their txs were rejected by local policy, rejected as conflicting, or kept
		// aside after context-free checks only: every one is still validated below.
		remainingHashes := missingTxHashes

		if u.policyRejectedTxCache != nil {
			toCheck := make([]missingTxHash, len(missingTxHashes))
			for i, h := range missingTxHashes {
				toCheck[i] = missingTxHash{hash: h.Hash, idx: h.Idx}
			}

			cached, stillMissing := u.lookupPolicyRejectedTxs(toCheck)
			if len(cached) > 0 {
				u.logger.Debugf("[validateSubtree][%s] resolved %d missing txs from policy-rejected cache", subtreeHash.String(), len(cached))
				missingTxs = append(missingTxs, cached...)
			}

			if len(stillMissing) > 0 {
				remainingHashes = make([]utxo.UnresolvedMetaData, len(stillMissing))
				for i, sm := range stillMissing {
					remainingHashes[i] = utxo.UnresolvedMetaData{Hash: sm.hash, Idx: sm.idx}
				}
			} else {
				remainingHashes = nil
			}
		}

		// Then the txs kept aside next to a peer subtree stored with conflicting txs, unless
		// they were looked up before the subtree data.
		if len(remainingHashes) > 0 && keptAsideToRead {
			keptAside, stillMissing, keptAsideErr := u.lookupConflictingTxs(ctx, subtreeHash, remainingHashes)
			if keptAsideErr != nil {
				return nil, keptAsideErr
			}

			missingTxs = append(missingTxs, keptAside...)
			remainingHashes = stillMissing
		}

		if len(remainingHashes) > 0 {
			u.logger.Debugf("[validateSubtree][%s] fetching %d missing txs from peer", subtreeHash.String(), len(remainingHashes))

			peerTxs, peerErr := u.getMissingTransactionsFromPeer(ctx, subtreeHash, remainingHashes, baseURL, peerID)
			if peerErr != nil {
				return nil, errors.NewProcessingError("[validateSubtree][%s] failed to get missing transactions", subtreeHash.String(), peerErr)
			}

			missingTxs = append(missingTxs, peerTxs...)
		}
	}

	// Txs resolved from more than one source are appended source by source, but the level
	// builder relies on subtree order, which puts parents before children.
	if !sort.SliceIsSorted(missingTxs, func(i, j int) bool { return missingTxs[i].idx < missingTxs[j].idx }) {
		sort.Slice(missingTxs, func(i, j int) bool { return missingTxs[i].idx < missingTxs[j].idx })
	}

	return missingTxs, nil
}

// txMapWrapper contains transaction metadata used during validation processing.
//
// This structure wraps transaction data with additional metadata required for the validation
// process, particularly for tracking dependency relationships and block-level information.
// It serves as an internal data structure to maintain context during the complex validation
// workflow where transactions need to be processed in dependency order.
//
// The wrapper is used in the prepareTxsPerLevel method to organize transactions by their
// dependency levels, ensuring proper validation ordering while maintaining performance
// through parallel processing of independent transactions.
type txMapWrapper struct {
	// missingTx contains the transaction data and its original position in the subtree
	missingTx missingTx
	// someParentsInBlock indicates whether some of this transaction's parents are already in a block.
	// This flag is used to optimize validation by skipping certain checks for transactions
	// whose parents have already been validated and included in the blockchain.
	someParentsInBlock bool
	// childLevelInBlock represents the dependency level of this transaction within the block structure.
	// Lower levels indicate transactions with fewer dependencies, allowing for optimized
	// parallel processing during validation. Level 0 transactions have no dependencies
	// within the current subtree and can be validated first.
	childLevelInBlock uint32
}

// selectPrepareTxsPerLevel selects and executes the appropriate level preparation algorithm
// based on the UseOrderedLevelAlgorithm configuration setting.
func (u *Server) selectPrepareTxsPerLevel(ctx context.Context, transactions []missingTx) (uint32, [][]missingTx, error) {
	if u.settings.SubtreeValidation.UseOrderedLevelAlgorithm {
		return u.prepareTxsPerLevelOrdered(ctx, transactions)
	}
	return u.prepareTxsPerLevel(ctx, transactions)
}

// prepareTxsPerLevel organizes transactions by their dependency level for ordered processing.
//
// This method implements a topological sorting algorithm to organize transactions based on their
// dependency relationships. Transactions are grouped into levels, where each level contains
// transactions that can be processed in parallel without dependency conflicts.
//
// The level assignment follows these rules:
// - Level 0: Transactions with no parents in the current subtree
// - Level 1: Transactions with parents only in level 0
// - Level n: Transactions with parents in levels 0 through n-1
//
// This approach enables efficient parallel processing while maintaining correct validation order,
// ensuring that parent transactions are always validated before their children. The implementation
// is optimized for large subtrees with complex dependency graphs.
//
// Note: This code is conceptually similar to the transaction ordering logic in the legacy
// netsync/handle_block handler but is adapted for the subtree validation context and data structures.
//
// Parameters:
//   - ctx: Context for cancellation and tracing
//   - transactions: List of transactions to organize by level
//
// Returns:
//   - uint32: The maximum dependency level found
//   - map[uint32][]missingTx: Map of dependency levels to transactions at that level
//   - error: Any error encountered during the processing
func (u *Server) prepareTxsPerLevel(ctx context.Context, transactions []missingTx) (uint32, [][]missingTx, error) {
	_, _, deferFn := tracing.Tracer("subtreevalidation").Start(ctx, "prepareTxsPerLevel",
		tracing.WithDebugLogMessage(u.logger, "[prepareTxsPerLevel] preparing %d transactions per level", len(transactions)),
	)

	defer deferFn()

	// Build dependency graph with adjacency lists for efficient lookups
	txMap := make(map[chainhash.Hash]*txMapWrapper, len(transactions))
	maxLevel := uint32(0)
	sizePerLevel := make(map[uint32]uint64)

	// First pass: create all nodes and initialize structures
	for _, mTx := range transactions {
		if mTx.tx != nil && !mTx.tx.IsCoinbase() {
			hash := *mTx.tx.TxIDChainHash()
			txMap[hash] = &txMapWrapper{
				missingTx:         mTx,
				childLevelInBlock: 0,
			}
		}
	}

	// Second pass: calculate dependency levels using topological approach
	// Build dependency graph first
	dependencies := make(map[chainhash.Hash][]chainhash.Hash) // child -> parents
	childrenMap := make(map[chainhash.Hash][]chainhash.Hash)  // parent -> children

	for _, mTx := range transactions {
		if mTx.tx == nil || mTx.tx.IsCoinbase() {
			continue
		}

		txHash := *mTx.tx.TxIDChainHash()
		dependencies[txHash] = make([]chainhash.Hash, 0)

		// Check each input of the transaction to find its parents
		for _, input := range mTx.tx.Inputs {
			parentHash := *input.PreviousTxIDChainHash()

			// check if parentHash exists in the map, which means it is part of the subtree
			if _, exists := txMap[parentHash]; exists {
				dependencies[txHash] = append(dependencies[txHash], parentHash)

				if childrenMap[parentHash] == nil {
					childrenMap[parentHash] = make([]chainhash.Hash, 0)
				}
				childrenMap[parentHash] = append(childrenMap[parentHash], txHash)
			}
		}
	}

	// Calculate levels using iterative topological sort to avoid stack overflow
	// and detect circular dependencies
	levelCache := make(map[chainhash.Hash]uint32)

	// Find all transactions with no dependencies (level 0)
	for txHash, parents := range dependencies {
		if len(parents) == 0 {
			levelCache[txHash] = 0
		}
	}

	// Process remaining transactions level by level
	// Maximum iterations is len(dependencies) + 1 to handle all possible levels
	maxIterations := len(dependencies) + 1
	for iteration := 0; iteration < maxIterations; iteration++ {
		progress := false

		for txHash, parents := range dependencies {
			if _, exists := levelCache[txHash]; exists {
				continue
			}

			// Check if all parents have computed levels
			allParentsComputed := true
			maxParentLevel := uint32(0)
			for _, parentHash := range parents {
				parentLevel, exists := levelCache[parentHash]
				if !exists {
					allParentsComputed = false
					break
				}
				if parentLevel > maxParentLevel {
					maxParentLevel = parentLevel
				}
			}

			if allParentsComputed {
				levelCache[txHash] = maxParentLevel + 1
				progress = true
			}
		}

		if !progress {
			// No progress made - check if we're done or have a cycle
			if len(levelCache) < len(dependencies) {
				return 0, nil, errors.NewProcessingError("Circular dependency detected in transaction graph")
			}
			break
		}
	}

	// Update wrappers with calculated levels
	for _, mTx := range transactions {
		if mTx.tx == nil || mTx.tx.IsCoinbase() {
			continue
		}

		txHash := *mTx.tx.TxIDChainHash()
		wrapper := txMap[txHash]
		if wrapper == nil {
			continue
		}

		level, exists := levelCache[txHash]
		if !exists {
			// This shouldn't happen if the algorithm is correct
			return 0, nil, errors.NewProcessingError("Failed to calculate level for transaction")
		}

		wrapper.childLevelInBlock = level
		wrapper.someParentsInBlock = len(dependencies[txHash]) > 0

		sizePerLevel[level]++
		if level > maxLevel {
			maxLevel = level
		}
	}

	blocksPerLevelSlice := make([][]missingTx, maxLevel+1)

	// Build result map with pre-allocated slices
	for _, wrapper := range txMap {
		level := wrapper.childLevelInBlock
		if blocksPerLevelSlice[level] == nil {
			// Initialize the slice for this level if it doesn't exist
			blocksPerLevelSlice[level] = make([]missingTx, 0, sizePerLevel[level])
		}

		blocksPerLevelSlice[level] = append(blocksPerLevelSlice[level], wrapper.missingTx)
	}

	return maxLevel, blocksPerLevelSlice, nil
}

// prepareTxsPerLevelOrdered is an optimized version of prepareTxsPerLevel that assumes transactions
// are already in topological order (parents before children), as guaranteed by the Bitcoin protocol.
//
// ORDERING GUARANTEE: The Bitcoin protocol mandates that transactions within a block must be ordered
// such that parent transactions appear before their children. This is enforced during block construction
// and validated during block processing. All callers of this function provide transactions from:
//   - Block.Transactions() - guaranteed ordered by Bitcoin protocol
//   - Subtree.Txs - maintains block ordering when constructed
//   - processTransactionsInLevels - preserves original block/subtree ordering via indexed iteration
//
// This optimization reduces complexity from O(V*E + V²) to O(V*I) where:
//   - V = number of transactions
//   - E = number of dependencies
//   - I = average inputs per transaction
//
// SINGLE-PASS OPTIMIZATION: Calculates levels AND groups transactions simultaneously in ONE iteration.
// Eliminates: second pass, redundant hash calculations, and extra map lookups.
// Optimized for 1M+ transaction batches.
//
// Parameters:
//   - ctx: Context for cancellation and tracing
//   - transactions: List of transactions in topological order (parents before children)
//
// Returns:
//   - uint32: The maximum dependency level found
//   - [][]missingTx: Slice of dependency levels containing transactions at each level
//   - error: Any error encountered during processing
func (u *Server) prepareTxsPerLevelOrdered(ctx context.Context, transactions []missingTx) (uint32, [][]missingTx, error) {
	_, _, deferFn := tracing.Tracer("subtreevalidation").Start(ctx, "prepareTxsPerLevelOrdered",
		tracing.WithDebugLogMessage(u.logger, "[prepareTxsPerLevelOrdered] preparing %d transactions per level (optimized)", len(transactions)),
	)
	defer deferFn()

	// GC OPTIMIZATION: Use index-based approach to minimize heap allocations
	// Map stores hash -> transaction index (int is smaller than uint32 + reduces map overhead)
	// Levels stored in slice for fast array access instead of map lookups
	txIndex := make(map[chainhash.Hash]int, len(transactions))
	levels := make([]uint32, len(transactions))

	// Pre-allocate result slices with reasonable initial capacity
	// Most transactions are level 0 (no parents in block), so optimize for that case
	txsPerLevel := make([][]missingTx, 1, 16)                  // Start with level 0, capacity for 16 levels
	txsPerLevel[0] = make([]missingTx, 0, len(transactions)/2) // Level 0: assume ~50% of txs

	maxLevel := uint32(0)
	validTxCount := 0 // Track valid transactions for index mapping

	// SINGLE PASS: calculate levels AND append to result slices simultaneously
	for i, mTx := range transactions {
		if mTx.tx == nil || mTx.tx.IsCoinbase() {
			continue
		}

		// GC OPTIMIZATION: Get hash pointer once and reuse it
		// This avoids copying the 32-byte hash multiple times
		txHashPtr := mTx.tx.TxIDChainHash()
		txHash := *txHashPtr // Single dereference for map operations

		maxParentLevel := uint32(0)
		hasParentInBlock := false

		// Check each input to find the maximum parent level
		// GC OPTIMIZATION: Look up parent level in array instead of map
		for _, input := range mTx.tx.Inputs {
			parentHashPtr := input.PreviousTxIDChainHash()
			parentHash := *parentHashPtr // Single dereference

			// If parent exists in txIndex, it's part of this subtree/block
			if parentIdx, exists := txIndex[parentHash]; exists {
				hasParentInBlock = true
				// Array lookup is faster and more GC-friendly than map lookup
				parentLevel := levels[parentIdx]
				if parentLevel > maxParentLevel {
					maxParentLevel = parentLevel
				}
			}
		}

		// Calculate this transaction's level
		level := uint32(0)
		if hasParentInBlock {
			level = maxParentLevel + 1
		}

		// Store index mapping for children to reference
		// GC OPTIMIZATION: Store index (int) in map, level in array
		txIndex[txHash] = i
		levels[i] = level

		// Track max level and grow result slice if needed
		if level > maxLevel {
			maxLevel = level
			// Grow txsPerLevel slice to accommodate new level
			for uint32(len(txsPerLevel)) <= level {
				// GC OPTIMIZATION: Use more realistic capacity hints based on distribution
				// Level 0 is large, higher levels are progressively smaller
				capacity := 64
				if level == maxLevel && validTxCount > 1000 {
					// For new max level, estimate based on transaction count
					capacity = validTxCount / 100 // Heuristic: ~1% of txs at higher levels
					if capacity < 64 {
						capacity = 64
					}
				}
				txsPerLevel = append(txsPerLevel, make([]missingTx, 0, capacity))
			}
		}

		// Append directly to result slice (NO second pass!)
		txsPerLevel[level] = append(txsPerLevel[level], mTx)
		validTxCount++
	}

	return maxLevel, txsPerLevel, nil
}

// getMissingTransactionsFromPeer retrieves missing transactions from either the network or local store.
// It handles batching and parallel retrieval of transactions for improved performance.
//
// Parameters:
//   - ctx: Context for cancellation and tracing
//   - subtreeHash: Hash of the subtree containing the transactions
//   - missingTxHashes: Slice of transaction hashes to retrieve
//   - baseUrl: URL of the network source for transactions
//
// Returns:
//   - []missingTx: Slice of retrieved transactions with their indices
//   - error: Any error encountered during retrieval
func (u *Server) getMissingTransactionsFromFile(ctx context.Context, subtreeHash chainhash.Hash, missingTxHashes []utxo.UnresolvedMetaData,
	allTxs []chainhash.Hash) (missingTxs []missingTx, err error) {
	var subtree *subtreepkg.Subtree

	if len(allTxs) == 0 {
		// load the subtree
		subtreeReader, err := u.subtreeStore.GetIoReader(ctx,
			subtreeHash[:],
			fileformat.FileTypeSubtree,
		)
		if err != nil {
			// try getting the subtree from the store, marked as to be checked from the legacy service
			subtreeReader, err = u.subtreeStore.GetIoReader(ctx,
				subtreeHash[:],
				fileformat.FileTypeSubtreeToCheck,
			)
			if err != nil {
				return nil, errors.NewStorageError("[getMissingTransactionsFromFile] failed to get subtree from store", err)
			}
		}
		defer subtreeReader.Close()

		subtree = &subtreepkg.Subtree{}
		if err = subtree.DeserializeFromReader(subtreeReader); err != nil {
			return nil, err
		}
	} else {
		subtree, err = incompleteTreeFromNodes(len(allTxs), func(i int) chainhash.Hash { return allTxs[i] })
		if err != nil {
			return nil, errors.NewProcessingError("[getMissingTransactionsFromFile] failed to create new subtree from txs in memory", err)
		}
	}

	// get the subtreeData
	subtreeDataReader, err := u.subtreeStore.GetIoReader(ctx,
		subtreeHash[:],
		fileformat.FileTypeSubtreeData,
	)
	if err != nil {
		return nil, errors.NewStorageError("[getMissingTransactionsFromFile] failed to get subtreeData from store", err)
	}
	defer subtreeDataReader.Close()

	// Use pooled buffered reader to reduce syscalls and avoid per-call 1MB buffer allocation.
	bufferedReader := bufioReaderPool.Get().(*bufio.Reader)
	bufferedReader.Reset(subtreeDataReader)
	defer func() {
		bufferedReader.Reset(nil) // clear reference before returning to pool
		bufioReaderPool.Put(bufferedReader)
	}()
	subtreeData, err := subtreepkg.NewSubtreeDataFromReader(subtree, bufferedReader)
	if err != nil {
		return nil, err
	}

	// Check that subtreeData is not nil or empty
	if subtreeData == nil || len(subtreeData.Txs) == 0 {
		return nil, errors.NewProcessingError("[getMissingTransactionsFromFile][%s] subtree data is nil or empty", subtreeHash.String())
	}

	// check that the last tx is the same, making sure we are not missing any transactions
	lastSubtreeDataTx := subtreeData.Txs[len(subtreeData.Txs)-1]
	if lastSubtreeDataTx == nil || !subtree.Nodes[len(subtree.Nodes)-1].Hash.Equal(*lastSubtreeDataTx.TxIDChainHash()) {
		return nil, errors.NewProcessingError("[validateSubtree][%s] subtree data does not match subtree", subtreeHash.String())
	}

	subtreeLookupMap, err := subtree.GetMap()
	if err != nil {
		return nil, err
	}

	// populate the missingTx slice with the tx data from the subtreeData
	missingTxs = make([]missingTx, 0, len(missingTxHashes))

	for _, mTx := range missingTxHashes {
		txIdx, ok := subtreeLookupMap.Get(mTx.Hash)
		if !ok {
			return nil, errors.NewProcessingError("[getMissingTransactionsFromFile] missing transaction [%s]", mTx.Hash.String())
		}

		tx := subtreeData.Txs[txIdx]
		if tx == nil {
			return nil, errors.NewProcessingError("[getMissingTransactionsFromFile] #2 missing transaction is nil [%s]", mTx.Hash.String())
		}

		missingTxs = append(missingTxs, missingTx{tx: tx, idx: mTx.Idx})
	}

	return missingTxs, nil
}

func (u *Server) getMissingTransactionsFromPeer(ctx context.Context, subtreeHash chainhash.Hash, missingTxHashes []utxo.UnresolvedMetaData,
	baseURL, peerID string) (missingTxs []missingTx, err error) {
	// transactions have to be returned in the same order as they were requested
	missingTxsMap := make(map[chainhash.Hash]*bt.Tx, len(missingTxHashes))
	missingTxsMu := sync.Mutex{}

	getMissingTransactionsConcurrency := u.settings.SubtreeValidation.GetMissingTransactions

	g, gCtx := errgroup.WithContext(ctx)
	util.SafeSetLimit(u.logger, g, getMissingTransactionsConcurrency) // keep 32 cores free for other tasks

	// get the transactions in batches of 500
	batchSize := u.settings.SubtreeValidation.MissingTransactionsBatchSize

	for i := 0; i < len(missingTxHashes); i += batchSize {
		missingTxHashesBatch := missingTxHashes[i:subtreepkg.Min(i+batchSize, len(missingTxHashes))]

		g.Go(func() error {
			missingTxsBatch, err := u.getMissingTransactionsBatch(gCtx, subtreeHash, missingTxHashesBatch, baseURL, peerID)
			if err != nil {
				return errors.NewProcessingError("[getMissingTransactionsFromPeer][%s] failed to get missing transactions batch", subtreeHash.String(), err)
			}

			missingTxsMu.Lock()
			for _, tx := range missingTxsBatch {
				if tx == nil {
					missingTxsMu.Unlock()
					return errors.NewProcessingError("[getMissingTransactionsFromPeer][%s] #1 missing transaction is nil", subtreeHash.String())
				}

				missingTxsMap[*tx.TxIDChainHash()] = tx
			}
			missingTxsMu.Unlock()

			return nil
		})
	}

	if err = g.Wait(); err != nil {
		return nil, errors.NewProcessingError("[getMissingTransaction][%s] failed to get all transactions", subtreeHash.String(), err)
	}

	// populate the missingTx slice with the tx data
	missingTxs = make([]missingTx, 0, len(missingTxHashes))

	for _, mTx := range missingTxHashes {
		tx, ok := missingTxsMap[mTx.Hash]
		if !ok {
			return nil, errors.NewProcessingError("[getMissingTransaction][%s] missing transaction [%s]", subtreeHash.String(), mTx.Hash.String())
		}

		if tx == nil {
			return nil, errors.NewProcessingError("[getMissingTransaction][%s] #3 missing transaction is nil [%s]", subtreeHash.String(), mTx.Hash.String())
		}

		missingTxs = append(missingTxs, missingTx{tx: tx, idx: mTx.Idx})
	}

	if len(missingTxs) != len(missingTxHashes) {
		return nil, errors.NewProcessingError("[getMissingTransaction][%s] missing tx count mismatch: missing=%d, txHashes=%d", subtreeHash.String(), len(missingTxs), len(missingTxHashes))
	}

	return missingTxs, nil
}

// isPrioritySubtreeCheckActive checks if a priority check is active for the given subtree hash.
func (u *Server) isPrioritySubtreeCheckActive(subtreeHash string) bool {
	u.prioritySubtreeCheckActiveMapLock.Lock()
	defer u.prioritySubtreeCheckActiveMapLock.Unlock()

	active, ok := u.prioritySubtreeCheckActiveMap[subtreeHash]

	return ok && active
}

// checkSubtreeDuplicates rejects a subtree that lists the same tx twice.
func checkSubtreeDuplicates(subtreeHash chainhash.Hash, txHashes []chainhash.Hash) error {
	seenSet := getSeenSet(len(txHashes))
	defer putSeenSet(seenSet)

	for idx, txHash := range txHashes {
		if idx == 0 && txHash.Equal(*subtreepkg.CoinbasePlaceholderHash) {
			continue
		}

		if _, dup := seenSet.m[txHash]; dup {
			// Body-derived (CVE-2012-2459 duplicate in the received tx set) and detected before
			// the body is bound to the header: classify corrupt so the block is re-downloaded and
			// the serving peer struck, never persisted invalid=true (bitcoin-sv/teranode#4692).
			return errors.NewBlockCorruptError("[ValidateSubtreeInternal][%s] duplicate transaction in subtree at index %d: %s", subtreeHash.String(), idx, txHash.String())
		}

		seenSet.m[txHash] = struct{}{}
	}

	return nil
}
